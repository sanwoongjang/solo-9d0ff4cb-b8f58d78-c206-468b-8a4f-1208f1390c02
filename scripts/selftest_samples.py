#!/usr/bin/env python3
"""Self-test for the sampling-domain feature (run with a hermetic interpreter).

It exercises the whole brief against the real Engine and a real subprocess:

1. create a job whose ``sample_domain`` is ``api.example.com`` and run it;
2. rotate the main shard so its api.example.com 5xx count stays *identical*
   while its first 5xx line moves from line 5 to line 15;
3. start a forced rescan in a child process and SIGKILL it mid-run, then verify
   the query API still returns the previous published count and samples;
4. reload the Engine in a fresh process-like instance (same work directory) and
   verify the previous snapshot survives;
5. retry the rescan to completion and verify the count is unchanged while the
   published sample has been swapped to the new line;
6. verify the 512-character truncation marker on a deliberately long line.

The script writes all data under a fresh temporary directory and never touches
the repository's samples. Run it isolated, as required for untrusted workflows::

    PYTHONPATH=/tmp/pylocal/lib/python3.11/site-packages python3 -I scripts/selftest_samples.py
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
# ``python -I`` ignores PYTHONPATH, so make the hermetic site-packages explicit
# when the runtime exposes one through SAMPLE_TEST_SITEPACKAGES.
_extra_site = os.environ.get("SAMPLE_TEST_SITEPACKAGES")
if _extra_site and Path(_extra_site).is_dir() and _extra_site not in sys.path:
    sys.path.insert(0, _extra_site)
sys.path.insert(0, str(REPO_ROOT))

from app.config import Settings  # noqa: E402
from app.engine import Engine  # noqa: E402
from app.models import JobCreateRequest, RunRequest  # noqa: E402
from app.normalize import normalize_domain  # noqa: E402

DOMAIN = "api.example.com"
SHARD = "big.log"
JOB_ID = "selftest-sample-1"
LINES = 1_200_000
FIRST_5XX_LINE = 5  # see _write_shard: indices 0..3 are 200, index 4 is the first 503


def _line(i: int) -> str:
    # Deterministic statuses: every 10th line is a 503, others 200. The first
    # four lines are non-5xx so the first 5xx lands on physical line 5.
    status = 503 if i > 0 and i % 10 == 4 else 200
    return f"{DOMAIN} {status} gw-self {i}\n"


def _write_shard(path: Path, lines: int) -> None:
    with path.open("w", encoding="utf-8") as fh:
        for i in range(lines):
            fh.write(_line(i))


def _rotate_shard_same_counts(path: Path, lines: int) -> None:
    """Rewrite so the 5xx count is unchanged but the first 5xx line moves later.

    The original first 5xx (line 5) becomes a 200 and one replacement 5xx is
    appended, keeping the number of 5xx identical while moving the first
    contributing line to physical line 15 (the earliest remaining 5xx).
    """

    with path.open("w", encoding="utf-8") as fh:
        for i in range(lines):
            if i == FIRST_5XX_LINE - 1:
                fh.write(f"{DOMAIN} 200 gw-self rotated-out\n")  # was 503
            else:
                fh.write(_line(i))
        # Re-add one 5xx at the end: same 5xx total, new first-5xx location.
        fh.write(f"{DOMAIN} 503 gw-self rotated-in\n")


def _check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
    print(f"  ok - {message}")


def _sample(engine: Engine, job_id: str = JOB_ID) -> dict:
    return engine.get_domain_sample(job_id, DOMAIN).model_dump(mode="json")


def _wait_for_processing(work: Path, process: subprocess.Popen) -> None:
    state_path = work / "jobs" / JOB_ID / "job.json"
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            state = json.loads(state_path.read_text())
        except (OSError, json.JSONDecodeError):
            time.sleep(0.02)
            continue
        if state.get("status") == "processing":
            return
        if process.poll() is not None:
            raise RuntimeError("child process finished before it could be interrupted")
        time.sleep(0.02)
    raise RuntimeError("timed out waiting for the child to enter processing state")


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="selftest-samples-"))
    data, work = tmp / "data", tmp / "work"
    data.mkdir()
    work.mkdir()
    print(f"workspace: {tmp}")

    settings = Settings(data_dir=data, work_dir=work, allow_simulation=True)
    engine = Engine(settings)
    shard_path = data / SHARD

    print("1. baseline scan")
    _write_shard(shard_path, LINES)
    engine.create_job(JobCreateRequest(shard_ids=[SHARD], job_id=JOB_ID, sample_domain=DOMAIN))
    engine.run_job(JOB_ID, RunRequest())
    before = _sample(engine)
    expected_5xx = sum(1 for i in range(LINES) if i > 0 and i % 10 == 4)
    _check(before["state"] == "published", "baseline snapshot is published")
    _check(before["status_5xx"] == expected_5xx, f"baseline 5xx count is {expected_5xx}")
    _check(before["total_requests"] == LINES, f"baseline total is {LINES}")
    _check(len(before["samples"]) == 1, "one shard sample is published")
    base_sample = before["samples"][0]
    _check(base_sample["line_number"] == FIRST_5XX_LINE,
           f"first 5xx sample points at line {FIRST_5XX_LINE}")
    _check(base_sample["status"] == 503, "sample carries the 503 status")

    print("2. rotate shard: same counts, different first-5xx line")
    _rotate_shard_same_counts(shard_path, LINES)

    print("3. SIGKILL the rescan child mid-run")
    runner = tmp / "runner.py"
    runner.write_text(
        textwrap.dedent(
            f"""
            import sys
            sys.path.insert(0, {_extra_site!r})
            sys.path.insert(0, {str(REPO_ROOT)!r})
            from app.config import Settings
            from app.engine import Engine
            from app.models import RunRequest
            engine = Engine(Settings(data_dir={str(data)!r}, work_dir={str(work)!r}))
            engine.run_job({JOB_ID!r}, RunRequest(rescan_shards=[{SHARD!r}]))
            """
        ),
        encoding="utf-8",
    )
    child = subprocess.Popen(
        [sys.executable, "-I", str(runner)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(REPO_ROOT),
    )
    try:
        _wait_for_processing(work, child)
        child.send_signal(signal.SIGKILL)
        _, stderr = child.communicate(timeout=15)
        _check(child.returncode == -signal.SIGKILL, "child was killed by SIGKILL")
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=10)
    leftover = json.loads((work / "jobs" / JOB_ID / "job.json").read_text())
    _check(leftover["status"] == "processing", "persisted state says processing after the kill")
    if stderr:
        print(f"  child stderr (first line): {stderr.decode(errors='replace').splitlines()[:1]}")

    print("4. query still serves the previous published snapshot")
    during = _sample(engine)
    _check(during["state"] == "published", "answer stays published, not blocked/pending")
    _check(during["status_5xx"] == before["status_5xx"], "5xx count is the previous published one")
    _check(during["samples"] == before["samples"], "samples are the previous published ones")
    _check(during["published_at"] == before["published_at"], "published_at did not move")

    print("5. fresh Engine instance (process-restart equivalent) on the same work dir")
    restarted_engine = Engine(Settings(data_dir=data, work_dir=work, allow_simulation=True))
    after_restart = _sample(restarted_engine)
    _check(after_restart["samples"] == before["samples"],
           "restart keeps serving the previous samples")
    _check(after_restart["status_5xx"] == before["status_5xx"],
           "restart keeps serving the previous count")

    print("6. retry the rescan and publish: same count, swapped sample")
    report = restarted_engine.run_job(JOB_ID, RunRequest(rescan_shards=[SHARD]))
    _check(report.run.source_read_counts == {SHARD: 1}, "the rotated shard was re-read once")
    _check(report.job.status.value == "completed", "retry completes")
    after = _sample(restarted_engine)
    _check(after["status_5xx"] == before["status_5xx"], "5xx count is unchanged after rescan")
    _check(after["total_requests"] == LINES + 1,
           f"request total reflects the rotated shard ({LINES + 1} lines)")
    new_sample = after["samples"][0]
    _check(new_sample["line_number"] != base_sample["line_number"],
           "the published sample line number changed")
    # Line 5 became a 200; the earliest remaining 5xx (i % 10 == 4) is index 14,
    # i.e. physical line 15. The appended line keeps the total 5xx count equal.
    _check(new_sample["line_number"] == 15, "new first 5xx sample points at line 15")
    _check(new_sample["line_number"] != LINES + 1, "the appended duplicate is not the first 5xx")
    _check(after["published_at"] != before["published_at"],
           "publication replaced the snapshot even though the count did not change")

    print("7. truncation marker on a >512-character line")
    long_shard = data / "long.log"
    long_line = f"{DOMAIN} 500 " + ("z" * 700)
    long_shard.write_text(long_line + "\n", encoding="utf-8")
    long_engine = Engine(Settings(data_dir=data, work_dir=tmp / "work-long", allow_simulation=True))
    long_engine.create_job(
        JobCreateRequest(shard_ids=["long.log"], job_id="selftest-long-1", sample_domain=DOMAIN)
    )
    long_engine.run_job("selftest-long-1", RunRequest())
    long_answer = long_engine.get_domain_sample("selftest-long-1", DOMAIN).model_dump(mode="json")
    item = long_answer["samples"][0]
    _check(item["truncated"] is True, "long line is marked truncated")
    _check(len(item["text"]) == 512, "retained prefix is exactly 512 characters")
    _check(item["original_length"] == len(long_line), "original length is recorded")
    _check(item["text"] == long_line[:512], "retained text is the original prefix")

    print("\nALL SELF-TEST CHECKS PASSED")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001 - self-test reporter
        print(f"\nSELF-TEST FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
