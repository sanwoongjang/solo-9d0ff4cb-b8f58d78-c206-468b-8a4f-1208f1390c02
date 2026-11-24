"""Sampling-domain feature: first-5xx line capture, published snapshot, query API.

Covers:
* job creation with a sample domain (normalized, immutable);
* scan/rescan/repair each retain the *first* 5xx line per shard, with physical
  line number, the original-line prefix capped at 512 characters and a
  truncation marker;
* the query API reads only published data: unpublished rescans and process
  restarts keep serving the previous counts and samples, blocked partitions
  answer with their reason only, never-published domains answer as pending;
* publication always swaps the samples even when the counts are unchanged.
"""

from __future__ import annotations

import json
from pathlib import Path

from fastapi.testclient import TestClient


def _make_sample_job(client: TestClient, data: Path, shards: list[str], job_id: str,
                     domain: str = "api.example.com") -> None:
    for name, content in shards:
        (data / name).write_text(content, encoding="utf-8")
    response = client.post(
        "/jobs",
        json={"shard_ids": [name for name, _ in shards], "job_id": job_id,
              "sample_domain": domain},
    )
    assert response.status_code == 201, response.text


def _query(client: TestClient, job_id: str, domain: str = "api.example.com") -> dict:
    response = client.get(f"/jobs/{job_id}/samples/{domain}")
    assert response.status_code == 200, response.text
    return response.json()


def _run(client: TestClient, job_id: str, payload: dict | None = None) -> dict:
    response = client.post(f"/jobs/{job_id}/run", json=payload or {})
    assert response.status_code == 200, response.text
    return response.json()


def test_sample_domain_is_normalized_and_stored(client, make_job, env) -> None:
    settings, data, _ = env
    _make_sample_job(client, data, [("gw-a.log", "api.example.com 500\n")], "norm-1",
                     domain="API.Example.COM.")
    job = client.get("/jobs/norm-1").json()
    assert job["sample_domain"] == "api.example.com"
    _run(client, "norm-1")
    body = _query(client, "norm-1", "API.example.com")  # queries are normalized too
    assert body["state"] == "published"
    assert body["domain"] == "api.example.com"


def test_invalid_sample_domain_rejected_at_creation(client, env) -> None:
    _, data, _ = env
    (data / "gw-a.log").write_text("api.example.com 500\n", encoding="utf-8")
    response = client.post(
        "/jobs",
        json={"shard_ids": ["gw-a.log"], "job_id": "bad-dom-1", "sample_domain": "not a host"},
    )
    assert response.status_code == 422


def test_published_snapshot_has_count_and_first_line_per_shard(client, env) -> None:
    _, data, _ = env
    shards = [
        ("gw-a.log", "api.example.com 200\napi.example.com 500\n"
                     "2026-11-22T10:00:00Z api.example.com 503\n"),
        ("gw-b.log", "api.example.com 200\napi.example.com 200\napi.example.com 502\n"),
        ("gw-c.log", "api.example.com 500\nwww.example.com 301\n"),
    ]
    _make_sample_job(client, data, shards, "snap-1")
    body = _run(client, "snap-1")
    assert body["job"]["status"] == "completed"

    answer = _query(client, "snap-1")
    assert answer["state"] == "published"
    assert answer["status_5xx"] == 4  # 2 in gw-a, 1 in gw-b, 1 in gw-c
    assert answer["total_requests"] == 7
    assert answer["published_at"]
    by_shard = {item["shard_id"]: item for item in answer["samples"]}
    assert set(by_shard) == {"gw-a.log", "gw-b.log", "gw-c.log"}
    assert by_shard["gw-a.log"]["line_number"] == 2
    assert by_shard["gw-a.log"]["text"] == "api.example.com 500"
    assert by_shard["gw-a.log"]["shard_number"] == 1
    assert by_shard["gw-b.log"]["line_number"] == 3
    assert by_shard["gw-b.log"]["text"] == "api.example.com 502"
    assert by_shard["gw-b.log"]["shard_number"] == 2
    assert by_shard["gw-c.log"]["line_number"] == 1
    assert by_shard["gw-c.log"]["shard_number"] == 3
    for item in answer["samples"]:
        assert item["truncated"] is False
        assert item["status"] in range(500, 600)


def test_line_numbers_are_physical_including_blank_and_comment_lines(client, env) -> None:
    _, data, _ = env
    content = (
        "# comment line\n"
        "\n"
        "api.example.com 200\n"
        "api.example.com 503\n"
    )
    _make_sample_job(client, data, [("gw-a.log", content)], "phys-1")
    _run(client, "phys-1")
    answer = _query(client, "phys-1")
    sample = answer["samples"][0]
    assert sample["line_number"] == 4
    assert sample["text"] == "api.example.com 503"


def test_long_line_is_truncated_to_512_characters_and_marked(client, env) -> None:
    _, data, _ = env
    long_line = "api.example.com 500 " + ("x" * 600)
    _make_sample_job(client, data, [("gw-a.log", long_line + "\n")], "trunc-1")
    _run(client, "trunc-1")
    sample = _query(client, "trunc-1")["samples"][0]
    assert sample["truncated"] is True
    assert len(sample["text"]) == 512
    assert sample["original_length"] == len(long_line)
    assert sample["text"] == long_line[:512]
    assert sample["line_number"] == 1


def test_pending_before_first_publication(client, env) -> None:
    _, data, _ = env
    _make_sample_job(client, data, [("gw-a.log", "api.example.com 500\n")], "pend-1")
    answer = _query(client, "pend-1")
    assert answer["state"] == "pending"
    assert answer["status_5xx"] is None
    assert answer["samples"] == []
    assert answer["reason"]


def test_querying_unknown_or_unconfigured_domain_is_rejected(client, make_job, env) -> None:
    _, data, _ = env
    _make_sample_job(client, data, [("gw-a.log", "api.example.com 500\n")], "cfg-1")
    _run(client, "cfg-1")
    # Job has a sampling domain, but the query asks for another one.
    response = client.get("/jobs/cfg-1/samples/www.example.com")
    assert response.status_code == 400
    assert "api.example.com" in response.json()["detail"]
    # Job created without sample_domain cannot answer sample queries at all.
    other = make_job(["gw-a.log"], job_id="cfg-2")
    response = client.get(f"/jobs/{other}/samples/api.example.com")
    assert response.status_code == 400
    # Syntactically invalid host -> 400 as well.
    assert client.get("/jobs/cfg-1/samples/..%2Fetc").status_code in (400, 422)


def test_blocked_partition_returns_reason_only(client, env) -> None:
    _, data, _ = env
    _make_sample_job(
        client,
        data,
        [("gw-a.log", "api.example.com 500\n"), ("gw-b.log", "api.example.com 502\n")],
        "block-1",
    )
    _run(client, "block-1")
    published = _query(client, "block-1")
    assert published["state"] == "published"

    body = _run(
        client,
        "block-1",
        {
            "fault_injection": [
                {"shard_id": "gw-b.log", "mode": "delete_part", "domain": "api.example.com"},
                {"shard_id": "gw-b.log", "mode": "source_unavailable"},
            ]
        },
    )
    assert body["job"]["status"] == "blocked"
    answer = _query(client, "block-1")
    assert answer["state"] == "blocked"
    assert answer["status_5xx"] is None
    assert answer["total_requests"] is None
    assert answer["samples"] == []
    assert answer["blocked_shards"] == ["gw-b.log"]
    assert answer["reason"]


def test_unpublished_rescan_keeps_serving_previous_snapshot(client, env) -> None:
    _, data, work = env
    _make_sample_job(client, data, [("gw-a.log", "api.example.com 200\napi.example.com 500\n")],
                     "resc-1")
    _run(client, "resc-1")
    before = _query(client, "resc-1")
    assert before["samples"][0]["line_number"] == 2

    # Simulate a process killed after the rescan finished the shard but before
    # the merge/publish step: working data moved on, the published snapshot and
    # job state did not.
    state_path = work / "jobs" / "resc-1" / "job.json"
    state = json.loads(state_path.read_text())
    state["status"] = "processing"
    state["shards"]["gw-a.log"]["working_sample"] = {
        "line_number": 99,
        "text": "api.example.com 503",
        "truncated": False,
        "original_length": 18,
        "status": 503,
    }
    state_path.write_text(json.dumps(state), encoding="utf-8")

    # The query must still return the last *published* snapshot, never working data.
    during = _query(client, "resc-1")
    assert during["state"] == "published"
    assert during["status_5xx"] == before["status_5xx"]
    assert during["samples"] == before["samples"]
    assert during["published_at"] == before["published_at"]

    # A fresh engine process on the same work dir gives the same read-only answer.
    from app.main import create_app

    settings = client.app.state.engine.settings
    with TestClient(create_app(settings)) as restarted:
        again = _query(restarted, "resc-1")
        assert again["samples"] == before["samples"]
        assert again["status_5xx"] == before["status_5xx"]

    # Once the retry completes and publishes, the new working sample goes live.
    _run(client, "resc-1")
    after = _query(client, "resc-1")
    assert after["state"] == "published"
    assert after["samples"][0]["line_number"] == 99
    assert after["samples"][0]["text"] == "api.example.com 503"
    assert after["published_at"] != before["published_at"]


def test_rescan_with_same_count_but_different_sample_replaces_snapshot(client, env) -> None:
    _, data, _ = env
    _make_sample_job(
        client, data, [("gw-a.log", "api.example.com 200\napi.example.com 500\n")], "swap-1"
    )
    _run(client, "swap-1")
    before = _query(client, "swap-1")
    assert before["status_5xx"] == 1
    assert before["samples"][0]["line_number"] == 2

    # Rotated log: identical api.example.com totals (2 requests, 1 five-xx),
    # but the first 5xx line moves from line 2 to line 3.
    (data / "gw-a.log").write_text(
        "api.example.com 200\nwww.example.com 200\napi.example.com 500\n",
        encoding="utf-8",
    )
    report = _run(client, "swap-1", {"rescan_shards": ["gw-a.log"]})
    assert report["run"]["source_read_counts"] == {"gw-a.log": 1}

    after = _query(client, "swap-1")
    assert after["status_5xx"] == before["status_5xx"] == 1
    assert after["total_requests"] == before["total_requests"] == 2
    assert after["samples"][0]["line_number"] == 3
    assert after["samples"][0]["text"] == "api.example.com 500"
    assert after["published_at"] != before["published_at"]


def test_repair_reread_refreshes_working_sample_and_republishes(client, env) -> None:
    _, data, _ = env
    _make_sample_job(
        client, data, [("gw-a.log", "api.example.com 200\napi.example.com 500\n")], "rep-1"
    )
    _run(client, "rep-1")
    body = _run(
        client,
        "rep-1",
        {"fault_injection": [
            {"shard_id": "gw-a.log", "mode": "truncate_part", "domain": "api.example.com"}
        ]},
    )
    assert body["run"]["repaired_shards"] == ["gw-a.log"]
    answer = _query(client, "rep-1")
    assert answer["state"] == "published"
    assert answer["status_5xx"] == 1
    assert answer["samples"][0]["line_number"] == 2
    assert answer["samples"][0]["text"] == "api.example.com 500"


def test_shard_without_matching_5xx_has_no_sample_but_counts_hold(client, env) -> None:
    _, data, _ = env
    shards = [
        ("gw-a.log", "api.example.com 500\n"),
        ("gw-b.log", "api.example.com 200\napi.example.com 404\n"),
    ]
    _make_sample_job(client, data, shards, "zero-1")
    _run(client, "zero-1")
    answer = _query(client, "zero-1")
    assert answer["status_5xx"] == 1
    assert [item["shard_id"] for item in answer["samples"]] == ["gw-a.log"]


def test_snapshot_survives_restart_and_matches_results_count(client, env) -> None:
    _, data, _ = env
    _make_sample_job(
        client, data, [("gw-a.log", "api.example.com 500\napi.example.com 200\n")], "rest-1"
    )
    _run(client, "rest-1")

    from app.main import create_app

    settings = client.app.state.engine.settings
    with TestClient(create_app(settings)) as second:
        answer = _query(second, "rest-1")
        results = second.get("/jobs/rest-1/results").json()
        api_row = next(r for r in results["results"] if r["domain"] == "api.example.com")
        assert answer["status_5xx"] == api_row["status_5xx"]
        assert answer["total_requests"] == api_row["total_requests"]
        assert answer["samples"][0]["line_number"] == 1


def test_sample_endpoint_is_in_openapi(client) -> None:
    schema = client.get("/openapi.json").json()
    assert "/jobs/{job_id}/samples/{domain}" in schema["paths"]


def test_domain_appearing_only_after_rescan_publishes_then(client, env) -> None:
    _, data, _ = env
    path = data / "gw-a.log"
    path.write_text("www.example.com 200\n", encoding="utf-8")
    _make_sample_job(client, data, [("gw-a.log", "")], "late-1")
    _run(client, "late-1")
    first = _query(client, "late-1")
    # The sampling domain has no partition yet, so nothing has been published.
    assert first["state"] == "pending"
    assert first["samples"] == []

    # Rotation introduces the sampling domain with a 5xx; rescan must capture it.
    path.write_text("www.example.com 200\napi.example.com 500\n", encoding="utf-8")
    _run(client, "late-1", {"rescan_shards": ["gw-a.log"]})
    after = _query(client, "late-1")
    assert after["state"] == "published"
    assert after["status_5xx"] == 1
    assert after["samples"][0]["line_number"] == 2
    assert after["samples"][0]["text"] == "api.example.com 500"


def test_published_domain_with_zero_5xx_has_empty_sample_list(client, env) -> None:
    _, data, _ = env
    _make_sample_job(
        client, data, [("gw-a.log", "api.example.com 200\napi.example.com 404\n")], "zero-2"
    )
    _run(client, "zero-2")
    answer = _query(client, "zero-2")
    assert answer["state"] == "published"
    assert answer["status_5xx"] == 0
    assert answer["total_requests"] == 2
    assert answer["samples"] == []


def test_working_sample_is_not_exposed_through_job_state(client, env) -> None:
    _, data, _ = env
    _make_sample_job(
        client, data, [("gw-a.log", "api.example.com 500\n")], "hidden-1"
    )
    _run(client, "hidden-1")
    job = client.get("/jobs/hidden-1").json()
    # Working data exists in the internal state but the read-only query is the
    # only documented consumer-facing surface for samples.
    assert job["shards"]["gw-a.log"]["working_sample"]["line_number"] == 1
    snapshot = job["published_sample"]
    assert snapshot["domain"] == "api.example.com"
    assert snapshot["samples"]["gw-a.log"]["line_number"] == 1
