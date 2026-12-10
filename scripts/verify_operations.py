"""Verify shared quotas, mixed traffic, and recovery in an isolated two-node Docker lab."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
from time import perf_counter, sleep
from urllib.parse import urlencode
from uuid import UUID, uuid4

from benchmark_gateway import p95
from verify_ha import CLIENT_KEY, Lab, PROTOCOLS, Stream, eventually, request


QUOTA_MODELS = ["blue", "green"]
CASES = [(path, streaming) for path in PROTOCOLS for streaming in (False, True)]


def invoke(port, path, streaming=False, *, model="amber", delay=0.06, barrier=None,
           output_tokens=None, prompt_repetitions=16, require_stream_usage=False, omit_message_cache_usage=False):
    payload, terminal = PROTOCOLS[path]
    payload = deepcopy(payload)
    prompt = "Gateway operations verification. " * prompt_repetitions
    if "input" in payload:
        payload["input"] = prompt
    else:
        payload["messages"][0]["content"] = prompt
    if output_tokens is not None:
        payload["max_output_tokens" if path == "/v1/responses" else "max_tokens"] = output_tokens
    if require_stream_usage:
        payload["fixture_require_stream_usage"] = True
    if omit_message_cache_usage:
        payload["fixture_omit_message_cache_usage"] = True
    body = json.dumps(dict(payload, model=model, stream=streaming, verification_tag=uuid4().hex,
                           fixture_delay=delay)).encode()
    connection = HTTPConnection("127.0.0.1", port, timeout=12)
    try:
        if barrier:
            barrier.wait(timeout=5)
        started = perf_counter()
        connection.request("POST", path, body, {"Authorization": f"Bearer {CLIENT_KEY}",
                                                 "Content-Type": "application/json"})
        response = connection.getresponse()
        first_ms = None
        if streaming and response.status == 200:
            assert response.headers.get_content_type() == "text/event-stream"
            assert response.readline().startswith(b"data: ")
            assert response.readline() == b"\n"
            first_ms = (perf_counter() - started) * 1000
            data = response.read()
            assert (data.endswith(terminal) if path != "/v1/responses"
                    else b"event: response.completed\n" in data)
        else:
            data = json.loads(response.read())
        return {
            "status": response.status, "id": str(UUID(response.getheader("X-Request-Id"))),
            "node": response.getheader("X-OrbiGate-Node"), "first_ms": first_ms,
            "latency_ms": (perf_counter() - started) * 1000,
            "retry_after": response.getheader("Retry-After"),
            "error": data.get("error", {}).get("code") if isinstance(data, dict) else None,
        }
    finally:
        connection.close()


def publish(lab, edit, *, wait_for="ab"):
    code, _, active = lab.admin("a")
    assert code == 200, active
    edit(active["config"])
    code, _, updated = lab.admin("a", method="PUT", data={
        "expected_revision": active["revision"], "config": active["config"],
    })
    assert code == 200, updated
    for node in wait_for:
        lab.wait_node(node, updated["revision"])
    return updated["revision"]


def set_quotas(lab, *rules):
    def edit(config):
        models = QUOTA_MODELS + ["amber"]
        config["upstream"].update(model=None, models=models)
        access = config["access"]
        access["clients"][0]["models"] = models
        for model in models:
            access["model_prices"][model] = access["model_prices"]["blue"]
        access["tenants"]["verification"]["quotas"] = rules
    publish(lab, edit)


def usage(lab, node, *, period="day"):
    query = urlencode({"tenant": "verification", "period": period})
    code, _, body = lab.admin(node, "/usage?" + query)
    assert code == 200, body
    return {row["model"]: row for row in body["usage"]}


def settled(lab, node, model, count):
    return usage(lab, node).get(model, {}).get("requests", 0) == count


def verify_gateway_usage(lab):
    model = "usage-cutover"
    route = "/v1/chat/completions"
    original = lab.admin("a")[2]["config"]

    def configure(config):
        config["upstream"]["model"] = model
        access = config["access"]
        access["clients"][0]["models"] = [model]
        price = access["model_prices"].pop("blue")
        access["model_prices"][model] = price
        access["tenants"]["verification"]["model_prices"] = {
            model: dict(price, currency="USD", output_micros_per_million=4_000_000),
        }

    admitted_revision = publish(lab, configure)
    lab.only("a")
    stream = Stream(lab.proxy, route, "a", model, delay=7)
    try:
        new_revision = publish(lab, lambda config: config["access"]["clients"][0].pop("tenant"))
        lab.only("b")
        response = invoke(lab.proxy, route, model=model)
        assert (response["node"], response["status"]) == ("b", 200), response
        stream.finish(True)
    finally:
        stream.connection.close()

    def verify_record(peer, request_id, tenant, revision, currency, cost):
        log = request_log(lab, peer, request_id)
        assert (log["tenant"], log["config_revision"]) == (tenant, revision), log
        assert log["billing"]["status"] == "priced" and log["billing"]["currency"] == currency, log
        assert log["billing"]["cost"] == cost, log
        path = f"/logs/{request_id}/exchange"
        eventually("settled exchange is readable on the peer", lambda: lab.admin(peer, path)[0] == 200)
        archive = lab.admin(peer, path)[2]
        assert archive["archive_state"] == "complete" and archive["billing"] == log["billing"], archive

    verify_record("b", stream.request_id, "verification", admitted_revision, "USD", "0.000019")
    verify_record("a", response["id"], None, new_revision, "CNY", "0.000013")
    path = "/usage?" + urlencode({"model": model, "group_by": "tenant", "daily": "true"})
    report = lab.admin("a", path)[2]
    assert report["tenant"] is None and report == lab.admin("b", path)[2], report
    assert [(row["tenant"], row["requests"], row["input_tokens"], row["input_cache_hit_tokens"], row["output_tokens"])
            for row in report["usage"]] == [("verification", 1, 8, 2, 3), (None, 1, 8, 2, 3)], report
    assert report["cost_by_currency"] == [{"currency": "CNY", "cost_micros": 13},
                                          {"currency": "USD", "cost_micros": 19}], report
    assert sum(day["requests"] for day in report["daily_usage"]) == 2, report

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Gateway usage: both nodes agreed on Token counts and currency totals; a live stream kept its original tenant and price.", flush=True)


def verify_provider_model_traffic(lab):
    route = "/v1/chat/completions"
    primary, alias, other = "capacity-main", "capacity-alias", "capacity-other"
    original = lab.admin("a")[2]["config"]

    def configure(config):
        models = [primary, alias, other]
        config["upstream"].update(model=None, models=models, model_aliases={alias: primary},
                                  traffic_scope="cluster", max_concurrent_requests=2)
        config["access"]["clients"][0]["models"] = models
        config["access"]["model_prices"] = {}

    def configure_model_limit(config):
        config["upstream"]["provider_model_traffic_limits"] = {
            primary: {"max_concurrent_requests": 1, "requests_per_second": 10},
        }

    publish(lab, configure)
    lab.only("a")
    stream = Stream(lab.proxy, route, "a", primary, delay=7)
    try:
        publish(lab, configure_model_limit)
        lab.only("b")
        for node in "ab":
            code, _, health = lab.admin(node, "/upstreams/health")
            assert code == 200 and health["shared_provider_model_traffic"]["default"][primary]["active_requests"] == 1, health
        blocked = invoke(lab.proxy, "/v1/responses", model=alias)
        assert (blocked["node"], blocked["status"], blocked["error"]) == ("b", 503, "upstreams_busy"), blocked
        log = request_log(lab, "b", blocked["id"])
        assert log["upstream_attempts"] == [] and log["upstream_skips"][0]["reason"] == "model_concurrency", log
        allowed = invoke(lab.proxy, "/v1/messages", model=other)
        assert (allowed["node"], allowed["status"]) == ("b", 200), allowed
        stream.finish(True)
    finally:
        stream.connection.close()

    def released():
        status, _, health = lab.admin("b", "/upstreams/health")
        if status != 200 or "shared_provider_model_traffic" not in health:
            return False
        return health["shared_provider_model_traffic"].get("default", {}).get(primary, {}).get("active_requests", 0) == 0

    eventually("the peer sees the provider model lease released", released)
    assert invoke(lab.proxy, route, model=alias)["status"] == 200

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Provider model limits: a live SSE counted across publication, the peer blocked its alias, and another model remained available.", flush=True)


def blocked(lab, node, model, rule_name):
    lab.only(node)
    result = invoke(lab.proxy, CASES[0][0], model=model)
    assert result["node"] == node and result["status"] == 429 and int(result["retry_after"]) > 0, result
    record = request_log(lab, node, result["id"])
    denial = record["quota_denial"]
    assert record["upstream_attempts"] == [] and denial["retry_after_seconds"] == int(result["retry_after"]), record
    assert [(rule["rule"], rule["name"], rule["mode"]) for rule in denial["rules"]] == [(0, rule_name, "enforce")], denial


def verify_quotas(lab):
    rule = {"name": "Daily model tokens", "period": "day", "mode": "enforce", "models": QUOTA_MODELS,
            "aggregation": "each", "tokens": 11}
    set_quotas(lab, rule)
    simultaneous = Barrier(4)
    route = CASES[0][0]
    with ThreadPoolExecutor(max_workers=4) as workers:
        results = list(workers.map(lambda _: invoke(lab.proxy, route, model="blue", delay=0.6,
                                                  barrier=simultaneous), range(4)))
    assert {row["node"] for row in results} == {"a", "b"}
    assert all(row["status"] == 200 for row in results), results
    eventually("four concurrently admitted requests in the shared ledger", lambda: settled(lab, "b", "blue", 4))
    for node in "ab":
        blocked(lab, node, "blue", rule["name"])
    assert invoke(lab.proxy, route, model="green")["status"] == 200
    eventually("independent green balance", lambda: settled(lab, "a", "green", 1))
    for node in "ab":
        blocked(lab, node, "green", rule["name"])

    # Blue has already spent 52 µCNY and green 13 µCNY. The weekly cap must add them.
    combined = {"name": "Weekly shared spend", "period": "week", "mode": "enforce", "models": QUOTA_MODELS,
                "aggregation": "total", "cost_micros": 65, "currency": "CNY"}
    set_quotas(lab, combined)
    for node in "ab":
        for model in QUOTA_MODELS:
            blocked(lab, node, model, combined["name"])
    week = usage(lab, "a", period="week")
    assert week == usage(lab, "b", period="week")
    assert week["blue"]["input_tokens"] + week["blue"]["output_tokens"] == 44
    assert week["blue"]["cost_micros"] + week["green"]["cost_micros"] == 65
    print("Quota: 4 concurrent requests across both nodes used 44 tokens against an 11-token threshold. "
          "Both nodes then enforced per-model token caps and the shared 65 µCNY weekly cap.", flush=True)


def sql(lab, query):
    return lab.compose("exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                       "-U", "orbigate", "-d", "orbigate", command=query)


def request_log(lab, node, request_id):
    path = "/logs/" + request_id
    eventually("the request is logged", lambda: lab.admin(node, path)[0] == 200)
    code, _, record = lab.admin(node, path)
    assert code == 200, record
    return record


def stored(lab, request_ids):
    ids = ",".join("'" + str(UUID(value)) + "'" for value in request_ids)
    result = sql(lab, """
        SELECT count(*) FROM orbigate_request_logs l
        JOIN orbigate_http_exchanges e USING (request_id)
        JOIN orbigate_usage_receipts r USING (request_id)
        WHERE l.request_id IN (""" + ids + """)
            AND (l.record->>'usage_final')::boolean
            AND l.record->'usage' @> '{"input":8,"input_cache_hit":2,"output":3}'::jsonb
            AND (l.record->>'endpoint' <> 'messages' OR l.record->'usage'->>'input_cache_write' = '0')
            AND l.record->'billing' @> '{"status":"priced","currency":"CNY","cost":"0.000013"}'::jsonb
            AND e.manifest->>'archive_state' = 'complete'
            AND (SELECT count(DISTINCT leg) FROM orbigate_http_bodies b WHERE b.request_id = l.request_id) = 4;
    """)
    return int(result) == len(request_ids)


def verify_mixed(lab, count, concurrency):
    # High headroom keeps quota checks active on every timed call.
    set_quotas(lab, {"period": "month", "mode": "enforce", "models": ["amber"],
                     "cost_micros": (count + 100) * 13, "currency": "CNY"})
    started = perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as workers:
        tasks = [(case, workers.submit(invoke, lab.proxy, *case)) for case in
                 [CASES[i % len(CASES)] for i in range(count)]]
        results = [(case, future.result()) for case, future in tasks]
    elapsed = perf_counter() - started
    assert all(row["status"] == 200 for _, row in results)
    nodes = Counter(row["node"] for _, row in results)
    assert set(nodes) == {"a", "b"}, nodes
    ids = {row["id"] for _, row in results}
    persist_start = perf_counter()
    eventually("every load sample has classified tokens, its exact charge, a receipt, and four archive bodies",
               lambda: stored(lab, ids), seconds=90)
    row = usage(lab, "b", period="month")["amber"]
    assert [row[field] for field in ("requests", "input_tokens", "input_cache_hit_tokens",
                                    "output_tokens", "cost_micros")] == [count, count * 8, count * 2, count * 3, count * 13]
    assert row["input_cache_write_tokens"] == row["missing_cache_write_requests"] == 0, row
    assert row["cache_write_eligible_requests"] == sum(case[0] == "/v1/messages" for case, _ in results), row
    summaries = []
    for path, streaming in CASES:
        samples = [row for case, row in results if case == (path, streaming)]
        summaries.append({"path": path, "mode": "SSE" if streaming else "JSON",
                          "requests": len(samples), "p95_ms": p95([row["latency_ms"] for row in samples]),
                          "first_event_p95_ms": p95([row["first_ms"] for row in samples if streaming])})
    print(json.dumps({"mixed_requests": count, "concurrency": concurrency, "elapsed_seconds": round(elapsed, 2),
                      "nodes": nodes, "requests_per_second": round(count / elapsed, 2),
                      "post_load_persistence_seconds": round(perf_counter() - persist_start, 2),
                      "results": summaries},
                     ensure_ascii=False), flush=True)


def verify_failures(lab, count):
    set_quotas(lab, {"period": "month", "mode": "enforce", "models": QUOTA_MODELS, "tokens": 1000})
    code, _, active = lab.admin("a")
    assert code == 200, active
    route = "/v1/chat/completions"
    streams = []
    for node in "ab":
        lab.only(node)
        streams.append(Stream(lab.proxy, route, node, "amber", delay=5))
    lab.state("a", "ready")
    lab.compose("stop", "-t", "1", "postgres")
    for item in streams:
        code, _, state = request(lab.fixture, "/?tag=" + item.tag)
        assert code == 200 and state == {"calls": 1, "finished": False}, state
    for item in streams:
        item.finish(True)
    unrestricted = {}
    for node in "ab":
        lab.only(node)
        unrestricted[node] = invoke(lab.proxy, route)
        assert unrestricted[node]["status"] == 200, unrestricted[node]
        enforced = invoke(lab.proxy, route, model="blue")
        assert enforced["status"] == 503 and enforced["error"] == "quota_unavailable", enforced

    def staged(node, ids):
        pending = lab.compose("exec", "-T", "gateway-" + node, "ls", "/var/lib/orbigate/settings/orbigate-pending").splitlines()
        return all(f"{kind}-{id}.pending" in pending for kind in ("log", "exchange") for id in ids)

    for node, item in zip("ab", streams):
        eventually(f"node {node} stages both requests during the outage",
                   lambda: staged(node, [unrestricted[node]["id"], item.request_id]), seconds=35)
    lab.compose("kill", "-s", "SIGKILL", "gateway-a", "gateway-b")
    lab.compose("up", "-d", "--no-build", "--wait", "postgres", "gateway-a", "gateway-b")
    for node in "ab":
        lab.wait_node(node, active["revision"])
    ids = [row["id"] for row in unrestricted.values()] + [item.request_id for item in streams]
    eventually("the restarted nodes replay both logs and four-part archives", lambda: stored(lab, ids), seconds=45)
    for node in "ab":
        row = usage(lab, node, period="month")["amber"]
        assert row["requests"] == count + 4 and row["cost_micros"] == (count + 4) * 13, row
        metrics_port = lab.port("gateway-" + node, 9090)
        code, _, metrics = request(metrics_port, "/metrics", raw=True)
        assert code == 200
        assert b"orbigate_persistence_recovery_bytes " in metrics
        replayed = next(line for line in metrics.splitlines() if
                        line.startswith(b'orbigate_persistence_records_total{outcome="replayed",queue="log"} '))
        assert int(replayed.rsplit(b" ", 1)[1]) >= 2, replayed
    print("PostgreSQL interruption: 2 in-flight SSE streams reached their terminal event, "
          "2 paths without enforced quotas completed, and enforced paths on both nodes returned 503. "
          "Both restarted nodes recovered all 4 exchanges and their charges exactly once.", flush=True)

    lab.compose("stop", "-t", "1", "proxy")
    stopped = False
    try:
        request(lab.proxy, "/v1/models")
    except OSError:
        stopped = True
    assert stopped, "proxy still accepted traffic"
    for node in "ab":
        assert lab.compose("exec", "-T", "gateway-" + node, "curl", "-fsS",
                           "http://127.0.0.1:8080/readyz")
    lab.compose("start", "proxy")
    lab.proxy = lab.port("proxy", 8080)
    for node in "ab":
        lab.wait_node(node, active["revision"])
    assert request(lab.proxy, "/v1/models")[0] == 200
    print("Proxy interruption: both gateways remained ready, ingress was unavailable until HAProxy returned.", flush=True)


def verify_request_limits(lab):
    def edit(config):
        config["access"]["clients"][0].update(max_request_body_bytes=1024, max_output_tokens=96,
                                              model_request_body_limits={"amber": 960},
                                              model_output_limits={"amber": 64},
                                              model_traffic={"amber": {
                                                  "protocols": ["chat_completions", "responses"],
                                                  "requests_per_second": 2, "max_concurrent_requests": 1,
                                              }})
        tenant = config["access"]["tenants"]["verification"]
        tenant.setdefault("request_limits", {}).setdefault("models", {}).setdefault("amber", {}).update(
            max_request_body_bytes=800
        )
    publish(lab, edit)
    route = "/v1/chat/completions"
    cases = [
        ({}, 400, "output_token_limit_required"),
        ({"output_tokens": 65}, 400, "output_token_limit_exceeded"),
        ({"output_tokens": 64, "prompt_repetitions": 40}, 413, "request_body_limit_exceeded"),
        ({"output_tokens": 64, "prompt_repetitions": 22}, 413, "request_body_limit_exceeded"),
        ({"output_tokens": 64}, 200, None),
        ({"output_tokens": 64, "streaming": True}, 200, None),
        ({"model": "blue", "output_tokens": 65, "prompt_repetitions": 22}, 200, None),
        ({"model": "blue", "output_tokens": 97}, 400, "output_token_limit_exceeded"),
    ]
    for node in "ab":
        lab.only(node)
        for options, status, reason in cases:
            result = invoke(lab.proxy, route, **options)
            assert (result["node"], result["status"], result["error"]) == (node, status, reason), result
            if status == 400:
                record = request_log(lab, node, result["id"])
                assert record["request_limit"] == {
                    "metric": "output_tokens", "limit": 96 if options.get("model") == "blue" else 64,
                    "observed": options.get("output_tokens"),
                }, record
            if status == 413:
                record = request_log(lab, node, result["id"])
                details = record["request_limit"]
                assert details["metric"] == "body_bytes", details
                if options["prompt_repetitions"] == 40:
                    assert (details["limit"], details["observed"]) == (1024, None), details
                else:
                    assert details["limit"] == 800 and 800 < details["observed"] <= 1024, details
        denied = invoke(lab.proxy, "/v1/messages", output_tokens=32)
        assert denied["node"] == node and denied["status"] == 403, denied
        # A burst can straddle a fixed-window boundary. Five calls exceed two windows.
        burst = [invoke(lab.proxy, route, output_tokens=64) for _ in range(5)]
        assert all(row["node"] == node and row["status"] in (200, 429) for row in burst), burst
        assert any(row["error"] == "model_rate_limit_exceeded" and row["retry_after"] == "1"
                   for row in burst), burst
    print("Both nodes applied client-wide and model-specific body limits, output limits, model protocol grants and model rate.",
          flush=True)


def verify_enforced_quota_revision(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    route = "/v1/chat/completions"
    limited, unrestricted = "quota-revision-fixture", "quota-timeout-control"

    def configure(config):
        upstream = config["upstream"]
        upstream.update(model=None, models=[*(upstream["models"] or [upstream["model"]]), limited, unrestricted])
        config["access"]["clients"][0]["models"].extend((limited, unrestricted))
        config["access"]["clients"][0].pop("tenant", None)
        config["access"]["tenants"]["verification"]["quotas"] = []

    def enforce(config):
        config["access"]["clients"][0]["tenant"] = "verification"
        config["access"]["tenants"]["verification"]["quotas"] = [
            {"period": "day", "mode": "enforce", "models": [limited], "requests": 4},
        ]

    def set_limit(config, limit):
        config["access"]["tenants"]["verification"]["quotas"][0]["requests"] = limit

    previous = publish(lab, configure)
    lab.only("b")
    active_revision = publish(lab, enforce, wait_for="")
    stale = invoke(lab.proxy, route, model=limited, output_tokens=32)
    assert (stale["node"], stale["status"], stale["error"]) == ("b", 503, "quota_unavailable"), stale
    record = request_log(lab, "b", stale["id"])
    assert record["config_revision"] == previous and record["upstream_attempts"] == [], record
    unaffected = invoke(lab.proxy, route, model=unrestricted, output_tokens=32)
    assert (unaffected["node"], unaffected["status"]) == ("b", 200), unaffected
    lab.wait_node("b", active_revision)

    lab.only("a")
    seeded = invoke(lab.proxy, route, model=limited, output_tokens=32)
    assert (seeded["node"], seeded["status"]) == ("a", 200), seeded
    request_log(lab, "a", seeded["id"])

    # Use a newly applied revision to start within the peer's normal sync interval.
    publish(lab, lambda config: set_limit(config, 3))
    lab.only("b")
    updated = publish(lab, lambda config: set_limit(config, 1), wait_for="")
    stale = invoke(lab.proxy, route, model=limited, output_tokens=32)
    assert (stale["node"], stale["status"], stale["error"]) == ("b", 503, "quota_unavailable"), stale
    record = request_log(lab, "b", stale["id"])
    assert record["config_revision"] == updated - 1 and record["upstream_attempts"] == [], record
    lab.wait_node("b", updated)
    blocked = invoke(lab.proxy, route, model=limited, output_tokens=32)
    assert (blocked["node"], blocked["status"], blocked["error"]) == ("b", 429, "quota_exceeded"), blocked

    lab.compose("pause", "postgres")
    try:
        pending = invoke(lab.proxy, route, model=limited, output_tokens=32)
        assert (pending["node"], pending["status"], pending["error"]) == ("b", 503, "quota_unavailable"), pending
        assert pending["latency_ms"] < 3500, pending
        unaffected = invoke(lab.proxy, route, model=unrestricted, output_tokens=32)
        assert (unaffected["node"], unaffected["status"]) == ("b", 200), unaffected
    finally:
        lab.compose("unpause", "postgres")
    eventually("enforced quota resumes after the database returns",
               lambda: invoke(lab.proxy, route, model=limited, output_tokens=32)["status"] == 429)

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print(f"Enforced quota: the stale peer held first-time enforcement and tightening, then timed out after "
          f"{pending['latency_ms']:.0f} ms with the database paused. Unrestricted traffic completed.", flush=True)


def verify_hot_reload_limits(lab):
    def configure(config, limit):
        client = config["access"]["clients"][0]
        model = client.setdefault("model_traffic", {}).setdefault("amber", {})
        model.pop("requests_per_second", None)
        if limit is None:
            model.pop("max_concurrent_requests", None)
        else:
            model["max_concurrent_requests"] = limit

    publish(lab, lambda config: configure(config, None))
    route = "/v1/chat/completions"
    streams = []
    try:
        for node in "ab":
            lab.only(node)
            streams.append(Stream(lab.proxy, route, node, "amber", delay=8, output_tokens=32))
        code, _, draft = lab.admin("a")
        assert code == 200, draft
        configure(draft["config"], 1)
        code, _, checked = lab.admin("a", "/config/validate", method="POST", data={
            "expected_revision": draft["revision"], "config": draft["config"],
        })
        assert code == 200 and checked["valid"], checked
        lab.only("a")
        assert invoke(lab.proxy, route, output_tokens=32)["status"] == 200
        publish(lab, lambda config: configure(config, 1))
        for node, opened in zip("ab", streams):
            lab.only(node)
            status, _, upstream = request(lab.fixture, "/?" + urlencode({"tag": opened.tag}))
            assert status == 200 and upstream == {"calls": 1, "finished": False}, upstream
            rejected = invoke(lab.proxy, route, output_tokens=32)
            assert (rejected["node"], rejected["status"], rejected["error"]) == (
                node, 429, "model_concurrency_limit_exceeded",
            ), rejected
        for opened in streams:
            opened.finish(True)
        for node in "ab":
            lab.only(node)
            assert invoke(lab.proxy, route, output_tokens=32)["status"] == 200
    finally:
        for opened in streams:
            opened.connection.close()
    print("Both nodes counted existing streams after enabling a model concurrency limit and "
          "accepted new requests after those streams completed.", flush=True)


def verify_generation_modes(lab):
    route = "/v1/chat/completions"
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]

    def restrict(config):
        tenant = config["access"]["tenants"]["verification"]
        tenant.setdefault("model_generation_modes", {})["amber"] = "json"

    streams = []
    try:
        for node in "ab":
            lab.only(node)
            streams.append(Stream(lab.proxy, route, node, "amber", delay=8, output_tokens=32))
        revision = publish(lab, restrict)
        for node, opened in zip("ab", streams):
            lab.only(node)
            status, _, active = lab.admin(node, "/clients/effective-policy?client=verification&model=amber")
            assert status == 200 and (active["node_id"], active["revision"]) == (f"gateway-{node}", revision), active
            assert active["blocked_revision"] is None and active["policy"]["generation_mode"] == "json", active
            assert "chat_completions" in {route["endpoint"] for route in active["policy"]["endpoints"]}, active
            status, _, upstream = request(lab.fixture, "/?" + urlencode({"tag": opened.tag}))
            assert status == 200 and upstream == {"calls": 1, "finished": False}, upstream
            denied = invoke(lab.proxy, route, streaming=True, output_tokens=32)
            assert (denied["node"], denied["status"], denied["error"]) == (node, 403, "generation_mode_denied"), denied
            log = request_log(lab, node, denied["id"])
            assert log["config_revision"] == revision and log["upstream_attempts"] == [] and not log["quota_reservation"], log
        for opened in streams:
            opened.finish(True)
        for node in "ab":
            lab.only(node)
            assert invoke(lab.proxy, route, output_tokens=32)["status"] == 200
    finally:
        for opened in streams:
            opened.connection.close()

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Generation mode: both nodes rejected new SSE, preserved in-flight streams, and served JSON after publication.", flush=True)


def verify_json_deadline(lab):
    route = "/v1/chat/completions"
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]

    def restrict(config):
        config["upstream"].update(traffic_scope="cluster", max_concurrent_requests=1)
        tenant = config["access"]["tenants"]["verification"]
        tenant.setdefault("request_limits", {}).setdefault("models", {}).setdefault("amber", {}).update(
            max_json_duration_secs=1
        )

    revision = publish(lab, restrict)
    for node, peer in [("a", "b"), ("b", "a")]:
        lab.only(node)
        expired = invoke(lab.proxy, route, delay=1.75, output_tokens=32)
        assert (expired["node"], expired["status"], expired["error"]) == (node, 504, "json_duration_exceeded"), expired
        record = request_log(lab, node, expired["id"])
        assert record["config_revision"] == revision and len(record["upstream_attempts"]) == 1, record
        assert record["request_limit"]["metric"] == "json_duration_ms", record
        assert record["request_limit"]["limit"] == 1000 <= record["request_limit"]["observed"], record
        lab.only(peer)

        def peer_admitted():
            result = invoke(lab.proxy, route, output_tokens=32)
            return result["node"] == peer and result["status"] == 200

        eventually("peer reuses the timed-out request's upstream slot", peer_admitted, seconds=5)

    stream = invoke(lab.proxy, route, streaming=True, delay=1.25, output_tokens=32)
    assert stream["status"] == 200, stream

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("JSON deadline: both nodes enforced the limit, released shared upstream capacity, and left SSE running.", flush=True)


def verify_stream_response_limit(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    cap = 48
    model = "blue"

    def restrict(config):
        tenant = config["access"]["tenants"]["verification"]
        tenant.setdefault("request_limits", {}).setdefault("models", {}).setdefault(model, {}).update(
            max_stream_response_bytes=cap
        )

    def restore(config):
        config.clear()
        config.update(active["config"])

    streams = []
    try:
        for node in "ab":
            lab.only(node)
            streams.append(Stream(lab.proxy, "/v1/chat/completions", node, model, delay=8, output_tokens=32))
        revision = publish(lab, restrict)
        for node, peer in [("a", "b"), ("b", "a")]:
            lab.only(node)
            for path in PROTOCOLS:
                cut = Stream(lab.proxy, path, node, model, delay=0.3, output_tokens=32)
                cut.finish(False)
                record = request_log(lab, peer, cut.request_id)
                assert (record["config_revision"], record["node_id"], record["outcome"]) == (
                    revision, f"gateway-{node}", "stream_response_limit_exceeded",
                ), record
                decision = record["request_limit"]
                assert (decision["metric"], decision["limit"]) == ("stream_response_bytes", cap), decision
                assert decision["observed"] > cap, decision
                assert not record["usage_final"], record
        for opened in streams:
            opened.finish(True)
            record = request_log(lab, "a", opened.request_id)
            assert (record["config_revision"], record["outcome"]) == (active["revision"], "success"), record
    finally:
        for opened in streams:
            opened.connection.close()
        publish(lab, restore)

    print("SSE response limit: both nodes cut new streams across all three protocols and let in-flight streams finish under their admission revision.", flush=True)


def verify_model_pause(lab, scope):
    route = "/v1/chat/completions"
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]

    def pause(config):
        access = config["access"]
        target = {
            "tenant": access["tenants"]["verification"], "client": access["clients"][0], "global": config,
        }[scope]
        target["suspended_models"] = ["amber"]

    error = "model_suspended" if scope == "global" else f"{scope}_model_suspended"
    streams = []
    try:
        for node in "ab":
            lab.only(node)
            streams.append(Stream(lab.proxy, route, node, "amber", delay=8, output_tokens=32))
        revision = publish(lab, pause)
        for node, opened in zip("ab", streams):
            lab.only(node)
            status, _, inflight = request(lab.fixture, "/?" + urlencode({"tag": opened.tag}))
            assert status == 200 and inflight == {"calls": 1, "finished": False}, inflight
            code, _, models = request(lab.proxy, "/v1/models")
            assert code == 200 and {entry["id"] for entry in models["data"]} == set(QUOTA_MODELS), models
            code, _, policy = lab.admin(node, "/clients/effective-policy?client=verification&model=amber")
            assert code == 200 and (policy["revision"], policy["policy"]["suspension"]) == (revision, f"{scope}_model"), policy
            denied = invoke(lab.proxy, route, output_tokens=32)
            assert (denied["node"], denied["status"], denied["error"]) == (node, 403, error), denied
            log = request_log(lab, node, denied["id"])
            assert log["outcome"] == error and log["model"] == "amber", log
            assert log["config_revision"] == revision and log["upstream_attempts"] == [] and not log["quota_reservation"], log
            unaffected = invoke(lab.proxy, route, model="blue", output_tokens=32)
            assert (unaffected["node"], unaffected["status"]) == (node, 200), unaffected
        for opened in streams:
            opened.finish(True)
    finally:
        for opened in streams:
            opened.connection.close()

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    for node in "ab":
        lab.only(node)
        resumed = invoke(lab.proxy, route, output_tokens=32)
        assert (resumed["node"], resumed["status"]) == (node, 200), resumed
    print(f"{scope.capitalize()} model pause: both nodes blocked new requests, kept other models and in-flight SSE available, and resumed the same model.",
          flush=True)


def verify_client_traffic(lab):
    route = "/v1/chat/completions"
    query = "/clients/traffic?client=verification&model=amber"
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]

    def configure(config, scope):
        client = config["access"]["clients"][0]
        client.update(traffic_scope=scope, max_concurrent_requests=2)
        client.setdefault("model_traffic", {}).setdefault("amber", {})["max_concurrent_requests"] = 1

    def snapshot(node):
        code, _, sample = lab.admin(node, query)
        assert code == 200 and (sample["node_id"], sample["revision"]) == (f"gateway-{node}", revision), sample
        assert sample["limits"]["scope"] == scope, sample
        return {key: value["active_requests"] for key, value in sample["usage"].items() if value is not None}

    denied_requests = []
    for scope in ("node", "cluster"):
        revision = publish(lab, lambda config: configure(config, scope))
        lab.only("a")
        opened = Stream(lab.proxy, route, "a", "amber", delay=4, output_tokens=32)
        try:
            assert snapshot("a") == (
                {"client": 1, "client_model": 1, "tenant": 1, "tenant_model": 1}
                if scope == "cluster" else {"client": 1, "client_model": 1}
            )
            assert snapshot("b") == (
                {"client": 1, "client_model": 1, "tenant": 1, "tenant_model": 1}
                if scope == "cluster" else {"client": 0, "client_model": 0}
            )
            node = "b" if scope == "cluster" else "a"
            lab.only(node)
            result = invoke(lab.proxy, route, model="amber", output_tokens=32)
            assert (result["node"], result["status"], result["error"]) == (
                node, 429, "model_concurrency_limit_exceeded",
            ), result
            expected = {"scope": "client_model", "counter_scope": scope, "metric": "concurrency",
                        "used": 1, "limit": 1, "retry_after_seconds": None}
            denied_requests.append((node, result["id"], expected))
            opened.finish(True)
            for node in "ab":
                eventually(f"released {scope} traffic counters on {node}", lambda: not any(snapshot(node).values()))
        finally:
            opened.connection.close()

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    for node, request_id, expected in denied_requests:
        record = request_log(lab, node, request_id)
        assert record["traffic_denial"] == expected and not record["upstream_attempts"], record
        path = f"/logs/{request_id}/exchange"
        eventually("the rejected exchange is archived", lambda: lab.admin(node, path)[0] == 200)
        _, _, exchange = lab.admin(node, path)
        assert exchange["traffic_denial"] == expected, exchange
    print("Client traffic: both nodes reported live counters and preserved rejection details after SSE and config changes.",
          flush=True)


def verify_cluster_traffic(lab):
    def configure(config):
        client = config["access"]["clients"][0]
        client.update(traffic_scope="cluster", max_concurrent_requests=2)
        client["model_traffic"]["amber"]["max_concurrent_requests"] = 1

    publish(lab, configure)
    route = "/v1/chat/completions"

    def generate(model="amber", delay=0):
        return invoke(lab.proxy, route, model=model, delay=delay, output_tokens=32)

    def assert_rejected(node, reason, model="amber", status=429):
        row = generate(model)
        assert (row["node"], row["status"], row["error"]) == (node, status, reason), row

    def database(statement):
        return lab.compose("exec", "-T", "postgres", "psql", "-U", "orbigate", "-d", "orbigate", "-tAc", statement)

    def wait_release():
        eventually("the amber concurrency slot is free", lambda: database(
            "SELECT count(*) FROM orbigate_traffic_leases WHERE client = 'verification' "
            "AND model = 'amber' AND expires_at > now()"
        ) == "0")

    lab.only("a")
    started = perf_counter()
    amber = Stream(lab.proxy, route, "a", "amber", delay=35, output_tokens=32)
    try:
        lab.only("b")
        assert_rejected("b", "model_concurrency_limit_exceeded")
        green = Stream(lab.proxy, route, "b", "green", delay=4, output_tokens=32)
        try:
            assert_rejected("b", "concurrency_limit_exceeded", "blue")
            green.finish(True)
        finally:
            green.connection.close()

        sleep(max(0, 31 - (perf_counter() - started)))
        assert_rejected("b", "model_concurrency_limit_exceeded")
        amber.finish(True)
    finally:
        amber.connection.close()
    eventually("the peer admits new traffic after the stream ends", lambda: generate()["status"] == 200)

    # A short database outage denies new admissions. Existing leases can recover.
    wait_release()
    amber = Stream(lab.proxy, route, "b", "amber", delay=7, output_tokens=32)
    try:
        lab.compose("pause", "postgres")
        try:
            assert_rejected("b", "traffic_state_unavailable", status=503)
        finally:
            lab.compose("unpause", "postgres")
        amber.finish(True)
    finally:
        amber.connection.close()

    wait_release()
    revoked = Stream(lab.proxy, route, "b", "amber", delay=20, output_tokens=32)
    try:
        removed = database("DELETE FROM orbigate_traffic_leases WHERE client = 'verification' "
                           "AND model = 'amber' AND expires_at > now()")
        assert removed == "DELETE 1", removed
        revoked.finish(False)

        def logged_lease_loss():
            code, _, log = lab.admin("b", f"/logs/{revoked.request_id}")
            return code == 200 and log["outcome"] == "traffic_state_unavailable"

        eventually("the interrupted SSE is logged as a lost lease", logged_lease_loss)
    finally:
        revoked.connection.close()

    lab.only("a")
    lost = Stream(lab.proxy, route, "a", "amber", delay=35, output_tokens=32)
    try:
        lab.only("b")
        lab.compose("kill", "-s", "SIGKILL", "gateway-a")
        lost.finish(False)
        assert_rejected("b", "model_concurrency_limit_exceeded")
        eventually("the peer recovers the failed node's expired lease", lambda: generate()["status"] == 200,
                   seconds=36)
        code, _, upstream = request(lab.fixture, "/?tag=" + lost.tag)
        assert code == 200 and upstream["calls"] == 1, upstream
    finally:
        lost.connection.close()
    lab.compose("up", "-d", "--no-build", "--wait", "gateway-a")

    def set_rate(config):
        client = config["access"]["clients"][0]
        client.pop("max_concurrent_requests")
        amber = client["model_traffic"]["amber"]
        amber.pop("max_concurrent_requests")
        amber["requests_per_second"] = 1

    publish(lab, set_rate)
    gate = Barrier(16)
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lambda _: invoke(lab.proxy, route, barrier=gate, delay=0, output_tokens=32), range(16)))
    passed = [row for row in results if row["status"] == 200]
    rejected = [row for row in results if row["status"] == 429]
    assert 1 <= len(passed) <= 2 and len(passed) + len(rejected) == 16, results
    assert {row["node"] for row in rejected} == {"a", "b"}, results
    assert all(row["error"] == "model_rate_limit_exceeded" and row["retry_after"] == "1" for row in rejected), results
    print("Cluster limits: both nodes shared model and client concurrency, renewed a 35-second SSE, "
          "denied new work during PostgreSQL loss, closed SSE after lease loss, reclaimed a killed node's lease, "
          "and enforced one model rate.",
          flush=True)


def verify_quota_aggregation_axes(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    first, second = "quota-scope-one", "quota-scope-two"
    route = "/v1/chat/completions"

    def configure(config):
        upstream = config["upstream"]
        upstream.update(model=None, models=[*(upstream["models"] or [upstream["model"]]), first, second])
        access = config["access"]
        access["clients"][0]["models"].extend((first, second))
        filters = {"mode": "reserve", "clients": ["verification"], "models": [first, second], "requests": 1}
        access["tenants"]["verification"]["quotas"] = [
            dict(filters, period="day", aggregation="per_client"),
            dict(filters, period="week", aggregation="per_model"),
        ]

    def balances(node, model):
        query = urlencode({"tenant": "verification", "client": "verification", "model": model})
        code, _, result = lab.admin(node, "/quotas?" + query)
        assert code == 200, result
        return [(row["requests_used"], row["exceeded"]) for row in result["status"]]

    def reject_on_b(model):
        result = invoke(lab.proxy, route, model=model, output_tokens=32)
        assert (result["node"], result["status"], result["error"]) == ("b", 429, "quota_exceeded"), result
        assert request_log(lab, "b", result["id"])["upstream_attempts"] == []

    publish(lab, configure)
    lab.only("a")
    used = invoke(lab.proxy, route, model=first, output_tokens=32)
    assert (used["node"], used["status"]) == ("a", 200), used
    request_log(lab, "a", used["id"])
    lab.only("b")
    assert balances("b", second) == [(1, True), (0, False)]
    reject_on_b(second)

    publish(lab, lambda config: config["access"]["tenants"]["verification"]["quotas"][0].update(requests=2))
    lab.only("b")
    assert balances("b", first) == [(1, False), (1, True)]
    reject_on_b(first)
    used = invoke(lab.proxy, route, model=second, output_tokens=32)
    assert (used["node"], used["status"]) == ("b", 200), used
    request_log(lab, "b", used["id"])
    assert balances("a", second) == [(2, True), (1, True)]

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Quota aggregation: both nodes enforced independent weekly model limits and one shared daily client balance.",
          flush=True)


def verify_messages_optional_usage(lab):
    model = "messages-optional-usage"
    route = "/v1/messages"

    def configure(config):
        upstream = config["upstream"]
        upstream.update(model=None, models=[*(upstream["models"] or [upstream["model"]]), model])
        access = config["access"]
        access["clients"][0]["models"].append(model)
        access["model_prices"][model] = dict(access["model_prices"]["blue"], cached_input_micros_per_million=None)
        access["tenants"]["verification"]["quotas"].append({
            "period": "day", "mode": "reserve", "models": [model], "token_category": "input",
            "tokens": 14, "reserve_input_tokens": 8,
        })

    publish(lab, configure)
    for count, (node, streaming) in enumerate((("a", False), ("b", True)), start=1):
        lab.only(node)
        result = invoke(lab.proxy, route, streaming, model=model, output_tokens=8, omit_message_cache_usage=True)
        assert (result["node"], result["status"]) == (node, 200), result
        record = request_log(lab, node, result["id"])
        assert record["usage_final"] and record["usage"] == {"input": 6, "input_cache_hit": None, "output": 3}, record
        peer = "b" if node == "a" else "a"
        row = usage(lab, peer)[model]
        fields = ("requests", "input_tokens", "output_tokens", "missing_cache_hit_requests", "priced_requests", "cost_micros")
        assert tuple(row[field] for field in fields) == (count, 6 * count, 3 * count, count, count, 12 * count), row
        assert row["input_cache_write_tokens"] is None and row["missing_cache_write_requests"] == count, row

    query = urlencode({"tenant": "verification", "client": "verification", "model": model})
    for node in "ab":
        code, _, report = lab.admin(node, "/quotas?" + query)
        assert code == 200, report
        balance = report["status"][-1]
        assert (balance["tokens_used"], balance["tokens_reserved"]) == (12, 0), balance
    code, headers, blocked = request(lab.proxy, route, method="POST", data=dict(PROTOCOLS[route][0], model=model))
    assert (headers["x-orbigate-node"], code, blocked["error"]["type"]) == ("b", 429, "rate_limit_error"), blocked
    assert int(headers["retry-after"]) > 0, headers
    record = request_log(lab, "b", headers["x-request-id"])
    assert record["outcome"] == "quota_limited" and record["upstream_attempts"] == [], record
    print("Messages optional usage: both nodes settled input quotas and cost from JSON and SSE with missing cache reporting.",
          flush=True)


def verify_quota_dispatch_expiry(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    model = "quota-dispatch-fixture"
    route = "/v1/chat/completions"

    def configure(config):
        upstream = config["upstream"]
        upstream.update(model=None, models=[*(upstream["models"] or [upstream["model"]]), model], traffic_scope="cluster")
        access = config["access"]
        access["clients"][0]["models"].append(model)
        access["tenants"]["verification"]["quotas"] = [
            {"period": "quarter", "mode": "reserve", "models": [model], "requests": 1, "tokens": 8,
             "token_category": "input", "reserve_input_tokens": 8},
        ]

    publish(lab, configure)
    lab.only("a")
    tag = uuid4().hex
    payload = dict(PROTOCOLS[route][0], model=model, max_tokens=32, stream=False, verification_tag=tag)

    # Hold upstream admission after the quota transaction commits so the killed node cannot dispatch.
    lock = "hashtextextended('default', 1477612595424279281)"
    pending = ("SELECT count(*) FROM orbigate_quota_reservations WHERE model = 'quota-dispatch-fixture' "
               "AND dispatch_by > now()")
    with ThreadPoolExecutor(max_workers=2) as pool:
        held = pool.submit(sql, lab, f"BEGIN; SELECT pg_advisory_xact_lock({lock}); SELECT pg_sleep(8); COMMIT;")
        eventually("the fixture holds the upstream admission lock",
                   lambda: sql(lab, f"SELECT pg_try_advisory_xact_lock({lock})") == "f", seconds=5)
        abandoned = pool.submit(request, lab.proxy, route, method="POST", data=payload, raw=True)
        eventually("node a reserved quota before dispatch", lambda: sql(lab, pending) == "1", seconds=2)
        lab.compose("kill", "-s", "SIGKILL", "gateway-a")
        try:
            status, _, _ = abandoned.result()
        except (OSError, HTTPException):
            pass
        else:
            assert status in (502, 503), status
        assert sql(lab, pending) == "1"
        assert request(lab.fixture, "/?tag=" + tag)[2]["calls"] == 0
        lab.only("b")
        blocked = invoke(lab.proxy, route, model=model, output_tokens=32)
        assert (blocked["node"], blocked["status"], blocked["error"]) == ("b", 429, "quota_exceeded"), blocked
        held.result()

    query = urlencode({"tenant": "verification", "client": "verification", "model": model})

    def released():
        code, _, report = lab.admin("b", "/quotas?" + query)
        return code == 200 and report["status"][0]["requests_reserved"] == 0

    eventually("the abandoned pre-dispatch reservation expires on the peer", released, seconds=35)
    admitted = invoke(lab.proxy, route, model=model, output_tokens=32)
    assert (admitted["node"], admitted["status"]) == ("b", 200), admitted
    assert len(request_log(lab, "b", admitted["id"])["upstream_attempts"]) == 1
    lab.compose("up", "-d", "--no-build", "--wait", "gateway-a")
    lab.wait_node("a", active["revision"] + 1)

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Quota dispatch: a node killed before forwarding made zero upstream calls, and its peer reclaimed the budget.",
          flush=True)


def verify_final_usage_on_truncation(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    model = "quota-final-usage-fixture"

    def configure(config):
        upstream = config["upstream"]
        upstream.update(model=None, models=[*(upstream["models"] or [upstream["model"]]), model])
        access = config["access"]
        access["clients"][0]["models"].append(model)
        access["model_prices"][model] = access["model_prices"]["blue"]
        access["tenants"]["verification"]["quotas"] = [
            {"period": "day", "mode": "reserve", "models": [model], "tokens": 25,
             "currency": "CNY", "cost_micros": 35, "reserve_input_tokens": 8},
        ]

    publish(lab, configure)
    query = urlencode({"tenant": "verification", "client": "verification", "model": model})
    for count, (node, route) in enumerate(zip("ab", ("/v1/chat/completions", "/v1/messages")), start=1):
        lab.only(node)
        streamed = Stream(lab.proxy, route, node, model, delay=0.1, output_tokens=5, truncate_after_usage=True)
        streamed.finish(False)
        peer = "b" if node == "a" else "a"
        record = request_log(lab, peer, streamed.request_id)
        assert record["outcome"] == "stream_truncated" and record["usage_final"], record
        expected_usage = {"input": 8, "input_cache_hit": 2, "output": 3}
        if route == "/v1/messages":
            expected_usage["input_cache_write"] = 0
        assert record["usage"] == expected_usage, record
        code, _, report = lab.admin(peer, "/quotas?" + query)
        assert code == 200, report
        balance = report["status"][0]
        assert (balance["tokens_used"], balance["tokens_reserved"]) == (11 * count, 0), balance
        assert (balance["cost_micros_used"], balance["cost_micros_reserved"]) == (13 * count, 0), balance
        assert usage(lab, peer)[model]["interrupted_stream_requests"] == count

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Final SSE usage: both truncated streams settled tokens and cost from verified usage frames.", flush=True)


def verify_quota_reservations(lab):
    model = "violet"
    route = "/v1/chat/completions"
    rule = {"name": "Weekly reservation cap", "period": "week", "mode": "reserve", "reserve_input_tokens": 8,
            "models": [model], "tokens": 32, "cost_micros": 30, "currency": "CNY"}

    def configure(config, rules, selected_model=model):
        source = config["upstream"]
        models = source["models"] or [source["model"]]
        source.update(model=None, models=list(dict.fromkeys([*models, *QUOTA_MODELS, "amber", selected_model])))
        access = config["access"]
        client = access["clients"][0]
        client["models"] = config["upstream"]["models"]
        client.pop("traffic_scope", None)
        access["model_prices"][selected_model] = access["model_prices"]["blue"]
        access["tenants"]["verification"]["quotas"] = rules

    def balances(node, selected_model=model):
        query = urlencode({"tenant": "verification", "client": "verification", "model": selected_model})
        code, _, report = lab.admin(node, "/quotas?" + query)
        assert code == 200, report
        return report["status"]

    def status(node):
        return balances(node)[0]

    publish(lab, lambda config: configure(config, [rule]))
    lab.only("a")
    lab.compose("pause", "postgres")
    try:
        unavailable = invoke(lab.proxy, route, model=model, output_tokens=8)
        assert (unavailable["status"], unavailable["error"]) == (503, "quota_unavailable"), unavailable
    finally:
        lab.compose("unpause", "postgres")
    missing = invoke(lab.proxy, route, model=model)
    assert (missing["status"], missing["error"]) == (400, "output_token_limit_required"), missing
    stream = Stream(lab.proxy, route, "a", model, delay=5, output_tokens=8)
    try:
        lab.only("b")
        pending = status("b")
        assert (pending["tokens_used"], pending["tokens_reserved"], pending["cost_micros_reserved"]) == (0, 16, 24), pending
        blocked = invoke(lab.proxy, route, model=model, output_tokens=8)
        assert (blocked["node"], blocked["status"], blocked["error"], blocked["retry_after"]) == (
            "b", 429, "quota_exceeded", "1",
        ), blocked
        denied_log = request_log(lab, "b", blocked["id"])
        denial = denied_log["quota_denial"]
        assert denied_log["upstream_attempts"] == [] and denial["retry_after_seconds"] == 1, denied_log
        assert [(entry["rule"], entry["name"], entry["mode"], entry["retry_after_seconds"]) for entry in denial["rules"]] == [
            (0, rule["name"], "reserve", 1),
        ], denial
        balance = denial["rules"][0]["balance"]
        assert balance["tokens"] == {"used": "0", "reserved": "16", "requested": "16"}, balance
        assert balance["cost"] == {"used": "0", "reserved": "0.000024", "requested": "0.000024"}, balance
        assert balance["blocking_dimensions"] == {"cost": "pending_reservations"}, balance
        stream.finish(True)
    finally:
        stream.connection.close()
    eventually("the SSE reservation settles on both nodes", lambda:
               all(status(node)["tokens_used"] == 11 and status(node)["tokens_reserved"] == 0 for node in "ab"))
    decision_archive = f"/logs/{blocked['id']}/exchange"
    eventually("the rejecting node's decision is visible in the peer archive", lambda: lab.admin("a", decision_archive)[0] == 200)
    assert lab.admin("a", decision_archive)[2]["quota_denial"] == denial
    allowed = invoke(lab.proxy, "/v1/messages", model=model, output_tokens=3)
    assert (allowed["node"], allowed["status"]) == ("b", 200), allowed
    eventually("only actual downstream usage remains", lambda: status("a")["cost_micros_used"] == 26)

    publish(lab, lambda config: configure(config, [
        {"period": "quarter", "mode": "reserve", "reserve_input_tokens": 8, "models": [model], "tokens": 100},
    ]))
    lab.only("b")
    interrupted = Stream(lab.proxy, "/v1/responses", "b", model, delay=1, output_tokens=8, truncate=True)
    interrupted.finish(False)
    path = f"/logs/{interrupted.request_id}"
    eventually("the interrupted response is logged", lambda: lab.admin("a", path)[0] == 200)
    assert lab.admin("a", path)[2]["outcome"] == "stream_truncated"
    pending = status("a")
    assert (pending["tokens_used"], pending["tokens_reserved"]) == (22, 16), pending

    categorized_model = "cobalt"
    categories = [
        {"token_category": "input", "tokens": 16, "reserve_input_tokens": 8},
        {"token_category": "cached_input", "tokens": 8, "reserve_input_tokens": 8},
        {"token_category": "output", "tokens": 12},
    ]
    publish(lab, lambda config: configure(config, [
        dict(category, period="day", mode="reserve", models=[categorized_model]) for category in categories
    ], categorized_model))

    def category_totals(node):
        return [(rule["tokens_used"], rule["tokens_reserved"]) for rule in balances(node, categorized_model)]

    lab.only("a")
    categorized = Stream(lab.proxy, route, "a", categorized_model, delay=5, output_tokens=4)
    try:
        lab.only("b")
        assert category_totals("b") == [(0, 8), (0, 8), (0, 4)]
        blocked = invoke(lab.proxy, route, model=categorized_model, output_tokens=4)
        assert (blocked["node"], blocked["status"], blocked["error"], blocked["retry_after"]) == (
            "b", 429, "quota_exceeded", "1",
        ), blocked
        assert request_log(lab, "b", blocked["id"])["upstream_attempts"] == []
        categorized.finish(True)
    finally:
        categorized.connection.close()
    eventually("each category settles on both nodes",
               lambda: all(category_totals(node) == [(8, 0), (2, 0), (3, 0)] for node in "ab"))
    print("Categorized quotas: both nodes tracked separate input, cached input, and output reservations; "
          "the peer rejected a request while the cached-input balance was held.", flush=True)

    publish(lab, lambda config: configure(config, [
        {"period": "quarter", "mode": "reserve", "reserve_input_tokens": 8, "models": [model], "tokens": 52},
    ]))
    lab.only("a")
    lost = Stream(lab.proxy, route, "a", model, delay=8, output_tokens=6)
    try:
        assert sql(lab, "SELECT dispatch_by IS NULL FROM orbigate_quota_reservations "
                        f"WHERE request_id = '{UUID(lost.request_id)}'") == "t"
        lab.only("b")
        lab.compose("kill", "-s", "SIGKILL", "gateway-a")
        lost.finish(False)
        pending = status("b")
        assert (pending["tokens_used"], pending["tokens_reserved"]) == (22, 30), pending
        blocked = invoke(lab.proxy, route, model=model, output_tokens=3)
        assert (blocked["node"], blocked["status"], blocked["error"]) == ("b", 429, "quota_exceeded"), blocked
    finally:
        lost.connection.close()
    print("Quota reservations: PostgreSQL loss returned 503. The peer saw 16 pending Tokens and 24 µCNY, returned 429 while pending, "
          "then admitted a new call after actual use settled. Both a truncated SSE and a failed node kept their reservations.", flush=True)


def verify_token_endpoints(lab):
    model = "counting-fixture"

    def configure(config):
        upstream = config["upstream"]
        models = upstream["models"] or [upstream["model"]]
        upstream.update(model=None, models=[*models, model], token_count_protocols=["responses", "messages"],
                        request_chat_stream_usage=True)
        access = config["access"]
        access["clients"][0]["models"].append(model)
        access["model_prices"][model] = access["model_prices"]["blue"]
        access["tenants"]["verification"]["quotas"] = [
            {"period": "day", "mode": "reserve", "reserve_input_tokens": 8, "tokens": 100, "models": [model]},
        ]

    publish(lab, configure)
    for node in "ab":
        lab.only(node)
        for path, payload, endpoint in [
            ("/v1/responses/input_tokens", {"input": "Hello"}, "responses_input_tokens"),
            ("/v1/messages/count_tokens", {"messages": PROTOCOLS["/v1/messages"][0]["messages"]}, "messages_count_tokens"),
        ]:
            code, headers, result = request(lab.proxy, path, method="POST", data=dict(payload, model=model))
            assert code == 200 and result["input_tokens"] == 19, result
            assert headers["x-orbigate-node"] == node, headers
            log_path = "/logs/" + headers["x-request-id"]
            eventually("the input Token count and HTTP archive are persisted", lambda:
                       lab.admin(node, log_path)[0] == lab.admin(node, log_path + "/exchange")[0] == 200)
            code, _, record = lab.admin(node, log_path)
            assert code == 200 and record["endpoint"] == endpoint and record["counted_input_tokens"] == 19, record
            assert not record["quota_reservation"], record
        assert model not in usage(lab, node)

    def settled_chat_usage():
        query = urlencode({"tenant": "verification", "client": "verification", "model": model})
        code, _, response = lab.admin("a", "/quotas?" + query)
        if code != 200:
            return False
        status = response["status"][0]
        return status["tokens_used"] == 11 and status["tokens_reserved"] == 0

    chat = invoke(lab.proxy, "/v1/chat/completions", streaming=True, model=model, output_tokens=8,
                  require_stream_usage=True)
    assert chat["status"] == 200, chat
    eventually("requested Chat SSE usage settles the reservation", settled_chat_usage)
    print("Native token endpoints: both nodes archived both counting APIs without generation charges. "
          "The requested Chat SSE usage settled 11 Tokens and released the reservation.", flush=True)


def verify_weighted_routing(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    route = "/v1/chat/completions"

    def configure(config):
        source = config["upstream"]
        models = list(dict.fromkeys([*(source["models"] or [source["model"]]), *QUOTA_MODELS]))
        common = dict(source, model=None, models=models)
        config["upstream"] = None
        config["upstreams"] = [
            dict(common, name="alpha", priority=0, weight=3, model_weights={"green": 1}),
            dict(common, name="beta", priority=0, weight=1, model_weights={"green": 3}),
            dict(common, name="backup", priority=10, weight=65535),
        ]
        client = config["access"]["clients"][0]
        client["models"] = list(dict.fromkeys([*client["models"], *QUOTA_MODELS]))

    def check_share(node, model, expected):
        lab.only(node)
        rows = [invoke(lab.proxy, route, model=model, delay=0, output_tokens=32) for _ in range(8)]
        assert all(row["node"] == node and row["status"] == 200 for row in rows), rows
        ids = ",".join("'" + str(UUID(row["id"])) + "'" for row in rows)

        def distribution():
            return json.loads(sql(lab, "SELECT COALESCE(json_object_agg(upstream, requests), '{}') FROM ("
                                  "SELECT record->>'upstream' AS upstream, count(*) AS requests "
                                  f"FROM orbigate_request_logs WHERE request_id IN ({ids}) GROUP BY upstream) AS routed;"))

        eventually(f"node {node} persisted the {model} routing decisions", lambda: sum(distribution().values()) == 8)
        observed = distribution()
        assert observed == expected, (node, model, observed, expected)

    publish(lab, configure)
    for node in "ab":
        check_share(node, "blue", {"alpha": 6, "beta": 2})
        check_share(node, "green", {"alpha": 2, "beta": 6})

    def flip_weights(config):
        alpha, beta, _ = config["upstreams"]
        alpha["weight"], beta["weight"] = 1, 3

    lab.only("a")
    active_stream = Stream(lab.proxy, route, "a", "blue", delay=12, output_tokens=32)
    try:
        publish(lab, flip_weights)
        code, _, state = request(lab.fixture, "/?tag=" + active_stream.tag)
        assert code == 200 and state == {"calls": 1, "finished": False}, state
        for node in "ab":
            check_share(node, "blue", {"alpha": 2, "beta": 6})
        active_stream.finish(True)
        eventually("the fixture finished the weighted SSE once", lambda:
                   request(lab.fixture, "/?tag=" + active_stream.tag)[2] == {"calls": 1, "finished": True})
    finally:
        active_stream.connection.close()

    def add_failure(config):
        alpha = config["upstreams"][0]
        config["upstreams"].insert(0, dict(alpha, name="unreachable", base_url="http://fixture:8123/v1", weight=100))
        config["resilience"].update(max_attempts=2, consecutive_failures=1, cooldown_secs=60)

    publish(lab, add_failure)
    for node in "ab":
        lab.only(node)
        fallback = invoke(lab.proxy, route, model="blue", delay=0, output_tokens=32)
        assert fallback["status"] == 200, fallback
        path = "/logs/" + fallback["id"]
        eventually("the ejection and fallback are logged", lambda: lab.admin(node, path)[0] == 200)
        _, _, record = lab.admin(node, path)
        assert [attempt["upstream"] for attempt in record["upstream_attempts"]] == ["unreachable", "alpha"], record
        check_share(node, "blue", {"alpha": 2, "beta": 6})

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Weighted routing: both nodes enforced 3:1 instance weights and inverse model weights, "
          "switched distributions while SSE was in flight, and redistributed around an ejected instance.", flush=True)


def verify_upstream_policies(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    route = "/v1/chat/completions"

    def configure(config):
        source = config["upstream"]
        models = list(dict.fromkeys([*(source["models"] or [source["model"]]), *QUOTA_MODELS]))
        common = dict(source, model=None, models=models)
        config["upstream"] = None
        config["upstreams"] = [
            dict(common, name="shared-primary", priority=0, token_count_protocols=["responses"]),
            dict(common, name="tenant-isolated", priority=10, protocols=["chat_completions"], token_count_protocols=[]),
        ]
        client = config["access"]["clients"][0]
        client["models"] = list(dict.fromkeys([*client["models"], *QUOTA_MODELS]))

    def apply_policy(config):
        access = config["access"]
        access["tenants"]["verification"]["model_upstreams"] = {
            "blue": ["tenant-isolated"], "green": ["shared-primary", "tenant-isolated"],
        }
        access["clients"][0]["model_upstreams"] = {"green": ["tenant-isolated"]}

    publish(lab, configure)
    lab.only("a")
    old = Stream(lab.proxy, route, "a", "blue", delay=10, output_tokens=32)
    try:
        publish(lab, apply_policy)
        code, _, state = request(lab.fixture, "/?tag=" + old.tag)
        assert code == 200 and state == {"calls": 1, "finished": False}, state
        for node in "ab":
            lab.only(node)
            for model in QUOTA_MODELS:
                row = invoke(lab.proxy, route, model=model, delay=0, output_tokens=32)
                assert row["node"] == node and row["status"] == 200, row
                assert request_log(lab, node, row["id"])["upstream"] == "tenant-isolated"
            for path in ("/v1/responses", "/v1/responses/input_tokens"):
                code, headers, denied = request(lab.proxy, path, method="POST", data={"model": "blue", "input": "Hello"})
                assert code == 403 and denied["error"]["code"] == "upstream_policy_denied", denied
                assert request_log(lab, node, headers["x-request-id"])["upstream_attempts"] == []
        old.finish(True)
        assert request_log(lab, "b", old.request_id)["upstream"] == "shared-primary"
        eventually("the fixture finished the original route SSE once", lambda:
                   request(lab.fixture, "/?tag=" + old.tag)[2] == {"calls": 1, "finished": True})
    finally:
        old.connection.close()

    code, _, active = lab.admin("a")
    assert code == 200, active
    revision = active["revision"]
    active["config"]["access"]["clients"][0]["model_upstreams"]["blue"] = ["shared-primary"]
    code, _, rejected = lab.admin("a", method="PUT", data={"expected_revision": revision, "config": active["config"]})
    assert code == 400 and "outside tenant" in rejected["error"]["message"], rejected
    assert lab.admin("a")[2]["revision"] == revision

    def lose_isolated_upstream(config):
        config["upstreams"][1]["base_url"] = "http://fixture:8123/v1"
        config["resilience"].update(max_attempts=3, consecutive_failures=1, cooldown_secs=60)

    publish(lab, lose_isolated_upstream)
    for node in "ab":
        lab.only(node)
        failed = invoke(lab.proxy, route, model="blue", output_tokens=32, delay=0)
        assert failed["node"] == node and failed["status"] == 502, failed
        attempts = request_log(lab, node, failed["id"])["upstream_attempts"]
        assert [attempt["upstream"] for attempt in attempts] == ["tenant-isolated"], attempts
        unavailable = invoke(lab.proxy, route, model="blue", output_tokens=32, delay=0)
        assert unavailable["status"] == 503, unavailable
        assert request_log(lab, node, unavailable["id"])["upstream_attempts"] == []

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Upstream policies: both nodes enforced inherited and client-specific routes, rejected an out-of-scope publish, "
          "preserved an in-flight SSE, and blocked fallback outside the policy.", flush=True)


def verify_terminal_releases_shared_capacity(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    route = "/v1/chat/completions"

    def configure(config):
        config["upstream"].update(traffic_scope="cluster", max_concurrent_requests=1)
        config["access"]["clients"][0].update(traffic_scope="cluster", max_concurrent_requests=1)
        config["access"]["tenants"]["verification"]["quotas"] = []

    def upstream_active():
        code, _, report = lab.admin("b", "/upstreams/health")
        assert code == 200, report
        return report["shared_active_requests"].get("default", 0)

    publish(lab, configure)
    lab.only("a")
    streamed = Stream(lab.proxy, route, "a", "blue", delay=1.5, output_tokens=32, linger_after_terminal=True)
    try:
        assert upstream_active() == 1
        streamed.finish(True)
        assert request(lab.fixture, "/?tag=" + streamed.tag)[2] == {"calls": 1, "finished": False}
        eventually("the terminal event releases the shared upstream slot", lambda: upstream_active() == 0, seconds=2)
        lab.only("b")
        admitted = invoke(lab.proxy, route, model="blue", output_tokens=32)
        assert (admitted["node"], admitted["status"]) == ("b", 200), admitted
        assert request(lab.fixture, "/?tag=" + streamed.tag)[2] == {"calls": 1, "finished": False}
        assert request_log(lab, "b", streamed.request_id)["outcome"] == "success"
    finally:
        streamed.connection.close()

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("SSE completion: both shared slots were reusable while the first upstream connection lingered.", flush=True)


def verify_shared_upstream_capacity(lab):
    code, _, active = lab.admin("a")
    assert code == 200, active
    original = active["config"]
    route = "/v1/chat/completions"

    def configure(config):
        source = config.pop("upstream")
        models = list(dict.fromkeys([*(source["models"] or [source["model"]]), *QUOTA_MODELS]))
        source.update(model=None, models=models)
        config["upstreams"] = [
            dict(source, name="shared-primary", priority=0, traffic_scope="cluster", max_concurrent_requests=1),
            dict(source, name="backup", priority=10),
        ]
        client = config["access"]["clients"][0]
        client["models"] = list(dict.fromkeys([*client["models"], *QUOTA_MODELS]))
        client["model_upstreams"] = {"green": ["shared-primary"]}
        config["access"]["tenants"]["verification"]["quotas"] = []

    def occupancy(node):
        code, _, report = lab.admin(node, "/upstreams/health")
        assert code == 200 and "shared_active_requests" in report, report
        return report["shared_active_requests"].get("shared-primary", 0)

    publish(lab, configure)
    lab.only("a")
    stream = Stream(lab.proxy, route, "a", "blue", delay=6, output_tokens=32)
    try:
        lab.only("b")
        assert occupancy("b") == 1
        rejected = invoke(lab.proxy, route, model="green", output_tokens=32)
        assert (rejected["node"], rejected["status"], rejected["error"], rejected["retry_after"]) == (
            "b", 503, "upstreams_busy", "1",
        ), rejected
        assert request_log(lab, "b", rejected["id"])["upstream_attempts"] == []
        fallback = invoke(lab.proxy, route, model="blue", output_tokens=32)
        assert (fallback["node"], fallback["status"]) == ("b", 200), fallback
        assert request_log(lab, "b", fallback["id"])["upstream"] == "backup"
        publish(lab, lambda config: config["resilience"].update(max_attempts=2))
        assert occupancy("b") == 1
        stream.finish(True)
    finally:
        stream.connection.close()
    eventually("normal SSE releases its shared upstream slot", lambda: occupancy("b") == 0)

    lab.only("b")
    revoked = Stream(lab.proxy, route, "b", "green", delay=20, output_tokens=32)
    try:
        assert occupancy("a") == 1
        expired = sql(lab, "UPDATE orbigate_upstream_leases SET expires_at = now() - interval '1 second' "
                            "WHERE upstream = 'shared-primary' AND expires_at > now()")
        assert expired == "UPDATE 1", expired
        revoked.finish(False)
        assert request_log(lab, "a", revoked.request_id)["outcome"] == "traffic_state_unavailable"
    finally:
        revoked.connection.close()
    lab.only("a")
    recovered = invoke(lab.proxy, route, model="green", output_tokens=32)
    assert (recovered["node"], recovered["status"]) == ("a", 200), recovered
    assert request_log(lab, "a", recovered["id"])["upstream"] == "shared-primary"

    def configure_rate(config):
        config["upstreams"][0].update(max_concurrent_requests=None, requests_per_second=1)

    publish(lab, configure_rate)
    lab.only("a")
    # Start early in the database's window so both nodes compete for the same slot.
    sql(lab, "SELECT pg_sleep(1.05 - mod(extract(epoch FROM clock_timestamp()), 1)::double precision)")
    admitted = invoke(lab.proxy, route, model="green", output_tokens=32)
    assert (admitted["node"], admitted["status"]) == ("a", 200), admitted
    lab.only("b")
    rate_limited = invoke(lab.proxy, "/v1/responses", model="green", output_tokens=32)
    assert (rate_limited["node"], rate_limited["status"], rate_limited["error"], rate_limited["retry_after"]) == (
        "b", 429, "upstreams_rate_limited", "1",
    ), rate_limited
    assert request_log(lab, "b", rate_limited["id"])["upstream_attempts"] == []
    eventually("the peer can use the upstream after the request window resets",
               lambda: invoke(lab.proxy, route, model="green", output_tokens=32)["status"] == 200)

    def configure_cooldown(config):
        config["upstreams"][0].update(requests_per_second=None, retry_after_max_secs=6)

    publish(lab, configure_cooldown)
    lab.only("b")
    stream = Stream(lab.proxy, route, "b", "green", delay=4, output_tokens=32)
    try:
        lab.only("a")
        code, headers, body = request(lab.proxy, route, method="POST", data=dict(
            PROTOCOLS[route][0], model="green", stream=False, max_tokens=32, verification_tag=uuid4().hex,
            fixture_rate_limited=True,
        ))
        assert (code, headers.get("x-orbigate-node"), headers.get("retry-after")) == (429, "a", "17"), body
        lab.only("b")
        code, _, health = lab.admin("b", "/upstreams/health")
        assert code == 200 and 1 <= health["shared_retry_after_seconds"]["shared-primary"] <= 6, health
        cooling = invoke(lab.proxy, route, model="green", output_tokens=32)
        assert (cooling["node"], cooling["status"], cooling["error"]) == ("b", 429, "upstreams_rate_limited"), cooling
        assert 1 <= int(cooling["retry_after"]) <= 6, cooling
        assert request_log(lab, "b", cooling["id"])["upstream_attempts"] == []
        fallback = invoke(lab.proxy, route, model="blue", output_tokens=32)
        assert (fallback["node"], fallback["status"]) == ("b", 200), fallback
        assert request_log(lab, "b", fallback["id"])["upstream"] == "backup"
        stream.finish(True)
    finally:
        stream.connection.close()
    eventually("the peer can use the upstream after the shared Retry-After expires",
               lambda: invoke(lab.proxy, route, model="green", output_tokens=32)["status"] == 200)

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Shared upstream limits: peer occupancy, fallback and policy rejection, live SSE across publication, "
          "stream cancellation on lease loss, a shared rate window, and shared Retry-After with live SSE all passed.",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--requests", type=int, default=360)
    parser.add_argument("--concurrency", type=int, default=24)
    args = parser.parse_args()
    if args.requests < len(CASES) or not 0 < args.concurrency <= args.requests:
        parser.error("provide at least six requests and 0 < concurrency <= requests")
    with TemporaryDirectory(prefix="orbigate-operations-test-") as directory:
        lab = Lab(Path(directory), args.image, args.image)
        try:
            lab.connect()
            verify_gateway_usage(lab)
            verify_provider_model_traffic(lab)
            verify_quotas(lab)
            verify_mixed(lab, args.requests, args.concurrency)
            verify_failures(lab, args.requests)
            verify_enforced_quota_revision(lab)
            verify_request_limits(lab)
            verify_hot_reload_limits(lab)
            verify_generation_modes(lab)
            verify_json_deadline(lab)
            verify_stream_response_limit(lab)
            for scope in ("tenant", "client", "global"):
                verify_model_pause(lab, scope)
            verify_client_traffic(lab)
            verify_cluster_traffic(lab)
            verify_token_endpoints(lab)
            verify_weighted_routing(lab)
            verify_upstream_policies(lab)
            verify_shared_upstream_capacity(lab)
            verify_terminal_releases_shared_capacity(lab)
            verify_quota_aggregation_axes(lab)
            verify_messages_optional_usage(lab)
            verify_quota_dispatch_expiry(lab)
            verify_final_usage_on_truncation(lab)
            verify_quota_reservations(lab)
        except Exception:
            print(lab.compose("logs", "--tail", "12"), file=sys.stderr)
            raise
        finally:
            lab.compose("down", "-v")


if __name__ == "__main__":
    main()
