"""Verify shared quotas, mixed traffic, and recovery in an isolated two-node Docker lab."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from http.client import HTTPConnection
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
           output_tokens=None, prompt_repetitions=16, require_stream_usage=False):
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


def publish(lab, edit):
    code, _, active = lab.admin("a")
    assert code == 200, active
    edit(active["config"])
    code, _, updated = lab.admin("a", method="PUT", data={
        "expected_revision": active["revision"], "config": active["config"],
    })
    assert code == 200, updated
    for node in "ab":
        lab.wait_node(node, updated["revision"])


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


def blocked(lab, node, model):
    lab.only(node)
    result = invoke(lab.proxy, CASES[0][0], model=model)
    assert result["node"] == node and result["status"] == 429 and int(result["retry_after"]) > 0, result


def verify_quotas(lab):
    rule = {"period": "day", "mode": "enforce", "models": QUOTA_MODELS, "aggregation": "each", "tokens": 11}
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
        blocked(lab, node, "blue")
    assert invoke(lab.proxy, route, model="green")["status"] == 200
    eventually("independent green balance", lambda: settled(lab, "a", "green", 1))
    for node in "ab":
        blocked(lab, node, "green")

    # Blue has already spent 52 µCNY and green 13 µCNY. The weekly cap must add them.
    combined = {"period": "week", "mode": "enforce", "models": QUOTA_MODELS,
                "aggregation": "total", "cost_micros": 65, "currency": "CNY"}
    set_quotas(lab, combined)
    for node in "ab":
        for model in QUOTA_MODELS:
            blocked(lab, node, model)
    week = usage(lab, "a", period="week")
    assert week == usage(lab, "b", period="week")
    assert week["blue"]["input_tokens"] + week["blue"]["output_tokens"] == 44
    assert week["blue"]["cost_micros"] + week["green"]["cost_micros"] == 65
    print("Quota: 4 concurrent requests across both nodes used 44 tokens against an 11-token threshold. "
          "Both nodes then enforced per-model token caps and the shared 65 µCNY weekly cap.", flush=True)


def sql(lab, query):
    return lab.compose("exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                       "-U", "orbigate", "-d", "orbigate", command=query)


def stored(lab, request_ids):
    ids = ",".join("'" + str(UUID(value)) + "'" for value in request_ids)
    result = sql(lab, """
        SELECT count(*) FROM orbigate_request_logs l
        JOIN orbigate_http_exchanges e USING (request_id)
        JOIN orbigate_usage_receipts r USING (request_id)
        WHERE l.request_id IN (""" + ids + """)
            AND (l.record->>'usage_final')::boolean
            AND l.record->'usage' = '{"input":8,"input_cache_hit":2,"output":3}'::jsonb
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
    eventually("every load sample has classified tokens, a receipt, and four archive bodies",
               lambda: stored(lab, ids), seconds=90)
    row = usage(lab, "b", period="month")["amber"]
    assert [row[field] for field in ("requests", "input_tokens", "input_cache_hit_tokens",
                                    "output_tokens", "cost_micros")] == [count, count * 8, count * 2, count * 3, count * 13]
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
    code, _, active = lab.admin("a")
    assert code == 200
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
                                              model_output_limits={"amber": 64},
                                              model_traffic={"amber": {
                                                  "protocols": ["chat_completions", "responses"],
                                                  "requests_per_second": 2, "max_concurrent_requests": 1,
                                              }})
    publish(lab, edit)
    route = "/v1/chat/completions"
    cases = [
        ({}, 400, "output_token_limit_required"),
        ({"output_tokens": 65}, 400, "output_token_limit_exceeded"),
        ({"output_tokens": 64, "prompt_repetitions": 40}, 413, "request_body_limit_exceeded"),
        ({"output_tokens": 64}, 200, None),
        ({"output_tokens": 64, "streaming": True}, 200, None),
        ({"model": "blue", "output_tokens": 65}, 200, None),
        ({"model": "blue", "output_tokens": 97}, 400, "output_token_limit_exceeded"),
    ]
    for node in "ab":
        lab.only(node)
        for options, status, reason in cases:
            result = invoke(lab.proxy, route, **options)
            assert (result["node"], result["status"], result["error"]) == (node, status, reason), result
        denied = invoke(lab.proxy, "/v1/messages", output_tokens=32)
        assert denied["node"] == node and denied["status"] == 403, denied
        # A burst can straddle a fixed-window boundary. Five calls exceed two windows.
        burst = [invoke(lab.proxy, route, output_tokens=64) for _ in range(5)]
        assert all(row["node"] == node and row["status"] in (200, 429) for row in burst), burst
        assert any(row["error"] == "model_rate_limit_exceeded" and row["retry_after"] == "1"
                   for row in burst), burst
    print("Both nodes applied the published payload and output limits, model protocol grants and model rate.",
          flush=True)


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


def verify_quota_reservations(lab):
    model = "violet"
    route = "/v1/chat/completions"
    rule = {"period": "week", "mode": "reserve", "reserve_input_tokens": 8,
            "models": [model], "tokens": 32, "cost_micros": 30, "currency": "CNY"}

    def configure(config, rules):
        source = config["upstream"]
        models = source["models"] or [source["model"]]
        source.update(model=None, models=list(dict.fromkeys([*models, *QUOTA_MODELS, "amber", model])))
        access = config["access"]
        client = access["clients"][0]
        client["models"] = config["upstream"]["models"]
        client.pop("traffic_scope", None)
        access["model_prices"][model] = access["model_prices"]["blue"]
        access["tenants"]["verification"]["quotas"] = rules

    def status(node, rule_index=0):
        query = urlencode({"tenant": "verification", "client": "verification", "model": model})
        code, _, report = lab.admin(node, "/quotas?" + query)
        assert code == 200, report
        return report["status"][rule_index]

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
        stream.finish(True)
    finally:
        stream.connection.close()
    eventually("the SSE reservation settles on both nodes", lambda:
               all(status(node)["tokens_used"] == 11 and status(node)["tokens_reserved"] == 0 for node in "ab"))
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

    publish(lab, lambda config: configure(config, [
        {"period": "quarter", "mode": "reserve", "reserve_input_tokens": 8, "models": [model], "tokens": 52},
    ]))
    lab.only("a")
    lost = Stream(lab.proxy, route, "a", model, delay=8, output_tokens=6)
    try:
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
        code, _, state = request(lab.fixture, "/?tag=" + active_stream.tag)
        assert code == 200 and state == {"calls": 1, "finished": True}, state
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

    def log_for(node, request_id):
        path = "/logs/" + request_id
        eventually("the route policy decision is logged", lambda: lab.admin(node, path)[0] == 200)
        code, _, record = lab.admin(node, path)
        assert code == 200, record
        return record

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
                assert log_for(node, row["id"])["upstream"] == "tenant-isolated"
            for path in ("/v1/responses", "/v1/responses/input_tokens"):
                code, headers, denied = request(lab.proxy, path, method="POST", data={"model": "blue", "input": "Hello"})
                assert code == 403 and denied["error"]["code"] == "upstream_policy_denied", denied
                assert log_for(node, headers["x-request-id"])["upstream_attempts"] == []
        old.finish(True)
        assert log_for("b", old.request_id)["upstream"] == "shared-primary"
        code, _, state = request(lab.fixture, "/?tag=" + old.tag)
        assert code == 200 and state == {"calls": 1, "finished": True}, state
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
        attempts = log_for(node, failed["id"])["upstream_attempts"]
        assert [attempt["upstream"] for attempt in attempts] == ["tenant-isolated"], attempts
        unavailable = invoke(lab.proxy, route, model="blue", output_tokens=32, delay=0)
        assert unavailable["status"] == 503, unavailable
        assert log_for(node, unavailable["id"])["upstream_attempts"] == []

    def restore(config):
        config.clear()
        config.update(original)

    publish(lab, restore)
    print("Upstream policies: both nodes enforced inherited and client-specific routes, rejected an out-of-scope publish, "
          "preserved an in-flight SSE, and blocked fallback outside the policy.", flush=True)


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
            verify_quotas(lab)
            verify_mixed(lab, args.requests, args.concurrency)
            verify_failures(lab, args.requests)
            verify_request_limits(lab)
            verify_hot_reload_limits(lab)
            verify_cluster_traffic(lab)
            verify_token_endpoints(lab)
            verify_weighted_routing(lab)
            verify_upstream_policies(lab)
            verify_quota_reservations(lab)
        except Exception:
            print(lab.compose("logs", "--tail", "12"), file=sys.stderr)
            raise
        finally:
            lab.compose("down", "-v")


if __name__ == "__main__":
    main()
