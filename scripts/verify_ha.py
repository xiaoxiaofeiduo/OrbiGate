"""Exercise an isolated two-node Compose upgrade, SSE failover, and rollback."""

import argparse
import csv
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from hashlib import sha256
import json
import os
import socket
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
from urllib.parse import parse_qs, urlencode, urlsplit
from uuid import uuid4


ROOT = Path(__file__).resolve().parent.parent
CLIENT_KEY = "ha-fixture-client"
ADMIN_KEY = "ha-fixture-admin"
MESSAGES = [{"role": "user", "content": "hello"}]
PROTOCOLS = {
    "/v1/chat/completions": ({"messages": MESSAGES}, b"data: [DONE]\n\n"),
    "/v1/responses": ({"input": "hello"}, b'event: response.completed\ndata: {"response":{"status":"completed"}}\n\n'),
    "/v1/messages": ({"messages": MESSAGES, "max_tokens": 32}, b'event: message_stop\ndata: {"type":"message_stop"}\n\n'),
}
USAGE = {
    "/v1/chat/completions": {"prompt_tokens": 8, "prompt_tokens_details": {"cached_tokens": 2},
                            "completion_tokens": 3},
    "/v1/responses": {"input_tokens": 8, "input_tokens_details": {"cached_tokens": 2},
                      "output_tokens": 3},
    "/v1/messages": {"input_tokens": 6, "cache_read_input_tokens": 2, "cache_creation_input_tokens": 0,
                     "output_tokens": 3},
}
REPLIES = {
    "/v1/chat/completions": {"choices": [{"message": {"role": "assistant", "content": "hello"}}]},
    "/v1/responses": {"output": [{"type": "message", "content": [{"type": "output_text", "text": "hello"}]}]},
    "/v1/messages": {"type": "message", "content": [{"type": "text", "text": "hello"}]},
}


def event(name, data):
    return (f"event: {name}\n" if name else "").encode() + b"data: " + json.dumps(data).encode() + b"\n\n"


class FixtureServer(ThreadingHTTPServer):
    request_queue_size = 128


class Fixture(BaseHTTPRequestHandler):
    def do_GET(self):
        tag = parse_qs(urlsplit(self.path).query)["tag"][0]
        body = json.dumps({"calls": self.server.calls.get(tag, 0), "finished": tag in self.server.finished}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path in ("/v1/responses/input_tokens", "/v1/messages/count_tokens"):
            reply = {"input_tokens": 19}
            if self.path == "/v1/responses/input_tokens":
                reply["object"] = "response.input_tokens"
            body = json.dumps(reply).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if request.get("fixture_require_stream_usage") and request.get("stream_options", {}).get("include_usage") is not True:
            self.send_error(400)
            return
        tag = request["verification_tag"]
        self.server.calls[tag] = self.server.calls.get(tag, 0) + 1
        if request.get("fixture_rate_limited"):
            body = b'{"error":{"message":"Fixture rate limit"}}'
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Retry-After", "17")
            self.end_headers()
            self.wfile.write(body)
            return
        usage = USAGE[self.path]
        if self.path == "/v1/messages" and request.get("fixture_omit_message_cache_usage"):
            usage = {"input_tokens": usage["input_tokens"], "output_tokens": usage["output_tokens"]}
        if not request["stream"]:
            sleep(request.get("fixture_delay", 0))
            body = json.dumps(dict(REPLIES[self.path], usage=usage)).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        _, terminal = PROTOCOLS[self.path]
        first = json.dumps({"model": request["model"], "text": "first"}).encode()
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        try:
            self.wfile.write(b"data: " + first + b"\n\n")
            self.wfile.flush()
            if "fixture_delay" in request:
                remaining = request["fixture_delay"]
                while remaining > 2:
                    sleep(2)
                    self.wfile.write(b": waiting\n\n")
                    self.wfile.flush()
                    remaining -= 2
                sleep(remaining)
                if request.get("fixture_truncate"):
                    return
                if self.path == "/v1/chat/completions":
                    self.wfile.write(event(None, {"choices": [], "usage": usage}))
                elif self.path == "/v1/responses":
                    terminal = event("response.completed", {"response": {"status": "completed", "usage": usage}})
                else:
                    self.wfile.write(event("message_start", {"type": "message_start", "message": {"usage": usage}}))
                    self.wfile.write(event("message_delta", {"type": "message_delta", "delta": {"stop_reason": "end_turn"},
                                                            "usage": {"output_tokens": 3}}))
                if request.get("fixture_truncate_after_usage"):
                    return
            else:
                for _ in range(28):
                    sleep(0.25)
                    self.wfile.write(b": waiting\n\n")
            if request.get("fixture_linger_after_terminal"):
                self.wfile.write(terminal + b": trailing heartbeat\n\n")
                self.wfile.flush()
                sleep(5)
            else:
                self.wfile.write(terminal)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            self.server.finished.add(tag)

    def log_message(self, *_args):
        pass


def eventually(description, check, seconds=20):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        try:
            if check():
                return
        except (OSError, HTTPException):
            pass
        sleep(0.15)
    raise AssertionError(f"Timed out waiting for {description}")


def request(port, path, *, key=CLIENT_KEY, method="GET", data=None, raw=False):
    connection = HTTPConnection("127.0.0.1", port, timeout=5)
    headers = {"Authorization": f"Bearer {key}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(data)
    try:
        connection.request(method, path, body=data, headers=headers)
        response = connection.getresponse()
        body = response.read()
        return response.status, {name.lower(): value for name, value in response.getheaders()}, body if raw else json.loads(body)
    finally:
        connection.close()


class Stream:
    def __init__(self, port, path, node, model, delay=None, output_tokens=None, truncate=False, *,
                 truncate_after_usage=False, linger_after_terminal=False):
        payload, self.terminal = PROTOCOLS[path]
        self.path = path
        self.tag = uuid4().hex
        self.model = model
        self.connection = HTTPConnection("127.0.0.1", port, timeout=12)
        try:
            data = dict(payload, model=model, stream=True, verification_tag=self.tag)
            if delay is not None:
                data["fixture_delay"] = delay
            if truncate:
                data["fixture_truncate"] = True
            if truncate_after_usage:
                data["fixture_truncate_after_usage"] = True
            if linger_after_terminal:
                data["fixture_linger_after_terminal"] = True
            if output_tokens is not None:
                data["max_output_tokens" if path == "/v1/responses" else "max_tokens"] = output_tokens
            self.connection.request("POST", path, json.dumps(data),
                                    {"Authorization": f"Bearer {CLIENT_KEY}", "Content-Type": "application/json"})
            self.response = self.connection.getresponse()
            assert self.response.status == 200, self.response.status
            assert self.response.getheader("X-OrbiGate-Node") == node, self.response.getheaders()
            self.request_id = self.response.getheader("X-Request-Id")
            assert self.request_id
            first = self.response.readline()
            assert first.startswith(b"data: ") and json.loads(first[6:])["model"] == model, first
        except BaseException:
            self.connection.close()
            raise

    def finish(self, should_complete):
        result = "EOF before terminal event"
        try:
            body = self.response.read()
            ended = body.endswith(self.terminal)
            assert self.terminal not in body or ended
        except TimeoutError as error:
            raise AssertionError(f"SSE connection {self.tag} did not close") from error
        except (OSError, HTTPException) as error:
            result = type(error).__name__
            ended = False
        finally:
            self.connection.close()
        assert ended == should_complete, (self.tag, ended, should_complete)
        return "terminal event" if ended else result


class Lab:
    def __init__(self, directory, baseline, candidate):
        config = directory / "gateway.toml"
        config.write_text("""
[server]
listen = "0.0.0.0:8080"
[upstream]
base_url = "http://fixture:8000/v1"
model = "blue"
timeout_secs = 10
[[access.clients]]
name = "verification"
api_key_env = "ORBIGATE_GATEWAY_API_KEY"
models = ["blue"]
tenant = "verification"
[access.tenants.verification]
[access.model_prices.blue]
currency = "CNY"
input_micros_per_million = 1000000
cached_input_micros_per_million = 500000
output_micros_per_million = 2000000
[observability]
metrics_listen = "0.0.0.0:9090"
archive_dir = "/var/lib/orbigate"
[management]
listen = "0.0.0.0:9091"
""", encoding="utf-8")
        override = directory / "fixture.json"
        override.write_text(json.dumps({"services": {"fixture": {
            "image": "python:3.12-alpine",
            "volumes": [f"{Path(__file__).resolve()}:/fixture.py:ro"],
            "command": ["python", "-B", "/fixture.py", "--fixture"],
            "ports": ["127.0.0.1::8000"],
        }}}), encoding="utf-8")
        self.compose_args = ["docker", "compose", "-p", "orbigate-ha-test-" + uuid4().hex[:8],
                             "-f", str(ROOT / "compose.ha.yaml"), "-f", str(override)]
        self.env = dict(os.environ, ORBIGATE_IMAGE_A=baseline, ORBIGATE_IMAGE_B=baseline,
                        ORBIGATE_CONFIG_FILE_A=str(config), ORBIGATE_CONFIG_FILE_B=str(config),
                        ORBIGATE_POSTGRES_PASSWORD="ha-fixture-database", ORBIGATE_ADMIN_API_KEY=ADMIN_KEY,
                        ORBIGATE_GATEWAY_API_KEY=CLIENT_KEY,
                        ORBIGATE_DATABASE_URL="postgresql://orbigate:ha-fixture-database@postgres:5432/orbigate?sslmode=disable",
                        ORBIGATE_HTTP_PORT="0", ORBIGATE_ADMIN_PORT_A="0", ORBIGATE_ADMIN_PORT_B="0",
                        ORBIGATE_METRICS_PORT_A="0", ORBIGATE_METRICS_PORT_B="0")
        self.env.pop("ORBIGATE_UPSTREAM_API_KEY", None)
        self.env.pop("ORBIGATE_CREDENTIAL_KEY", None)
        self.baseline = baseline
        self.candidate = candidate

    def compose(self, *args, command=None):
        return subprocess.run(self.compose_args + list(args), env=self.env, cwd=ROOT, check=True,
                              text=True, input=command, stdout=subprocess.PIPE).stdout.strip()

    def port(self, service, port):
        return int(self.compose("port", service, str(port)).rsplit(":", 1)[1])

    def connect(self):
        self.compose("up", "-d", "--wait", "--no-build")
        self.proxy = self.port("proxy", 8080)
        self.fixture = self.port("fixture", 8000)
        for node in "ab":
            self.wait_node(node, 1)

    def cli(self, command):
        return self.compose("exec", "-T", "proxy", "nc", "-w", "2", "127.0.0.1", "9999",
                            command=command + "\nquit\n")

    def state(self, node, desired):
        result = self.cli(f"set server gateway/{node} state {desired}")
        assert not result, result

    def stats(self, node):
        rows = csv.DictReader(self.cli("show stat").removeprefix("# ").splitlines())
        return next(row for row in rows if row["pxname"] == "gateway" and row["svname"] == node)

    def admin(self, node, path="/config", **options):
        options.setdefault("key", ADMIN_KEY)
        return request(self.port("gateway-" + node, 9091), "/v1/admin" + path, **options)

    def wait_node(self, node, revision):
        def active():
            code, _, body = self.admin(node)
            return code == 200 and body["revision"] == revision
        eventually(f"node {node} revision {revision}", active)
        self.state(node, "ready")
        eventually(f"node {node} healthy in HAProxy", lambda: self.stats(node)["status"] == "UP")

    def only(self, node):
        self.state(node, "ready")
        eventually(f"node {node} healthy in HAProxy", lambda: self.stats(node)["status"] == "UP")
        self.state("b" if node == "a" else "a", "drain")

    def probe(self, node, model):
        code, headers, body = request(self.proxy, "/v1/models", raw=True)
        return (code == 200 and headers.get("x-orbigate-node") == node
                and json.loads(body)["data"][0]["id"] == model)

    def arm(self, node, model):
        self.only(node)
        return [Stream(self.proxy, path, node, model) for path in PROTOCOLS]

    def drain(self, node):
        peer = "b" if node == "a" else "a"
        self.only(peer)
        return peer

    def archive_visible(self, peer, stream):
        code, _, log = self.admin(peer, f"/logs/{stream.request_id}")
        if code != 200:
            return False
        code, _, archive = self.admin(peer, f"/logs/{stream.request_id}/exchange")
        return code == 200 and log["model"] == stream.model and archive["archive_state"] == "complete"

    def seed(self):
        self.only("a")
        code, headers, _ = request(self.proxy, "/v1/chat/completions", method="POST",
                                   data={"messages": MESSAGES, "model": "blue", "stream": False,
                                         "verification_tag": uuid4().hex})
        assert code == 200, code
        self.baseline_request = headers["x-request-id"]
        path = f"/logs/{self.baseline_request}"
        eventually("pre-upgrade log and archive", lambda:
                   self.admin("a", path)[0] == self.admin("a", path + "/exchange")[0] == 200)
        snapshot = self.snapshot("a")
        assert snapshot["log"]["usage"] == {"input": 8, "input_cache_hit": 2, "output": 3}
        assert snapshot["usage"] == (8, 2, 3, 13), snapshot["usage"]
        return snapshot

    def snapshot(self, node):
        path = f"/logs/{self.baseline_request}"
        code, _, log = self.admin(node, path)
        assert code == 200, code
        code, _, archive = self.admin(node, path + "/exchange")
        assert code == 200 and archive["archive_state"] == "complete", archive
        assert len(archive["stages"]) == 4, archive["stages"]
        bodies = {}
        for leg in archive["stages"]:
            code, _, body = self.admin(node, path + "/bodies/" + leg, raw=True)
            assert code == 200 and body, leg
            bodies[leg] = sha256(body).hexdigest()
        query = urlencode({"tenant": "verification", "client": "verification", "model": "blue",
                           "period": "month", "at_ms": log["started_unix_ms"]})
        code, _, usage = self.admin(node, "/usage?" + query)
        assert code == 200 and len(usage["usage"]) == 1, usage
        row = usage["usage"][0]
        return {"log": log, "archive": archive, "bodies": bodies,
                "usage": tuple(row[field] for field in
                               ("input_tokens", "input_cache_hit_tokens", "output_tokens", "cost_micros"))}

    def backup(self):
        return self.compose("exec", "-T", "postgres", "pg_dump", "-U", "orbigate",
                            "--no-owner", "--no-privileges", "orbigate")

    def roll(self, node, image, model, revision):
        streams = self.arm(node, model)
        peer = self.drain(node)
        assert self.probe(peer, model)
        assert int(self.stats(node)["scur"]) == len(streams)
        for stream in streams:
            stream.finish(True)
            eventually("completed stream log and archive", lambda: self.archive_visible(peer, stream))
        eventually(f"node {node} drained", lambda: self.stats(node)["scur"] == "0")
        survivor = Stream(self.proxy, "/v1/chat/completions", peer, model)
        self.env[f"ORBIGATE_IMAGE_{node.upper()}"] = image
        stop = Event()
        probes = []

        def sample_peer():
            while not stop.is_set():
                try:
                    probes.append(self.probe(peer, model))
                except (OSError, HTTPException, ValueError, KeyError, IndexError):
                    probes.append(False)
                stop.wait(0.2)

        monitor = Thread(target=sample_peer)
        try:
            monitor.start()
            try:
                # The previous image may not handle SIGTERM when running as PID 1.
                self.compose("stop", "-t", "2", "gateway-" + node)
                self.compose("up", "-d", "--no-build", "--no-deps", "--wait", "gateway-" + node)
            finally:
                stop.set()
                monitor.join()
            survivor.finish(True)
        finally:
            survivor.connection.close()
        assert probes and all(probes), probes
        self.wait_node(node, revision)
        eventually("serving peer's stream archive visible after replacement", lambda: self.archive_visible(node, survivor))
        self.only(node)
        assert self.probe(node, model)
        print(f"{node} loaded {image}: 3/3 drained SSE and the serving peer's SSE completed with archives; "
              f"{len(probes)}/{len(probes)} replacement probes succeeded on {peer}", flush=True)

    def restore_backup(self, backup):
        database = "orbigate_rollback"
        self.compose("exec", "-T", "postgres", "createdb", "-U", "orbigate", database)
        self.compose("exec", "-T", "postgres", "psql", "-X", "-U", "orbigate", "-d", database,
                     "-v", "ON_ERROR_STOP=1", "--single-transaction", command=backup + "\n")
        streams = self.arm("a", "green")
        self.state("a", "drain")
        for stream in streams:
            stream.finish(True)
            eventually("candidate archive persisted before cutover", lambda: self.archive_visible("a", stream))
        for node in "ab":
            eventually(f"node {node} drained", lambda: self.stats(node)["scur"] == "0")

        # Both gateways must stop serving before moving to a different database snapshot.
        self.compose("stop", "gateway-a", "gateway-b")
        self.env["ORBIGATE_DATABASE_URL"] = self.env["ORBIGATE_DATABASE_URL"].replace(
            "/orbigate?", f"/{database}?", 1)
        self.env.update(ORBIGATE_IMAGE_A=self.baseline, ORBIGATE_IMAGE_B=self.baseline)
        self.compose("up", "-d", "--no-build", "--no-deps", "--wait", "gateway-a", "gateway-b")
        for node in "ab":
            self.wait_node(node, 1)
            self.only(node)
            assert self.probe(node, "blue")
        original_revision = self.compose("exec", "-T", "postgres", "psql", "-X", "-U", "orbigate",
                                         "-d", "orbigate", "-Atc", "SELECT MAX(revision) FROM orbigate_config_revisions")
        assert original_revision == "2", "rollback changed the candidate database"
        print("Database cutover: 3/3 established SSE completed before the switch to the restored backup.", flush=True)

    def sync(self):
        streams = self.arm("b", "blue")
        status, _, active = self.admin("a")
        assert status == 200
        active["config"]["upstream"]["model"] = "green"
        active["config"]["access"]["clients"][0]["models"] = ["green"]
        prices = active["config"]["access"]["model_prices"]
        prices["green"] = prices.pop("blue")
        status, _, changed = self.admin("a", method="PUT",
                                        data={"expected_revision": active["revision"], "config": active["config"]})
        assert status == 200 and changed["revision"] == 2, changed
        start = monotonic()
        eventually("node b adopting revision 2", lambda: self.admin("b")[2].get("revision") == 2)
        elapsed = monotonic() - start
        assert self.probe("b", "green")
        self.only("a")
        assert self.probe("a", "green")
        for stream in streams:
            stream.finish(True)
            eventually("old revision stream preserved", lambda: self.archive_visible("a", stream))
        print(f"Sync: b reached r2 in {elapsed:.2f}s; both served green and 3/3 old blue streams completed", flush=True)

    def signal(self, node, signal):
        container = self.compose("ps", "-q", "gateway-" + node)
        subprocess.run(["docker", "kill", "--signal", signal, container], check=True, stdout=subprocess.DEVNULL)
        return container

    def graceful(self):
        streams = self.arm("a", "green")
        peer = self.drain("a")
        container = self.signal("a", "TERM")
        assert self.probe(peer, "green")
        for stream in streams:
            stream.finish(True)
        result = subprocess.check_output(["docker", "wait", container], text=True, timeout=12).strip()
        assert result == "0", result
        self.compose("start", "gateway-a")
        self.wait_node("a", 2)
        print("SIGTERM: 3/3 established SSE completed and the node exited cleanly", flush=True)

    def failover(self):
        streams = self.arm("a", "green")
        self.only("b")
        survivor = Stream(self.proxy, "/v1/chat/completions", "b", "green")
        self.state("a", "ready")
        eventually("node a available before failure", lambda: self.stats("a")["status"] == "UP")
        assert int(self.stats("a")["scur"]) == len(streams)
        start = monotonic()
        self.signal("a", "KILL")
        eventually("automatic removal of node a", lambda: self.stats("a")["status"].startswith("DOWN"), seconds=8)
        assert self.probe("b", "green")
        fresh = [Stream(self.proxy, path, "b", "green") for path in PROTOCOLS]
        elapsed = monotonic() - start
        interrupted = {stream.path: stream.finish(False) for stream in streams}
        survivor.finish(True)
        for stream in fresh:
            stream.finish(True)
        for stream in [*streams, survivor, *fresh]:
            _, _, calls = request(self.fixture, "/count?" + urlencode({"tag": stream.tag}))
            assert calls["calls"] == 1, calls
        self.compose("start", "gateway-a")
        self.wait_node("a", 2)
        self.only("a")
        assert self.probe("a", "green")
        self.state("b", "ready")
        print(f"SIGKILL: node a interrupted without replay: {interrupted}", flush=True)
        print(f"Failover: b kept its existing stream; 3/3 replacement SSE started by {elapsed:.2f}s and completed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, help="locally built pre-upgrade gateway image")
    parser.add_argument("--candidate", required=True, help="locally built replacement gateway image")
    parser.add_argument("--restore-database-on-rollback", action="store_true",
                        help="restore a pre-upgrade database for rollback across incompatible migrations")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="orbigate-ha-test-") as directory:
        lab = Lab(Path(directory), args.baseline, args.candidate)
        try:
            lab.connect()
            before = lab.seed()
            backup = lab.backup() if args.restore_database_on_rollback else None
            for node in "ab":
                lab.roll(node, lab.candidate, "blue", 1)
            assert lab.snapshot("b") == before, "pre-upgrade data changed after upgrade"
            lab.sync()
            lab.graceful()
            lab.failover()
            if backup is not None:
                lab.restore_backup(backup)
            else:
                for node in "ab":
                    lab.roll(node, lab.baseline, "green", 2)
            assert lab.snapshot("b") == before, "pre-upgrade data changed after rollback"
            print("Verified the pre-upgrade log, four archive bodies, token categories, and cost on both images.", flush=True)
        except Exception:
            print(lab.compose("logs", "--tail", "20"), file=sys.stderr)
            raise
        finally:
            lab.compose("down", "-v")


if __name__ == "__main__":
    if sys.argv[1:] == ["--fixture"]:
        with FixtureServer(("0.0.0.0", 8000), Fixture) as fixture:
            fixture.calls = {}
            fixture.finished = set()
            fixture.serve_forever()
    else:
        main()
