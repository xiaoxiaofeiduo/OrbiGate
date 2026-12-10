"""Run the management console browser flow against an isolated PostgreSQL test database."""

import argparse
from contextlib import closing, suppress
from http.client import HTTPConnection
import json
import os
from pathlib import Path
from secrets import token_hex
import socket
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import sleep

from benchmark_gateway import CASES, Fixture, MODEL, Upstream
from verify_ha import ADMIN_KEY, CLIENT_KEY, eventually, request


BROWSER_TEST = Path(__file__).with_name("console-browser") / "verify.mjs"


class ConsoleUpstream(Upstream):
    def json_reply(self, reply, request):
        if (request.get("messages") or [{}])[0].get("content") == "leave reservation unverified":
            return {key: value for key, value in reply.items() if key != "usage"}
        if self.path == "/v1/messages" and request["messages"][0].get("content") == "exercise cache write usage":
            usage = dict(reply["usage"], cache_creation_input_tokens=3,
                cache_creation={"ephemeral_5m_input_tokens": 2, "ephemeral_1h_input_tokens": 1})
            if request["max_tokens"] == 0:
                return dict(reply, content=[], stop_reason="max_tokens", usage=dict(usage, output_tokens=0))
            return dict(reply, usage=usage)
        return reply

    def do_POST(self):
        if self.path not in ("/v1/responses/input_tokens", "/v1/messages/count_tokens"):
            return super().do_POST()
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        fallback = self.path == "/v1/responses/input_tokens" and request["input"] == "exercise archived fallback"
        expected_models = {"fixture-provider-model", "fixture-backup-model"} if fallback else {"fixture-provider-model"}
        assert request["model"] in expected_models, request
        status = 200
        retry_after = None
        reply = {"input_tokens": 19}
        if self.path == "/v1/responses/input_tokens":
            reply["object"] = "response.input_tokens"
            if fallback and request["model"] == "fixture-provider-model":
                status, reply = 503, {"error": {"message": "fixture primary unavailable"}}
            elif request["input"] == "exercise active recovery":
                self.server.ejected.set()
                status, reply = 503, {"error": {"message": "fixture unavailable"}}
            elif request["input"] == "exercise upstream rate limit":
                status, reply = 429, {"error": {"message": "fixture rate limited"}}
                retry_after = "7"
            elif request["input"] == "Reply with OK." and self.server.ejected.is_set():
                self.server.probed.set()
        body = json.dumps(reply).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        if self.path == "/v1/responses/input_tokens":
            self.send_header("X-Request-Id", "req-console-count")
            self.send_header("X-RateLimit-Remaining-Requests", "17")
        if retry_after is not None:
            self.send_header("Retry-After", retry_after)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if request.get("input") == "exercise JSON forwarding deadline":
            sleep(1.5)
            with suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(body)
            return
        self.wfile.write(body)


def console_config(path, upstream_port, gateway_port, admin_port):
    path.write_text(f"""
[server]
listen = "127.0.0.1:{gateway_port}"
[upstream]
base_url = "http://127.0.0.1:{upstream_port}/v1"
model = "{MODEL}"
timeout_secs = 5
[[access.clients]]
name = "console-test"
api_key_env = "ORBIGATE_CONSOLE_TEST_CLIENT"
models = ["{MODEL}"]
[access.model_prices."{MODEL}"]
currency = "CNY"
input_micros_per_million = 1000000
output_micros_per_million = 2000000
[observability]
archive_dir = "{path.parent / 'archives'}"
[management]
listen = "127.0.0.1:{admin_port}"
""", encoding="utf-8")


def run(binary, database_url, upstream, directory):
    with closing(socket.socket()) as gateway, closing(socket.socket()) as admin:
        gateway.bind(("127.0.0.1", 0))
        admin.bind(("127.0.0.1", 0))
        gateway_port = gateway.getsockname()[1]
        admin_port = admin.getsockname()[1]
    config = directory / "gateway.toml"
    console_config(config, upstream.server_port, gateway_port, admin_port)
    env = dict(os.environ, ORBIGATE_CONFIG=str(config), ORBIGATE_LISTEN=f"127.0.0.1:{gateway_port}",
               ORBIGATE_DATABASE_URL=database_url, ORBIGATE_ADMIN_API_KEY=ADMIN_KEY,
               ORBIGATE_CONSOLE_TEST_CLIENT=CLIENT_KEY, ORBIGATE_CREDENTIAL_KEY=token_hex(32),
               ORBIGATE_NODE_ID="console-test-node", ORBIGATE_NODE_STATE_DIR=str(directory / "node"),
               RUST_LOG="warn")
    env.pop("ORBIGATE_UPSTREAM_API_KEY", None)

    with subprocess.Popen([str(binary.resolve())], env=env) as gateway:
        try:
            def ready():
                if gateway.poll() is not None:
                    raise RuntimeError(f"gateway exited with {gateway.returncode}")
                status, _, active = request(admin_port, "/v1/admin/config", key=ADMIN_KEY)
                return status == 200 and active["revision"] == 1

            eventually("gateway and its fresh test database", ready)
            path = "/v1/chat/completions"
            payload = dict(CASES[path][0], model=MODEL, stream=False)
            status, headers, _ = request(gateway_port, path, method="POST", data=payload)
            assert status == 200, status
            request_id = headers["x-request-id"]

            def archive_ready():
                status, _, manifest = request(admin_port, f"/v1/admin/logs/{request_id}/exchange", key=ADMIN_KEY)
                return status == 200 and manifest["archive_state"] == "complete"

            eventually("request archive", archive_ready)
            subprocess.run(
                ["node", str(BROWSER_TEST), f"http://127.0.0.1:{admin_port}", request_id, MODEL,
                 f"http://127.0.0.1:{gateway_port}", str(directory / "archives" / "orbigate-http")],
                env=dict(os.environ, ORBIGATE_CONSOLE_TEST_ADMIN=ADMIN_KEY, ORBIGATE_CONSOLE_TEST_CLIENT=CLIENT_KEY),
                check=True, timeout=90,
            )
            assert upstream.probed.is_set(), "No recovery probe reached the ejected counting endpoint"
        finally:
            gateway.terminate()
            try:
                gateway.wait(timeout=5)
            except subprocess.TimeoutExpired:
                gateway.kill()
                gateway.wait()

    with subprocess.Popen([str(binary.resolve())], env=env) as gateway:
        try:
            def strict_revision_active():
                if gateway.poll() is not None:
                    raise RuntimeError(f"gateway exited with {gateway.returncode}")
                status, _, settings = request(admin_port, "/v1/admin/system", key=ADMIN_KEY)
                return (status == 200 and settings["active"].get("require_current_revision") is True
                        and settings["active"].get("trusted_proxy_cidrs") == ["127.0.0.1/32"]
                        and settings["pending"] is None)

            eventually("node settings applied after restart", strict_revision_active)
            assert request(gateway_port, "/readyz")[0] == 200
            status, _, active = request(admin_port, "/v1/admin/config", key=ADMIN_KEY)
            assert status == 200
            active["config"]["access"]["clients"][0]["allowed_source_cidrs"] = ["192.0.2.0/24"]
            status, _, _ = request(admin_port, "/v1/admin/config", key=ADMIN_KEY, method="PUT",
                                   data={"expected_revision": active["revision"], "config": active["config"]})
            assert status == 200
            for forwarded, expected in [(None, 403), ("192.0.2.6", 200), ("192.0.2.6, 198.51.100.8", 403)]:
                headers = {"Authorization": f"Bearer {CLIENT_KEY}"}
                if forwarded:
                    headers["X-Forwarded-For"] = forwarded
                with closing(HTTPConnection("127.0.0.1", gateway_port, timeout=5)) as connection:
                    connection.request("GET", "/v1/models", headers=headers)
                    response = connection.getresponse()
                    assert response.status == expected, (forwarded, response.status)
        finally:
            gateway.terminate()
            try:
                gateway.wait(timeout=5)
            except subprocess.TimeoutExpired:
                gateway.kill()
                gateway.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/orbigate"))
    args = parser.parse_args()
    database_url = os.environ.get("ORBIGATE_TEST_DATABASE_URL")
    if not database_url:
        parser.error("set ORBIGATE_TEST_DATABASE_URL to a fresh test database")
    with TemporaryDirectory(prefix="orbigate-console-test-") as path, Fixture(("127.0.0.1", 0), ConsoleUpstream) as upstream:
        upstream.ejected = Event()
        upstream.probed = Event()
        worker = Thread(target=upstream.serve_forever)
        worker.start()
        try:
            run(args.binary, database_url, upstream, Path(path))
        finally:
            upstream.shutdown()
            worker.join()


if __name__ == "__main__":
    main()
