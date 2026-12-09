"""Run the management console browser flow against an isolated PostgreSQL test database."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
from secrets import token_hex
import socket
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Thread

from benchmark_gateway import CASES, Fixture, MODEL, Upstream
from verify_ha import ADMIN_KEY, CLIENT_KEY, eventually, request


BROWSER_TEST = Path(__file__).with_name("console-browser") / "verify.mjs"


class ConsoleUpstream(Upstream):
    def do_POST(self):
        if self.path not in ("/v1/responses/input_tokens", "/v1/messages/count_tokens"):
            return super().do_POST()
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert request["model"] == "fixture-provider-model", request
        status = 200
        retry_after = None
        reply = {"input_tokens": 19}
        if self.path == "/v1/responses/input_tokens":
            reply["object"] = "response.input_tokens"
            if request["input"] == "exercise active recovery":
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
               ORBIGATE_NODE_ID="console-test-node", RUST_LOG="warn")
    for name in ("ORBIGATE_UPSTREAM_API_KEY", "ORBIGATE_NODE_STATE_DIR"):
        env.pop(name, None)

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
                 f"http://127.0.0.1:{gateway_port}"],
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
