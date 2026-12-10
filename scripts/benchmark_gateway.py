"""Measure the three gateway protocols against a deterministic HTTP fixture."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import socket
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from time import perf_counter, sleep


MODEL = "baseline-model"
KEY = "baseline-client-key"
MESSAGES = [{"role": "user", "content": "Hello"}]
CASES = {
    "/v1/chat/completions": (
        {"messages": MESSAGES},
        {
            "object": "chat.completion",
            "choices": [{"message": {"content": "Hello"}}],
            "usage": {"prompt_tokens": 8, "prompt_tokens_details": {"cached_tokens": 2},
                      "completion_tokens": 3, "total_tokens": 11},
        },
        b'data: {"choices":[{"delta":{"content":"Hello"}}]}\n\n',
        b"data: [DONE]\n\n",
    ),
    "/v1/responses": (
        {"input": "Hello"},
        {
            "object": "response",
            "output": [{"type": "message", "content": [{"type": "output_text", "text": "Hello"}]}],
            "usage": {"input_tokens": 8, "input_tokens_details": {"cached_tokens": 2},
                      "output_tokens": 3, "total_tokens": 11},
        },
        b'event: response.output_text.delta\ndata: {"delta":"Hello"}\n\n',
        b'event: response.completed\ndata: {"response":{"status":"completed"}}\n\n',
    ),
    "/v1/messages": (
        {"messages": MESSAGES, "max_tokens": 32},
        {
            "type": "message",
            "content": [{"type": "text", "text": "Hello"}],
            "usage": {"input_tokens": 6, "cache_read_input_tokens": 2,
                      "cache_creation_input_tokens": 0, "output_tokens": 3},
        },
        b'event: content_block_delta\ndata: {"delta":{"type":"text_delta","text":"Hello"}}\n\n',
        b'event: message_stop\ndata: {"type":"message_stop"}\n\n',
    ),
}


class Fixture(ThreadingHTTPServer):
    request_queue_size = 128


class Upstream(BaseHTTPRequestHandler):
    def json_reply(self, reply, _request):
        return reply

    def do_POST(self):
        _, reply, first, terminal = CASES[self.path]
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        if body["stream"]:
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(first)
            self.wfile.flush()
            sleep(0.015)
            self.wfile.write(terminal)
        else:
            data = json.dumps(self.json_reply(reply, body)).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    def log_message(self, *_args):
        pass


def request(port, path, body, streaming):
    _, reply, first, terminal = CASES[path]
    connection = HTTPConnection("127.0.0.1", port, timeout=5)
    started = perf_counter()
    try:
        connection.request("POST", path, body, {
            "Authorization": f"Bearer {KEY}",
            "Content-Type": "application/json",
        })
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        first_ms = None
        if streaming:
            if response.headers.get_content_type() != "text/event-stream":
                raise ValueError("expected text/event-stream")
            lines = []
            while line := response.readline():
                lines.append(line)
                if line == b"\n":
                    break
            first_ms = (perf_counter() - started) * 1000
            if b"".join(lines) != first or response.read() != terminal:
                raise ValueError("unexpected SSE events")
        elif json.loads(response.read()) != reply:
            raise ValueError("unexpected JSON body")
        return (perf_counter() - started) * 1000, first_ms
    finally:
        connection.close()


def p95(samples):
    return round(sorted(samples)[math.ceil(len(samples) * 0.95) - 1], 2) if samples else None


def benchmark(port, path, streaming, count, concurrency):
    payload, *_ = CASES[path]
    body = json.dumps(dict(payload, model=MODEL, stream=streaming)).encode()
    latencies, first_events, errors = [], [], []
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        # Warm the route before timing a fresh set of requests.
        list(executor.map(lambda _: request(port, path, body, streaming), range(concurrency)))
        started = perf_counter()
        pending = [executor.submit(request, port, path, body, streaming) for _ in range(count)]
        for future in pending:
            try:
                latency, first_ms = future.result()
                latencies.append(latency)
                if first_ms is not None:
                    first_events.append(first_ms)
            except Exception as error:
                errors.append(str(error))
        elapsed = perf_counter() - started
    return {
        "path": path,
        "mode": "SSE" if streaming else "JSON",
        "success_rps": round(len(latencies) / elapsed, 2),
        "p95_ms": p95(latencies),
        "first_event_p95_ms": p95(first_events),
        "failures": len(errors),
        "failure_rate": len(errors) / count,
        "errors": sorted(set(errors)),
    }


def run(args, upstream_port, directory):
    config = Path(directory) / "benchmark.toml"
    config.write_text(f"""[upstream]
base_url = "http://127.0.0.1:{upstream_port}/v1"
model = "{MODEL}"
timeout_secs = 5
[[access.clients]]
name = "baseline"
api_key_env = "ORBIGATE_BENCHMARK_KEY"
models = ["{MODEL}"]
""", encoding="utf-8")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env = dict(os.environ, ORBIGATE_CONFIG=str(config), ORBIGATE_LISTEN=f"127.0.0.1:{port}",
               ORBIGATE_BENCHMARK_KEY=KEY, RUST_LOG="warn")
    env.pop("ORBIGATE_UPSTREAM_API_KEY", None)
    process = subprocess.Popen([str(args.binary.resolve())], env=env)
    try:
        for _ in range(100):
            if process.poll() is not None:
                raise RuntimeError(f"gateway exited with {process.returncode}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                    break
            except OSError:
                sleep(0.05)
        else:
            raise TimeoutError("gateway did not open its listener")
        return [
            benchmark(port, path, streaming, args.requests, args.concurrency)
            for path in CASES for streaming in (False, True)
        ]
    finally:
        process.terminate()
        process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/orbigate"))
    parser.add_argument("--requests", type=int, default=120, help="timed requests per case")
    parser.add_argument("--concurrency", type=int, default=8, help="workers per case")
    args = parser.parse_args()
    if not 0 < args.concurrency <= args.requests:
        parser.error("expected 0 < concurrency <= requests")
    with Fixture(("127.0.0.1", 0), Upstream) as upstream, TemporaryDirectory() as directory:
        thread = Thread(target=upstream.serve_forever)
        thread.start()
        try:
            results = run(args, upstream.server_port, directory)
        finally:
            upstream.shutdown()
            thread.join()
    print(json.dumps({"requests_per_case": args.requests, "concurrency": args.concurrency,
                      "results": results}, indent=2))
    return any(result["failures"] for result in results)


if __name__ == "__main__":
    raise SystemExit(main())
