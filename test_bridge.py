import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BRIDGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ark-revenium-bridge", "bridge.py")

SAMPLE_TRACE = (
    '{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"abc123","spanId":"span1","name":"test",'
    '"startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000001000000000","attributes":['
    '{"key":"openinference.span.kind","value":{"stringValue":"LLM"}},'
    '{"key":"gen_ai.usage.input_tokens","value":{"intValue":"100"}},'
    '{"key":"gen_ai.usage.output_tokens","value":{"intValue":"50"}},'
    '{"key":"llm.model.name","value":{"stringValue":"gpt-4"}}],"status":{"code":1}}]}]}]}\n'
)

FIRST_WORD = "marmalade"
SECOND_WORD = "tangerine"
SHOWN_RUN_LENGTH = 5
DEADLINE_SECONDS = 10
STILL_RUNNING = "still running"
REFUSAL = "[bridge] ERROR: REVENIUM_METERING_API_KEY contains U+"


def words_shown_in(output):
    return [
        number
        for number, word in enumerate((FIRST_WORD, SECOND_WORD), start=1)
        if any(
            word[start:start + SHOWN_RUN_LENGTH] in output
            for start in range(len(word) - SHOWN_RUN_LENGTH + 1)
        )
    ]


class MeteringStub(ThreadingHTTPServer):
    def __init__(self, expected_key):
        super().__init__(("127.0.0.1", 0), MeteringHandler)
        self.expected_key = expected_key
        self.key_matches = []

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server_port}/meter"


class MeteringHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("content-length", 0)))
        self.server.key_matches.append(self.headers.get("x-api-key") == self.server.expected_key)
        self.send_response(200)
        self.send_header("content-length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, format, *args):
        pass


class ApiKeyAtStartupTest(unittest.TestCase):
    def run_bridge(self, api_key, expected_key=None):
        stub = MeteringStub(expected_key)
        threading.Thread(target=stub.serve_forever, daemon=True).start()
        self.addCleanup(stub.server_close)
        self.addCleanup(stub.shutdown)

        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        trace_file = os.path.join(folder.name, "traces.jsonl")
        with open(trace_file, "w", encoding="utf-8") as trace:
            trace.write(SAMPLE_TRACE)

        process = subprocess.Popen(
            [sys.executable, BRIDGE],
            env={
                "REVENIUM_METERING_API_KEY": api_key,
                "REVENIUM_API_URL": stub.url,
                "OTEL_TRACE_FILE": trace_file,
                "CHECKPOINT_FILE": os.path.join(folder.name, "checkpoint.json"),
                "PYTHONUNBUFFERED": "1",
            },
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + DEADLINE_SECONDS
        while process.poll() is None and not stub.key_matches and time.monotonic() < deadline:
            time.sleep(0.05)

        status = process.poll()
        if status is None:
            status = STILL_RUNNING
            process.terminate()
        try:
            output, _ = process.communicate(timeout=DEADLINE_SECONDS)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            self.fail("the bridge did not stop when asked to")
        return status, output.decode("utf-8", errors="replace"), stub.key_matches

    def test_a_malformed_key_stops_the_bridge_and_is_not_printed(self):
        cases = {
            "line feed": "\n",
            "carriage return": "\r",
            "right single quotation mark": "\u2019",
            "space": " ",
        }
        for name, stray_character in cases.items():
            with self.subTest(name):
                status, output, key_matches = self.run_bridge(FIRST_WORD + stray_character + SECOND_WORD)

                self.assertEqual(words_shown_in(output), [])
                self.assertEqual(status, 1)
                self.assertTrue(REFUSAL in output, "no refusal message")
                self.assertEqual(key_matches, [])

    def test_space_around_a_key_is_trimmed_and_usage_is_sent(self):
        key = FIRST_WORD + SECOND_WORD
        cases = {
            "line feed at the end": key + "\n",
            "space at the front": " " + key,
            "space at the end": key + " ",
            "nothing around it": key,
        }
        for name, padded_key in cases.items():
            with self.subTest(name):
                _, output, key_matches = self.run_bridge(padded_key, expected_key=key)

                self.assertEqual(words_shown_in(output), [])
                self.assertEqual(key_matches, [True])


if __name__ == "__main__":
    unittest.main()
