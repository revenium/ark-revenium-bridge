import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CHART_FOLDER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ark-revenium-bridge")
BRIDGE = os.path.join(CHART_FOLDER, "bridge.py")

BRIDGE_WITH_A_FAKE_CLOCK = """
import sys
sys.path.insert(0, sys.argv[1])
import bridge


class FakeClock:
    now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


bridge.time = FakeClock()
bridge.main()
"""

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
QUIET_SECONDS = 0.3
STILL_RUNNING = "still running"
REFUSAL = "[bridge] ERROR: REVENIUM_METERING_API_KEY contains U+"
NOT_BEING_RECORDED = "Usage is not being recorded"
NO_ANSWER = "close the connection with no answer"


def words_shown_in(output):
    return [
        number
        for number, word in enumerate((FIRST_WORD, SECOND_WORD), start=1)
        if any(
            word[start:start + SHOWN_RUN_LENGTH] in output
            for start in range(len(word) - SHOWN_RUN_LENGTH + 1)
        )
    ]


def llm_span(span_id, start_time="1700000000000000000"):
    return {
        "traceId": "abc123",
        "spanId": span_id,
        "startTimeUnixNano": start_time,
        "endTimeUnixNano": "1700000001000000000",
        "attributes": [{"key": "openinference.span.kind", "value": {"stringValue": "LLM"}}],
    }


def trace_line(*spans):
    return json.dumps({"resourceSpans": [{"scopeSpans": [{"spans": spans}]}]}) + "\n"


def always_accept(transaction_id, attempt):
    return 200


def fail_first_record(answer, times=None):
    def answer_for(transaction_id, attempt):
        failing = transaction_id == "first" and (times is None or attempt <= times)
        return answer if failing else 200

    return answer_for


def wait_until(condition):
    deadline = time.monotonic() + DEADLINE_SECONDS
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.02)


class MeteringStub(ThreadingHTTPServer):
    def __init__(self, expected_key=None, answer_for=always_accept, port=0):
        super().__init__(("127.0.0.1", port), MeteringHandler)
        self.expected_key = expected_key
        self.answer_for = answer_for
        self.key_matches = []
        self.posted = []
        self.accepted = []

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server_port}/meter"


class MeteringHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))))
        transaction_id = body["transactionId"]
        self.server.key_matches.append(self.headers.get("x-api-key") == self.server.expected_key)
        self.server.posted.append(transaction_id)
        answer = self.server.answer_for(transaction_id, Counter(self.server.posted)[transaction_id])
        if answer == NO_ANSWER:
            return
        if answer == 200:
            self.server.accepted.append(transaction_id)
        self.send_response(answer)
        self.send_header("content-length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, format, *args):
        pass


class BridgeTestCase(unittest.TestCase):
    def start_stub(self, **options):
        stub = MeteringStub(**options)
        threading.Thread(target=stub.serve_forever, daemon=True).start()
        self.addCleanup(stub.server_close)
        self.addCleanup(stub.shutdown)
        return stub

    def folder_with_trace(self, trace):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.append_to_trace(folder.name, trace)
        return folder.name

    def append_to_trace(self, folder, text):
        with open(os.path.join(folder, "traces.jsonl"), "a", encoding="utf-8") as trace:
            trace.write(text)

    def start_bridge(self, folder, url, api_key=FIRST_WORD + SECOND_WORD, fake_clock=False, **settings):
        command = [sys.executable, "-B", BRIDGE]
        poll_interval = "0.01"
        if fake_clock:
            command = [sys.executable, "-B", "-c", BRIDGE_WITH_A_FAKE_CLOCK, CHART_FOLDER]
            poll_interval = "0.5"
        with tempfile.NamedTemporaryFile(dir=folder, prefix="output-", delete=False) as output:
            process = subprocess.Popen(
                command,
                env={
                    "REVENIUM_METERING_API_KEY": api_key,
                    "REVENIUM_API_URL": url,
                    "OTEL_TRACE_FILE": os.path.join(folder, "traces.jsonl"),
                    "CHECKPOINT_FILE": os.path.join(folder, "checkpoint.json"),
                    "POLL_INTERVAL_SECONDS": poll_interval,
                    "PYTHONUNBUFFERED": "1",
                    **settings,
                },
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        return RunningBridge(self, process, output.name)


class RunningBridge:
    def __init__(self, test, process, output_path):
        self.test = test
        self.process = process
        self.output_path = output_path

    def output(self):
        with open(self.output_path, encoding="utf-8", errors="replace") as output:
            return output.read()

    def has_ended(self):
        return self.process.poll() is not None

    def kill(self):
        self.process.kill()
        return self.output_after_the_end()

    def stop(self):
        self.process.terminate()
        return self.output_after_the_end()

    def output_after_the_end(self):
        try:
            self.process.wait(timeout=DEADLINE_SECONDS)
        except subprocess.TimeoutExpired:
            self.test.fail("the bridge did not stop when asked to")
        output = self.output()
        self.test.assertEqual(words_shown_in(output), [])
        return output


class ApiKeyAtStartupTest(BridgeTestCase):
    def run_bridge(self, api_key, expected_key=None):
        stub = self.start_stub(expected_key=expected_key)
        bridge = self.start_bridge(self.folder_with_trace(SAMPLE_TRACE), stub.url, api_key)
        wait_until(lambda: bridge.has_ended() or stub.key_matches)

        status = bridge.process.returncode if bridge.has_ended() else STILL_RUNNING
        return status, bridge.stop(), stub.key_matches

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
                self.assertIn(NOT_BEING_RECORDED, output)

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


class FailedSendTest(BridgeTestCase):
    def test_a_record_is_sent_again_after_a_failed_send(self):
        cases = {
            "refused once": (400, 1),
            "service error once": (500, 1),
            "service unavailable five times": (503, 5),
            "too many requests five times": (429, 5),
            "no answer five times": (NO_ANSWER, 5),
        }
        for name, (answer, failures) in cases.items():
            with self.subTest(name):
                stub = self.start_stub(answer_for=fail_first_record(answer, failures))
                folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
                bridge = self.start_bridge(folder, stub.url)
                wait_until(lambda: len(stub.accepted) == 2)
                time.sleep(QUIET_SECONDS)
                output = bridge.stop()

                self.assertEqual(stub.posted, ["first"] * (failures + 1) + ["second"])
                self.assertEqual(stub.accepted, ["first", "second"])
                for span_id in ("first", "second"):
                    self.assertEqual(output.count(f'"transactionId": "{span_id}"'), 1)

    def test_a_sent_record_is_not_sent_again_after_a_restart(self):
        failing = self.start_stub(answer_for=lambda transaction_id, _: 503 if transaction_id == "second" else 200)
        folder = self.folder_with_trace(trace_line(llm_span("first"), llm_span("second"), llm_span("third")))
        bridge = self.start_bridge(folder, failing.url)
        wait_until(lambda: "second" in failing.posted)
        bridge.kill()

        recovered = self.start_stub()
        bridge = self.start_bridge(folder, recovered.url)
        wait_until(lambda: "third" in recovered.accepted)
        time.sleep(QUIET_SECONDS)
        bridge.stop()

        self.assertEqual(recovered.posted, ["second", "third"])

    def test_a_record_that_never_succeeds_does_not_hold_back_later_records(self):
        cases = {
            "always refused": (400, 3, False),
            "always a service error": (503, 60, False),
            "never an answer": (NO_ANSWER, 60, False),
            "never an answer through a proxy": (NO_ANSWER, 60, True),
        }
        for name, (answer, tries, through_a_proxy) in cases.items():
            with self.subTest(name):
                stub = self.start_stub(answer_for=fail_first_record(answer))
                folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
                settings = {"http_proxy": stub.url} if through_a_proxy else {}
                bridge = self.start_bridge(folder, stub.url, fake_clock=True, **settings)
                wait_until(lambda: "second" in stub.accepted)
                output = bridge.stop()

                self.assertEqual(Counter(stub.posted), {"first": tries, "second": 1})
                self.assertEqual(stub.accepted, ["second"])
                self.assertIn("Giving up on span first: its usage is not recorded.", output)

                self.append_to_trace(folder, trace_line(llm_span("third")))
                after_restart = self.start_stub()
                bridge = self.start_bridge(folder, after_restart.url)
                wait_until(lambda: "third" in after_restart.accepted)
                bridge.stop()

                self.assertEqual(after_restart.posted, ["third"])

    def test_records_wait_while_the_service_cannot_be_reached(self):
        with socket.socket() as nobody_listens:
            nobody_listens.bind(("127.0.0.1", 0))
            port = nobody_listens.getsockname()[1]
            folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
            bridge = self.start_bridge(folder, f"http://127.0.0.1:{port}/meter", fake_clock=True)
            wait_until(lambda: bridge.output().count("Trying again") > 60)
            waiting_output = bridge.output()

        self.assertGreater(waiting_output.count("Trying again"), 60)
        self.assertNotIn("Giving up", waiting_output)

        stub = self.start_stub(port=port)
        wait_until(lambda: len(stub.accepted) == 2)
        bridge.stop()

        self.assertEqual(stub.posted, ["first", "second"])

    def test_what_cannot_be_read_does_not_hold_back_the_rest(self):
        time_that_is_not_a_number = trace_line(llm_span("unreadable", start_time="half past nine"))
        time_no_calendar_holds = llm_span("unreadable", start_time="99999999999999999999999")
        skipped_line = r"Skipping a line that cannot be read \(\w+\): its usage is not recorded\."
        skipped_record = r"Skipping span unreadable \(\w+\): its usage is not recorded\."
        cases = {
            "line that is not JSON": (
                trace_line(llm_span("first")) + "half past nine\n" + trace_line(llm_span("second")),
                skipped_line,
            ),
            "time that is not a number": (
                trace_line(llm_span("first")) + time_that_is_not_a_number + trace_line(llm_span("second")),
                skipped_line,
            ),
            "time no calendar holds": (
                trace_line(llm_span("first"), time_no_calendar_holds, llm_span("second")),
                skipped_record,
            ),
        }
        for name, (trace, message) in cases.items():
            with self.subTest(name):
                stub = self.start_stub()
                bridge = self.start_bridge(self.folder_with_trace(trace), stub.url)
                wait_until(lambda: "second" in stub.accepted)
                output = bridge.stop()

                self.assertEqual(stub.posted, ["first", "second"])
                self.assertEqual(len(re.findall(message, output)), 1)
                self.assertNotIn("half past nine", output)

    def test_an_id_that_cannot_be_printed_does_not_hold_back_the_rest(self):
        unprintable = "\ud800"
        stub = self.start_stub()
        folder = self.folder_with_trace(trace_line(llm_span(unprintable)) + trace_line(llm_span("second")))
        bridge = self.start_bridge(folder, stub.url)
        wait_until(lambda: "second" in stub.accepted)
        bridge.stop()

        self.assertEqual(stub.posted, [unprintable, "second"])

    def test_a_line_still_being_written_is_read_when_it_is_finished(self):
        line = trace_line(llm_span("first"))
        half = len(line) // 2
        stub = self.start_stub()
        folder = self.folder_with_trace(line[:half])
        bridge = self.start_bridge(folder, stub.url)
        wait_until(lambda: "Starting" in bridge.output())
        time.sleep(QUIET_SECONDS)
        self.append_to_trace(folder, line[half:])
        wait_until(lambda: stub.accepted)
        time.sleep(QUIET_SECONDS)
        bridge.stop()

        self.assertEqual(stub.posted, ["first"])

    def test_a_key_that_appears_twice_in_a_line_is_sent_once(self):
        stub = self.start_stub()
        folder = self.folder_with_trace(trace_line(llm_span("first"), llm_span("first"), llm_span("second")))
        bridge = self.start_bridge(folder, stub.url)
        wait_until(lambda: "second" in stub.accepted)
        bridge.stop()

        self.assertEqual(stub.posted, ["first", "second"])

    def test_the_log_says_when_usage_is_not_being_recorded(self):
        with self.subTest("key that is not accepted"):
            stub = self.start_stub(answer_for=fail_first_record(401))
            folder = self.folder_with_trace(trace_line(llm_span("first")))
            bridge = self.start_bridge(folder, stub.url, POLL_INTERVAL_SECONDS="1")
            wait_until(lambda: NOT_BEING_RECORDED in bridge.output())
            output = bridge.stop()

            self.assertIn(f"{NOT_BEING_RECORDED}: span first was not accepted. Trying again in 1 s.", output)
            self.assertEqual(stub.posted, ["first"])

        with self.subTest("no key"):
            stub = self.start_stub()
            folder = self.folder_with_trace(trace_line(llm_span("first")))
            bridge = self.start_bridge(folder, stub.url, api_key="")
            wait_until(lambda: bridge.output().count("Trying again") > 2)
            output = bridge.stop()

            self.assertIn("REVENIUM_METERING_API_KEY is not set: usage is not being recorded.", output)
            self.assertNotIn("Traceback", output)
            self.assertNotIn("Sending payload", output)
            self.assertEqual(stub.posted, [])


if __name__ == "__main__":
    unittest.main()
