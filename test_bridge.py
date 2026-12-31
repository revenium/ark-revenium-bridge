import contextlib
import json
import os
import re
import socket
import shutil
import socketserver
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import NamedTuple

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
exec(sys.argv[2])
bridge.main()
"""

UNEXPECTED_ERROR_WHILE_SENDING = """
send = bridge.requests.Session.send


def fail_first_record(session, request, **options):
    if b'"first"' in request.body:
        raise RuntimeError
    return send(session, request, **options)


bridge.requests.Session.send = fail_first_record
"""

UNEXPECTED_ERROR_WHILE_CLASSING_A_FAILURE = """
def fail(error):
    raise RuntimeError


bridge.service_could_not_be_reached = fail
"""

CLOCK_PRINTED_AT_EACH_TRY = """
post = bridge.post_to_revenium


def print_clock_and_post(payload, is_retry):
    print(f"Trying {payload['transactionId']} at {bridge.time.now:g} s")
    post(payload, is_retry)


bridge.post_to_revenium = print_clock_and_post
"""

SHORT_LIMITS_ON_A_TRY = """
bridge.LONGEST_TRY_SECONDS = 0.5
bridge.FAILED_ANSWERS_BEFORE_GIVING_UP = 4
"""

STUCK_NAME_LOOKUPS = """
import _socket
import threading

look_up = _socket.getaddrinfo
lookups = []


def stay_stuck_five_times(host, *question):
    lookups.append(host)
    print("Looking up")
    if len(lookups) > 5:
        return look_up("127.0.0.1", *question)
    while True:
        try:
            threading.Event().wait()
        except bridge.TryTookTooLong:
            pass


_socket.getaddrinfo = stay_stuck_five_times
"""

FAILING_NAME_LOOKUPS = """
import _socket


def fail_to_look_up(*question):
    print("Looking up")
    raise _socket.gaierror(_socket.EAI_AGAIN, "Temporary failure in name resolution")


_socket.getaddrinfo = fail_to_look_up
"""

NO_NEW_THREAD_FIVE_TIMES = """
import threading

start = threading.Thread.start
refused = []


def refuse_five_times(thread):
    if len(refused) < 5:
        refused.append(thread)
        raise RuntimeError("can't start new thread")
    start(thread)


threading.Thread.start = refuse_five_times
"""

LIMIT_PRINTED_WHEN_SET = """
set_timer = bridge.signal.setitimer


def print_limit_and_set_timer(timer, seconds, interval=0):
    print(f"Limit set to {seconds:g} s, repeated every {interval:g} s")
    return set_timer(timer, seconds, interval)


bridge.signal.setitimer = print_limit_and_set_timer
"""

FIRST_RECORD_BLOCKS = """
import threading

send = bridge.requests.Session.send


def block_first_record(session, request, **options):
    if b'"first"' in request.body:
        block()
    return send(session, request, **options)


bridge.requests.Session.send = block_first_record
"""

FIRST_LIMIT_SWALLOWED = FIRST_RECORD_BLOCKS + """
def block():
    try:
        threading.Event().wait()
    except bridge.TryTookTooLong:
        pass
    threading.Event().wait()
"""

EVERY_ORDINARY_EXCEPTION_CAUGHT = FIRST_RECORD_BLOCKS + """
def block():
    while True:
        try:
            threading.Event().wait()
        except Exception:
            pass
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
NO_STATUS = "answer with no status"
ENDLESS_HEADERS = "send headers a byte at a time and never finish them"
ENDLESS_CONTINUES = "say 100 Continue and never answer"
BETWEEN_BYTES_SECONDS = 0.02
ANSWER_WORD = "clementine"
UNREADABLE_CHARSET = {"content-type": "text/plain; charset=undefined"}
UNREADABLE_COMPRESSION = {"content-encoding": "gzip"}
CUT_SHORT = {"content-length": "100"}


class Answer(NamedTuple):
    status: int
    headers: dict[str, str] = {}
    body: bytes = b"{}"
    never_ends: bool = False


def words_shown_in(output):
    return [
        number
        for number, word in enumerate((FIRST_WORD, SECOND_WORD), start=1)
        if any(
            word[start:start + SHOWN_RUN_LENGTH] in output
            for start in range(len(word) - SHOWN_RUN_LENGTH + 1)
        )
    ]


def llm_span(span_id, start_time="1700000000000000000", token_counts=None):
    return {
        "traceId": "abc123",
        "spanId": span_id,
        "startTimeUnixNano": start_time,
        "endTimeUnixNano": "1700000001000000000",
        "attributes": [
            {"key": "openinference.span.kind", "value": {"stringValue": "LLM"}},
            *(
                {"key": f"gen_ai.usage.{kind}_tokens", "value": {"intValue": count}}
                for kind, count in (token_counts or {}).items()
            ),
        ],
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


def pauses_in(output):
    return re.findall(r"Trying again in (\S+) s\.", output)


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
        self.closing = threading.Event()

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
        if answer == NO_STATUS:
            self.wfile.write(f"{ANSWER_WORD}\r\n\r\n".encode())
            return
        if answer == ENDLESS_HEADERS:
            self.wfile.write(b"HTTP/1.1 200 OK\r\nx-slow: ")
            self.send_a_byte_at_a_time()
            return
        if answer == ENDLESS_CONTINUES:
            self.send_for_ever(b"HTTP/1.1 100 Continue\r\n\r\n")
            return
        if not isinstance(answer, Answer):
            answer = Answer(answer)
        if answer.status == 200:
            self.server.accepted.append(transaction_id)
        self.send_response(answer.status)
        length = 1_000_000 if answer.never_ends else len(answer.body)
        for name, value in {"content-length": str(length), **answer.headers}.items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(answer.body)
        if answer.never_ends:
            self.send_a_byte_at_a_time()

    def send_a_byte_at_a_time(self):
        self.send_for_ever(b"a")

    def send_for_ever(self, piece):
        with contextlib.suppress(OSError):
            while not self.server.closing.wait(BETWEEN_BYTES_SECONDS):
                self.wfile.write(piece)

    def log_message(self, format, *args):
        pass


class AnswersWithoutTls(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.recv(65536)
        self.request.sendall(b"HTTP/1.0 400 Bad Request\r\n\r\n")


class ClosesDuringTheTlsHandshake(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with self.server.tls.wrap_socket(self.request, server_side=True) as connection:
                connection.recv(65536)
        except OSError:
            pass


class BridgeTestCase(unittest.TestCase):
    def start_stub(self, **options):
        stub = MeteringStub(**options)
        threading.Thread(target=stub.serve_forever, daemon=True).start()
        self.addCleanup(stub.server_close)
        self.addCleanup(stub.shutdown)
        self.addCleanup(stub.closing.set)
        return stub

    def start_server(self, server):
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def address_nobody_listens_on(self):
        nobody_listens = socket.socket()
        self.addCleanup(nobody_listens.close)
        nobody_listens.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{nobody_listens.getsockname()[1]}"

    def folder_with_trace(self, trace):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.append_to_trace(folder.name, trace)
        return folder.name

    def append_to_trace(self, folder, text):
        with open(os.path.join(folder, "traces.jsonl"), "a", encoding="utf-8") as trace:
            trace.write(text)

    def replace_trace(self, folder, text):
        with open(os.path.join(folder, "traces.jsonl"), "w", encoding="utf-8") as trace:
            trace.write(text)

    def start_bridge(self, folder, url, api_key=FIRST_WORD + SECOND_WORD, fake_clock=False, fault="", **settings):
        command = [sys.executable, "-B", BRIDGE]
        poll_interval = "0.01"
        if fake_clock:
            command = [sys.executable, "-B", "-c", BRIDGE_WITH_A_FAKE_CLOCK, CHART_FOLDER, fault]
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
            "key not accepted": (401, 60, False),
            "key not allowed": (403, 60, False),
            "address not found": (404, 60, False),
            "request timed out": (408, 60, False),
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

    def test_the_status_decides_the_tries_when_the_rest_of_the_answer_cannot_be_read(self):
        cases = {
            "key not accepted, unknown character set": (401, UNREADABLE_CHARSET, 60),
            "key not allowed, unknown character set": (403, UNREADABLE_CHARSET, 60),
            "service error, unknown character set": (503, UNREADABLE_CHARSET, 60),
            "service error that cannot be decompressed": (503, UNREADABLE_COMPRESSION, 60),
            "refusal, unknown character set": (400, UNREADABLE_CHARSET, 3),
            "refusal that cannot be decompressed": (400, UNREADABLE_COMPRESSION, 3),
            "refusal that is cut short": (400, CUT_SHORT, 3),
        }
        for name, (status, headers, tries) in cases.items():
            with self.subTest(name):
                output = self.output_after_giving_up(Answer(status, headers, ANSWER_WORD.encode()), tries)

                self.assertRegex(output, rf"ERROR {status} transactionId=first: the answer cannot be read \(\w+\)")

    def test_an_answer_with_no_usable_status_counts_as_a_refusal(self):
        for through_a_proxy in (False, True):
            with self.subTest(through_a_proxy=through_a_proxy):
                output = self.output_after_giving_up(NO_STATUS, 3, through_a_proxy)

                self.assertRegex(output, r"Request failed transactionId=first: the answer cannot be read \(\w+\)")

    def test_a_redirect_is_a_refusal_and_is_not_followed(self):
        dead_address = self.address_nobody_listens_on()
        cases = {
            "to an address nobody listens on": Answer(302, {"location": f"http://{dead_address}/meter"}),
            "temporary, to an address nobody listens on": Answer(307, {"location": f"http://{dead_address}/meter"}),
            "to a name that does not exist": Answer(302, {"location": "http://meter.invalid/meter"}),
            "to a scheme that cannot be used": Answer(307, {"location": "ftp://127.0.0.1/meter"}),
            "to a malformed address": Answer(302, {"location": "http://["}),
            "to an address that is not text": Answer(307, {"location": "http://\xff"}),
            "cut short": Answer(302, {"location": f"http://{dead_address}/meter", **CUT_SHORT}),
            "with no address": Answer(302),
        }
        for name, answer in cases.items():
            with self.subTest(name):
                output = self.output_after_giving_up(answer, 3)

                self.assertIn(f"[Revenium] ERROR {answer.status} transactionId=first", output)

    def test_the_key_is_not_sent_to_the_address_in_a_redirect(self):
        for status in (301, 302, 303, 307, 308):
            with self.subTest(status):
                elsewhere = self.start_stub()

                self.output_after_giving_up(Answer(status, {"location": elsewhere.url}), 3)

                self.assertEqual(elsewhere.key_matches, [])

    def test_a_status_outside_2xx_does_not_mean_recorded(self):
        for status, tries in ((103, 3), (300, 3), (600, 60)):
            with self.subTest(status):
                output = self.output_after_giving_up(Answer(status), tries)

                self.assertIn(f"[Revenium] ERROR {status} transactionId=first", output)

    def test_a_2xx_status_means_recorded_whatever_the_answer_holds(self):
        cases = {
            "created": Answer(201),
            "accepted for later": Answer(202),
            "no content": Answer(204, body=b""),
            "cut short": Answer(200, CUT_SHORT, ANSWER_WORD.encode()),
            "cannot be decompressed": Answer(200, UNREADABLE_COMPRESSION, ANSWER_WORD.encode()),
        }
        for name, answer in cases.items():
            with self.subTest(name):
                stub = self.start_stub(answer_for=fail_first_record(answer))
                folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
                bridge = self.start_bridge(folder, stub.url, fake_clock=True)
                wait_until(lambda: "second" in stub.accepted)
                output = bridge.stop()

                self.assertEqual(stub.posted, ["first", "second"])
                self.assertIn("OK transactionId=first", output)
                self.assertNotIn("not recorded", output)
                self.assertNotIn(NOT_BEING_RECORDED, output)

    def test_an_unexpected_error_does_not_hold_the_record_for_ever(self):
        cases = {
            "while sending": (UNEXPECTED_ERROR_WHILE_SENDING, []),
            "while classing a failure": (UNEXPECTED_ERROR_WHILE_CLASSING_A_FAILURE, ["first"] * 60),
        }
        for name, (fault, posted_first) in cases.items():
            with self.subTest(name):
                stub = self.start_stub(answer_for=fail_first_record(NO_ANSWER))
                folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
                bridge = self.start_bridge(folder, stub.url, fake_clock=True, fault=fault)
                wait_until(lambda: "second" in stub.accepted)
                output = bridge.stop()

                self.assertEqual(stub.posted, posted_first + ["second"])
                self.assertEqual(output.count("Request failed transactionId=first (RuntimeError)"), 60)
                self.assertIn("Giving up on span first: its usage is not recorded.", output)

    def test_records_wait_while_the_address_cannot_be_used(self):
        cases = {
            "no scheme": "127.0.0.1/meter",
            "scheme that cannot be used": "ftp://127.0.0.1/meter",
            "no host": "http://",
        }
        for name, url in cases.items():
            with self.subTest(name):
                self.assert_the_record_waits(url)

    def test_records_wait_while_the_proxy_cannot_be_reached(self):
        self.assert_the_record_waits("http://meter.invalid/meter", http_proxy=f"http://{self.address_nobody_listens_on()}")

    def test_records_wait_while_the_name_lookup_fails(self):
        output = self.assert_the_record_waits("http://meter.invalid/meter", fault=FAILING_NAME_LOOKUPS)

        self.assertGreater(output.count("Looking up"), 60)

    @unittest.skipUnless(shutil.which("openssl"), "openssl is not installed")
    def test_records_wait_while_the_certificate_is_not_trusted(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        certificate, key = (os.path.join(folder.name, name) for name in ("certificate.pem", "key.pem"))
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=127.0.0.1",
             "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", key, "-out", certificate],
            check=True,
            capture_output=True,
        )
        server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), ClosesDuringTheTlsHandshake)
        server.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.tls.load_cert_chain(certificate, key)
        self.start_server(server)

        self.assert_the_record_waits(f"https://127.0.0.1:{server.server_address[1]}/meter")

    def assert_the_record_waits(self, url, **settings):
        folder = self.folder_with_trace(trace_line(llm_span("first")))
        bridge = self.start_bridge(folder, url, fake_clock=True, **settings)
        wait_until(lambda: bridge.output().count("Trying again") > 60 or "Giving up" in bridge.output())
        output = bridge.stop()

        self.assertGreater(output.count("Trying again"), 60)
        self.assertNotIn("Giving up", output)
        return output

    def test_a_shrunk_trace_file_starts_the_pauses_again(self):
        first_line = trace_line(llm_span("earlier"), llm_span("earlier still"))
        folder = self.folder_with_trace(first_line + trace_line(llm_span("held")))

        def answer_for(transaction_id, attempt):
            if transaction_id == "held":
                if attempt == 5:
                    self.replace_trace(folder, trace_line(llm_span("new")))
                return 503
            return 503 if transaction_id == "new" and attempt == 1 else 200

        stub = self.start_stub(answer_for=answer_for)
        bridge = self.start_bridge(folder, stub.url, fake_clock=True)
        wait_until(lambda: "new" in stub.accepted)
        output = bridge.stop()

        self.assertIn(f"{NOT_BEING_RECORDED}: span new was not accepted. Trying again in 0.5 s.", output)

    def test_the_first_record_of_a_shrunk_trace_file_does_not_wait_for_the_old_pause(self):
        folder = self.folder_with_trace(trace_line(llm_span("earlier")) + trace_line(llm_span("held")))

        def answer_for(transaction_id, attempt):
            if transaction_id == "held" and attempt == 8:
                self.replace_trace(folder, trace_line(llm_span("new")))
            return 503 if transaction_id == "held" else 200

        stub = self.start_stub(answer_for=answer_for)
        bridge = self.start_bridge(folder, stub.url, fake_clock=True, fault=CLOCK_PRINTED_AT_EACH_TRY)
        wait_until(lambda: "new" in stub.accepted)
        output = bridge.stop()

        self.assertEqual(pauses_in(output)[-1], "60")
        last_try_of_held = re.findall(r"Trying held at (\S+) s", output)[-1]
        first_try_of_new = re.findall(r"Trying new at (\S+) s", output)[0]
        self.assertEqual(float(first_try_of_new) - float(last_try_of_held), 0.5)

    def test_a_replaced_trace_file_does_not_pass_its_tries_to_another_record(self):
        cases = {
            "the held line was the first": "",
            "the new file already reaches the saved position": trace_line(llm_span("earlier")),
        }
        for name, lines_before in cases.items():
            for status, tries in ((400, 3), (503, 60)):
                with self.subTest(name, status=status):
                    folder = self.folder_with_trace(lines_before + trace_line(llm_span("held")))

                    def answer_for(transaction_id, attempt):
                        if transaction_id == "held" and attempt == tries - 1:
                            self.replace_trace(folder, lines_before + trace_line(llm_span("new")))
                        if transaction_id == "held" or (transaction_id == "new" and attempt < tries):
                            return status
                        return 200

                    stub = self.start_stub(answer_for=answer_for)
                    bridge = self.start_bridge(folder, stub.url, fake_clock=True)
                    wait_until(lambda: "new" in stub.accepted or "Giving up" in bridge.output())
                    output = bridge.stop()

                    self.assertEqual(stub.posted.count("held"), tries - 1)
                    self.assertEqual(stub.posted.count("new"), tries)
                    self.assertIn("new", stub.accepted)
                    self.assertNotIn("Giving up", output)
                    self.assertIn(
                        f"{NOT_BEING_RECORDED}: span new was not accepted. Trying again in 0.5 s.", output
                    )

    def test_a_try_that_receives_headers_without_end_is_stopped_and_tried_again(self):
        cases = {
            "headers a byte at a time": (ENDLESS_HEADERS, False),
            "headers a byte at a time through a proxy": (ENDLESS_HEADERS, True),
            "100 Continue without end": (ENDLESS_CONTINUES, False),
        }
        for name, (answer, through_a_proxy) in cases.items():
            with self.subTest(name):
                output = self.output_after_giving_up(answer, 4, through_a_proxy, fault=SHORT_LIMITS_ON_A_TRY)

                self.assertEqual(output.count("Request failed transactionId=first (TryTookTooLong)"), 4)

    def test_a_failed_answer_whose_body_never_ends_is_stopped_and_its_status_decides_the_tries(self):
        for status, tries in ((400, 3), (302, 3), (401, 4), (503, 4)):
            with self.subTest(status):
                answer = Answer(status, body=ANSWER_WORD.encode(), never_ends=True)

                output = self.output_after_giving_up(answer, tries, fault=SHORT_LIMITS_ON_A_TRY)

                self.assertIn(f"ERROR {status} transactionId=first: the answer cannot be read (TryTookTooLong)", output)

    def test_the_time_limit_of_a_finished_try_does_not_stop_the_bridge_later(self):
        stub = self.start_stub()
        folder = self.folder_with_trace(trace_line(llm_span("first")))
        bridge = self.start_bridge(folder, stub.url, fake_clock=True, fault=SHORT_LIMITS_ON_A_TRY)
        wait_until(lambda: "OK transactionId=first" in bridge.output())
        time.sleep(QUIET_SECONDS * 3)
        ended = bridge.has_ended()
        bridge.stop()

        self.assertFalse(ended)

    def test_a_try_stuck_in_a_name_lookup_ends_at_the_limit_and_the_record_waits(self):
        stub = self.start_stub()
        bridge = self.start_bridge_with_stuck_name_lookups(stub)
        wait_until(lambda: "first" in stub.accepted)
        time.sleep(QUIET_SECONDS)
        output = bridge.kill()

        self.assert_the_record_waited_five_times(output, stub)
        self.assertEqual(output.count("Request failed transactionId=first (LookupTookTooLong)"), 5)

    def test_a_stop_request_during_a_name_lookup_ends_the_bridge(self):
        bridge = self.start_bridge_with_stuck_name_lookups(self.start_stub())
        wait_until(lambda: "Looking up" in bridge.output())
        output = bridge.stop()

        self.assertEqual(bridge.process.returncode, 0)
        self.assertIn("Looking up", output)
        self.assertIn("Shutdown requested; exiting.", output)

    def start_bridge_with_stuck_name_lookups(self, stub):
        return self.start_bridge(
            self.folder_with_trace(trace_line(llm_span("first"))),
            f"http://meter.invalid:{stub.server_port}/meter",
            fake_clock=True,
            fault=SHORT_LIMITS_ON_A_TRY + STUCK_NAME_LOOKUPS,
        )

    def test_a_record_waits_while_no_name_lookup_can_be_started(self):
        stub = self.start_stub()
        folder = self.folder_with_trace(trace_line(llm_span("first")))
        fault = SHORT_LIMITS_ON_A_TRY + NO_NEW_THREAD_FIVE_TIMES
        bridge = self.start_bridge(folder, stub.url, fake_clock=True, fault=fault)
        wait_until(lambda: "first" in stub.accepted)
        time.sleep(QUIET_SECONDS)
        output = bridge.stop()

        self.assert_the_record_waited_five_times(output, stub)

    def assert_the_record_waited_five_times(self, output, stub):
        self.assertEqual(output.count(f"{NOT_BEING_RECORDED}: span first"), 5)
        self.assertNotIn("Giving up", output)
        self.assertEqual(stub.posted, ["first"])

    def test_a_try_is_given_sixty_seconds(self):
        stub = self.start_stub()
        folder = self.folder_with_trace(trace_line(llm_span("first")))
        bridge = self.start_bridge(folder, stub.url, fake_clock=True, fault=LIMIT_PRINTED_WHEN_SET)
        wait_until(lambda: "first" in stub.accepted)
        output = bridge.stop()

        self.assertEqual(re.findall(r"Limit set to (\S+) s, repeated every (\S+) s", output)[:1], [("60", "60")])

    def test_a_try_that_survives_the_limit_once_is_still_ended(self):
        cases = {
            "swallows the first limit and blocks again": FIRST_LIMIT_SWALLOWED,
            "catches every ordinary exception": EVERY_ORDINARY_EXCEPTION_CAUGHT,
        }
        for name, fault in cases.items():
            with self.subTest(name):
                stub = self.start_stub()
                folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
                bridge = self.start_bridge(folder, stub.url, fake_clock=True, fault=SHORT_LIMITS_ON_A_TRY + fault)
                wait_until(lambda: "second" in stub.accepted)
                output = bridge.stop()

                self.assertEqual(output.count("Request failed transactionId=first (TryTookTooLong)"), 4)
                self.assertIn("Giving up on span first: its usage is not recorded.", output)
                self.assertEqual(stub.accepted, ["second"])

    def output_after_giving_up(self, answer, tries, through_a_proxy=False, fault=""):
        stub = self.start_stub(answer_for=fail_first_record(answer))
        folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
        settings = {"http_proxy": stub.url} if through_a_proxy else {}
        bridge = self.start_bridge(folder, stub.url, fake_clock=True, fault=fault, **settings)
        wait_until(lambda: "second" in stub.accepted)
        output = bridge.stop()

        self.assertEqual(Counter(stub.posted), {"first": tries, "second": 1})
        self.assertEqual(output.count(f"{NOT_BEING_RECORDED}: span first"), tries - 1)
        self.assertIn("Giving up on span first: its usage is not recorded.", output)
        self.assertNotIn(ANSWER_WORD, output)
        self.assertNotIn("Traceback", output)
        return output

    def test_an_accepted_record_is_not_sent_again_when_its_answer_has_an_unknown_character_set(self):
        stub = self.start_stub(answer_for=lambda transaction_id, _: Answer(200, UNREADABLE_CHARSET))
        folder = self.folder_with_trace(trace_line(llm_span("first")) + trace_line(llm_span("second")))
        bridge = self.start_bridge(folder, stub.url)
        wait_until(lambda: "second" in stub.accepted)
        time.sleep(QUIET_SECONDS)
        bridge.stop()

        self.assertEqual(stub.posted, ["first", "second"])

    def test_a_record_that_cannot_be_written_does_not_hold_back_the_rest(self):
        longest_number_python_reads = "9" * 4300
        counts_with_a_longer_total = {"input": longest_number_python_reads, "output": longest_number_python_reads}
        stub = self.start_stub()
        folder = self.folder_with_trace(
            trace_line(llm_span("first", token_counts=counts_with_a_longer_total)) + trace_line(llm_span("second"))
        )
        bridge = self.start_bridge(folder, stub.url, fake_clock=True)
        wait_until(lambda: "second" in stub.accepted)
        output = bridge.stop()

        self.assertEqual(stub.posted, ["second"])
        self.assertIn("Giving up on span first: its usage is not recorded.", output)
        self.assertNotIn("Traceback", output)

    def test_an_address_that_answers_without_tls_does_not_hold_the_record_for_ever(self):
        server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), AnswersWithoutTls)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        folder = self.folder_with_trace(trace_line(llm_span("first")))
        bridge = self.start_bridge(folder, f"https://127.0.0.1:{server.server_address[1]}/meter", fake_clock=True)
        wait_until(lambda: "Giving up" in bridge.output())
        output = bridge.stop()

        self.assertEqual(output.count("Request failed transactionId=first (SSLError)"), 60)
        self.assertIn("Giving up on span first: its usage is not recorded.", output)

    def test_pauses_stay_at_one_poll_interval_while_a_record_is_refused(self):
        self.assertEqual(self.pauses_until_given_up(400), ["0.5"] * 2)

    def test_pauses_grow_to_one_minute_while_the_service_fails(self):
        growing = ["0.5", "1", "2", "4", "8", "16", "32"]
        self.assertEqual(self.pauses_until_given_up(503), growing + ["60"] * (59 - len(growing)))

    def pauses_until_given_up(self, status):
        stub = self.start_stub(answer_for=fail_first_record(status))
        folder = self.folder_with_trace(trace_line(llm_span("first")))
        bridge = self.start_bridge(folder, stub.url, fake_clock=True)
        wait_until(lambda: "Giving up" in bridge.output())
        return pauses_in(bridge.stop())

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
