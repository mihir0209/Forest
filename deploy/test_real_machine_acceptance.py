import contextlib
import io
import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import real_machine_acceptance as probe


class Handler(BaseHTTPRequestHandler):
    requests = []

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.requests.append((self.path, self.headers.get("Authorization")))
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/credential-sink")
            self.end_headers()
            return
        if self.path == "/large":
            payload = b"x" * (probe.MAX_BYTES + 1)
        elif self.path == "/failure":
            payload = b'{"error":"DO-NOT-RETAIN-TOKEN https://private.invalid"}'
        else:
            payload = b'{"ready":true}'
        self.send_response(503 if self.path == "/failure" else 200)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class ProbeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.url = "http://127.0.0.1:" + str(cls.server.server_port)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def client(self):
        return probe.Client(self.url, "DO-NOT-RETAIN-TOKEN", "ADMIN-PRIVATE", 2)

    def acceptance(self):
        return probe.Acceptance(self.client(), "cluster/test@v1", "fixture", 1, {"worker-a"}, "hello")

    def test_url_policy_rejects_unsafe_origins(self):
        for value in ["http://example.com", "http://localhost", "https://user:secret@example.com",
                      "https://example.com?key=secret", "https://example.com/#fragment",
                      "https://example.com/prefix", "https://example.com\\other", "ftp://example.com"]:
            with self.subTest(value=value), self.assertRaises(probe.ProbeFailure):
                probe.master_url(value)
        self.assertEqual(probe.master_url("https://example.com/"), "https://example.com")
        self.assertEqual(probe.master_url(self.url), self.url)

    def test_redirect_cannot_forward_the_authorization(self):
        Handler.requests.clear()
        status, _, _ = self.client().request("GET", "/redirect")
        self.assertEqual(status, 302)
        self.assertEqual(Handler.requests, [("/redirect", "Bearer DO-NOT-RETAIN-TOKEN")])

    def test_environment_proxy_is_not_used(self):
        with patch.dict(os.environ, {"HTTP_PROXY": "http://127.0.0.1:1", "NO_PROXY": ""}):
            self.assertEqual(self.client().json("GET", "/ready"), {"ready": True})

    def test_failed_body_and_tokens_are_not_retained(self):
        acceptance = self.acceptance()
        acceptance.check("outage", lambda: acceptance.client.json("GET", "/failure"))
        result = json.dumps(acceptance.report)
        self.assertNotIn("DO-NOT-RETAIN-TOKEN", result)
        self.assertNotIn("private.invalid", result)
        self.assertNotIn("ADMIN-PRIVATE", result)
        self.assertEqual(acceptance.report["checks"][0]["reason"], "unexpected_http_status_503")

    def test_response_byte_limit_is_enforced(self):
        with self.assertRaisesRegex(probe.ProbeFailure, "response_exceeds_byte_limit"):
            self.client().request("GET", "/large")

    def test_sse_multiline_comments_and_boundaries(self):
        events = probe.sse_events(b': heartbeat\r\nid: 12\r\nevent: token\r\ndata: first\r\ndata: second\r\n\r\n')
        self.assertEqual(events, [{"event": "token", "id": "12", "data": "first\nsecond"}])
        with self.assertRaisesRegex(probe.ProbeFailure, "stream_ended_before_event_boundary"):
            probe.sse_events(b"data: incomplete")

    def chat_chunk(self, content=None, finish=None, **overrides):
        chunk = {"object": "chat.completion.chunk", "model": "cluster/test@v1",
                 "choices": [{"index": 0, "delta": {} if content is None else {"content": content},
                              "finish_reason": finish}]}
        return {**chunk, **overrides}

    def chat_stream(self, *chunks, done=True):
        payload = "".join("data: " + json.dumps(chunk) + "\n\n" for chunk in chunks)
        return (payload + ("data: [DONE]\n\n" if done else "")).encode()

    def run_stream(self, payload):
        acceptance = self.acceptance()
        with patch.object(acceptance.client, "request", return_value=(
            200, {"Content-Type": "text/event-stream"}, payload
        )):
            return acceptance.stream()

    def test_stream_requires_useful_text_and_finish_for_exact_model(self):
        result = self.run_stream(self.chat_stream(
            self.chat_chunk(), self.chat_chunk("Acknowledged."), self.chat_chunk(finish="stop")
        ))
        self.assertEqual(result["json_event_count"], 3)

    def test_stream_rejects_empty_object_false_positive(self):
        with self.assertRaises(probe.ProbeFailure):
            self.run_stream(b"data: {}\n\ndata: [DONE]\n\n")

    def test_stream_rejects_missing_or_wrong_model_and_invalid_choices(self):
        missing_model = self.chat_chunk("text", "stop")
        del missing_model["model"]
        invalid = [missing_model, self.chat_chunk("text", "stop", model="cluster/other@v1"),
                   self.chat_chunk("text", "stop", choices=[]),
                   self.chat_chunk("text", "stop", choices=[{}]),
                   self.chat_chunk("text", "stop", choices={"index": 0}),
                   self.chat_chunk("text", "stop", choices=[{"index": True, "delta": {},
                                                             "finish_reason": "stop"}]),
                   self.chat_chunk(7, "stop"),
                   self.chat_chunk("text", "stop", choices=[{"index": 0, "delta": "text",
                                                             "finish_reason": "stop"}])]
        for chunk in invalid:
            with self.subTest(chunk=chunk), self.assertRaises(probe.ProbeFailure):
                self.run_stream(self.chat_stream(chunk))

    def test_stream_rejects_empty_output_or_missing_finish(self):
        for payload in [self.chat_stream(self.chat_chunk(finish="stop")),
                        self.chat_stream(self.chat_chunk("  ", "stop")),
                        self.chat_stream(self.chat_chunk("text")),
                        self.chat_stream(self.chat_chunk("text", "unknown")),
                        self.chat_stream(self.chat_chunk("text", "stop"), self.chat_chunk("extra")),
                        self.chat_stream(self.chat_chunk("text", "stop"), done=False),
                        self.chat_stream(self.chat_chunk("text", "stop")) + b"data: [DONE]\n\n"]:
            with self.subTest(payload=payload), self.assertRaises(probe.ProbeFailure):
                self.run_stream(payload)

    def durable_stream(self, events):
        return "".join("id: " + str(identifier) + "\nevent: " + event_type + "\ndata: "
                       + json.dumps(data) + "\n\n" for identifier, event_type, data in events).encode()

    def durable_history(self):
        return [(7, "status", {"status": "QUEUED"}),
                (9, "status", {"status": "RUNNING", "attempt_id": "attempt-1"}),
                (12, "token", {"attempt_id": "attempt-1", "seq": 1, "tokens": ["ack"]}),
                (15, "complete", {"status": "SUCCEEDED", "result": {
                    "model": "cluster/test@v1", "choices": [{"message": {"content": "ack"}}]}})]

    def run_replay(self, initial, resumed):
        acceptance = self.acceptance()
        with patch.object(acceptance, "submit", return_value="job-1"), patch.object(
            acceptance, "wait", return_value={"job-1": {"status": "SUCCEEDED"}}
        ), patch.object(acceptance.client, "request", side_effect=[
            (200, {"Content-Type": "text/event-stream"}, initial),
            (200, {"Content-Type": "text/event-stream"}, resumed),
            (400, {}, b""),
        ]) as request:
            result = acceptance.replay()
        return result, request.call_args_list

    def test_replay_checks_nonempty_matching_durable_suffix(self):
        events = self.durable_history()
        result, requests = self.run_replay(self.durable_stream(events), self.durable_stream(events[2:]))
        self.assertEqual(result, {"durable_event_count": 4, "replayed_event_count": 2})
        self.assertEqual(requests[1].kwargs, {"headers": {"Last-Event-ID": "9"}})
        self.assertEqual(requests[2].kwargs, {"headers": {"Last-Event-ID": "invalid"}})

    def test_replay_rejects_single_arbitrary_event_and_empty_suffix(self):
        with self.assertRaises(probe.ProbeFailure):
            self.run_replay(b'id: 1\nevent: arbitrary\ndata: {}\n\n', b"")

    def test_replay_rejects_empty_suffix_for_successful_history(self):
        with self.assertRaises(probe.ProbeFailure):
            self.run_replay(self.durable_stream(self.durable_history()), b"")

    def test_replay_accepts_two_events_with_nonterminal_cursor(self):
        events = [self.durable_history()[0], self.durable_history()[-1]]
        result, requests = self.run_replay(self.durable_stream(events), self.durable_stream(events[1:]))
        self.assertEqual(result["replayed_event_count"], 1)
        self.assertEqual(requests[1].kwargs, {"headers": {"Last-Event-ID": "7"}})

    def test_replay_rejects_invalid_ids_types_payloads_and_incomplete_history(self):
        events = self.durable_history()
        invalid = [self.durable_stream([(0, *events[0][1:]), *events[1:]]),
                   self.durable_stream([(True, *events[0][1:]), *events[1:]]),
                   self.durable_stream([(2 ** 63, *events[0][1:]), *events[1:]]),
                   self.durable_stream([events[0], events[0], *events[1:]]),
                   self.durable_stream([events[1], events[0], *events[2:]]),
                   self.durable_stream(events).replace(b"id: 12\n", b""),
                   self.durable_stream(events).replace(b"event: token", b"event: message"),
                   self.durable_stream(events).replace(b"event: token\n", b""),
                   self.durable_stream(events).replace(b'"seq": 1', b'"seq": invalid'),
                   self.durable_stream([(7, "status", [])] + events[1:]),
                   self.durable_stream([(7, "status", {"status": "UNKNOWN"})] + events[1:]),
                   self.durable_stream(events[:-1]),
                   self.durable_stream(events[:-1] + [(15, "complete", {"status": "FAILED", "result": {}})]),
                   self.durable_stream(events[:-1] + [(15, "complete", {"status": "SUCCEEDED"})]),
                   self.durable_stream(events[:-1] + [(15, "complete", {"status": "SUCCEEDED", "result": {}})])]
        for payload in invalid:
            with self.subTest(payload=payload), self.assertRaises(probe.ProbeFailure):
                self.run_replay(payload, self.durable_stream(events[2:]))

    def test_replay_rejects_changed_type_data_and_missing_or_extra_events(self):
        events = self.durable_history()
        invalid = [events[3:], events[1:],
                   [(12, "progress", events[2][2]), events[3]],
                   [(12, "token", {**events[2][2], "tokens": ["changed"]}), events[3]],
                   [(12, "token", {**events[2][2], "seq": True}), events[3]],
                   [(13, *events[2][1:]), events[3]],
                   [events[2], events[2], events[3]]]
        for suffix in invalid:
            with self.subTest(suffix=suffix), self.assertRaises(probe.ProbeFailure):
                self.run_replay(self.durable_stream(events), self.durable_stream(suffix))

    def test_results_preserve_live_failures_and_unverified_timer_safeguards(self):
        results = json.loads(Path(__file__).with_name("real-machine-results.json").read_text())
        self.assertEqual(results["overall_status"], "FAIL")
        checks = {check["check"]: check["status"] for check in results["checks"]}
        for name in ["all_three_workers_execute_external_api_jobs", "six_job_queue",
                     "master_restart_inflight_job", "text_only_image_capability_status"]:
            with self.subTest(check=name):
                self.assertEqual(checks[name], "FAIL")
        teardown = results["teardown"]
        self.assertEqual(teardown["status"], "PASS")
        self.assertIs(teardown["exists"], False)
        self.assertEqual(teardown["pre_provision_deletion_timer_ordering"], "UNVERIFIED")
        self.assertEqual(teardown["vm_shutdown_fallback"], "UNVERIFIED")
        self.assertIn("live-execution-of-new-redacted-replay-script", results["unverified"])

    def test_queue_failure_is_not_hidden_by_successful_api_calls(self):
        acceptance = self.acceptance()
        with patch.object(acceptance, "submit", side_effect=["job-1", "job-2"]), patch.object(
            acceptance, "wait", return_value={
                "job-1": {"status": "SUCCEEDED", "attempts": [{"status": "SUCCEEDED", "worker_id": "worker-a"}]},
                "job-2": {"status": "FAILED", "attempts": [{"status": "INTERRUPTED", "worker_id": "worker-b"}]},
            }
        ):
            acceptance.queue(2, True)
        completion, distribution = acceptance.report["checks"]
        self.assertEqual(completion["status"], "FAIL")
        self.assertEqual(completion["job_statuses"], {"SUCCEEDED": 1, "FAILED": 1})
        self.assertEqual(distribution["status"], "PASS")
        self.assertNotIn("worker-a", json.dumps(acceptance.report))

    def test_missing_environment_has_redacted_nonzero_exit(self):
        output = io.StringIO()
        with patch.dict(os.environ, {}, clear=True), patch.object(
            probe.sys, "argv", ["probe", "--evidence-kind", "fixture"]
        ), contextlib.redirect_stdout(output):
            self.assertEqual(probe.main(), 2)
        self.assertEqual(json.loads(output.getvalue()), {"status": "FAIL", "reason": "required_environment_missing"})

    def test_successful_jobs_do_not_hide_missing_worker_distribution(self):
        acceptance = self.acceptance()
        acceptance.expected_workers = {"worker-a", "worker-b"}
        with patch.object(acceptance, "submit", side_effect=["job-1", "job-2"]), patch.object(
            acceptance, "wait", return_value={
                "job-1": {"status": "SUCCEEDED", "attempts": [{"status": "SUCCEEDED", "worker_id": "worker-a"}]},
                "job-2": {"status": "SUCCEEDED", "attempts": [{"status": "SUCCEEDED", "worker_id": "worker-a"}]},
            }
        ):
            acceptance.queue(2, True)
        completion, distribution = acceptance.report["checks"]
        self.assertEqual(completion["status"], "PASS")
        self.assertEqual(distribution["status"], "FAIL")


if __name__ == "__main__":
    unittest.main()
