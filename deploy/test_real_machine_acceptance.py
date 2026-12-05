import contextlib
import io
import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
