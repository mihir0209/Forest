import contextlib
import hashlib
import io
import json
import os
import shutil
import subprocess
import tempfile
import threading
import unittest
import wave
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
        elif self.path.split("?", 1)[0] == "/artifact":
            payload = b"x"
        else:
            payload = b'{"ready":true}'
        self.send_response(503 if self.path == "/failure" else 200)
        self.send_header("Content-Type", "image/png" if self.path.split("?", 1)[0] == "/artifact" else "application/json")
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

    def receipt(self):
        return {
            "format": "forest-windows-trial-v1",
            "source_builds": {"source_commit": "a" * 40, "rust_tree": "b" * 40,
                              "linux": {"sha256": "c" * 64, "bytes": 10},
                              "windows": {"sha256": "d" * 64, "bytes": 20}, "gates": []},
            "model_discovery": {"count": 3861, "capability_true_counts": {"imageOutput": 0},
                                "direct_probes": []},
            "checks": [
                {"check": "fixture-generation", "status": "PASS", "evidence_kind": "fixture"},
                {"check": "external-image", "status": "UNSUPPORTED", "evidence_kind": "external-api",
                 "real_generation": "FAIL", "http": 400},
                {"check": "rust-suite", "status": "PASS", "evidence_kind": "rust", "passed": 624},
                {"check": "service-reboot", "status": "PASS", "evidence_kind": "windows-service",
                 "measured": {"jobs": 6, "attempts": 6, "events": 20, "active_leases": 0,
                              "expired_leases": 0, "fenced_sessions": 2}},
            ],
            "probe_runs": {"endpoints": [], "recovery": []},
            "activation": {"native_workers": 2, "standalone_fixture_disabled": True,
                           "native_startup_owns_fixture": True,
                           "live_wrapper_sha256": "e" * 64},
            "cleanup": {"resource_group_exists": False},
            "limitations": ["CPU only; fixture generation is separate from real upstream"],
            "times": {"completed_at": "2026-12-06T00:00:00Z"},
        }

    def test_trial_receipt_accepts_optional_wrapper_facts_and_keeps_external_failure(self):
        receipt = self.receipt()
        self.assertIs(probe.validate_windows_trial_receipt(receipt), receipt)
        report = probe.windows_trial_markdown(receipt)
        self.assertIn("**INCOMPLETE**", report)
        self.assertIn("external-image | external-api | UNSUPPORTED", report)
        self.assertIn('"live_wrapper_sha256"', report)

    def test_trial_receipt_rejects_false_generation_pass_and_missing_layer(self):
        receipt = self.receipt()
        receipt["checks"][1]["status"] = "PASS"
        with self.assertRaisesRegex(probe.ProbeFailure, "failed_generation_cannot_pass"):
            probe.validate_windows_trial_receipt(receipt)
        receipt = self.receipt()
        receipt["checks"] = receipt["checks"][:-1]
        with self.assertRaisesRegex(probe.ProbeFailure, "missing_windows_service_evidence"):
            probe.validate_windows_trial_receipt(receipt)

    def test_trial_receipt_rejects_unmeasured_binary_or_cleanup_claims(self):
        for mutate in [lambda receipt: receipt["source_builds"]["windows"].pop("sha256"),
                       lambda receipt: receipt["source_builds"]["windows"].update(bytes=0),
                       lambda receipt: receipt["cleanup"].update(resource_group_exists=True),
                       lambda receipt: receipt["activation"].update(native_workers=True),
                       lambda receipt: receipt["model_discovery"].update(count=True)]:
            receipt = self.receipt()
            mutate(receipt)
            with self.assertRaises(probe.ProbeFailure):
                probe.validate_windows_trial_receipt(receipt)

    def test_trial_receipt_requires_actual_database_counts(self):
        receipt = self.receipt()
        receipt["checks"][-1].pop("measured")
        with self.assertRaisesRegex(probe.ProbeFailure, "measured_database_counts_required"):
            probe.validate_windows_trial_receipt(receipt)
        receipt = self.receipt()
        receipt["checks"][-1]["measured"]["expired_leases"] = False
        with self.assertRaisesRegex(probe.ProbeFailure, "invalid_measured_database_counts"):
            probe.validate_windows_trial_receipt(receipt)

    def test_trial_receipt_rejects_private_values_without_echoing_them(self):
        for private in ["https://private.invalid/signed?key=secret", "10.2.3.4", "token=DO-NOT-RETAIN",
                        "Authorization: Bearer DO-NOT-RETAIN", "Bearer DO-NOT-RETAIN", "fd00::1234",
                        "observed [2001:db8::42]", "::1", "Proxy-Authorization: Basic REDACT-ME"]:
            receipt = self.receipt()
            receipt["limitations"].append(private)
            with self.assertRaisesRegex(probe.ProbeFailure, "receipt_contains_private_value") as error:
                probe.validate_windows_trial_receipt(receipt)
            self.assertNotIn(private, str(error.exception))

    def test_trial_receipt_rejects_unstructured_provider_bodies_and_headers(self):
        for key, value in [("response_body", "plain provider diagnostic with private content"),
                           ("provider_body", {"code": "unavailable"}),
                           ("headers", {"Authorization": "DO-NOT-RETAIN"}),
                           ("reason", "raw provider prose must not be copied"),
                           ("detail", '{"provider":"raw response"}'),
                           ("detail", "provider line one\nprovider line two")]:
            receipt = self.receipt()
            receipt["checks"][1][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(probe.ProbeFailure, "receipt_contains_private_value"):
                probe.validate_windows_trial_receipt(receipt)

    def test_trial_receipt_rejects_malformed_gate_and_enum_types_without_reflection(self):
        canary = "malformed-value-canary"
        mutations = [
            (lambda item: item["source_builds"].update(gates={}), "build_gates_required"),
            (lambda item: item["source_builds"].update(gates=[[canary]]), "build_gate_must_be_object"),
            (lambda item: item["source_builds"]["gates"][0].update(gate=[canary]), "build_gate_name_required"),
            (lambda item: item["source_builds"]["gates"][0].update(gate={"value": canary}), "build_gate_name_required"),
            (lambda item: item["source_builds"]["gates"][0].update(status=[canary]), "invalid_build_gate_status"),
            (lambda item: item["source_builds"]["gates"][0].update(status=canary), "invalid_build_gate_status"),
            (lambda item: item["checks"][0].update(status=[canary]), "invalid_check_status"),
            (lambda item: item["checks"][0].update(evidence_kind=[canary]), "invalid_evidence_kind"),
            (lambda item: item["checks"][0].update(real_generation=[canary]), "invalid_real_generation_status"),
        ]
        for mutate, code in mutations:
            receipt = self.complete_receipt()
            mutate(receipt)
            with self.subTest(code=code):
                with self.assertRaises(probe.ProbeFailure) as error:
                    probe.windows_trial_markdown(receipt)
                self.assertEqual(str(error.exception), code)
                self.assertNotIn(canary, str(error.exception))

    def complete_receipt(self):
        receipt = self.receipt()
        receipt["checks"][1].update(status="PASS", real_generation="PASS")
        receipt["checks"].extend({"check": name, "status": "PASS", "evidence_kind": "native-service"}
                                 for name in sorted(probe.MANDATORY_TRIAL_CHECKS))
        receipt["source_builds"]["gates"] = [{"gate": name, "status": "PASS"}
                                             for name in ("rust_full_suite", "linux_build", "windows_build")]
        receipt["probe_runs"]["endpoints"] = [
            {"modality": modality, "evidence_kind": kind, "status": "PASS"}
            for kind in ("fixture", "external-api") for modality in ("text", "embedding", "image", "video", "audio")]
        receipt["probe_runs"]["recovery"] = [{"check": "windows_prelogin_reboot", "status": "PASS"}]
        receipt["activation"].update(linux_sha256="c" * 64, windows_sha256="d" * 64)
        receipt["cleanup"].update(
            deletion_checked_at="2026-12-06T01:00:00Z",
            ttl={"preprovision_deletion_timer_verified": True, "vm_shutdown_fallback_verified": True,
                 "ttl_seconds": 18000, "timer_activated_at": "2026-12-05T23:00:00Z",
                 "provision_started_at": "2026-12-05T23:01:00Z"})
        receipt["times"].update(started_at="2026-12-05T23:00:00Z")
        return receipt

    def test_incomplete_trial_with_nominal_pass_labels_never_reports_pass(self):
        receipt = self.receipt()
        receipt["checks"][1].update(status="PASS", real_generation="PASS")
        receipt["activation"].update(native_workers=0, standalone_fixture_disabled=False,
                                     native_startup_owns_fixture=False)
        receipt["times"] = {}
        report = probe.windows_trial_markdown(receipt)
        self.assertIn("**INCOMPLETE**", report)
        self.assertNotIn("**PASS**", report)
        self.assertIn("receipt records 0 native workers", report)
        for missing in ("activation_exactly_two_native_workers", "gate_rust_full_suite",
                        "endpoint_fixture_image", "recovery_probe_receipts", "ttl_18000_seconds",
                        "timestamp_started_at", "check_live_duplicate_operation_safety"):
            self.assertIn(missing, report)

    def test_complete_trial_requires_all_facts_and_preserves_failed_receipts(self):
        receipt = self.complete_receipt()
        self.assertEqual(probe.windows_trial_missing_requirements(receipt), [])
        self.assertIn("**PASS**", probe.windows_trial_markdown(receipt))
        mutations = [lambda item: item["activation"].update(native_workers=1),
                     lambda item: item["activation"].update(windows_sha256="a" * 64),
                     lambda item: item["source_builds"].update(gates=[]),
                     lambda item: item["probe_runs"].update(endpoints=[]),
                     lambda item: item["probe_runs"].update(recovery=[]),
                     lambda item: item["cleanup"].update(ttl={}),
                     lambda item: item["cleanup"]["ttl"].update(timer_activated_at="2026-12-05T23:02:00Z"),
                     lambda item: item["times"].update(completed_at="not-a-timestamp")]
        for mutate in mutations:
            receipt = self.complete_receipt()
            mutate(receipt)
            self.assertIn("**INCOMPLETE**", probe.windows_trial_markdown(receipt))
        receipt = self.receipt()
        receipt["checks"][1]["status"] = "FAIL"
        self.assertIn("**FAIL**", probe.windows_trial_markdown(receipt))

    def status_records(self, receipt):
        return {"checks": receipt["checks"], "gates": receipt["source_builds"]["gates"],
                "endpoints": receipt["probe_runs"]["endpoints"],
                "recovery": receipt["probe_runs"]["recovery"]}

    def video_excluded_receipt(self):
        receipt = self.complete_receipt()
        receipt["scope"] = {"video_generation": "excluded_by_user"}
        receipt["probe_runs"]["endpoints"] = [
            item for item in receipt["probe_runs"]["endpoints"] if item["modality"] != "video"]
        return receipt

    def test_trial_aggregate_preserves_failed_attempts_in_every_status_group_and_order(self):
        for group in ("checks", "gates", "endpoints", "recovery"):
            for failed_first in (False, True):
                with self.subTest(group=group, failed_first=failed_first):
                    receipt = self.complete_receipt()
                    records = self.status_records(receipt)[group]
                    failed = dict(records[0], status="FAIL")
                    records.insert(0 if failed_first else len(records), failed)
                    report = probe.windows_trial_markdown(receipt)
                    self.assertIn("Overall recorded acceptance: **FAIL**.", report)
                    self.assertIn("FAIL", json.dumps(receipt))

    def test_trial_aggregate_preserves_incomplete_statuses_in_every_status_group(self):
        for group in ("checks", "gates", "endpoints", "recovery"):
            for status in ("UNSUPPORTED", "UNVERIFIED"):
                with self.subTest(group=group, status=status):
                    receipt = self.complete_receipt()
                    records = self.status_records(receipt)[group]
                    records.append(dict(records[0], status=status))
                    self.assertIn("Overall recorded acceptance: **INCOMPLETE**.",
                                  probe.windows_trial_markdown(receipt))

    def test_trial_aggregate_failure_precedes_missing_and_incomplete_facts(self):
        for group in ("checks", "gates", "endpoints", "recovery"):
            with self.subTest(group=group):
                receipt = self.complete_receipt()
                records = self.status_records(receipt)[group]
                records.extend([dict(records[0], status="UNVERIFIED"),
                                dict(records[0], status="FAIL")])
                receipt["times"] = {}
                self.assertIn("Overall recorded acceptance: **FAIL**.",
                              probe.windows_trial_markdown(receipt))

    def test_trial_receipt_rejects_malformed_endpoint_and_recovery_records_without_reflection(self):
        canary = "malformed-value-canary"
        for group, field, code in [
            ("endpoints", None, "endpoint_probe_must_be_object"),
            ("endpoints", "modality", "invalid_endpoint_modality"),
            ("endpoints", "evidence_kind", "invalid_endpoint_evidence_kind"),
            ("endpoints", "status", "invalid_endpoint_status"),
            ("recovery", None, "recovery_probe_must_be_object"),
            ("recovery", "check", "recovery_check_name_required"),
            ("recovery", "status", "invalid_recovery_status"),
        ]:
            for value in (None, "", canary, [canary], {"value": canary}, True, 7):
                if group == "recovery" and field == "check" and value == canary:
                    continue
                with self.subTest(group=group, field=field, value=value):
                    receipt = self.complete_receipt()
                    if field is None:
                        receipt["probe_runs"][group].append(value)
                    else:
                        receipt["probe_runs"][group][0][field] = value
                    with self.assertRaises(probe.ProbeFailure) as error:
                        probe.windows_trial_markdown(receipt)
                    expected = code
                    if field is None and isinstance(value, dict):
                        expected = "invalid_endpoint_modality" if group == "endpoints" else "recovery_check_name_required"
                    self.assertEqual(str(error.exception), expected)
                    self.assertNotIn(canary, str(error.exception))
        for field, value in (("modality", "vision"), ("evidence_kind", "rust")):
            receipt = self.complete_receipt()
            receipt["probe_runs"]["endpoints"][0][field] = value
            with self.assertRaises(probe.ProbeFailure):
                probe.validate_windows_trial_receipt(receipt)

    def test_trial_receipt_validates_generation_markers_without_false_pass(self):
        for group in ("checks", "endpoints", "recovery"):
            for value in (None, "", "malformed-value-canary", ["FAIL"], {"status": "FAIL"}, True):
                with self.subTest(group=group, value=value):
                    receipt = self.complete_receipt()
                    self.status_records(receipt)[group][0]["real_generation"] = value
                    with self.assertRaises(probe.ProbeFailure) as error:
                        probe.windows_trial_markdown(receipt)
                    self.assertEqual(str(error.exception), "invalid_real_generation_status")
            for status in ("FAIL", "UNSUPPORTED", "UNVERIFIED"):
                with self.subTest(group=group, generation=status):
                    receipt = self.complete_receipt()
                    self.status_records(receipt)[group][0]["real_generation"] = status
                    with self.assertRaisesRegex(probe.ProbeFailure, "failed_generation_cannot_pass"):
                        probe.windows_trial_markdown(receipt)

    def test_video_excluded_trial_can_pass_with_four_modalities_and_explicit_report_scope(self):
        receipt = self.video_excluded_receipt()
        self.assertIs(probe.validate_windows_trial_receipt(receipt), receipt)
        self.assertEqual(probe.windows_trial_missing_requirements(receipt), [])
        report = probe.windows_trial_markdown(receipt)
        self.assertIn("Overall recorded acceptance: **PASS**.", report)
        self.assertIn("Video generation was excluded by the user", report)
        self.assertIn("not accepted or tested by this scoped result", report)
        self.assertNotIn("0 requests", report)
        self.assertNotIn("0 jobs", report)

    def test_absent_scope_still_requires_both_video_layers(self):
        receipt = self.video_excluded_receipt()
        del receipt["scope"]
        self.assertEqual(probe.windows_trial_missing_requirements(receipt),
                         ["endpoint_fixture_video", "endpoint_external-api_video"])
        self.assertIn("Overall recorded acceptance: **INCOMPLETE**.", probe.windows_trial_markdown(receipt))

    def test_video_exclusion_preserves_every_other_required_fact(self):
        for kind in ("fixture", "external-api"):
            for modality in ("text", "embedding", "image", "audio"):
                with self.subTest(kind=kind, modality=modality):
                    receipt = self.video_excluded_receipt()
                    receipt["probe_runs"]["endpoints"] = [
                        item for item in receipt["probe_runs"]["endpoints"]
                        if (item["evidence_kind"], item["modality"]) != (kind, modality)]
                    self.assertEqual(probe.windows_trial_missing_requirements(receipt),
                                     ["endpoint_" + kind + "_" + modality])
                    self.assertIn("**INCOMPLETE**", probe.windows_trial_markdown(receipt))
        for mutate, missing in [
            (lambda item: item["checks"].pop(), "check_windows_prelogin_reboot"),
            (lambda item: item["activation"].update(native_workers=1), "activation_exactly_two_native_workers"),
            (lambda item: item["activation"].pop("windows_sha256"), "activated_windows_binary_identity"),
            (lambda item: item["source_builds"].update(gates=[]), "gate_windows_build"),
            (lambda item: item["probe_runs"].update(recovery=[]), "recovery_probe_receipts"),
            (lambda item: item["cleanup"].update(ttl={}), "ttl_18000_seconds"),
            (lambda item: item["cleanup"].pop("deletion_checked_at"), "timestamp_deletion_checked_at"),
            (lambda item: item.update(times={}), "timestamp_started_at"),
        ]:
            with self.subTest(missing=missing):
                receipt = self.video_excluded_receipt()
                mutate(receipt)
                self.assertIn(missing, probe.windows_trial_missing_requirements(receipt))
                self.assertIn("**INCOMPLETE**", probe.windows_trial_markdown(receipt))

    def test_trial_receipt_rejects_unknown_or_malformed_scope_without_reflection(self):
        for scope in (None, [], "malformed-value-canary", {},
                      {"video_generation": "malformed-value-canary"},
                      {"video_generation": ["excluded_by_user"]},
                      {"image_generation": "excluded_by_user"},
                      {"video_generation": "excluded_by_user", "audio_generation": "excluded_by_user"}):
            with self.subTest(scope=scope):
                receipt = self.complete_receipt()
                receipt["scope"] = scope
                with self.assertRaises(probe.ProbeFailure) as error:
                    probe.windows_trial_markdown(receipt)
                self.assertEqual(str(error.exception), "invalid_trial_scope")

    def test_excluded_video_preserves_conflicting_execution_and_failure_precedence(self):
        for kind in ("fixture", "external-api"):
            for status, overall in (("PASS", "INCOMPLETE"), ("FAIL", "FAIL"),
                                    ("UNSUPPORTED", "INCOMPLETE"), ("UNVERIFIED", "INCOMPLETE")):
                with self.subTest(kind=kind, status=status):
                    receipt = self.video_excluded_receipt()
                    receipt["probe_runs"]["endpoints"].append(
                        {"modality": "video", "evidence_kind": kind, "status": status})
                    missing = probe.windows_trial_missing_requirements(receipt)
                    self.assertEqual("scope_video_generation_conflict" in missing, status != "UNVERIFIED")
                    self.assertIn("Overall recorded acceptance: **" + overall + "**.",
                                  probe.windows_trial_markdown(receipt))
                    receipt["probe_runs"]["recovery"].append({"check": "retained_attempt", "status": "FAIL"})
                    self.assertIn("Overall recorded acceptance: **FAIL**.", probe.windows_trial_markdown(receipt))

    def test_failed_probe_report_retains_redacted_evidence_and_never_overwrites_history(self):
        receipt = self.video_excluded_receipt()
        receipt["probe_runs"]["endpoints"].append(
            {"modality": "image", "evidence_kind": "external-api", "status": "FAIL",
             "http": 503, "reason": "upstream_unavailable", "attempt_count": 1})
        receipt["probe_runs"]["recovery"][0]["duration_seconds"] = 30
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory, "receipt.json")
            source.write_text(json.dumps(receipt))
            source_bytes = source.read_bytes()
            prefix = str(Path(directory, "scoped-trial"))
            probe.write_windows_trial_report(str(source), prefix)
            self.assertEqual(json.loads(Path(prefix + ".json").read_text()), receipt)
            self.assertEqual(source.read_bytes(), source_bytes)
            report = Path(prefix + ".md").read_text()
            self.assertIn("Overall recorded acceptance: **FAIL**.", report)
            self.assertIn("upstream_unavailable", report)
            self.assertIn('"duration_seconds": 30', report)
            for extension in (".json", ".md"):
                historical_prefix = str(Path(directory, "historical" + extension))
                historical = Path(historical_prefix + extension)
                historical.write_text("historical-failed-receipt")
                with self.assertRaisesRegex(probe.ProbeFailure, "report_already_exists"):
                    probe.write_windows_trial_report(str(source), historical_prefix)
                self.assertEqual(historical.read_text(), "historical-failed-receipt")
                other_extension = ".md" if extension == ".json" else ".json"
                self.assertFalse(Path(historical_prefix + other_extension).exists())
        for group in ("endpoints", "recovery"):
            receipt = self.complete_receipt()
            receipt["probe_runs"][group][0]["detail"] = "https://private.invalid/REDACT-ME"
            with self.assertRaisesRegex(probe.ProbeFailure, "receipt_contains_private_value"):
                probe.windows_trial_markdown(receipt)

    def test_trial_report_creation_is_exclusive_and_preserves_original_receipt(self):
        receipt = self.receipt()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory, "receipt.json")
            source.write_text(json.dumps(receipt))
            prefix = str(Path(directory, "trial-2026-12-06"))
            probe.write_windows_trial_report(str(source), prefix)
            self.assertEqual(json.loads(Path(prefix + ".json").read_text()), receipt)
            with self.assertRaisesRegex(probe.ProbeFailure, "report_already_exists"):
                probe.write_windows_trial_report(str(source), prefix)

    def test_embedding_requires_exact_identity_nonempty_finite_values(self):
        acceptance = self.acceptance()
        valid = {"model": acceptance.model, "data": [{"index": 0, "embedding": [0.1, -0.2]}]}
        with patch.object(acceptance.client, "json", return_value=valid):
            self.assertEqual(acceptance.embedding()["value_count"], 2)
        for invalid in [dict(valid, model="cluster/other@1"), dict(valid, data=[]),
                        dict(valid, data=[{"index": 0, "embedding": []}]),
                        dict(valid, data=[{"index": 0, "embedding": [float("nan")]}]),
                        dict(valid, data=[{"index": 0, "embedding": [True]}]),
                        dict(valid, data=[{"index": 0, "embedding": [0.0] * 8193}])]:
            with self.subTest(invalid=str(invalid)[:100]), patch.object(
                acceptance.client, "json", return_value=invalid
            ), self.assertRaises(probe.ProbeFailure):
                acceptance.embedding()

    def test_nonstream_rejects_empty_completion_choices(self):
        acceptance = self.acceptance()
        for content in [None, "", " ", 7]:
            with patch.object(acceptance.client, "json", return_value={
                "model": acceptance.model, "choices": [{"message": {"content": content}}]
            }), self.assertRaises(probe.ProbeFailure):
                acceptance.nonstream()

    def test_media_probe_uses_actual_gateway_paths_and_video_poll_contract(self):
        acceptance = self.acceptance()
        reference = {"data": [{"url": "/v1/media/asset-1"}]}
        handle = {"id": "forest-job-1", "model": acceptance.model, "status": "queued"}
        completed = {**handle, "status": "completed", "result": reference}
        with patch.object(acceptance.client, "json", side_effect=[handle, completed]) as request, patch.object(
            acceptance.client, "artifact", return_value=(b"video", "video/mp4")
        ), patch.object(probe, "validate_media_artifact", return_value={"decoded": True}):
            self.assertTrue(acceptance.media("video", set(), "/decoder", "a" * 64)["owner_scoped"])
        self.assertEqual(request.call_args_list[0].args[:2], ("POST", "/v1/videos/generations"))
        self.assertEqual(request.call_args_list[1].args, ("GET", "/v1/videos/forest-job-1"))

    def test_media_probe_rejects_changed_video_identity_or_failed_poll(self):
        acceptance = self.acceptance()
        handle = {"id": "forest-job-1", "model": acceptance.model, "status": "queued"}
        for poll in [{**handle, "id": "forest-job-2"}, {**handle, "status": "failed"},
                     {**handle, "status": "provider-custom"}]:
            with patch.object(acceptance.client, "json", side_effect=[handle, poll]), self.assertRaises(probe.ProbeFailure):
                acceptance.media("video", set(), "/decoder", "a" * 64)

    def test_video_timeout_cleanup_cancels_the_owned_underlying_job(self):
        acceptance = self.acceptance()
        handle = {"id": "forest-job-1", "model": acceptance.model, "status": "queued"}
        with patch.object(acceptance.client, "json", side_effect=[handle, {"status": "RUNNING"}, {}]) as request:
            with patch.object(probe.time, "monotonic", side_effect=[0, 2]), self.assertRaisesRegex(
                probe.ProbeFailure, "video_poll_timeout"
            ):
                acceptance.media("video", set(), "/decoder", "a" * 64)
            self.assertEqual(acceptance.owned_jobs, {"job-1"})
            acceptance.cleanup()
        self.assertEqual(request.call_args_list[-2].args, ("GET", "/v1/jobs/job-1"))
        self.assertEqual(request.call_args_list[-1].args, ("POST", "/v1/jobs/job-1/cancel"))

    def test_video_poll_failure_cleanup_retains_job_ownership(self):
        acceptance = self.acceptance()
        handle = {"id": "forest-job-1", "model": acceptance.model, "status": "queued"}
        with patch.object(acceptance.client, "json", side_effect=[handle, {**handle, "id": "forest-other"},
                                                               {"status": "RUNNING"}, {}]) as request:
            with self.assertRaisesRegex(probe.ProbeFailure, "video_poll_identity_mismatch"):
                acceptance.media("video", set(), "/decoder", "a" * 64)
            acceptance.cleanup()
        self.assertEqual(request.call_args_list[-1].args, ("POST", "/v1/jobs/job-1/cancel"))

    def test_artifact_requires_scoped_reference_and_matching_allowlisted_redirect(self):
        client = self.client()
        for path in ["https://private.invalid/artifact", "/v1/media/../admin", "//storage.invalid/file"]:
            with self.assertRaisesRegex(probe.ProbeFailure, "owner_scoped_artifact_required"):
                client.artifact(path, set())
        with patch.object(client, "request", return_value=(307, {"Location": "https://storage.invalid/file"},
                                                           b'{"url":"https://storage.invalid/file","bytes":1}')):
            with self.assertRaisesRegex(probe.ProbeFailure, "artifact_origin_not_approved"):
                client.artifact("/v1/media/asset-1", set())

    def test_signed_artifact_redirect_never_forwards_gateway_or_admin_auth(self):
        client = self.client()
        location = self.url + "/artifact?signature=private"
        Handler.requests.clear()
        with patch.object(client, "request", return_value=(307, {"Location": location},
                          json.dumps({"url": location, "bytes": 1}).encode())):
            payload, content_type = client.artifact("/v1/media/asset-1", {self.url})
        self.assertEqual(content_type, "image/png")
        self.assertEqual(len(payload), 1)
        self.assertEqual(Handler.requests, [("/artifact?signature=private", None)])
        location = self.url + "/redirect"
        Handler.requests.clear()
        with patch.object(client, "request", return_value=(307, {"Location": location},
                          json.dumps({"url": location, "bytes": 1}).encode())):
            with self.assertRaisesRegex(probe.ProbeFailure, "artifact_transport_or_redirect_failure"):
                client.artifact("/v1/media/asset-1", {self.url})
        self.assertEqual(Handler.requests, [("/redirect", None)])

    def test_actual_pinned_decoder_rejects_signature_only_and_decodes_real_wave(self):
        decoder = shutil.which("ffmpeg")
        if decoder is None:
            self.skipTest("ffmpeg is not installed; controller must supply a pinned decoder for native evidence")
        decoder_hash = hashlib.sha256(Path(decoder).read_bytes()).hexdigest()
        stream = io.BytesIO()
        with wave.open(stream, "wb") as output:
            output.setnchannels(1)
            output.setsampwidth(2)
            output.setframerate(8000)
            output.writeframes(b"\0\0" * 800)
        result = probe.validate_media_artifact(stream.getvalue(), "audio/wav", decoder, decoder_hash)
        self.assertTrue(result["decoded"])
        with self.assertRaisesRegex(probe.ProbeFailure, "media_decode_failed"):
            probe.validate_media_artifact(b"RIFF\x04\0\0\0WAVE", "audio/wav", decoder, decoder_hash)
        with self.assertRaisesRegex(probe.ProbeFailure, "decoder_hash_mismatch"):
            probe.validate_media_artifact(stream.getvalue(), "audio/wav", decoder, "0" * 64)

    def test_pinned_decoder_accepts_mp3_and_rejects_signature_only_audio(self):
        decoder = shutil.which("ffmpeg")
        if decoder is None:
            self.skipTest("ffmpeg is not installed; controller must supply a pinned decoder for native evidence")
        decoder_hash = hashlib.sha256(Path(decoder).read_bytes()).hexdigest()
        encoded = subprocess.run(
            [decoder, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=8000:cl=mono",
             "-t", "0.1", "-f", "mp3", "pipe:1"], capture_output=True, timeout=10, check=True,
        ).stdout
        for media_type in ("audio/mpeg", "audio/mp3; charset=binary"):
            result = probe.validate_media_artifact(encoded, media_type, decoder, decoder_hash)
            self.assertTrue(result["decoded"])
        with self.assertRaisesRegex(probe.ProbeFailure, "invalid_media_encoding"):
            probe.validate_media_artifact(b"ID3signature-only", "audio/mpeg", decoder, decoder_hash)

    def test_mp3_gate_rejects_real_mp2_with_or_without_id3_prefix(self):
        decoder = shutil.which("ffmpeg")
        if decoder is None:
            self.skipTest("ffmpeg is not installed; controller must supply a pinned decoder for native evidence")
        decoder_hash = hashlib.sha256(Path(decoder).read_bytes()).hexdigest()
        encoded = subprocess.run(
            [decoder, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=44100:cl=mono",
             "-t", "0.1", "-c:a", "mp2", "-f", "mp2", "pipe:1"],
            capture_output=True, timeout=10, check=True,
        ).stdout
        for payload in (encoded, b"ID3\x04\0\0\0\0\0\0" + encoded):
            for media_type in ("audio/mpeg", "audio/mp3"):
                with self.subTest(media_type=media_type, tagged=payload.startswith(b"ID3")):
                    with self.assertRaisesRegex(probe.ProbeFailure, "invalid_media_encoding"):
                        probe.validate_media_artifact(payload, media_type, decoder, decoder_hash)

    def test_audio_probe_preserves_wav_and_allows_explicit_or_default_mp3(self):
        acceptance = self.acceptance()
        for audio_format, expected_format, media_type in [
            ("wav", "wav", "audio/wav"), ("mp3", "mp3", "audio/mpeg"),
            ("default", None, "audio/mpeg"),
        ]:
            with self.subTest(audio_format=audio_format), patch.object(
                acceptance.client, "request", return_value=(200, {"Content-Type": media_type}, b"audio")
            ) as request, patch.object(probe, "validate_media_artifact", return_value={"decoded": True}):
                acceptance.media("audio", set(), "/decoder", "a" * 64, audio_format=audio_format)
                body = request.call_args.args[2]
                self.assertEqual(body["model"], "cluster/test@v1")
                self.assertEqual(body.get("response_format"), expected_format)
                if expected_format is None:
                    self.assertNotIn("response_format", body)
        with patch.object(acceptance.client, "request", return_value=(200, {"Content-Type": "audio/wav"}, b"audio")):
            with self.assertRaisesRegex(probe.ProbeFailure, "audio_format_mismatch"):
                acceptance.media("audio", set(), "/decoder", "a" * 64, audio_format="default")


if __name__ == "__main__":
    unittest.main()
