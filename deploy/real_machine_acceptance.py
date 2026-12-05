#!/usr/bin/env python3
"""Run bounded Forest HTTP acceptance probes without retaining response content."""

import argparse
import hashlib
import ipaddress
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone


MAX_BYTES = 2 * 1024 * 1024
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED"}
STATUSES = TERMINAL | {"QUEUED", "RESERVED", "RUNNING", "INTERRUPTED"}


class ProbeFailure(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise ProbeFailure(reason)


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()[:16]


def master_url(value):
    try:
        parsed = urllib.parse.urlsplit(value)
        hostname = parsed.hostname
        parsed.port
    except ValueError:
        raise ProbeFailure("invalid_master_url") from None
    require(bool(hostname), "invalid_master_url")
    require("@" not in parsed.netloc, "invalid_master_url")
    require(not parsed.query and not parsed.fragment, "invalid_master_url")
    require(parsed.path in {"", "/"}, "master_url_must_be_origin")
    require(not any(character.isspace() or character == "\\" for character in value),
            "invalid_master_url")
    try:
        loopback = ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        loopback = False
    require(parsed.scheme == "https" or (parsed.scheme == "http" and loopback),
            "verified_https_required_except_literal_loopback")
    return value.rstrip("/")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


class Client:
    def __init__(self, url, gateway_key, admin_token, timeout):
        self.url = master_url(url)
        self.tokens = {"gateway": gateway_key, "admin": admin_token}
        self.timeout = timeout
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPSHandler(context=ssl.create_default_context()),
            NoRedirect(),
        )

    def request(self, method, path, body=None, auth="gateway", headers=None):
        request_headers = {"Accept": "application/json"}
        if auth:
            request_headers["Authorization"] = "Bearer " + self.tokens[auth]
        if headers:
            request_headers.update(headers)
        encoded = None
        if body is not None:
            encoded = json.dumps(body, separators=(",", ":")).encode()
            request_headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            self.url + path, data=encoded, headers=request_headers, method=method
        )
        try:
            response = self.opener.open(request, timeout=self.timeout)
        except urllib.error.HTTPError as error:
            response = error
        except (urllib.error.URLError, TimeoutError, OSError):
            raise ProbeFailure("transport_or_tls_failure") from None
        try:
            with response:
                payload = response.read(MAX_BYTES + 1)
                require(len(payload) <= MAX_BYTES, "response_exceeds_byte_limit")
                return response.status, dict(response.headers), payload
        except (TimeoutError, OSError):
            raise ProbeFailure("response_read_timeout_or_failure") from None

    def json(self, method, path, body=None, expected=200, auth="gateway"):
        status, _, payload = self.request(method, path, body, auth)
        require(status == expected, "unexpected_http_status_" + str(status))
        try:
            value = json.loads(payload)
        except (ValueError, UnicodeError):
            raise ProbeFailure("invalid_json_response") from None
        require(isinstance(value, dict), "expected_json_object")
        return value


def sse_events(payload):
    require(len(payload) <= MAX_BYTES, "stream_exceeds_byte_limit")
    try:
        text = payload.decode("utf-8-sig")
    except UnicodeError:
        raise ProbeFailure("invalid_stream_utf8") from None
    events = []
    current = {"event": "message", "id": None, "data": []}
    for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        require(len(line.encode()) <= 32768, "stream_line_exceeds_byte_limit")
        if not line:
            if current["data"]:
                events.append({**current, "data": "\n".join(current["data"])})
            current = {"event": "message", "id": None, "data": []}
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if field == "data":
            current["data"].append(value)
        elif field in {"event", "id"}:
            current[field] = value
    require(not current["data"], "stream_ended_before_event_boundary")
    return events


def durable_events(payload):
    events = []
    previous_id = 0
    for event in sse_events(payload):
        identifier = event["id"]
        require(isinstance(identifier, str) and bool(re.fullmatch(r"[1-9][0-9]{0,18}", identifier)),
                "invalid_durable_event_id")
        identifier = int(identifier)
        require(previous_id < identifier <= 2 ** 63 - 1, "invalid_durable_event_order")
        previous_id = identifier
        require(event["event"] in {"status", "token", "progress", "reset", "complete", "error"},
                "invalid_durable_event_type")
        try:
            data = json.loads(event["data"])
        except ValueError:
            raise ProbeFailure("invalid_durable_event_json") from None
        require(isinstance(data, dict), "invalid_durable_event_data")
        if event["event"] == "status":
            require(data.get("status") in STATUSES, "invalid_durable_event_status")
        events.append({"id": identifier, "event": event["event"], "data": data})
    return events


class Acceptance:
    def __init__(self, client, model, evidence_kind, timeout, expected_workers, prompt):
        require(bool(re.fullmatch(r"cluster/[A-Za-z0-9_.-]+@[A-Za-z0-9_.-]+", model)),
                "exact_cluster_model_required")
        self.client = client
        self.model = model
        self.model_id, self.version = model.removeprefix("cluster/").rsplit("@", 1)
        self.timeout = timeout
        self.expected_workers = expected_workers
        self.prompt = prompt
        self.owned_jobs = set()
        self.report = {
            "format": "forest-http-acceptance-v1",
            "started_at": datetime.now(timezone.utc).isoformat(),
            "evidence_kind": evidence_kind,
            "model_ref": digest(model),
            "scope": "HTTP probes only; no hardware or production certification",
            "checks": [],
        }

    def check(self, name, action):
        started = time.monotonic()
        try:
            details = action() or {}
            result = {"check": name, "status": "PASS", **details}
        except ProbeFailure as error:
            result = {"check": name, "status": "FAIL", "reason": str(error)}
        except Exception:
            result = {"check": name, "status": "FAIL", "reason": "unexpected_probe_failure"}
        result["elapsed_ms"] = round((time.monotonic() - started) * 1000)
        self.report["checks"].append(result)

    def chat(self, stream=False):
        return {"model": self.model, "stream": stream, "max_tokens": 32,
                "messages": [{"role": "user", "content": self.prompt}]}

    def submit(self):
        job = self.client.json("POST", "/v1/jobs", {
            "workload": "text", "model_id": self.model_id,
            "model_version": self.version,
            "deadline_seconds": min(3600, max(1, int(self.timeout))),
            "input": self.chat(),
        }, expected=202)
        identifier = job.get("id")
        require(isinstance(identifier, str) and bool(identifier), "missing_job_id")
        self.owned_jobs.add(identifier)
        return identifier

    def job(self, identifier):
        return self.client.json("GET", "/v1/jobs/" + urllib.parse.quote(identifier, safe=""))

    def wait(self, identifiers):
        deadline = time.monotonic() + self.timeout
        jobs = {}
        while time.monotonic() < deadline:
            for identifier in identifiers:
                if jobs.get(identifier, {}).get("status") not in TERMINAL:
                    jobs[identifier] = self.job(identifier)
            if all(jobs.get(identifier, {}).get("status") in TERMINAL for identifier in identifiers):
                break
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))
        return jobs

    def job_summary(self, jobs):
        counts = {}
        workers = set()
        attempts = 0
        for job in jobs.values():
            status = job.get("status")
            status = status if status in STATUSES else "UNKNOWN"
            counts[status] = counts.get(status, 0) + 1
            for attempt in job.get("attempts", []):
                attempts += 1
                if attempt.get("status") == "SUCCEEDED" and isinstance(attempt.get("worker_id"), str):
                    workers.add(attempt["worker_id"])
        return {"job_statuses": counts, "attempt_count": attempts,
                "successful_worker_refs": sorted(digest(worker) for worker in workers)}, workers

    def smoke(self):
        self.check("ready", self.ready)
        self.check("unauthenticated_fleet_denied", self.unauthenticated)
        self.check("expected_workers_present", self.fleet)
        self.check("exact_catalogue_identity", self.catalogue)
        self.check("chat_nonstream", self.nonstream)
        self.check("chat_sse", self.stream)
        self.check("messages_translation", self.messages)
        self.check("responses_translation", self.responses)
        self.check("native_events_replay", self.replay)

    def ready(self):
        result = self.client.json("GET", "/ready", auth=None)
        require(result.get("ready") is True, "readiness_not_confirmed")

    def unauthenticated(self):
        status, _, _ = self.client.request("GET", "/v1/admin/workers", auth=None)
        require(status == 401, "unexpected_http_status_" + str(status))
        return {"http_status": status}

    def fleet(self):
        fleet = self.client.json("GET", "/v1/admin/workers", auth="admin").get("workers", [])
        present = {worker.get("id") for worker in fleet}
        require(self.expected_workers.issubset(present), "expected_worker_missing")
        return {"worker_count": len(fleet), "expected_count": len(self.expected_workers)}

    def catalogue(self):
        models = self.client.json("GET", "/v1/models").get("data", [])
        require(any(model.get("id") == self.model for model in models), "exact_model_missing")

    def nonstream(self):
        result = self.client.json("POST", "/v1/chat/completions", self.chat())
        require(result.get("model") == self.model, "completion_model_mismatch")
        require(bool(result.get("choices")), "missing_completion_choices")

    def stream(self):
        status, headers, payload = self.client.request("POST", "/v1/chat/completions", self.chat(True))
        require(status == 200, "unexpected_http_status_" + str(status))
        content_type = next((value for name, value in headers.items() if name.lower() == "content-type"), "")
        require(content_type.startswith("text/event-stream"), "expected_event_stream")
        events = sse_events(payload)
        require(bool(events) and events[-1]["data"] == "[DONE]", "missing_stream_success_terminator")
        chunks = 0
        useful_text = False
        finished = False
        for event in events[:-1]:
            require(event["event"] not in {"error", "reset"}, "stream_error_or_reset")
            require(event["data"] != "[DONE]", "premature_stream_terminator")
            try:
                value = json.loads(event["data"])
            except ValueError:
                raise ProbeFailure("invalid_stream_json") from None
            require(isinstance(value, dict) and "error" not in value, "stream_error_payload")
            require(value.get("model") == self.model, "stream_model_mismatch")
            require(value.get("object") == "chat.completion.chunk", "invalid_stream_chunk_object")
            choices = value.get("choices")
            require(isinstance(choices, list) and len(choices) == 1, "invalid_stream_choices")
            choice = choices[0]
            require(isinstance(choice, dict) and type(choice.get("index")) is int
                    and choice["index"] == 0, "invalid_stream_choice_index")
            delta = choice.get("delta")
            require(isinstance(delta, dict), "invalid_stream_delta")
            content = delta.get("content")
            require(content is None or isinstance(content, str), "invalid_stream_text")
            require(not finished, "stream_chunk_after_finish")
            useful_text = useful_text or (isinstance(content, str) and bool(content.strip()))
            require("finish_reason" in choice, "missing_stream_finish_reason")
            reason = choice["finish_reason"]
            require(reason is None or reason in ("stop", "length"), "invalid_stream_finish_reason")
            finished = reason is not None
            chunks += 1
        require(events[-1]["event"] not in {"error", "reset"}, "stream_error_or_reset")
        require(chunks > 0, "missing_stream_chunks")
        require(useful_text, "missing_stream_text")
        require(finished, "missing_stream_finish")
        return {"json_event_count": chunks}

    def messages(self):
        body = {"model": self.model, "max_tokens": 32, "stream": False,
                "messages": [{"role": "user", "content": self.prompt}]}
        result = self.client.json("POST", "/v1/messages", body)
        require(result.get("type") == "message" and bool(result.get("content")), "invalid_messages_result")
        require(result.get("model") == self.model, "messages_model_mismatch")

    def responses(self):
        result = self.client.json("POST", "/v1/responses", {
            "model": self.model, "input": self.prompt, "max_output_tokens": 32, "stream": False,
        })
        require(result.get("object") == "response" and bool(result.get("output")), "invalid_responses_result")
        require(result.get("model") == self.model, "responses_model_mismatch")

    def replay(self):
        identifier = self.submit()
        jobs = self.wait([identifier])
        require(jobs.get(identifier, {}).get("status") == "SUCCEEDED", "replay_job_did_not_succeed")
        path = "/v1/jobs/" + urllib.parse.quote(identifier, safe="") + "/events"
        status, _, payload = self.client.request("GET", path)
        require(status == 200, "unexpected_http_status_" + str(status))
        events = durable_events(payload)
        require(len(events) >= 2, "insufficient_durable_events_for_resume")
        require(events[0]["event"] == "status" and events[0]["data"].get("status") == "QUEUED",
                "missing_initial_durable_status")
        require(events[-1]["event"] == "complete"
                and events[-1]["data"].get("status") == "SUCCEEDED"
                and isinstance(events[-1]["data"].get("result"), dict)
                and bool(events[-1]["data"]["result"]), "missing_successful_durable_completion")
        require(all(event["event"] != "complete" for event in events[:-1]),
                "durable_event_after_completion")
        cursor_index = (len(events) - 2) // 2
        cursor = events[cursor_index]["id"]
        expected_suffix = events[cursor_index + 1:]
        status, _, payload = self.client.request("GET", path, headers={"Last-Event-ID": str(cursor)})
        require(status == 200, "unexpected_http_status_" + str(status))
        replayed = durable_events(payload)
        require(bool(replayed), "missing_durable_resume_suffix")
        require(json.dumps(replayed, sort_keys=True) == json.dumps(expected_suffix, sort_keys=True),
                "durable_event_replay_mismatch")
        status, _, _ = self.client.request("GET", path, headers={"Last-Event-ID": "invalid"})
        require(status == 400, "malformed_cursor_not_rejected")
        return {"durable_event_count": len(events), "replayed_event_count": len(replayed)}

    def queue(self, count, require_distribution):
        identifiers = [self.submit() for _ in range(count)]
        jobs = self.wait(identifiers)
        summary, workers = self.job_summary(jobs)
        succeeded = len(jobs) == count and all(job.get("status") == "SUCCEEDED" for job in jobs.values())
        self.report["checks"].append({"check": "queue_completion", "status": "PASS" if succeeded else "FAIL",
                                      "submitted": count, "wait_budget_seconds": self.timeout, **summary})
        if require_distribution:
            self.report["checks"].append({
                "check": "all_expected_workers_execute", "status": "PASS" if self.expected_workers.issubset(workers) else "FAIL",
                "expected_worker_count": len(self.expected_workers), "successful_worker_count": len(workers),
            })

    def cancel(self):
        identifier = self.submit()
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            job = self.job(identifier)
            if job.get("status") == "RUNNING":
                break
            require(job.get("status") not in TERMINAL, "job_finished_before_running_observation")
            time.sleep(0.25)
        else:
            raise ProbeFailure("job_never_observed_running")
        self.client.json("POST", "/v1/jobs/" + urllib.parse.quote(identifier, safe="") + "/cancel")
        jobs = self.wait([identifier])
        require(jobs.get(identifier, {}).get("status") == "CANCELLED", "cancellation_not_terminal")
        replacement = self.submit()
        jobs = self.wait([replacement])
        require(jobs.get(replacement, {}).get("status") == "SUCCEEDED", "post_cancel_job_did_not_succeed")
        return {"cancelled_jobs": 1, "post_cancel_successes": 1,
                "limit": "Follow-up success alone does not prove the same worker slot was reused"}

    def cleanup(self):
        failed = 0
        for identifier in self.owned_jobs:
            try:
                if self.job(identifier).get("status") not in TERMINAL:
                    self.client.json("POST", "/v1/jobs/" + urllib.parse.quote(identifier, safe="") + "/cancel")
            except Exception:
                failed += 1
        self.report["checks"].append({"check": "owned_job_cleanup_requested",
                                      "status": "FAIL" if failed else "PASS", "request_failures": failed,
                                      "limit": "Cancellation requests do not prove lease cleanup acknowledgement"})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["smoke", "queue", "cancel"], default="smoke")
    parser.add_argument("--evidence-kind", choices=["external-api", "fixture"], required=True)
    parser.add_argument("--timeout", type=float, default=75)
    parser.add_argument("--jobs", type=int, default=6)
    parser.add_argument("--require-distribution", action="store_true")
    args = parser.parse_args()
    try:
        require(1 <= args.timeout <= 3600 and 1 <= args.jobs <= 32, "invalid_probe_limits")
        names = ["FOREST_MASTER_URL", "FOREST_API_KEY", "FOREST_ADMIN_TOKEN", "FOREST_MODEL",
                 "FOREST_EXPECTED_WORKERS"]
        require(all(os.environ.get(name) for name in names), "required_environment_missing")
        expected_workers = set(os.environ["FOREST_EXPECTED_WORKERS"].split(","))
        require(all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", worker) for worker in expected_workers),
                "invalid_expected_workers")
        client = Client(os.environ["FOREST_MASTER_URL"], os.environ["FOREST_API_KEY"],
                        os.environ["FOREST_ADMIN_TOKEN"], min(args.timeout, 120))
        acceptance = Acceptance(client, os.environ["FOREST_MODEL"], args.evidence_kind, args.timeout,
                                expected_workers, os.environ.get("FOREST_ACCEPTANCE_PROMPT", "Reply with a short acknowledgement."))
    except ProbeFailure as error:
        print(json.dumps({"status": "FAIL", "reason": str(error)}))
        return 2
    try:
        if args.mode == "smoke":
            acceptance.smoke()
        elif args.mode == "queue":
            acceptance.check("queue_probe", lambda: acceptance.queue(args.jobs, args.require_distribution))
        else:
            acceptance.check("cancel_running_job", acceptance.cancel)
    finally:
        acceptance.cleanup()
    acceptance.report["mode"] = args.mode
    failed = any(check["status"] == "FAIL" for check in acceptance.report["checks"])
    acceptance.report["status"] = "FAIL" if failed else "PASS"
    print(json.dumps(acceptance.report, indent=2, sort_keys=True))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
