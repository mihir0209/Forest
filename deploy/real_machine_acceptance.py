#!/usr/bin/env python3
"""Run bounded Forest HTTP acceptance probes without retaining response content."""

import argparse
import hashlib
import ipaddress
import json
import math
import os
import re
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone


MAX_BYTES = 2 * 1024 * 1024
MAX_MEDIA_BYTES = 64 * 1024 * 1024
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED"}
STATUSES = TERMINAL | {"QUEUED", "RESERVED", "RUNNING", "INTERRUPTED"}
TRIAL_RECEIPT_FORMAT = "forest-windows-trial-v1"
TRIAL_STATUSES = {"PASS", "FAIL", "UNSUPPORTED", "UNVERIFIED"}
TRIAL_EVIDENCE_KINDS = {
    "fixture", "external-api", "rust", "windows-service", "native-service",
    "native-worker", "native-command", "live-api", "local-real-subprocess-and-postgresql",
}
SHA256_RE = re.compile(r"[0-9a-f]{64}")
SOURCE_RE = re.compile(r"[0-9a-f]{7,64}")
PRIVATE_STRING_RE = re.compile(
    r"(?:https?://|wss?://|\b(?:authorization|proxy-authorization|cookie|set-cookie)\s*:|\bbearer\s+\S+|(?:^|[\s=])(token|api[_-]?key|secret|credential)\s*[:=]|\b(?:\d{1,3}\.){3}\d{1,3}\b)",
    re.IGNORECASE,
)
RAW_EVIDENCE_KEYS = {
    "authorization", "proxy_authorization", "cookie", "set_cookie", "headers",
    "body", "raw_body", "response_body", "provider_body", "provider_response",
    "raw_error", "raw_errors", "provider_error", "stderr", "stdout",
}
MANDATORY_TRIAL_CHECKS = {
    "queue_completion", "all_expected_workers_execute", "native_events_replay",
    "cancel_running_job", "artifact_ownership", "live_command_fanout",
    "live_duplicate_operation_safety", "windows_forced_kill_recovery",
    "windows_prelogin_reboot", "windows_network_reconnect", "master_restart_inflight_job",
    "postgresql_outage_recovery", "native_startup_single_child", "generated_log_rotation",
}


class ProbeFailure(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise ProbeFailure(reason)


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()[:16]


def _receipt_value_is_redacted(value):
    """Reject values that could disclose controller credentials or private endpoints."""
    if isinstance(value, str):
        if PRIVATE_STRING_RE.search(value) or len(value) > 512 or "\n" in value or "\r" in value:
            return False
        if value.lstrip().startswith(("{", "[", "<")):
            return False
        for candidate in re.findall(r"[0-9a-fA-F:.%]+", value):
            if ":" not in candidate:
                continue
            try:
                ipaddress.ip_address(candidate)
                return False
            except ValueError:
                pass
        return True
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                return False
            normalized = key.lower().replace("-", "_")
            if normalized in RAW_EVIDENCE_KEYS or normalized.startswith("raw_") or normalized.endswith("_body"):
                return False
            if normalized in {"error", "reason", "message"} and isinstance(item, str):
                if not re.fullmatch(r"[a-z][a-z0-9_.-]{0,127}", item):
                    return False
            if not _receipt_value_is_redacted(key) or not _receipt_value_is_redacted(item):
                return False
        return True
    if isinstance(value, list):
        return all(_receipt_value_is_redacted(item) for item in value)
    return True


def _require_string(value, reason):
    require(isinstance(value, str) and bool(value), reason)
    return value


def _validate_hash(value, reason):
    require(isinstance(value, str) and bool(SHA256_RE.fullmatch(value)), reason)


def _validate_real_generation(record):
    if "real_generation" in record:
        generation = record["real_generation"]
        require(isinstance(generation, str) and generation in TRIAL_STATUSES,
                "invalid_real_generation_status")
        if generation != "PASS":
            require(record["status"] != "PASS", "failed_generation_cannot_pass")


def validate_windows_trial_receipt(receipt):
    """Validate the controller's redacted Windows trial receipt.

    This deliberately validates facts and provenance only. It never upgrades a
    failed/unsupported upstream modality to a passing generation result.
    """
    require(isinstance(receipt, dict), "receipt_must_be_object")
    require(receipt.get("format") == TRIAL_RECEIPT_FORMAT, "invalid_trial_receipt_format")
    require(_receipt_value_is_redacted(receipt), "receipt_contains_private_value")
    if "scope" in receipt:
        require(receipt["scope"] == {"video_generation": "excluded_by_user"}, "invalid_trial_scope")

    builds = receipt.get("source_builds")
    require(isinstance(builds, dict), "source_builds_required")
    require(SOURCE_RE.fullmatch(_require_string(builds.get("source_commit"), "source_commit_required")),
            "invalid_source_commit")
    require(SOURCE_RE.fullmatch(_require_string(builds.get("rust_tree"), "rust_tree_required")),
            "invalid_rust_tree")
    for platform in ("linux", "windows"):
        artifact = builds.get(platform)
        require(isinstance(artifact, dict), platform + "_build_required")
        _validate_hash(artifact.get("sha256"), "invalid_" + platform + "_build_hash")
        require(type(artifact.get("bytes")) is int and artifact["bytes"] > 0,
                "invalid_" + platform + "_build_size")
    require(isinstance(builds.get("gates"), list), "build_gates_required")
    for gate in builds["gates"]:
        require(isinstance(gate, dict), "build_gate_must_be_object")
        _require_string(gate.get("gate"), "build_gate_name_required")
        status = gate.get("status")
        require(isinstance(status, str) and status in TRIAL_STATUSES, "invalid_build_gate_status")

    discovery = receipt.get("model_discovery")
    require(isinstance(discovery, dict), "model_discovery_required")
    require(type(discovery.get("count")) is int and discovery["count"] >= 0,
            "invalid_model_count")
    capabilities = discovery.get("capability_true_counts")
    require(isinstance(capabilities, dict), "capability_counts_required")
    for name, count in capabilities.items():
        _require_string(name, "invalid_capability_name")
        require(type(count) is int and count >= 0, "invalid_capability_count")
    require(isinstance(discovery.get("direct_probes"), list), "direct_probes_required")

    checks = receipt.get("checks")
    require(isinstance(checks, list) and checks, "checks_required")
    evidence_kinds = set()
    measured_counts = False
    for check in checks:
        require(isinstance(check, dict), "check_must_be_object")
        _require_string(check.get("check"), "check_name_required")
        status = check.get("status")
        require(isinstance(status, str) and status in TRIAL_STATUSES, "invalid_check_status")
        kind = check.get("evidence_kind")
        require(isinstance(kind, str) and kind in TRIAL_EVIDENCE_KINDS, "invalid_evidence_kind")
        evidence_kinds.add(kind)
        _validate_real_generation(check)
        if "measured" in check:
            require(isinstance(check["measured"], dict), "measured_facts_must_be_object")
            counts = check["measured"]
            names = {"jobs", "attempts", "events", "active_leases", "expired_leases", "fenced_sessions"}
            if names.issubset(counts):
                require(all(type(counts[name]) is int and counts[name] >= 0 for name in names),
                        "invalid_measured_database_counts")
                measured_counts = True
    require({"fixture", "external-api", "rust"}.issubset(evidence_kinds),
            "missing_separate_fixture_external_rust_evidence")
    require(bool(evidence_kinds & {"windows-service", "native-service", "native-worker"}),
            "missing_windows_service_evidence")
    require(measured_counts, "measured_database_counts_required")

    probe_runs = receipt.get("probe_runs")
    require(isinstance(probe_runs, dict), "probe_runs_required")
    require(isinstance(probe_runs.get("endpoints"), list), "endpoint_probe_runs_required")
    require(isinstance(probe_runs.get("recovery"), list), "recovery_probe_runs_required")
    for endpoint in probe_runs["endpoints"]:
        require(isinstance(endpoint, dict), "endpoint_probe_must_be_object")
        modality = endpoint.get("modality")
        require(isinstance(modality, str) and modality in {"text", "embedding", "image", "video", "audio"},
                "invalid_endpoint_modality")
        kind = endpoint.get("evidence_kind")
        require(isinstance(kind, str) and kind in {"fixture", "external-api"}, "invalid_endpoint_evidence_kind")
        status = endpoint.get("status")
        require(isinstance(status, str) and status in TRIAL_STATUSES, "invalid_endpoint_status")
        _validate_real_generation(endpoint)
    for recovery in probe_runs["recovery"]:
        require(isinstance(recovery, dict), "recovery_probe_must_be_object")
        _require_string(recovery.get("check"), "recovery_check_name_required")
        status = recovery.get("status")
        require(isinstance(status, str) and status in TRIAL_STATUSES, "invalid_recovery_status")
        _validate_real_generation(recovery)

    activation = receipt.get("activation")
    require(isinstance(activation, dict), "activation_required")
    require(type(activation.get("native_workers")) is int and activation["native_workers"] >= 0,
            "invalid_native_worker_count")
    for name in ("standalone_fixture_disabled", "native_startup_owns_fixture"):
        require(type(activation.get(name)) is bool, "invalid_activation_" + name)
    cleanup = receipt.get("cleanup")
    require(isinstance(cleanup, dict), "cleanup_required")
    require(cleanup.get("resource_group_exists") is False, "resource_group_not_deleted")
    require(isinstance(receipt.get("limitations"), list), "limitations_required")
    require(isinstance(receipt.get("times"), dict), "times_required")
    return receipt


def windows_trial_missing_requirements(receipt):
    """Keep absent or unsuccessful mandatory evidence from becoming acceptance PASS."""
    missing = []
    activation = receipt["activation"]
    if activation["native_workers"] != 2:
        missing.append("activation_exactly_two_native_workers")
    for name in ("standalone_fixture_disabled", "native_startup_owns_fixture"):
        if activation[name] is not True:
            missing.append("activation_" + name)
    for name in ("linux", "windows"):
        if activation.get(name + "_sha256") != receipt["source_builds"][name]["sha256"]:
            missing.append("activated_" + name + "_binary_identity")
    gates = receipt["source_builds"]["gates"]
    passed_gates = {item.get("gate") for item in gates if isinstance(item, dict) and item.get("status") == "PASS"}
    missing.extend("gate_" + name for name in sorted({"rust_full_suite", "linux_build", "windows_build"} - passed_gates))
    passed_checks = {item["check"] for item in receipt["checks"] if item["status"] == "PASS"}
    missing.extend("check_" + name for name in sorted(MANDATORY_TRIAL_CHECKS - passed_checks))
    video_excluded = receipt.get("scope") == {"video_generation": "excluded_by_user"}
    if video_excluded and any(item.get("modality") == "video" and item.get("status") != "UNVERIFIED"
                              for item in receipt["probe_runs"]["endpoints"]):
        missing.append("scope_video_generation_conflict")
    for kind in ("fixture", "external-api"):
        for modality in ("text", "embedding", "image", "video", "audio"):
            if video_excluded and modality == "video":
                continue
            if not any(isinstance(item, dict) and item.get("modality") == modality
                       and item.get("evidence_kind") == kind and item.get("status") == "PASS"
                       for item in receipt["probe_runs"]["endpoints"]):
                missing.append("endpoint_" + kind + "_" + modality)
    if not receipt["probe_runs"]["recovery"]:
        missing.append("recovery_probe_receipts")
    timestamps = {}
    for name in ("started_at", "completed_at"):
        value = receipt["times"].get(name)
        try:
            timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            require(timestamp.tzinfo is not None, "timezone_required")
            timestamps[name] = timestamp
        except (AttributeError, ValueError, ProbeFailure):
            missing.append("timestamp_" + name)
    if len(timestamps) == 2 and timestamps["completed_at"] < timestamps["started_at"]:
        missing.append("timestamp_trial_order")
    ttl = receipt["cleanup"].get("ttl")
    ttl = ttl if isinstance(ttl, dict) else {}
    for name in ("preprovision_deletion_timer_verified", "vm_shutdown_fallback_verified"):
        if ttl.get(name) is not True:
            missing.append("ttl_" + name)
    if type(ttl.get("ttl_seconds")) is not int or ttl["ttl_seconds"] != 18000:
        missing.append("ttl_18000_seconds")
    cleanup_times = {}
    for name, value in (("deletion_checked_at", receipt["cleanup"].get("deletion_checked_at")),
                        ("timer_activated_at", ttl.get("timer_activated_at")),
                        ("provision_started_at", ttl.get("provision_started_at"))):
        try:
            timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            require(timestamp.tzinfo is not None, "timezone_required")
            cleanup_times[name] = timestamp
        except (AttributeError, ValueError, ProbeFailure):
            missing.append("timestamp_" + name)
    if {"timer_activated_at", "provision_started_at"}.issubset(cleanup_times):
        if cleanup_times["timer_activated_at"] > cleanup_times["provision_started_at"]:
            missing.append("ttl_preprovision_timer_order")
    return missing


def mp3_frame_signature(payload):
    offset = 0
    if payload.startswith(b"ID3"):
        if len(payload) < 10 or payload[3] not in (2, 3, 4) or any(value & 0x80 for value in payload[6:10]):
            return False
        tag_size = 0
        for value in payload[6:10]:
            tag_size = (tag_size << 7) | value
        offset = 10 + tag_size + (10 if payload[3] == 4 and payload[5] & 0x10 else 0)
    header = payload[offset:offset + 4]
    return (len(header) == 4 and header[0] == 0xff and header[1] & 0xe0 == 0xe0
            and header[1] & 0x18 != 0x08 and header[1] & 0x06 == 0x02
            and header[2] & 0xf0 not in (0, 0xf0) and header[2] & 0x0c != 0x0c)


def validate_media_artifact(payload, media_type, ffmpeg, ffmpeg_sha256):
    """Decode bounded generated media using an explicitly pinned local decoder."""
    require(isinstance(payload, (bytes, bytearray)) and bool(payload), "empty_media_artifact")
    require(len(payload) <= MAX_MEDIA_BYTES, "media_exceeds_byte_limit")
    require(isinstance(media_type, str), "media_type_required")
    normalized = media_type.split(";", 1)[0].lower().strip()
    signatures = {
        "image/png": lambda value: value.startswith(b"\x89PNG\r\n\x1a\n"),
        "audio/wav": lambda value: len(value) >= 12 and value[:4] == b"RIFF" and value[8:12] == b"WAVE",
        "audio/mpeg": mp3_frame_signature,
        "audio/mp3": mp3_frame_signature,
        "video/mp4": lambda value: len(value) >= 12 and value[4:8] == b"ftyp",
    }
    require(normalized in signatures, "unsupported_media_type")
    require(signatures[normalized](bytes(payload)), "invalid_media_encoding")
    _validate_hash(ffmpeg_sha256, "invalid_decoder_hash")
    require(isinstance(ffmpeg, str) and os.path.isabs(ffmpeg), "absolute_decoder_path_required")
    try:
        with open(ffmpeg, "rb") as decoder:
            actual_hash = hashlib.file_digest(decoder, "sha256").hexdigest()
        require(actual_hash == ffmpeg_sha256, "decoder_hash_mismatch")
        with tempfile.TemporaryDirectory(prefix="forest-media-probe-") as temporary:
            filename = os.path.join(temporary, "artifact")
            with open(filename, "wb") as artifact:
                artifact.write(payload)
            result = subprocess.run(
                [ffmpeg, "-nostdin", "-v", "error", "-xerror", "-protocol_whitelist", "file,pipe",
                 *(["-codec_whitelist", "mp3,mp3float"] if normalized in {"audio/mpeg", "audio/mp3"} else []),
                 "-i", filename, "-map", "0:a:0" if normalized.startswith("audio/") else "0:v:0",
                 "-progress", "pipe:1", "-f", "null", "-"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=30, check=False, text=True,
            )
        require(result.returncode == 0, "media_decode_failed")
        progress = [line.split("=", 1) for line in result.stdout.splitlines() if "=" in line]
        require(any(name in {"frame", "out_time_us"} and value.strip().isdigit() and int(value) > 0
                    for name, value in progress), "media_has_no_decoded_content")
    except (OSError, subprocess.TimeoutExpired):
        raise ProbeFailure("media_decoder_unavailable_or_timeout") from None
    return {"media_type": normalized, "bytes": len(payload), "decoded": True,
            "sha256": hashlib.sha256(payload).hexdigest(), "decoder_sha256": actual_hash}


def windows_trial_markdown(receipt):
    validate_windows_trial_receipt(receipt)
    statuses = {item["status"] for records in (receipt["checks"], receipt["source_builds"]["gates"],
                receipt["probe_runs"]["endpoints"], receipt["probe_runs"]["recovery"]) for item in records}
    failed = "FAIL" in statuses
    missing = windows_trial_missing_requirements(receipt)
    incomplete = bool(missing) or bool(statuses & {"UNSUPPORTED", "UNVERIFIED"})
    status = "FAIL" if failed else "INCOMPLETE" if incomplete else "PASS"
    builds = receipt["source_builds"]
    rows = ["# Forest Windows CPU trial", "", "Overall recorded acceptance: **" + status + "**.", "",
            "Controller receipt records " + str(receipt["activation"]["native_workers"]) + " native workers. "
            "The required trial scope is two Windows CPU VMs and a local Rust/PostgreSQL master. "
            "Fixture, external API, local Rust and Windows service evidence are separate. "
            "No physical GPU, CUDA, GGUF or ComfyUI production inference is established.", "",
            "Source commit: `" + builds["source_commit"] + "`; Rust tree: `" + builds["rust_tree"] + "`.", "",
            "| Artifact | SHA-256 | Bytes |", "| --- | --- | --- |"]
    for platform in ("linux", "windows"):
        artifact = builds[platform]
        rows.append("| " + platform + " | `" + artifact["sha256"] + "` | " + str(artifact["bytes"]) + " |")
    if "scope" in receipt:
        rows.extend(["", "Video generation was excluded by the user and is not accepted or tested by this scoped result. "
                     "This reporting scope does not establish authorization or measured job/request counts."])
    rows.extend(["", "## Recorded checks", "", "| Check | Evidence layer | Status | Measured facts |",
                 "| --- | --- | --- | --- |"])
    for check in receipt["checks"]:
        facts = {name: value for name, value in check.items() if name not in {"check", "status", "evidence_kind"}}
        cells = [check["check"], check["evidence_kind"], check["status"], json.dumps(facts, sort_keys=True)]
        rows.append("| " + " | ".join(cell.replace("|", "\\|").replace("\n", " ") for cell in cells) + " |")
    for title, key in (("Source/build gates", "source_builds"), ("Model discovery", "model_discovery"),
                       ("Probe runs", "probe_runs"), ("Activation", "activation"),
                       ("Scoped cleanup", "cleanup"), ("Controller timestamps", "times")):
        rows.extend(["", "## " + title, "", "```json", json.dumps(receipt[key], indent=2, sort_keys=True), "```"])
    rows.extend(["", "## Missing acceptance requirements", ""])
    rows.extend("- " + name for name in missing)
    if not missing:
        rows.append("All mandatory receipt requirements are present.")
    rows.extend(["", "## Limits", ""])
    rows.extend("- " + str(item).replace("\n", " ") for item in receipt["limitations"])
    rows.extend(["", "Historical failed trial reports remain unchanged. Unsupported upstream endpoints "
                 "and native failures are never counted as generation success.", ""])
    return "\n".join(rows)


def write_windows_trial_report(receipt_path, report_prefix):
    try:
        with open(receipt_path, "rb") as source:
            payload = source.read(MAX_BYTES + 1)
        require(len(payload) <= MAX_BYTES, "receipt_exceeds_byte_limit")
        receipt = json.loads(payload)
    except (ValueError, OSError):
        raise ProbeFailure("receipt_read_or_json_failure") from None
    markdown = windows_trial_markdown(receipt)
    json_path, markdown_path = report_prefix + ".json", report_prefix + ".md"
    require(not os.path.exists(json_path) and not os.path.exists(markdown_path), "report_already_exists")
    try:
        with open(json_path, "x", encoding="utf-8") as output:
            output.write(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
        with open(markdown_path, "x", encoding="utf-8") as output:
            output.write(markdown)
    except OSError:
        raise ProbeFailure("report_write_failure") from None
    return receipt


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

    def artifact(self, path, approved_origins):
        require(isinstance(path, str) and bool(re.fullmatch(r"/v1/media/[A-Za-z0-9_-]+", path)),
                "owner_scoped_artifact_required")
        status, headers, payload = self.request("GET", path)
        require(status == 307, "expected_owner_delivery_redirect")
        location = next((value for name, value in headers.items() if name.lower() == "location"), None)
        try:
            delivery = json.loads(payload)
            target = urllib.parse.urlsplit(location)
            require(delivery.get("url") == location, "delivery_redirect_mismatch")
            origin = urllib.parse.urlunsplit((target.scheme, target.netloc, "", "", ""))
            require(master_url(origin) in approved_origins, "artifact_origin_not_approved")
            require(not target.fragment and not target.username,
                    "invalid_artifact_url")
        except (ValueError, TypeError, AttributeError):
            raise ProbeFailure("invalid_artifact_delivery") from None
        request = urllib.request.Request(location, headers={"Accept": "image/*,audio/*,video/*"})
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                require(response.status == 200, "artifact_http_failure")
                media = response.read(MAX_MEDIA_BYTES + 1)
                require(len(media) <= MAX_MEDIA_BYTES, "media_exceeds_byte_limit")
                require(type(delivery.get("bytes")) is int and len(media) == delivery["bytes"],
                        "artifact_byte_count_mismatch")
                return media, response.headers.get("Content-Type", "")
        except urllib.error.HTTPError as error:
            error.close()
            raise ProbeFailure("artifact_transport_or_redirect_failure") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise ProbeFailure("artifact_transport_or_redirect_failure") from None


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
        choices = result.get("choices")
        require(isinstance(choices, list) and bool(choices), "missing_completion_choices")
        require(any(isinstance(choice, dict) and isinstance(choice.get("message"), dict)
                    and isinstance(choice["message"].get("content"), str)
                    and bool(choice["message"]["content"].strip()) for choice in choices),
                "missing_completion_text")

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

    def embedding(self):
        result = self.client.json("POST", "/v1/embeddings", {
            "model": self.model, "input": self.prompt, "encoding_format": "float",
        })
        require(result.get("model") == self.model, "embedding_model_mismatch")
        data = result.get("data")
        require(isinstance(data, list) and bool(data), "missing_embedding_data")
        values = []
        for index, item in enumerate(data):
            require(isinstance(item, dict) and type(item.get("index")) is int
                    and item["index"] == index, "invalid_embedding_index")
            vector = item.get("embedding")
            require(isinstance(vector, list) and bool(vector), "empty_embedding")
            require(all(type(value) in (int, float) and math.isfinite(value) for value in vector),
                    "invalid_embedding_value")
            values.extend(vector)
        require(len(values) <= 8192, "embedding_exceeds_value_limit")
        return {"vector_count": len(data), "value_count": len(values), "finite": True}

    def media(self, modality, approved_origins, ffmpeg, ffmpeg_sha256, audio_format="wav"):
        require(modality in {"image", "video", "audio"}, "invalid_media_modality")
        if modality == "audio":
            require(audio_format in {"default", "wav", "mp3"}, "unsupported_audio_format")
            body = {"model": self.model, "input": self.prompt, "voice": "alloy"}
            if audio_format != "default":
                body["response_format"] = audio_format
            status, headers, payload = self.client.request("POST", "/v1/audio/speech", body)
            require(status == 200, "unexpected_http_status_" + str(status))
            content_type = next((value for name, value in headers.items() if name.lower() == "content-type"), "")
            normalized = content_type.split(";", 1)[0].lower().strip()
            expected_types = {"audio/wav"} if audio_format == "wav" else {"audio/mpeg", "audio/mp3"}
            require(normalized in expected_types, "audio_format_mismatch")
            return validate_media_artifact(payload, content_type, ffmpeg, ffmpeg_sha256)
        endpoint = "/v1/images/generations" if modality == "image" else "/v1/videos/generations"
        body = {"model": self.model, "prompt": self.prompt}
        if modality == "image":
            body.update({"n": 1, "response_format": "url"})
        result = self.client.json("POST", endpoint, body, expected=200 if modality == "image" else 202)
        if modality == "video":
            handle = result.get("id")
            require(isinstance(handle, str) and bool(re.fullmatch(r"forest-[A-Za-z0-9_-]+", handle)),
                    "invalid_video_handle")
            self.owned_jobs.add(handle.removeprefix("forest-"))
            require(result.get("model") == self.model, "video_model_mismatch")
            deadline = time.monotonic() + self.timeout
            while time.monotonic() < deadline:
                polled = self.client.json("GET", "/v1/videos/" + handle)
                require(polled.get("id") == handle and polled.get("model") == self.model,
                        "video_poll_identity_mismatch")
                status = polled.get("status")
                require(status in {"queued", "processing", "completed", "failed", "cancelled"},
                        "invalid_video_status")
                require(status not in {"failed", "cancelled"}, "video_did_not_complete")
                if status == "completed":
                    result = polled.get("result")
                    break
                time.sleep(min(0.25, max(0, deadline - time.monotonic())))
            else:
                raise ProbeFailure("video_poll_timeout")
        require(isinstance(result, dict), "invalid_media_result")
        if "model" in result:
            require(result["model"] == self.model, "media_model_mismatch")
        data = result.get("data")
        require(isinstance(data, list) and 1 <= len(data) <= 4, "invalid_media_items")
        outputs = []
        for item in data:
            require(isinstance(item, dict) and "b64_json" not in item, "invalid_media_reference")
            payload, content_type = self.client.artifact(item.get("url"), approved_origins)
            require(content_type.startswith("image/") if modality == "image" else content_type.startswith("video/"),
                    "artifact_modality_mismatch")
            outputs.append(validate_media_artifact(payload, content_type, ffmpeg, ffmpeg_sha256))
        return {"artifacts": outputs, "owner_scoped": True}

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
    parser.add_argument("--mode", choices=["smoke", "queue", "cancel", "modality", "receipt"], default="smoke")
    parser.add_argument("--evidence-kind", choices=["external-api", "fixture"])
    parser.add_argument("--modality", choices=["embedding", "image", "video", "audio"])
    parser.add_argument("--audio-format", choices=["wav", "mp3", "default"], default="wav")
    parser.add_argument("--receipt")
    parser.add_argument("--report-prefix")
    parser.add_argument("--timeout", type=float, default=75)
    parser.add_argument("--jobs", type=int, default=6)
    parser.add_argument("--require-distribution", action="store_true")
    args = parser.parse_args()
    try:
        if args.mode == "receipt":
            require(bool(args.receipt) and bool(args.report_prefix), "receipt_and_report_prefix_required")
            receipt = write_windows_trial_report(args.receipt, args.report_prefix)
            print(json.dumps({"status": "VALID", "check_count": len(receipt["checks"])}))
            return 0
        require(args.evidence_kind is not None, "evidence_kind_required")
        if args.mode == "modality":
            require(args.modality is not None, "modality_required")
        origins = {master_url(value) for value in os.environ.get("FOREST_ARTIFACT_ORIGINS", "").split(",") if value}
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
        elif args.mode == "cancel":
            acceptance.check("cancel_running_job", acceptance.cancel)
        elif args.modality == "embedding":
            acceptance.check("embedding", acceptance.embedding)
        else:
            acceptance.check(args.modality + "_generation", lambda: acceptance.media(
                args.modality, origins, os.environ.get("FOREST_FFMPEG", ""),
                os.environ.get("FOREST_FFMPEG_SHA256", ""), args.audio_format))
    finally:
        acceptance.cleanup()
    acceptance.report["mode"] = args.mode
    failed = any(check["status"] == "FAIL" for check in acceptance.report["checks"])
    acceptance.report["status"] = "FAIL" if failed else "PASS"
    print(json.dumps(acceptance.report, indent=2, sort_keys=True))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
