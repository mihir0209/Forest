# Forest Windows CPU trial

Overall recorded acceptance: **FAIL**.

Controller receipt records 2 native workers. The required trial scope is two Windows CPU VMs and a local Rust/PostgreSQL master. Fixture, external API, local Rust and Windows service evidence are separate. No physical GPU, CUDA, GGUF or ComfyUI production inference is established.

Source commit: `467f3b021fd68ba25095c0b4cd4e67d39f08727a`; Rust tree: `188a99685b2730dbfce92a1cb293fa712e3a4600`.

| Artifact | SHA-256 | Bytes |
| --- | --- | --- |
| linux | `1f039da7409294e09ec67f1147b051451b030e51e7ca2d6744d5f51ad1b0bcde` | 143567288 |
| windows | `b1942ef073895195b5204a227202e75e021f580b46ec621edcdd944d54f65864` | 132710754 |

## Recorded checks

| Check | Evidence layer | Status | Measured facts |
| --- | --- | --- | --- |
| ten-signed-multimodal-profiles-native-digest-registration | native-worker | PASS | {"count": 10, "execution_path": "live_native_windows_trial", "receipt_order": 0, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| ten-signed-multimodal-profiles-native-digest-registration | native-worker | PASS | {"count": 10, "execution_path": "live_native_windows_trial", "receipt_order": 1, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| two-final-native-windows-workers-healthy | native-worker | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 2, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b", "workers": 2} |
| native-windows-fixture-text-gateway-smoke | fixture | FAIL | {"execution_path": "live_native_windows_trial", "receipt_order": 3, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-fixture-gemini-generate-content | fixture | PASS | {"execution_path": "live_native_windows_trial", "http": 200, "receipt_order": 4, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-fixture-embedding | fixture | PASS | {"dimensions": [2048], "elapsed_ms": 538, "execution_path": "live_native_windows_trial", "receipt_order": 5, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-fixture-image | fixture | PASS | {"bytes": 79, "decoded": true, "elapsed_ms": 3696, "execution_path": "live_native_windows_trial", "foreign_owner_http": 404, "receipt_order": 6, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-fixture-video | fixture | FAIL | {"execution_path": "live_native_windows_trial", "http": 202, "receipt_order": 7, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-fixture-audio | fixture | PASS | {"bytes": 16044, "decoded": true, "elapsed_ms": 3448, "execution_path": "live_native_windows_trial", "receipt_order": 8, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-upstream-text-gateway-smoke | external-api | FAIL | {"execution_path": "live_native_windows_trial", "receipt_order": 9, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-upstream-gemini-generate-content | external-api | PASS | {"execution_path": "live_native_windows_trial", "http": 200, "receipt_order": 10, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-upstream-embedding | external-api | PASS | {"dimensions": [4096], "elapsed_ms": 2781, "execution_path": "live_native_windows_trial", "receipt_order": 11, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-upstream-image-external-rejection-recorded | external-api | FAIL | {"execution_path": "live_native_windows_trial", "http": 502, "real_generation": "FAIL", "receipt_order": 12, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-upstream-video-external-rejection-recorded | external-api | FAIL | {"asynchronous": true, "execution_path": "live_native_windows_trial", "real_generation": "FAIL", "receipt_order": 13, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-upstream-audio-external-rejection-recorded | external-api | FAIL | {"execution_path": "live_native_windows_trial", "http": 502, "real_generation": "FAIL", "receipt_order": 14, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| unauthenticated-job-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 401, "receipt_order": 15, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| capability-mismatch-before-insert | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 16, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| unknown-exact-model-no-substitution | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 403, "receipt_order": 17, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| caller-endpoint-override-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 18, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| rejected-requests-create-no-jobs | native-worker | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 19, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| signed-two-windows-worker-command-fanout | native-command | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 20, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| one-use-operation-confirmation-replay-denied | native-command | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 21, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| live-retransmitted-signed-command-executes-once-per-worker | native-command | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 22, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-command-output-bounds | native-command | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 23, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| gateway-command-fanout-denied | native-command | PASS | {"execution_path": "live_native_windows_trial", "http": 401, "receipt_order": 24, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| raw-remote-executable-rejected | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 422, "receipt_order": 25, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| unapproved-command-profile-rejected | native-command | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 26, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-approved-endpoint-child-crash-restart | windows-service | PASS | {"exactly_one_child": true, "execution_path": "live_native_windows_trial", "receipt_order": 27, "seconds": 12.134, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b", "worker_unchanged": true} |
| routing-after-approved-runtime-child-restart | native-worker | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "SUCCEEDED", "receipt_order": 28, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| windows-job-object-abrupt-worker-exit-child-cleanup | windows-service | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 29, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| windows-native-worker-kill-automatic-restart | windows-service | PASS | {"execution_path": "live_native_windows_trial", "new_session": true, "receipt_order": 30, "seconds": 71.158, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| routing-after-native-worker-kill | windows-service | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "SUCCEEDED", "receipt_order": 31, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| postgres-outage-readiness-and-native-healthcheck | windows-service | PASS | {"execution_path": "live_native_windows_trial", "http": 503, "receipt_order": 32, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| postgres-recovery-without-master-restart | windows-service | PASS | {"execution_path": "live_native_windows_trial", "new_sessions": 2, "receipt_order": 33, "seconds": 26.615, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| routing-after-postgres-recovery | windows-service | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "SUCCEEDED", "receipt_order": 34, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| final-single-native-worker-and-owned-child-forest-worker-w1 | windows-service | PASS | {"child_count": 1, "execution_path": "live_native_windows_trial", "log_files": 1, "logs_bounded": true, "native_count": 1, "owned": true, "receipt_order": 35, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| final-single-native-worker-and-owned-child-forest-worker-w2 | windows-service | PASS | {"child_count": 1, "execution_path": "live_native_windows_trial", "log_files": 1, "logs_bounded": true, "native_count": 1, "owned": true, "receipt_order": 36, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b"} |
| native-windows-live-wrapper-stderr-redaction-exit-and-retry | windows-service | FAIL | {"alive_after_stderr": false, "execution_path": "live_native_windows_trial", "files": 2, "logs_bounded": true, "receipt_order": 37, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-live-wrapper-stderr-redaction-exit-and-retry | windows-service | FAIL | {"alive_after_stderr": false, "execution_path": "live_native_windows_trial", "files": 2, "logs_bounded": true, "receipt_order": 38, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-live-wrapper-stderr-redaction-exit-and-retry | windows-service | PASS | {"alive_after_stderr": true, "execution_path": "live_native_windows_trial", "files": 2, "logs_bounded": true, "receipt_order": 39, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| two-final-native-windows-workers-healthy | native-worker | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 40, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "workers": 2} |
| native-windows-fixture-text-gateway-smoke | fixture | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 41, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-fixture-gemini-generate-content | fixture | PASS | {"execution_path": "live_native_windows_trial", "http": 200, "receipt_order": 42, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-fixture-embedding | fixture | PASS | {"dimensions": [2048], "elapsed_ms": 582, "execution_path": "live_native_windows_trial", "receipt_order": 43, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-fixture-image | fixture | FAIL | {"execution_path": "live_native_windows_trial", "http": 502, "receipt_order": 44, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-fixture-video | fixture | FAIL | {"execution_path": "live_native_windows_trial", "http": 202, "receipt_order": 45, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-fixture-audio | fixture | PASS | {"bytes": 16044, "decoded": true, "elapsed_ms": 11299, "execution_path": "live_native_windows_trial", "receipt_order": 46, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-upstream-text-gateway-smoke | external-api | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 47, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-upstream-gemini-generate-content | external-api | PASS | {"execution_path": "live_native_windows_trial", "http": 200, "receipt_order": 48, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-upstream-embedding | external-api | PASS | {"dimensions": [4096], "elapsed_ms": 45501, "execution_path": "live_native_windows_trial", "receipt_order": 49, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-upstream-image-external-rejection-recorded | external-api | FAIL | {"execution_path": "live_native_windows_trial", "http": 502, "real_generation": "FAIL", "receipt_order": 50, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-upstream-video-external-rejection-recorded | external-api | FAIL | {"asynchronous": true, "execution_path": "live_native_windows_trial", "real_generation": "FAIL", "receipt_order": 51, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-upstream-audio-external-rejection-recorded | external-api | FAIL | {"execution_path": "live_native_windows_trial", "http": 502, "real_generation": "FAIL", "receipt_order": 52, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| operator-respects-concurrency-backpressure | native-worker | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 53, "retries": 3, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-two-worker-distribution | native-worker | PASS | {"attempts": 8, "execution_path": "live_native_windows_trial", "jobs": 6, "receipt_order": 54, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "successful_workers": 2} |
| native-windows-nonempty-durable-event-replay | native-worker | PASS | {"execution_path": "live_native_windows_trial", "jobs": 6, "receipt_order": 55, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-measured-lease-attempt-cleanup | native-worker | FAIL | {"attempt_delta": 8, "execution_path": "live_native_windows_trial", "measured": {"active_leases": 0, "attempts": 64, "events": 292, "expired_leases": 0, "fenced_sessions": 4, "jobs": 54}, "receipt_order": 56, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-text-cancellation | native-worker | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "CANCELLED", "receipt_order": 57, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-image-cancellation | native-worker | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "CANCELLED", "receipt_order": 58, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-video-cancellation | native-worker | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "CANCELLED", "receipt_order": 59, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-windows-audio-cancellation | native-worker | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "CANCELLED", "receipt_order": 60, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| unauthenticated-job-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 401, "receipt_order": 61, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| capability-mismatch-before-insert | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 62, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| unknown-exact-model-no-substitution | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 403, "receipt_order": 63, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| caller-endpoint-override-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 64, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| rejected-requests-create-no-jobs | native-worker | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 65, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| foreign-job-read-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 404, "receipt_order": 66, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| foreign-job-events-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 404, "receipt_order": 67, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| foreign-job-cancel-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 404, "receipt_order": 68, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| forged-ed25519-manifest-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 69, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| gateway-key-admin-fleet-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 401, "receipt_order": 70, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| unapproved-browser-origin-denied | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 403, "receipt_order": 71, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| valid-routing-after-security-negatives | native-worker | PASS | {"attempts": 1, "execution_path": "live_native_windows_trial", "job_status": "SUCCEEDED", "receipt_order": 72, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| signed-two-windows-worker-command-fanout | native-command | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 73, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| one-use-operation-confirmation-replay-denied | native-command | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 74, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| live-retransmitted-signed-command-executes-once-per-worker | native-command | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 75, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| native-command-output-bounds | native-command | PASS | {"execution_path": "live_native_windows_trial", "receipt_order": 76, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| gateway-command-fanout-denied | native-command | PASS | {"execution_path": "live_native_windows_trial", "http": 401, "receipt_order": 77, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| raw-remote-executable-rejected | native-worker | PASS | {"execution_path": "live_native_windows_trial", "http": 422, "receipt_order": 78, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| unapproved-command-profile-rejected | native-command | PASS | {"execution_path": "live_native_windows_trial", "http": 400, "receipt_order": 79, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| windows-prelogin-reboot-dpapi-task-recovery | windows-service | FAIL | {"execution_path": "live_native_windows_trial", "reason": "task_account_logon_rejected", "receipt_order": 80, "seconds": 243.362, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "task_scheduler_error": 2147943726} |
| queue_completion | native-worker | PASS | {"attempt_count": 8, "execution_path": "live_native_windows_trial", "job_count": 6, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "supporting_check": "native-windows-two-worker-distribution"} |
| all_expected_workers_execute | native-worker | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "successful_worker_count": 2, "supporting_check": "native-windows-two-worker-distribution"} |
| native_events_replay | native-worker | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "supporting_check": "native-windows-nonempty-durable-event-replay"} |
| cancel_running_job | native-worker | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "supporting_check": "native-windows-text-cancellation"} |
| artifact_ownership | native-worker | UNVERIFIED | {"execution_path": "live_native_windows_trial", "reason": "successful_live_media_artifact_missing", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| live_command_fanout | native-command | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "supporting_check": "signed-two-windows-worker-command-fanout"} |
| live_duplicate_operation_safety | native-command | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "supporting_check": "live-retransmitted-signed-command-executes-once-per-worker"} |
| windows_forced_kill_recovery | windows-service | PASS | {"execution_path": "live_native_windows_trial", "seconds": 71.158, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b", "supporting_check": "windows-native-worker-kill-automatic-restart"} |
| windows_prelogin_reboot | windows-service | FAIL | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "supporting_check": "windows-prelogin-reboot-dpapi-task-recovery", "task_scheduler_error": 2147943726} |
| windows_network_reconnect | native-worker | UNVERIFIED | {"execution_path": "live_native_windows_trial", "reason": "final_healthy_reconnect_receipt_missing", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| master_restart_inflight_job | native-worker | UNVERIFIED | {"execution_path": "live_native_windows_trial", "reason": "final_inflight_recovery_receipt_missing", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| postgresql_outage_recovery | windows-service | PASS | {"execution_path": "live_native_windows_trial", "seconds": 26.615, "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b", "supporting_check": "postgres-recovery-without-master-restart"} |
| native_startup_single_child | windows-service | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b", "supporting_check": "final-single-native-worker-and-owned-child-forest-worker-w1", "supporting_checks": ["final-single-native-worker-and-owned-child-forest-worker-w1", "final-single-native-worker-and-owned-child-forest-worker-w2"], "worker_count": 2} |
| generated_log_rotation | windows-service | PASS | {"execution_path": "live_native_windows_trial", "production_limit_bytes": 16777216, "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "supporting_check": "native-windows-live-wrapper-stderr-redaction-exit-and-retry", "test_limit_bytes": 1024} |
| live_master_worker_clock_skew | native-worker | FAIL | {"execution_path": "live_native_windows_trial", "reason": "valid_lease_rejected_using_worker_wall_clock", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447", "worker_ahead_milliseconds": 32700} |
| final_clock_skew_fix | rust | PASS | {"execution_path": "local_real_tls_websocket_worker", "native_trial_rerun": false, "simulated_offsets_milliseconds": [-32700, 32700], "source_commit": "467f3b021fd68ba25095c0b4cd4e67d39f08727a"} |
| final_source_native_windows_deployment | native-worker | UNVERIFIED | {"reason": "trial_expired_before_final_deployment", "source_commit": "467f3b021fd68ba25095c0b4cd4e67d39f08727a"} |
| final_trial_database_snapshot | native-worker | UNVERIFIED | {"reason": "temporary_database_absent_after_resume", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| final_rust_full_suite | rust | PASS | {"failed": 0, "source_commit": "467f3b021fd68ba25095c0b4cd4e67d39f08727a", "test_count": 633} |
| trial_resource_group_deleted | live-api | PASS | {"deletion_checked_at": "2026-12-06T07:15:47.961916+00:00", "resource_group_exists": false} |
| text_fixture_ready | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_unauthenticated_fleet_denied | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_expected_workers_present | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_exact_catalogue_identity | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_chat_nonstream | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_chat_sse | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_messages_translation | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_responses_translation | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_native_events_replay | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_fixture_owned_job_cleanup_requested | fixture | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_ready | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_unauthenticated_fleet_denied | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_expected_workers_present | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_exact_catalogue_identity | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_chat_nonstream | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_chat_sse | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_messages_translation | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_responses_translation | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_native_events_replay | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |
| text_upstream_owned_job_cleanup_requested | external-api | PASS | {"execution_path": "live_native_windows_trial", "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447"} |

## Source/build gates

```json
{
  "deployed_to_trial": false,
  "earlier_live_trial": {
    "finished_at": "2026-12-05T18:56:52.608724+00:00",
    "gates": [
      {
        "command": [
          "cargo",
          "test",
          "--locked",
          "--manifest-path",
          "rust/app/Cargo.toml"
        ],
        "exit_code": 0,
        "gate": "rust-full-suite",
        "seconds": 184.8,
        "test_runs": [
          {
            "failed": 0,
            "ignored": 0,
            "passed": 512,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 0,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 12,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 15,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 6,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 2,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 6,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 10,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 8,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 14,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 22,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 1,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 0,
            "result": "ok"
          }
        ]
      },
      {
        "command": [
          "cargo",
          "build",
          "--locked",
          "--manifest-path",
          "rust/app/Cargo.toml",
          "--bin",
          "9r"
        ],
        "exit_code": 0,
        "gate": "linux-native-build",
        "seconds": 0.507
      },
      {
        "command": [
          "cargo",
          "build",
          "--locked",
          "--manifest-path",
          "rust/app/Cargo.toml",
          "--target",
          "x86_64-pc-windows-gnu",
          "--bin",
          "9r",
          "--config",
          "profile.dev.split-debuginfo=\"off\""
        ],
        "exit_code": 0,
        "gate": "windows-native-build",
        "seconds": 56.062
      }
    ],
    "linux": {
      "bytes": 143529600,
      "sha256": "67316484d99b3a76b0b4f30a8575d37997a02307b1f073082c1378ac2dfcfe2c"
    },
    "rust_tree": "910c50efd8b1001b8f341ed72ff8d33ad299c32e",
    "rust_tree_after": "910c50efd8b1001b8f341ed72ff8d33ad299c32e",
    "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b",
    "started_at": "2026-12-05T18:52:50.717616+00:00",
    "windows": {
      "bytes": 132683317,
      "sha256": "c0fe2afa75886ee5625798d8a6235fcd28d4aa25bee3d9473e1ac8033bde1518"
    }
  },
  "final_deployed": false,
  "finished_at": "2026-12-06T07:32:31.560823+00:00",
  "gates": [
    {
      "command": [
        "cargo",
        "test",
        "--locked",
        "--manifest-path",
        "rust/app/Cargo.toml"
      ],
      "compiler_warning_count": 0,
      "exit_code": 0,
      "gate": "rust_full_suite",
      "seconds": 188.444,
      "status": "PASS",
      "test_runs": [
        {
          "failed": 0,
          "ignored": 0,
          "passed": 521,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 0,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 4,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 12,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 15,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 6,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 2,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 6,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 10,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 4,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 4,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 8,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 14,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 22,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 4,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 1,
          "result": "ok"
        },
        {
          "failed": 0,
          "ignored": 0,
          "passed": 0,
          "result": "ok"
        }
      ]
    },
    {
      "command": [
        "cargo",
        "build",
        "--locked",
        "--manifest-path",
        "rust/app/Cargo.toml",
        "--bin",
        "9r"
      ],
      "compiler_warning_count": 0,
      "exit_code": 0,
      "gate": "linux_build",
      "seconds": 0.175,
      "status": "PASS"
    },
    {
      "command": [
        "cargo",
        "build",
        "--locked",
        "--manifest-path",
        "rust/app/Cargo.toml",
        "--target",
        "x86_64-pc-windows-gnu",
        "--bin",
        "9r",
        "--config",
        "profile.dev.split-debuginfo=\"off\""
      ],
      "compiler_warning_count": 6,
      "exit_code": 0,
      "gate": "windows_build",
      "seconds": 25.032,
      "status": "PASS"
    }
  ],
  "linux": {
    "bytes": 143567288,
    "sha256": "1f039da7409294e09ec67f1147b051451b030e51e7ca2d6744d5f51ad1b0bcde"
  },
  "live_trial": {
    "finished_at": "2026-12-05T20:10:37.020735+00:00",
    "gates": [
      {
        "command": [
          "cargo",
          "test",
          "--locked",
          "--manifest-path",
          "rust/app/Cargo.toml"
        ],
        "exit_code": 0,
        "gate": "rust-full-suite",
        "seconds": 198.88,
        "test_runs": [
          {
            "failed": 0,
            "ignored": 0,
            "passed": 515,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 0,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 12,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 15,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 6,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 2,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 6,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 10,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 8,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 14,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 22,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 4,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 1,
            "result": "ok"
          },
          {
            "failed": 0,
            "ignored": 0,
            "passed": 0,
            "result": "ok"
          }
        ]
      },
      {
        "command": [
          "cargo",
          "build",
          "--locked",
          "--manifest-path",
          "rust/app/Cargo.toml",
          "--bin",
          "9r"
        ],
        "exit_code": 0,
        "gate": "linux-native-build",
        "seconds": 0.494
      },
      {
        "command": [
          "cargo",
          "build",
          "--locked",
          "--manifest-path",
          "rust/app/Cargo.toml",
          "--target",
          "x86_64-pc-windows-gnu",
          "--bin",
          "9r",
          "--config",
          "profile.dev.split-debuginfo=\"off\""
        ],
        "exit_code": 0,
        "gate": "windows-native-build",
        "seconds": 17.386
      }
    ],
    "linux": {
      "bytes": 143549152,
      "sha256": "a177e4c0b5b66b1b2d64eac6548971183a27bfdf1fc32996b8aa40098d89c980"
    },
    "rust_tree": "12394c85f284f08c2a12cb14a827d95bda3fda97",
    "rust_tree_after": "12394c85f284f08c2a12cb14a827d95bda3fda97",
    "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
    "started_at": "2026-12-05T20:06:59.784534+00:00",
    "windows": {
      "bytes": 132698222,
      "sha256": "c377828d5af08453f76a4cf8a7808161ec8a5c7afb6d819ca9894d08fd28bc0e"
    }
  },
  "python_harness_gate": {
    "command": "PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s deploy -p test_real_machine_acceptance.py",
    "failed": 0,
    "gate": "acceptance_harness",
    "seconds": 0.914,
    "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
    "status": "PASS",
    "tests": 39,
    "verified_at": "2026-12-06T07:21:41.282317+00:00"
  },
  "rust_tree": "188a99685b2730dbfce92a1cb293fa712e3a4600",
  "rust_tree_after": "188a99685b2730dbfce92a1cb293fa712e3a4600",
  "source_commit": "467f3b021fd68ba25095c0b4cd4e67d39f08727a",
  "source_role": "final_local_validation_only",
  "started_at": "2026-12-06T07:28:57.594089+00:00",
  "windows": {
    "bytes": 132710754,
    "sha256": "b1942ef073895195b5204a227202e75e021f580b46ec621edcdd944d54f65864"
  }
}
```

## Model discovery

```json
{
  "capability_true_counts": {
    "audioInput": 302,
    "audioOutput": 0,
    "imageOutput": 0,
    "videoInput": 407,
    "vision": 2072
  },
  "catalogue_fields": [
    "capabilities",
    "context_length",
    "id",
    "max_completion_tokens",
    "object",
    "owned_by"
  ],
  "count": 3861,
  "direct_probes": [
    {
      "bytes": 183,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "audio-alt",
      "seconds": 1.1,
      "status": 400
    },
    {
      "bytes": 348,
      "content_type": "application/json",
      "error_keys": [
        "message"
      ],
      "keys": [
        "error"
      ],
      "probe": "audio-chat",
      "seconds": 32.0,
      "status": 503
    },
    {
      "bytes": 183,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "audio",
      "seconds": 1.0,
      "status": 400
    },
    {
      "bytes": 25801,
      "content_type": "application/json",
      "data_count": 1,
      "data_item_keys": [
        "object",
        "embedding",
        "index"
      ],
      "embedding_dimensions": 2048,
      "keys": [
        "object",
        "data",
        "model",
        "usage"
      ],
      "probe": "embeddings",
      "seconds": 7.6,
      "status": 200
    },
    {
      "bytes": 180,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "image-alt",
      "seconds": 1.0,
      "status": 400
    },
    {
      "bytes": 180,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "image-alt2",
      "seconds": 1.1,
      "status": 400
    },
    {
      "bytes": 213,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "image-chat",
      "seconds": 1.1,
      "status": 404
    },
    {
      "bytes": 185,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "image",
      "seconds": 1.1,
      "status": 400
    },
    {
      "bytes": 180,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "video-alt",
      "seconds": 1.1,
      "status": 400
    },
    {
      "bytes": 902,
      "content_type": "application/json",
      "error_keys": [
        "message"
      ],
      "keys": [
        "error"
      ],
      "probe": "video-chat",
      "seconds": 4.3,
      "status": 503
    },
    {
      "bytes": 180,
      "content_type": "application/json",
      "error_keys": [
        "message",
        "type",
        "code"
      ],
      "keys": [
        "error"
      ],
      "probe": "video",
      "seconds": 1.1,
      "status": 400
    }
  ],
  "format": "forest-model-discovery-v1",
  "limitations": [
    "input modality does not prove output endpoint support",
    "catalogue entries do not prove generation route availability"
  ],
  "modalities_fields_present": false,
  "videoOutput_field_present": false
}
```

## Probe runs

```json
{
  "endpoints": [
    {
      "evidence_kind": "fixture",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "modality": "text",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "PASS"
    },
    {
      "dimensions": [
        2048
      ],
      "evidence_kind": "fixture",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "modality": "embedding",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "PASS"
    },
    {
      "evidence_kind": "fixture",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "http": 502,
      "modality": "image",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "FAIL"
    },
    {
      "evidence_kind": "fixture",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "http": 202,
      "modality": "video",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "FAIL"
    },
    {
      "decoded": true,
      "evidence_kind": "fixture",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "modality": "audio",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "PASS"
    },
    {
      "evidence_kind": "external-api",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "modality": "text",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "PASS"
    },
    {
      "dimensions": [
        4096
      ],
      "evidence_kind": "external-api",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "modality": "embedding",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "PASS"
    },
    {
      "evidence_kind": "external-api",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "http": 502,
      "modality": "image",
      "real_generation": "FAIL",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "FAIL"
    },
    {
      "evidence_kind": "external-api",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "modality": "video",
      "real_generation": "FAIL",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "FAIL"
    },
    {
      "evidence_kind": "external-api",
      "execution_path": "live_native_windows_trial",
      "final_source_rerun": false,
      "http": 502,
      "modality": "audio",
      "real_generation": "FAIL",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "FAIL"
    }
  ],
  "recovery": [
    {
      "check": "windows_forced_kill_recovery",
      "evidence_kind": "windows-service",
      "execution_path": "live_native_windows_trial",
      "seconds": 71.158,
      "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b",
      "status": "PASS"
    },
    {
      "check": "windows_prelogin_reboot",
      "evidence_kind": "windows-service",
      "execution_path": "live_native_windows_trial",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "FAIL",
      "task_scheduler_error": 2147943726
    },
    {
      "check": "windows_network_reconnect",
      "evidence_kind": "native-worker",
      "execution_path": "live_native_windows_trial",
      "reason": "final_healthy_reconnect_receipt_missing",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "UNVERIFIED"
    },
    {
      "check": "master_restart_inflight_job",
      "evidence_kind": "native-worker",
      "execution_path": "live_native_windows_trial",
      "reason": "final_inflight_recovery_receipt_missing",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "UNVERIFIED"
    },
    {
      "check": "postgresql_outage_recovery",
      "evidence_kind": "windows-service",
      "execution_path": "live_native_windows_trial",
      "seconds": 26.615,
      "source_commit": "dad3434af2d397b43140b939e28c303bffeadf4b",
      "status": "PASS"
    },
    {
      "check": "generated_log_rotation",
      "evidence_kind": "windows-service",
      "execution_path": "live_native_windows_trial",
      "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
      "status": "PASS"
    }
  ]
}
```

## Activation

```json
{
  "final_source_activated": false,
  "historical_activation_only": true,
  "linux_sha256": "a177e4c0b5b66b1b2d64eac6548971183a27bfdf1fc32996b8aa40098d89c980",
  "native_startup_owns_fixture": true,
  "native_workers": 2,
  "rust_tree": "12394c85f284f08c2a12cb14a827d95bda3fda97",
  "source_commit": "ac1c93b8702c2fdaa8ff8c56488d30d9e12b8447",
  "standalone_fixture_disabled": true,
  "windows_sha256": "c377828d5af08453f76a4cf8a7808161ec8a5c7afb6d819ca9894d08fd28bc0e"
}
```

## Scoped cleanup

```json
{
  "deletion_checked_at": "2026-12-06T07:15:47.961916+00:00",
  "local_units_stopped_or_absent": true,
  "resource_group_exists": false,
  "ttl": {
    "deletion_service_completed_at": "2026-12-06T07:12:22+00:00",
    "deletion_service_result": "success",
    "deletion_service_started_at": "2026-12-06T07:10:05+00:00",
    "expires_at": "2026-12-05T21:20:18.564571+00:00",
    "expiry_precision": "full_deletion_not_proven_at_scheduled_time",
    "preprovision_deletion_timer_verified": true,
    "provision_started_at": "2026-12-05T16:23:28.046334+00:00",
    "provision_timestamp_basis": "vm_arm_deployment_timestamp_minus_duration",
    "resource_group_creation_after_timer_verified": true,
    "timer_activated_at": "2026-12-05T16:20:19.267846+00:00",
    "timer_timestamp_basis": "preprovision_verified_receipt_file_mtime",
    "ttl_seconds": 18000,
    "vm_shutdown_execution_verified": false,
    "vm_shutdown_fallback_verified": true
  }
}
```

## Controller timestamps

```json
{
  "completed_at": "2026-12-06T07:38:34.324255+00:00",
  "started_at": "2026-12-05T16:20:18.564571+00:00"
}
```

## Missing acceptance requirements

- activated_linux_binary_identity
- activated_windows_binary_identity
- check_artifact_ownership
- check_master_restart_inflight_job
- check_windows_network_reconnect
- check_windows_prelogin_reboot
- endpoint_fixture_image
- endpoint_fixture_video
- endpoint_external-api_image
- endpoint_external-api_video
- endpoint_external-api_audio

## Limits

- Overall native Windows acceptance failed and remains incomplete. Final locally fixed source was not deployed before the authorized trial expired.
- The two actual Windows workers ran earlier sources. The latest activation is in activation and source_builds.live_trial; initial source artifacts are in source_builds.earlier_live_trial. Every live result identifies its source separately.
- No additional resource group or VM was created after expiry. The original two Windows VMs and all resources in the trial group are now absent.
- The five-hour deletion timer and Azure VM shutdown fallback were enabled before testing. Exact scheduled-time deletion and execution of VM shutdown were not verified; persistent deletion service later succeeded.
- Real external chat, translations and embeddings passed. Tested external image, video and audio generation candidates rejected requests; no real generation success is established.
- The 3861-row model catalogue had no modalities fields. Vision, audioInput and videoInput describe input support; imageOutput and audioOutput were false for every row; videoOutput was absent.
- Fixture image and video failed on live Windows with lease-expiry errors. The clock fix passed local real TLS worker regressions but has no final-source Azure rerun.
- Prelogin reboot reached the startup trigger but Task Scheduler rejected the account logon with error 2147943726. The underlying credential failure is unresolved.
- Final-source network reconnect, inflight master restart, artifact ownership and complete recovery acceptance remain unverified. Earlier-source kill and PostgreSQL recovery proofs are retained separately.
- The last retained measured database snapshot had 54 jobs, 64 attempts, 292 events, zero active leases, zero expired leases and 4 fenced sessions. It is not a final cleanup snapshot; the temporary database was absent after resume.
- Initial fixture missing fields/assets, test-reader sharing collision and expired admin-session failures are retained as history; corrected reruns are labeled separately.
- CPU-only trial. No physical GPU, CUDA layer offload, real GGUF weights, real ComfyUI inference, 14-machine capacity or production storage acceptance is claimed.
- Approved deterministic loopback services and temporary authenticated artifact storage validate protocol contracts only. Production object storage and TLS deployment require separate acceptance.
- Generated wrapper logs were exercised with a 1024 byte test cap; configured production cap is 16777216 bytes. This is bounded rotation evidence, not production-load saturation evidence.
- Source/build gates use a fresh isolated local PostgreSQL fixture after resume. This test database does not reconstruct missing cloud-trial results.

Historical failed trial reports remain unchanged. Unsupported upstream endpoints and native failures are never counted as generation success.
