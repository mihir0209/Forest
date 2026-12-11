// Read-only sample responses for the local cluster UI preview.
const now = new Date().toISOString();
const workers = [
  { id: "studio-gpu-01", hostname: "studio-gpu-01", status: "online", connected: true, telemetry_current: true, runtime_healthy: true, drained: false, vram_total_mb: 24576, vram_free_mb: 17408, disk_free_bytes: 824633720832, capacity: 2, last_heartbeat_at: now, active_jobs: [], inventory: [{ model_id: "forest-text", version: "v1", state: "VERIFIED", is_loaded: true }], capabilities_json: { telemetry: { gpus: [{ name: "NVIDIA RTX 4090", temperature_c: 54, utilization_percent: 42 }] }, command_profiles: [{ id: "diagnostics", parameter_mode: "fixed" }], command_profiles_session: "demo-session" }, active_session_id: "demo-session", os_info: "Windows 11" },
  { id: "media-node-02", hostname: "media-node-02", status: "offline", connected: false, telemetry_current: false, runtime_healthy: false, drained: false, vram_total_mb: 16384, vram_free_mb: 12000, disk_free_bytes: 322122547200, capacity: 1, last_heartbeat_at: now, active_jobs: [], inventory: [], capabilities_json: { command_profiles: [] }, os_info: "Windows 11" },
];
const models = [
  { model_id: "forest-text", version: "v1", id: "cluster/forest-text@v1", workload: "text", runtime: "openai-compatible", available: true, capabilities: ["chat-stream"], min_vram_mb: 0, min_disk_bytes: 0, manifest_sha256: "sample", manifest_json: { endpoint_profile: { upstream_model: "forest-text" } } },
  { model_id: "forest-image", version: "v1", id: "cluster/forest-image@v1", workload: "image", runtime: "comfyui", available: false, availability_reason: "no_eligible_worker", min_vram_mb: 8192, min_disk_bytes: 8589934592, manifest_sha256: "sample", manifest_json: { files: [] } },
];
const jobs = [
  { id: "demo-job-102", status: "SUCCEEDED", workload: "text", model_id: "forest-text", model_version: "v1", created_at: now, completed_at: now, attempts: [], request_json: { messages: [{ role: "user", content: "Summarize the status of the fleet." }] }, result_json: { text: "One worker is ready for text jobs. The media worker is offline." } },
  { id: "demo-job-101", status: "SUCCEEDED", workload: "text", model_id: "forest-text", model_version: "v1", created_at: now, completed_at: now, attempts: [], result_json: { text: "The fleet has one connected worker and one offline worker." } },
];
const deployments = [{ id: "demo-deployment-01", action: "GET_STATUS", status: "SUCCEEDED", created_at: now, canary_worker_id: "studio-gpu-01", batch_size: 1, targets: [{ worker_id: "studio-gpu-01", status: "SUCCEEDED", result: { profile_id: "diagnostics", exit_code: 0, duration_ms: 420, stdout: "Worker healthy", stderr: "" } }] }];
const users = [{ id: "demo-operator", email: "operator@example.invalid", display_name: "Sample operator", status: "active", roles: ["operator"], mfa_enabled: true, quotas: { daily_jobs: 50 } }, { id: "demo-user", email: "user@example.invalid", display_name: "Sample user", status: "active", roles: ["user"], mfa_enabled: false, quotas: { daily_jobs: 10 } }];

export function isClusterDemo() {
  if (typeof window === "undefined" || !["localhost", "127.0.0.1"].includes(window.location.hostname)) return false;
  const param = new URLSearchParams(window.location.search).get("demo");
  if (param === "1") sessionStorage.setItem("forest.cluster.demo", "1");
  if (param === "0") sessionStorage.removeItem("forest.cluster.demo");
  return sessionStorage.getItem("forest.cluster.demo") === "1";
}

export function demoResponse(path) {
  const url = new URL(path, "http://localhost");
  const route = url.pathname;
  if (route === "/v1/admin/workers") return { workers };
  if (route.startsWith("/v1/admin/workers/")) return workers.find(worker => worker.id === decodeURIComponent(route.split("/").at(-1)));
  if (route === "/v1/admin/models") return { models };
  if (route === "/api/cluster/models") return { models };
  if (route === "/v1/admin/deployments") return { deployments };
  if (route.startsWith("/v1/admin/deployments/")) return deployments.find(deployment => deployment.id === decodeURIComponent(route.split("/").at(-1)));
  if (route === "/v1/admin/worker-release") return { configured: false };
  if (route === "/v1/jobs") return { jobs };
  if (route.startsWith("/v1/jobs/")) return jobs.find(job => job.id === decodeURIComponent(route.split("/").at(-1)));
  if (route === "/api/admin/users") return { users };
  if (route === "/api/cluster/admin/audit") return { events: [{ id: "demo-audit-01", created_at: now, action: "worker.enrolled", outcome: "recorded", target: "studio-gpu-01", actor: "Sample administrator" }] };
  if (route === "/api/cluster/auth/mfa/authenticators") return { authenticators: [], max_authenticators: 5 };
  if (route === "/api/cluster/admin/telegram") return { configured: { bot_token: false, transport: false, webhook_secret: false, webhook_url: false }, webhook_url: "", bindings: [], accounts: [], sensitive_actions_expires_at: null };
  if (route === "/v1/admin/packages") return { packages: [], recipes: [] };
  if (route === "/v1/admin/models/registration-config") return { };
  return undefined;
}
