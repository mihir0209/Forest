import test from "node:test";
import assert from "node:assert/strict";
import { installClusterCsrfFetch } from "../src/shared/utils/clusterCsrf.mjs";

function fixtureScope() {
  const calls = [];
  const scope = {
    location: { origin: "https://forest.test" },
    fetch: async (...args) => { calls.push(args); return new Response("ok"); },
  };
  return { scope, calls };
}

test("same-origin Request mutations retain form bodies and caller headers", async () => {
  const { scope, calls } = fixtureScope();
  const original = scope.fetch;
  const restore = installClusterCsrfFetch("fresh-csrf", scope);
  const form = new FormData();
  form.set("setting", "value");
  const request = new Request("https://forest.test/api/settings", {
    method: "PATCH", body: form, headers: { "X-Request-Id": "request-1" },
  });
  await scope.fetch(request);
  const sent = calls[0][0];
  assert.equal(sent.method, "PATCH");
  assert.equal(sent.headers.get("X-CSRF-Token"), "fresh-csrf");
  assert.equal(sent.headers.get("X-Request-Id"), "request-1");
  assert.equal((await sent.formData()).get("setting"), "value");
  restore();
  assert.equal(scope.fetch, original);
});

test("third-party requests and reads pass through unchanged", async () => {
  const { scope, calls } = fixtureScope();
  const restore = installClusterCsrfFetch("private-csrf", scope);
  const external = new Request("https://provider.test/update", { method: "POST", body: "x" });
  await scope.fetch(external);
  await scope.fetch("https://forest.test/api/read");
  assert.equal(calls[0][0], external);
  assert.equal(calls[1][0], "https://forest.test/api/read");
  restore();
});

test("Request init method overrides determine whether CSRF is attached", async () => {
  const { scope, calls } = fixtureScope();
  const restore = installClusterCsrfFetch("override-token", scope);
  await scope.fetch(new Request("https://forest.test/api/settings"), { method: "PATCH", body: "{}" });
  assert.equal(calls[0][0].method, "PATCH");
  assert.equal(calls[0][0].headers.get("X-CSRF-Token"), "override-token");
  const request = new Request("https://forest.test/api/settings", { method: "DELETE" });
  await scope.fetch(request, { method: "GET" });
  assert.equal(calls[1][0], request);
  assert.equal(calls[1][1].method, "GET");
  restore();
});

test("explicit tokens survive and refreshed session tokens replace the old value", async () => {
  const { scope, calls } = fixtureScope();
  const restoreFirst = installClusterCsrfFetch("old-token", scope);
  const restoreSecond = installClusterCsrfFetch("new-token", scope);
  const callerToken = "existing-caller-token";
  await scope.fetch("/api/settings", { method: "POST", headers: { "X-CSRF-Token": callerToken }, body: "{}" });
  await scope.fetch("/api/settings", { method: "DELETE", body: "" });
  assert.equal(calls[0][0].headers.get("X-CSRF-Token"), callerToken);
  assert.equal(calls[1][0].headers.get("X-CSRF-Token"), "new-token");
  restoreFirst();
  restoreSecond();
});
