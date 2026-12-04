import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { readJobEvents, reduceJobEvent } from "../src/app/cluster/events.mjs";

test("job stream reconnects with durable cursor and decodes split UTF-8", async () => {
  let connections = 0;
  const server = http.createServer((request, response) => {
    connections++;
    response.writeHead(200, { "Content-Type": "text/event-stream" });
    if (connections === 1) {
      assert.equal(request.headers["last-event-id"], undefined);
      const frame = Buffer.from('id: 9007199254740993\nevent: token\ndata: {"tokens":[{"choices":[{"delta":{"content":"🌲"}}]}]}\n\n');
      const split = frame.indexOf(Buffer.from("🌲")) + 1;
      response.write(frame.subarray(0, split));
      setImmediate(() => response.end(frame.subarray(split)));
    } else {
      assert.equal(request.headers["last-event-id"], "9007199254740993");
      response.end('id: 9007199254740994\nevent: complete\ndata: {"status":"SUCCEEDED","result":{}}\n\n');
    }
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const seen = [];
  try {
    await readJobEvents(`http://127.0.0.1:${server.address().port}`, {
      onEvent: (event) => seen.push(event), retryMs: 1,
      signal: AbortSignal.timeout(3000),
    });
    assert.equal(connections, 2);
    assert.equal(seen[0].data.tokens[0].choices[0].delta.content, "🌲");
    assert.equal(seen[1].id, "9007199254740994");
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test("reset discards interrupted text and repeated event ids do not duplicate tokens", () => {
  const token = (id, content) => ({ id, type: "token", data: { tokens: [{ choices: [{ delta: { content } }] }] } });
  let state = reduceJobEvent(undefined, token("1", "old"));
  state = reduceJobEvent(state, token("1", "old"));
  assert.equal(state.text, "old");
  state = reduceJobEvent(state, { id: "2", type: "reset", data: { reason: "retry" } });
  assert.equal(state.text, "");
  assert.equal(state.resets, 1);
  state = reduceJobEvent(state, token("3", "new"));
  assert.equal(state.text, "new");
});

test("stream permission errors stop retrying and expose the response", async () => {
  let calls = 0;
  await assert.rejects(readJobEvents("http://fixture/events", {
    fetcher: async () => { calls++; return new Response('{"error":"forbidden"}', { status: 403 }); },
    onEvent: () => {}, signal: AbortSignal.timeout(1000),
  }), /403.*forbidden/);
  assert.equal(calls, 1);
});
