// Explicit HTTP loopback Bot API fixture. Never contacts Telegram.
import http from "node:http";

export async function startTelegramFixture({ secret, webhookUrl }) {
  const calls = [];
  let registered = false;
  const server = http.createServer(async (request, response) => {
    const chunks = [];
    let size = 0;
    for await (const chunk of request) {
      size += chunk.length;
      if (size > 65536) { response.writeHead(413).end(); return; }
      chunks.push(chunk);
    }
    let body;
    try { body = JSON.parse(Buffer.concat(chunks).toString() || "{}"); }
    catch { response.writeHead(400).end(); return; }
    const method = request.url.slice(1);
    // Do not retain private webhook secrets in diagnostic call receipts.
    const { secret_token: omitted, ...safeBody } = body;
    calls.push({ method, body: safeBody });
    let result;
    if (method === "getMe") result = { id: 11223344, is_bot: true, username: "forest_fixture_bot" };
    else if (method === "getWebhookInfo") result = { url: registered ? webhookUrl : "", pending_update_count: 0 };
    else if (method === "setWebhook") {
      if (body.url !== webhookUrl || body.secret_token !== secret || body.drop_pending_updates !== false || JSON.stringify(body.allowed_updates) !== '["message","callback_query"]') {
        response.writeHead(400, { "Content-Type": "application/json" }).end(JSON.stringify({ ok: false })); return;
      }
      registered = true; result = true;
    } else if (method === "sendMessage" || method === "answerCallbackQuery") result = true;
    else { response.writeHead(404).end(); return; }
    response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ ok: true, result }));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { endpoint: `http://127.0.0.1:${server.address().port}`, calls, close: () => new Promise((resolve) => server.close(resolve)) };
}
