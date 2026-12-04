const terminal = (event) => event.type === "complete" || event.type === "error" ||
  ["SUCCEEDED", "FAILED", "CANCELLED"].includes(event.data?.status);

function permanent(message) {
  return Object.assign(new Error(message), { permanent: true });
}

function pause(ms, signal) {
  return new Promise((resolve, reject) => {
    const finish = () => { signal?.removeEventListener("abort", abort); resolve(); };
    const timer = setTimeout(finish, ms);
    const abort = () => { clearTimeout(timer); reject(signal.reason); };
    signal?.addEventListener("abort", abort, { once: true });
    if (signal?.aborted) abort();
  });
}

// Cursor IDs stay strings: PostgreSQL bigint IDs can exceed Number.MAX_SAFE_INTEGER.
export async function readJobEvents(url, { onEvent, onState = () => {}, signal, retryMs = 1000, fetcher = fetch }) {
  let cursor = "0";
  let failures = 0;
  while (!signal?.aborted) {
    let reader;
    try {
      const response = await fetcher(url, {
        signal, credentials: "same-origin", cache: "no-store",
        headers: { Accept: "text/event-stream", ...(cursor === "0" ? {} : { "Last-Event-ID": cursor }) },
      });
      if (!response.ok) {
        const message = `${response.status}: ${(await response.text()).slice(0, 1000)}`;
        if (response.status < 500) throw permanent(message);
        throw new Error(message);
      }
      if (!response.headers.get("content-type")?.includes("text/event-stream") || !response.body) {
        throw permanent("Expected a job event stream");
      }
      reader = response.body.getReader();
      onState("connected");
      failures = 0;
      const decoder = new TextDecoder();
      let buffer = "";
      while (true) {
        const { value, done } = await reader.read();
        buffer += decoder.decode(value, { stream: !done });
        let boundary;
        while ((boundary = /\r?\n\r?\n/.exec(buffer))) {
          const packet = buffer.slice(0, boundary.index);
          buffer = buffer.slice(boundary.index + boundary[0].length);
          if (packet.length > 262144) throw permanent("Job event exceeded the size limit");
          const lines = packet.split(/\r?\n/);
          const field = (name) => lines.filter((line) => line.startsWith(`${name}:`)).map((line) => line.slice(name.length + 1).replace(/^ /, ""));
          const data = field("data").join("\n");
          if (!data) continue; // SSE keepalive comments.
          const id = field("id").at(-1);
          if (!id || !/^\d{1,19}$/.test(id)) throw permanent("Invalid durable event ID");
          if (BigInt(id) <= BigInt(cursor)) continue;
          let payload;
          try { payload = JSON.parse(data); } catch { throw permanent("Invalid job event JSON"); }
          const event = { id, type: field("event").at(-1) || "message", data: payload };
          onEvent(event);
          cursor = id;
          if (terminal(event)) return;
        }
        if (buffer.length > 262144) throw permanent("Job event exceeded the size limit");
        if (done) break;
      }
    } catch (error) {
      if (signal?.aborted) return;
      if (error.permanent) throw error;
    } finally {
      if (reader) await reader.cancel().catch(() => {});
    }
    onState("reconnecting");
    await pause(Math.min(10000, retryMs * 2 ** Math.min(failures++, 4)), signal).catch((error) => {
      if (!signal?.aborted) throw error;
    });
  }
}

export function reduceJobEvent(state = { text: "", resets: 0, cursor: "0", events: [] }, event) {
  if (BigInt(event.id) <= BigInt(state.cursor)) return state;
  let text = state.text;
  if (event.type === "reset") text = "";
  if (event.type === "token") {
    for (const token of event.data.tokens || []) {
      if (typeof token === "string") text += token;
      else for (const choice of token.choices || []) {
        if (typeof choice.delta?.content === "string") text += choice.delta.content;
      }
    }
  }
  return {
    ...state, text: text.slice(-1048576), cursor: event.id,
    resets: state.resets + Number(event.type === "reset"),
    status: event.data.status || state.status,
    result: event.data.result ?? state.result,
    events: [...state.events.slice(-199), event],
  };
}
