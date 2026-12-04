#!/usr/bin/python3
import http.server
import json
import os
import pathlib
import subprocess
import sys
import time

mode = "FIXTURE_MODE"
root = pathlib.Path.cwd().parent.parent
args = sys.argv[1:]
embedding = len(args) == 15
assert len(args) in [12, 15], args
if embedding:
    assert args[12:] == ["--embedding", "--pooling", "mean"]
assert args[0] == "-m" and args[2:4] == ["--host", "127.0.0.1"]
assert args[4] == "--port" and args[6:8] == ["-ngl", "99"]
assert args[8] == "-c" and args[10:12] == ["--parallel", "1"]
assert pathlib.Path(args[1]) in [root / "models/tree.gguf", root / "models/tree2.gguf"] or (mode == "lifecycle" and pathlib.Path(args[1]).is_relative_to(root / "models"))
root.joinpath("runtime.pid").write_text(str(os.getpid()))
root.joinpath("runtime.args").write_text(json.dumps(args))
if mode == "crash" or (mode == "lifecycle" and pathlib.Path(args[1]).read_bytes().startswith(b"GGUFfail")):
    sys.exit(12)
descendant = subprocess.Popen(["/bin/sleep", "300"])
root.joinpath("descendant.pid").write_text(str(descendant.pid))
print("offloaded %s/33 layers to GPU" % ("0" if mode == "cpu" else "33"), file=sys.stderr, flush=True)
print("sensitive prompt or token must not be logged", file=sys.stderr, flush=True)

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):
        pass
    def do_GET(self):
        if self.path == "/health":
            if root.joinpath("health-failed").exists():
                self.send_error(503)
                return
            data = {"status": "ok"}
        elif self.path == "/v1/models":
            data = {"data": [{"id": "wrong.gguf" if mode == "wrong" else pathlib.Path(args[1]).name if mode == "basename" else args[1]}]}
        else:
            self.send_error(404)
            return
        body = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert request["model"] == (pathlib.Path(args[1]).name if mode == "basename" else args[1])
        if self.path == "/v1/embeddings":
            assert embedding
            root.joinpath("request.json").write_text(json.dumps(request))
            if mode == "embedding-hang" and request["input"] != "Forest readiness probe":
                root.joinpath("request.started").write_text("ready")
                time.sleep(300)
                return
            values = request["input"]
            count = len(values) if isinstance(values, list) and not isinstance(values[0], int) else 1
            data = [{"object":"embedding", "index":index, "embedding":[0.25, -0.5, 0.75]} for index in range(count)]
            result = {"object":"list", "model":request["model"], "data":data, "usage":{"prompt_tokens":count * 2, "total_tokens":count * 2}}
            if mode == "embedding-wrong":
                result["model"] = "wrong.gguf"
            if mode == "embedding-count":
                result["data"] = []
            if mode == "embedding-index":
                result["data"][0]["index"] = 3
            if mode == "embedding-dimensions":
                result["data"][0]["embedding"] = [0.1] * 4097
            if mode == "embedding-width":
                result["data"][0]["embedding"] = [0.1]
            if mode == "embedding-nan":
                result["data"][0]["embedding"] = [float("nan")]
            if mode == "embedding-oversized":
                result["extra"] = "x" * 196609
            body = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        assert self.path == "/v1/chat/completions" and not embedding
        assert request["stream"] and request["stream_options"]["include_usage"]
        root.joinpath("request.json").write_text(json.dumps(request))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        if mode in ["hang", "oom", "disk", "runtime-crash"]:
            self.wfile.write(b': waiting\n\n')
            self.wfile.flush()
            root.joinpath("request.started").write_text("ready")
            if mode == "runtime-crash":
                os._exit(9)
            if mode in ["oom", "disk"]:
                print("CUDA error: out of memory" if mode == "oom" else "No space left on device", file=sys.stderr, flush=True)
            time.sleep(300)
            return
        data = [
            {"id": "chat-fixture", "model": args[1], "choices": [{"index": 0, "delta": {"role":"assistant", "content": "🌲", "tool_calls": [{"index":0,"id":"call-1","type":"function","function":{"name":"grow","arguments":"{"}}]}, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {"tool_calls": [{"index":0,"function":{"arguments":"}"}}]}, "finish_reason": "tool_calls"}]},
            {"choices": [], "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4}},
        ]
        if mode == "many":
            data = [{"choices":[{"index":0,"delta":{"content":"x"},"finish_reason":None}]} for _ in range(100)]
        if mode == "pause-stream":
            first = ("data: " + json.dumps(data.pop(0), ensure_ascii=False) + "\n\n").encode()
            self.wfile.write(first)
            self.wfile.flush()
            root.joinpath("first-event.sent").write_text("ready")
            time.sleep(1)
        wire = b"".join(("data: " + json.dumps(item, ensure_ascii=False) + "\r\n\r\n").encode() for item in data) + b'data: [DONE]\n\n'
        for byte in wire:
            self.wfile.write(bytes([byte]))
            self.wfile.flush()
        self.close_connection = True

http.server.ThreadingHTTPServer(("127.0.0.1", int(args[5])), Handler).serve_forever()
