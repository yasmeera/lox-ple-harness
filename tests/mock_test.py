#!/usr/bin/env python3
"""Local protocol test: mock evaluator + mock model + mock MCP server.

Runs the real serve.py end to end without Docker or a real model key.
Checks: WebSocket handshake/frames, planner->worker->verifier flow,
bash/read/write tools, MCP initialize/tools-list/tools-call, usage/log/done
messages, short-task mode, and cancel handling.
"""
import base64
import hashlib
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


# ---------------- mock model (OpenAI-compatible, streaming) ----------------
class MockModel(BaseHTTPRequestHandler):
    delay = 0.0
    calls = 0

    def log_message(self, *a):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        MockModel.calls += 1
        if MockModel.delay:
            time.sleep(MockModel.delay)
        messages = body["messages"]
        system = messages[0]["content"]
        if isinstance(system, list):
            system = system[0]["text"]
        tool_results = [m for m in messages if m.get("role") == "tool"]
        n = len(tool_results)
        content, tool_call = "", None
        if "PLANNER" in system:
            if n == 0:
                tool_call = ("bash", {"command": "ls -la"})
            else:
                content = "PLAN: A deliverable hello.txt; B ledger; C inputs; D method; E risks."
        elif "VERIFIER" in system:
            if n == 0:
                tool_call = ("bash", {"command": "cat hello.txt"})
            else:
                content = "PASS\nChecked hello.txt exists with expected content."
        elif "OPTIMIZATION" in system:
            content = "Deliverable hello.txt kept; already optimal. Verified on disk."
        else:  # worker / fixer
            if n == 0:
                tool_call = ("mcp_tools", {})
            elif n == 1:
                tool_call = ("mcp_call", {"server": "apps", "tool": "echo",
                                          "arguments": {"text": "hi"}})
            elif n == 2:
                tool_call = ("write_file", {"path": "hello.txt",
                                            "content": "hello ple\n"})
            elif n == 3:
                tool_call = ("read_file", {"path": "hello.txt"})
            else:
                content = ("Produced hello.txt at hello.txt with content "
                           "'hello ple'. MCP echo verified. Self-check passed.")
        delta = {"role": "assistant"}
        if content:
            delta["content"] = content
        if tool_call:
            delta["tool_calls"] = [{
                "index": 0, "id": f"call_{MockModel.calls}", "type": "function",
                "function": {"name": tool_call[0],
                             "arguments": json.dumps(tool_call[1])},
            }]
        chunk = {"choices": [{"delta": delta,
                              "finish_reason": "tool_calls" if tool_call else "stop"}],
                 "usage": {"prompt_tokens": 100, "completion_tokens": 20}}
        payload = f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n".encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


# ---------------- mock MCP server ----------------
class MockMCP(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = req.get("method")
        if method == "notifications/initialized":
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if method == "initialize":
            result = {"protocolVersion": "2025-03-26", "capabilities": {},
                      "serverInfo": {"name": "mock", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": [{"name": "echo", "description": "echo text",
                                 "inputSchema": {"type": "object",
                                                 "properties": {"text": {"type": "string"}}}}]}
        elif method == "tools/call":
            result = {"content": [{"type": "text",
                                   "text": "echo:" + req["params"]["arguments"]["text"]}]}
        else:
            result = {}
        payload = json.dumps({"jsonrpc": "2.0", "id": req.get("id"),
                              "result": result}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Mcp-Session-Id", "mock-session-1")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


# ---------------- mock evaluator (WebSocket client) ----------------
class Evaluator:
    def __init__(self, port, workdir, mcp_url):
        self.workdir = workdir
        self.mcp_url = mcp_url
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=30)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((
            f"GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\n"
            f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n").encode())
        data = b""
        while b"\r\n\r\n" not in data:
            data += self.sock.recv(4096)
        head, _, rest = data.partition(b"\r\n\r\n")
        assert b"101" in head.split(b"\r\n")[0], head
        self.buf = rest
        self.messages = []

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send(self, obj):
        payload = json.dumps(obj).encode()
        mask = os.urandom(4)
        header = bytes([0x81])
        n = len(payload)
        if n < 126:
            header += bytes([0x80 | n])
        elif n < 65536:
            header += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            header += bytes([0x80 | 127]) + struct.pack(">Q", n)
        masked = bytes(c ^ mask[i % 4] for i, c in enumerate(payload))
        self.sock.sendall(header + mask + masked)

    def recv(self):
        fragments = []
        while True:
            b0, b1 = self._read_exact(2)
            fin, opcode = b0 & 0x80, b0 & 0x0F
            length = b1 & 0x7F
            if length == 126:
                length = struct.unpack(">H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", self._read_exact(8))[0]
            payload = self._read_exact(length) if length else b""
            if opcode == 0x8:
                return None
            if opcode in (0x9, 0xA):
                continue
            fragments.append(payload)
            if fin:
                return json.loads(b"".join(fragments).decode())

    def handle(self, msg):
        t, rid = msg.get("type"), msg.get("id")
        if t == "exec":
            proc = subprocess.run(["bash", "-c", msg["command"]], cwd=self.workdir,
                                  capture_output=True, text=True,
                                  timeout=msg.get("timeout_sec") or 120)
            self.send({"type": "result", "id": rid, "exit_code": proc.returncode,
                       "output": proc.stdout + proc.stderr,
                       "truncated": False, "timed_out": False})
        elif t == "read_file":
            path = os.path.join(self.workdir, msg["path"])
            if os.path.isfile(path):
                data = open(path, "rb").read()
                self.send({"type": "result", "id": rid, "ok": True,
                           "content_b64": base64.b64encode(data).decode(),
                           "size": len(data), "truncated": False})
            else:
                self.send({"type": "result", "id": rid, "ok": False,
                           "error": "not found"})
        elif t == "write_file":
            path = os.path.join(self.workdir, msg["path"])
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            mode = "ab" if msg.get("append") else "wb"
            data = base64.b64decode(msg.get("content_b64") or "")
            with open(path, mode) as f:
                f.write(data)
            self.send({"type": "result", "id": rid, "ok": True, "size": len(data)})
        elif t == "http":
            import urllib.request
            req = urllib.request.Request(
                msg["url"], data=base64.b64decode(msg.get("body_b64") or ""),
                headers=msg.get("headers") or {}, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    body, status, headers = resp.read(), resp.status, dict(resp.headers)
            except urllib.error.HTTPError as e:
                body, status, headers = e.read(), e.code, dict(e.headers)
            self.send({"type": "result", "id": rid, "ok": True, "status": status,
                       "headers": headers,
                       "body_b64": base64.b64encode(body).decode(),
                       "truncated": False})

    def run_task(self, instruction, timeout_sec, cancel_after=None):
        self.send({
            "type": "task", "protocol": 1, "session": "mock",
            "instruction": instruction, "workdir": self.workdir,
            "limits": {"agent_timeout_sec": timeout_sec, "exec_timeout_sec": 600,
                       "max_output_bytes": 100000, "max_write_bytes": 10000000},
            "mcp_servers": [{"name": "apps", "url": self.mcp_url,
                             "transport": "streamable-http"}],
        })
        if cancel_after:
            threading.Timer(cancel_after,
                            lambda: self.send({"type": "cancel",
                                               "reason": "timeout"})).start()
        self.sock.settimeout(120)
        while True:
            msg = self.recv()
            if msg is None:
                return None
            self.messages.append(msg)
            if msg.get("type") == "done":
                return msg
            if msg.get("type") in ("exec", "read_file", "write_file", "http"):
                self.handle(msg)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_harness(model_port):
    port = free_port()
    env = {**os.environ, "PORT": str(port),
           "MODEL_BASE_URL": f"http://127.0.0.1:{model_port}/v1",
           "MODEL_API_KEY": "mock-key", "MODEL_NAME": "claude-opus-5-5",
           "no_proxy": "127.0.0.1", "NO_PROXY": "127.0.0.1"}
    for k in list(env):
        if k.lower() in ("http_proxy", "https_proxy", "all_proxy"):
            del env[k]
    proc = subprocess.Popen([sys.executable, os.path.join(ROOT, "serve.py")],
                            env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            break
        except OSError:
            time.sleep(0.1)
    # NOTE: the probe connection above is accepted as the one connection by
    # serve(); restart cleanly instead.
    proc.kill()
    proc.wait()
    proc = subprocess.Popen([sys.executable, os.path.join(ROOT, "serve.py")],
                            env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)
    time.sleep(0.5)
    return proc, port


def main():
    model_srv = ThreadingHTTPServer(("127.0.0.1", 0), MockModel)
    mcp_srv = ThreadingHTTPServer(("127.0.0.1", 0), MockMCP)
    threading.Thread(target=model_srv.serve_forever, daemon=True).start()
    threading.Thread(target=mcp_srv.serve_forever, daemon=True).start()
    model_port = model_srv.server_address[1]
    mcp_url = f"http://127.0.0.1:{mcp_srv.server_address[1]}/mcp/"

    # 1) full role flow
    with tempfile.TemporaryDirectory() as workdir:
        open(os.path.join(workdir, "input.txt"), "w").write("input data\n")
        proc, port = start_harness(model_port)
        ev = Evaluator(port, workdir, mcp_url)
        t0 = time.time()
        done = ev.run_task("Write hello.txt containing 'hello ple'.", 3600)
        elapsed = time.time() - t0
        proc.wait(timeout=10)
        hello = open(os.path.join(workdir, "hello.txt")).read() \
            if os.path.exists(os.path.join(workdir, "hello.txt")) else ""
        types = [m.get("type") for m in ev.messages]
        check("full flow done", bool(done and done.get("final_message")),
              f"{elapsed:.1f}s final={ (done or {}).get('final_message','')[:80]!r}")
        check("deliverable written", hello == "hello ple\n", repr(hello))
        check("usage reported", "usage" in types, f"types={sorted(set(types))}")
        check("mcp http used", "http" in types)

    # 2) short-task (smoke) mode
    with tempfile.TemporaryDirectory() as workdir:
        proc, port = start_harness(model_port)
        ev = Evaluator(port, workdir, mcp_url)
        done = ev.run_task("Write hello.txt containing 'hello ple'.", 600)
        proc.wait(timeout=10)
        check("smoke mode done", bool(done),
              f"hello={os.path.exists(os.path.join(workdir, 'hello.txt'))}")

    # 3) cancel during a slow model call
    MockModel.delay = 30.0
    with tempfile.TemporaryDirectory() as workdir:
        proc, port = start_harness(model_port)
        ev = Evaluator(port, workdir, mcp_url)
        t0 = time.time()
        done = ev.run_task("Write hello.txt.", 3600, cancel_after=2.0)
        elapsed = time.time() - t0
        proc.wait(timeout=10)
        check("cancel -> done quickly", bool(done) and elapsed < 15,
              f"{elapsed:.1f}s")
    MockModel.delay = 0.0

    failed = [r for r in RESULTS if not r[1]]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed; "
          f"mock model calls={MockModel.calls}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
