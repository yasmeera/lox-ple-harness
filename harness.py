#!/usr/bin/env python3
"""PLE agent harness: planner -> worker -> verifier -> fix/optimize.

Pure Python standard library (no pip dependencies): implements the
competition WebSocket protocol (RFC 6455 server side) and calls the
Google-sponsored model through its OpenAI-compatible endpoint using the
environment variables injected by the evaluator. No API keys are stored
in this repository.
"""
import base64
import hashlib
import json
import os
import socket
import struct
import threading
import time
import urllib.error
import urllib.request

# --------------------------------------------------------------------------
# WebSocket server (single connection, server side of RFC 6455)
# --------------------------------------------------------------------------
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class Cancelled(Exception):
    pass


class WSConnection:
    def __init__(self, sock):
        self.sock = sock
        self.buf = b""
        self.send_lock = threading.Lock()
        self.closed = False

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("socket closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def handshake(self):
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("closed during handshake")
            data += chunk
            if len(data) > 65536:
                raise ConnectionError("handshake too large")
        head, _, rest = data.partition(b"\r\n\r\n")
        self.buf = rest
        key = None
        for line in head.decode("iso-8859-1").split("\r\n")[1:]:
            if ":" in line:
                name, _, value = line.partition(":")
                if name.strip().lower() == "sec-websocket-key":
                    key = value.strip()
        if not key:
            raise ConnectionError("missing Sec-WebSocket-Key")
        accept = base64.b64encode(
            hashlib.sha1((key + WS_GUID).encode()).digest()
        ).decode()
        resp = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        self.sock.sendall(resp.encode())

    def _send_frame(self, opcode, payload):
        if isinstance(payload, str):
            payload = payload.encode()
        header = bytes([0x80 | opcode])
        n = len(payload)
        if n < 126:
            header += bytes([n])
        elif n < 65536:
            header += bytes([126]) + struct.pack(">H", n)
        else:
            header += bytes([127]) + struct.pack(">Q", n)
        with self.send_lock:
            self.sock.sendall(header + payload)

    def send_text(self, text):
        self._send_frame(0x1, text)

    def recv_text(self):
        """Return next complete text message, or None on close."""
        fragments = []
        while True:
            b0, b1 = self._read_exact(2)
            fin = b0 & 0x80
            opcode = b0 & 0x0F
            masked = b1 & 0x80
            length = b1 & 0x7F
            if length == 126:
                length = struct.unpack(">H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", self._read_exact(8))[0]
            mask = self._read_exact(4) if masked else None
            payload = self._read_exact(length) if length else b""
            if mask:
                payload = bytes(c ^ mask[i % 4] for i, c in enumerate(payload))
            if opcode == 0x8:  # close
                try:
                    self._send_frame(0x8, b"")
                except OSError:
                    pass
                return None
            if opcode == 0x9:  # ping -> pong
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:  # pong
                continue
            fragments.append(payload)
            if fin:
                return b"".join(fragments).decode("utf-8", "replace")


# --------------------------------------------------------------------------
# Competition protocol client
# --------------------------------------------------------------------------
class TaskBridge:
    def __init__(self, ws):
        self.ws = ws
        self.counter = 0
        self.lock = threading.Lock()
        self.pending = {}  # id -> [Event, value]
        self.cancel_event = threading.Event()
        self.task = None
        self.task_event = threading.Event()
        self.reader = threading.Thread(target=self._read_loop, daemon=True)

    def start(self):
        self.reader.start()

    def _read_loop(self):
        try:
            while True:
                text = self.ws.recv_text()
                if text is None:
                    break
                try:
                    msg = json.loads(text)
                except ValueError:
                    continue
                mtype = msg.get("type")
                if mtype == "task":
                    self.task = msg
                    self.task_event.set()
                elif mtype == "cancel":
                    self.cancel_event.set()
                elif mtype == "result":
                    with self.lock:
                        slot = self.pending.pop(str(msg.get("id")), None)
                    if slot:
                        slot[1] = msg
                        slot[0].set()
        except (ConnectionError, OSError):
            pass
        finally:
            self.cancel_event.set()
            self.task_event.set()
            with self.lock:
                slots = list(self.pending.values())
                self.pending.clear()
            for slot in slots:
                slot[1] = {"ok": False, "error": "connection closed"}
                slot[0].set()

    def send(self, obj):
        self.ws.send_text(json.dumps(obj))

    def log(self, text):
        try:
            self.send({"type": "log", "text": str(text)[:2000]})
        except OSError:
            pass

    def call(self, request, wait_sec=None):
        with self.lock:
            self.counter += 1
            rid = str(self.counter)
            slot = [threading.Event(), None]
            self.pending[rid] = slot
        self.send({**request, "id": rid})
        deadline = time.monotonic() + (wait_sec or 3600)
        while not slot[0].wait(0.5):
            if self.cancel_event.is_set():
                raise Cancelled()
            if time.monotonic() > deadline:
                with self.lock:
                    self.pending.pop(rid, None)
                return {"ok": False, "error": "harness-side wait timeout"}
        return slot[1] or {"ok": False, "error": "empty result"}

    # -- typed helpers -----------------------------------------------------
    def exec(self, command, timeout_sec=300):
        return self.call(
            {"type": "exec", "command": command, "timeout_sec": int(timeout_sec)},
            wait_sec=int(timeout_sec) + 120,
        )

    def read_file(self, path):
        return self.call({"type": "read_file", "path": path}, wait_sec=180)

    def write_file(self, path, data_bytes):
        chunk = 8 * 1024 * 1024
        result = {"ok": True, "size": 0}
        if not data_bytes:
            return self.call(
                {"type": "write_file", "path": path, "content_b64": "", "append": False},
                wait_sec=180,
            )
        for i in range(0, len(data_bytes), chunk):
            part = data_bytes[i : i + chunk]
            result = self.call(
                {
                    "type": "write_file",
                    "path": path,
                    "content_b64": base64.b64encode(part).decode(),
                    "append": i > 0,
                },
                wait_sec=300,
            )
            if not result.get("ok"):
                return result
        return result

    def http(self, url, body_bytes, headers=None, timeout_sec=300):
        return self.call(
            {
                "type": "http",
                "method": "POST",
                "url": url,
                "headers": headers or {},
                "body_b64": base64.b64encode(body_bytes).decode(),
                "timeout_sec": int(timeout_sec),
            },
            wait_sec=int(timeout_sec) + 120,
        )


# --------------------------------------------------------------------------
# MCP (Streamable HTTP) client over the protocol's http request
# --------------------------------------------------------------------------
class MCPClient:
    def __init__(self, bridge, servers):
        self.bridge = bridge
        self.servers = {s.get("name", "apps"): s.get("url") for s in (servers or [])}
        self.state = {}  # name -> {session, version, next_id, tools}

    def _rpc(self, name, method, params=None, notify=False):
        url = self.servers[name]
        st = self.state.setdefault(name, {"session": None, "version": None, "next_id": 1})
        payload = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        rid = None
        if not notify:
            rid = st["next_id"]
            st["next_id"] += 1
            payload["id"] = rid
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if st["session"]:
            headers["Mcp-Session-Id"] = st["session"]
        if st["version"]:
            headers["MCP-Protocol-Version"] = st["version"]
        res = self.bridge.http(url, json.dumps(payload).encode(), headers)
        if not res.get("ok"):
            raise RuntimeError(f"MCP http failed: {res.get('error')}")
        resp_headers = {k.lower(): v for k, v in (res.get("headers") or {}).items()}
        if resp_headers.get("mcp-session-id"):
            st["session"] = resp_headers["mcp-session-id"]
        body = base64.b64decode(res.get("body_b64") or "").decode("utf-8", "replace")
        if notify:
            return None
        messages = []
        stripped = body.strip()
        if stripped.startswith("{"):
            messages = [json.loads(stripped)]
        else:  # SSE
            for line in body.splitlines():
                if line.startswith("data:"):
                    try:
                        messages.append(json.loads(line[5:].strip()))
                    except ValueError:
                        pass
        for msg in messages:
            if msg.get("id") == rid:
                if "error" in msg:
                    raise RuntimeError(f"MCP error: {json.dumps(msg['error'])[:1000]}")
                return msg.get("result")
        raise RuntimeError(f"MCP: no reply for id {rid} (status {res.get('status')})")

    def _ensure(self, name):
        st = self.state.setdefault(name, {"session": None, "version": None, "next_id": 1})
        if st.get("ready"):
            return
        result = self._rpc(
            name,
            "initialize",
            {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "lox-ple-harness", "version": "1.0"},
            },
        )
        if isinstance(result, dict) and result.get("protocolVersion"):
            st["version"] = result["protocolVersion"]
        try:
            self._rpc(name, "notifications/initialized", {}, notify=True)
        except Exception:
            pass
        st["ready"] = True

    def list_tools(self, name=None, filter_text=""):
        if not self.servers:
            return "No MCP servers in this task."
        names = [name] if name else list(self.servers)
        out = []
        for n in names:
            if n not in self.servers:
                out.append(f"Unknown MCP server {n!r}; available: {list(self.servers)}")
                continue
            self._ensure(n)
            st = self.state[n]
            if "tools" not in st:
                tools, cursor = [], None
                for _ in range(20):
                    params = {"cursor": cursor} if cursor else {}
                    page = self._rpc(n, "tools/list", params) or {}
                    tools.extend(page.get("tools") or [])
                    cursor = page.get("nextCursor")
                    if not cursor:
                        break
                st["tools"] = tools
            shown = 0
            for tool in st["tools"]:
                blob = json.dumps(tool)
                if filter_text and filter_text.lower() not in blob.lower():
                    continue
                shown += 1
                if shown > 60:
                    out.append("... (more tools; use filter to narrow)")
                    break
                schema = json.dumps(tool.get("inputSchema") or {})[:1200]
                out.append(
                    f"[{n}] {tool.get('name')}: {(tool.get('description') or '')[:300]}\n"
                    f"  inputSchema: {schema}"
                )
            out.append(f"[{n}] total tools: {len(st['tools'])}, shown: {min(shown, 60)}")
        return "\n".join(out)

    def call_tool(self, name, tool, arguments):
        if name not in self.servers:
            # tolerate a single-server task addressed loosely
            if len(self.servers) == 1:
                name = next(iter(self.servers))
            else:
                return f"Unknown MCP server {name!r}; available: {list(self.servers)}"
        self._ensure(name)
        result = self._rpc(name, "tools/call", {"name": tool, "arguments": arguments or {}})
        return json.dumps(result)[:60000] if result is not None else "(empty MCP result)"


# --------------------------------------------------------------------------
# Model client (OpenAI-compatible chat completions, streaming)
# --------------------------------------------------------------------------
class ModelError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class Model:
    def __init__(self, bridge):
        self.bridge = bridge
        self.base = (
            os.environ.get("MODEL_BASE_URL") or os.environ.get("OPENAI_BASE_URL") or ""
        ).rstrip("/")
        self.key = os.environ.get("MODEL_API_KEY") or os.environ.get("OPENAI_API_KEY") or ""
        self.name = os.environ.get("MODEL_NAME") or "claude-opus-5-5"
        self.max_tokens = int(os.environ.get("MAX_OUTPUT_TOKENS", "32000"))
        self.calls = 0
        self.input_tokens = 0
        self.output_tokens = 0

    def _marked(self, messages):
        """Claude prompt-cache breakpoints on system + newest message."""
        if "claude" not in self.name.lower():
            return messages
        out = list(messages)
        for i in {0, len(out) - 1}:
            content = out[i].get("content")
            if isinstance(content, str) and content:
                out[i] = {
                    **out[i],
                    "content": [
                        {
                            "type": "text",
                            "text": content,
                            "cache_control": {"type": "ephemeral"},
                        }
                    ],
                }
        return out

    def _request_once(self, messages, tools, strip_cache=False, max_tokens=None):
        payload = {
            "model": self.name,
            "messages": messages if strip_cache else self._marked(messages),
            "max_tokens": max_tokens or self.max_tokens,
            "stream": True,
        }
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"
        req = urllib.request.Request(
            self.base + "/chat/completions",
            data=json.dumps(payload).encode(),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.key}",
                "Accept": "text/event-stream",
            },
            method="POST",
        )
        try:
            resp = urllib.request.urlopen(req, timeout=1800)
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:2000]
            raise ModelError(f"HTTP {e.code}: {body}", status=e.code)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise ModelError(f"network: {e}", status=None)

        content_parts = []
        tool_calls = {}  # index -> {id, name, arguments}
        usage = {}
        finish = None
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if "application/json" in ctype:
            data = json.loads(resp.read().decode("utf-8", "replace"))
            choice = (data.get("choices") or [{}])[0]
            msg = choice.get("message") or {}
            content_parts.append(msg.get("content") or "")
            for i, tc in enumerate(msg.get("tool_calls") or []):
                fn = tc.get("function") or {}
                tool_calls[i] = {
                    "id": tc.get("id") or f"call_{i}",
                    "name": fn.get("name") or "",
                    "arguments": fn.get("arguments") or "{}",
                }
            usage = data.get("usage") or {}
            finish = choice.get("finish_reason")
        else:
            for raw in resp:
                line = raw.decode("utf-8", "replace").strip()
                if not line.startswith("data:"):
                    continue
                data_str = line[5:].strip()
                if data_str == "[DONE]":
                    break
                try:
                    chunk = json.loads(data_str)
                except ValueError:
                    continue
                if chunk.get("usage"):
                    usage = chunk["usage"]
                for choice in chunk.get("choices") or []:
                    if choice.get("finish_reason"):
                        finish = choice["finish_reason"]
                    delta = choice.get("delta") or {}
                    if delta.get("content"):
                        content_parts.append(delta["content"])
                    for tc in delta.get("tool_calls") or []:
                        idx = tc.get("index", 0)
                        slot = tool_calls.setdefault(
                            idx, {"id": "", "name": "", "arguments": ""}
                        )
                        if tc.get("id"):
                            slot["id"] = tc["id"]
                        fn = tc.get("function") or {}
                        if fn.get("name"):
                            slot["name"] += fn["name"]
                        if fn.get("arguments"):
                            slot["arguments"] += fn["arguments"]
        if finish is None and not content_parts and not tool_calls:
            raise ModelError("stream ended with no output", status=None)
        return "".join(content_parts), [tool_calls[k] for k in sorted(tool_calls)], usage

    def chat(self, messages, tools, deadline):
        """One model turn with retries; raises Cancelled / ModelError."""
        attempts = [
            {},
            {"strip_cache": True},
            {"strip_cache": True, "max_tokens": 8192},
        ]
        backoff = 5
        last_error = None
        while time.monotonic() < deadline:
            if self.bridge.cancel_event.is_set():
                raise Cancelled()
            for opts in attempts:
                try:
                    result_box = {}

                    def run():
                        try:
                            result_box["value"] = self._request_once(
                                messages, tools, **opts
                            )
                        except BaseException as exc:  # noqa: BLE001
                            result_box["error"] = exc

                    thread = threading.Thread(target=run, daemon=True)
                    thread.start()
                    while thread.is_alive():
                        thread.join(0.5)
                        if self.bridge.cancel_event.is_set():
                            raise Cancelled()
                        if time.monotonic() > deadline:
                            raise ModelError("model call exceeded stage deadline")
                    if "error" in result_box:
                        raise result_box["error"]
                    content, tool_calls, usage = result_box["value"]
                    self.calls += 1
                    self.input_tokens += int(usage.get("prompt_tokens") or 0)
                    self.output_tokens += int(usage.get("completion_tokens") or 0)
                    try:
                        self.bridge.send(
                            {
                                "type": "usage",
                                "model": self.name,
                                "input_tokens": int(usage.get("prompt_tokens") or 0),
                                "output_tokens": int(usage.get("completion_tokens") or 0),
                                "cache_read_tokens": int(
                                    (usage.get("prompt_tokens_details") or {}).get(
                                        "cached_tokens"
                                    )
                                    or usage.get("cache_read_input_tokens")
                                    or 0
                                ),
                            }
                        )
                    except OSError:
                        pass
                    return content, tool_calls
                except Cancelled:
                    raise
                except ModelError as e:
                    last_error = e
                    if e.status == 400:
                        continue  # try next, simpler request shape
                    break  # retryable: go to backoff
            if last_error is not None and last_error.status == 400:
                raise last_error
            wait = min(backoff, max(0, deadline - time.monotonic()))
            if wait <= 0:
                break
            self.bridge.log(f"model retry after error: {last_error}; waiting {wait:.0f}s")
            end = time.monotonic() + wait
            while time.monotonic() < end:
                if self.bridge.cancel_event.is_set():
                    raise Cancelled()
                time.sleep(0.5)
            backoff = min(backoff * 3, 180)
        raise last_error or ModelError("model deadline exceeded")


# --------------------------------------------------------------------------
# Tools exposed to the model
# --------------------------------------------------------------------------
def _tool(name, description, properties, required):
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {
                "type": "object",
                "properties": properties,
                "required": required,
            },
        },
    }


TOOLS_READ = [
    _tool(
        "bash",
        "Run a bash command in the task container (starts in the workdir; "
        "filesystem persists, cd/env do not). Use for exploring files, running "
        "Python calculations, inspecting PDFs/spreadsheets/CAD with installed "
        "tools, and verifying deliverables. Prefer small, checkable commands "
        "and print concise summaries instead of dumping whole files.",
        {
            "command": {"type": "string"},
            "timeout_sec": {"type": "integer", "description": "default 300, max 600"},
        },
        ["command"],
    ),
    _tool(
        "read_file",
        "Read a text file from the task container, optionally a line range.",
        {
            "path": {"type": "string"},
            "start_line": {"type": "integer"},
            "end_line": {"type": "integer"},
        },
        ["path"],
    ),
    _tool(
        "mcp_tools",
        "List tools offered by the task's local MCP app servers (mail, "
        "calendar, docs, CAD...). Use filter to narrow a large catalog.",
        {"server": {"type": "string"}, "filter": {"type": "string"}},
        [],
    ),
]
TOOLS_WRITE = TOOLS_READ + [
    _tool(
        "write_file",
        "Write a complete text file to an exact path in the task container "
        "(parent directories are created). For large generated files prefer "
        "a Python script via bash that writes the file.",
        {"path": {"type": "string"}, "content": {"type": "string"}},
        ["path", "content"],
    ),
    _tool(
        "mcp_call",
        "Call one MCP tool on a task app server. arguments is a JSON object "
        "matching the tool's inputSchema (see mcp_tools).",
        {
            "server": {"type": "string"},
            "tool": {"type": "string"},
            "arguments": {"type": "object"},
        },
        ["tool"],
    ),
]


def _cap(text, limit=40000):
    if len(text) <= limit:
        return text
    head = limit * 2 // 3
    tail = limit - head
    return (
        text[:head]
        + f"\n... [truncated {len(text) - limit} chars; re-run with narrower output] ...\n"
        + text[-tail:]
    )


class ToolRunner:
    def __init__(self, bridge, mcp):
        self.bridge = bridge
        self.mcp = mcp

    def run(self, name, args):
        try:
            if name == "bash":
                timeout = max(5, min(int(args.get("timeout_sec") or 300), 600))
                res = self.bridge.exec(args["command"], timeout)
                if res.get("ok") is False and "exit_code" not in res:
                    return f"exec failed: {res.get('error')}"
                out = res.get("output") or ""
                note = ""
                if res.get("timed_out"):
                    note = " [TIMED OUT]"
                if res.get("truncated"):
                    note += " [output truncated by evaluator]"
                return _cap(f"exit_code={res.get('exit_code')}{note}\n{out}")
            if name == "read_file":
                res = self.bridge.read_file(args["path"])
                if not res.get("ok"):
                    return f"read_file failed: {res.get('error')}"
                raw = base64.b64decode(res.get("content_b64") or "")
                if b"\x00" in raw[:4096]:
                    return (
                        f"Binary file ({res.get('size')} bytes). Inspect it with "
                        "bash tools (file, python libraries) instead."
                    )
                text = raw.decode("utf-8", "replace")
                lines = text.splitlines()
                start = max(1, int(args.get("start_line") or 1))
                end = int(args.get("end_line") or len(lines))
                sliced = "\n".join(
                    f"{i}: {lines[i - 1]}" for i in range(start, min(end, len(lines)) + 1)
                )
                return _cap(f"({len(lines)} lines total)\n{sliced}")
            if name == "write_file":
                data = (args.get("content") or "").encode()
                res = self.bridge.write_file(args["path"], data)
                if not res.get("ok"):
                    return f"write_file failed: {res.get('error')}"
                return f"wrote {len(data)} bytes to {args['path']}"
            if name == "mcp_tools":
                return _cap(
                    self.mcp.list_tools(args.get("server"), args.get("filter") or "")
                )
            if name == "mcp_call":
                return _cap(
                    self.mcp.call_tool(
                        args.get("server") or "apps",
                        args["tool"],
                        args.get("arguments") or {},
                    )
                )
            return f"unknown tool {name!r}"
        except Cancelled:
            raise
        except Exception as exc:  # tool errors go back to the model
            return f"tool {name} error: {exc}"


# --------------------------------------------------------------------------
# Prompts
# --------------------------------------------------------------------------
COMMON = """You are an expert physical-engineering agent (structural, civil,
electrical, mechanical) completing a real, billable engineering deliverable
inside an isolated container. There is no internet. Everything you need is in
the task files, the task instruction, and the local MCP app servers if any.

Non-negotiable working rules:
1. Deliverables are graded at the EXACT paths, filenames and formats named in
   the instruction. A brilliant answer at the wrong path scores zero. Extract
   every deliverable path/format first and re-check them before finishing.
2. Hard constraints (safety, code, feasibility) gate the score: breaking one
   caps an item at 40% no matter how good the objective is. Satisfy every
   hard constraint first, then optimize the objective (cost, weight, losses)
   as far as you safely can. Never trade a hard constraint for objective.
3. Read the actual project files before calculating. Drawings, schedules,
   specs, borehole logs and code excerpts in the container override generic
   assumptions. Quote the governing value and its source file in your work.
4. Compute with code, not mental arithmetic. Write Python scripts, print
   intermediate values with units, and keep a calculation trail. Check units
   and conversions explicitly; unit errors are the most common fatal flaw.
5. Write a first complete, compliant deliverable EARLY, then refine it. A
   partial-but-valid deliverable beats an unfinished perfect one.
6. Verify independently: re-open/re-parse every deliverable you produced
   (unzip listings, spreadsheet cell reads, IFC/DXF entity counts, PDF page
   counts), recompute key numbers by a second method or sanity bounds, and
   confirm no placeholder, TODO, or stale value remains.
7. Be explicit about assumptions, governing code clauses, load combinations,
   safety factors and margins. A rubric judge rewards traceable engineering
   reasoning, not just final numbers. State what governs each decision.
8. If the instruction asks for a memo/report, write like a licensed engineer:
   executive answer first, then basis, calculations, checks, risks, and
   recommended action. Specific numbers everywhere; no filler.
9. Never invent a file, value or approval that does not exist. If data is
   missing, state the assumption and bound its effect.
10. Budget your time. Prefer decisive progress over re-reading. When told to
    wrap up, finish the current deliverable state and summarize."""

PLANNER = COMMON + """

ROLE: PLANNER (read-only exploration). Explore the workdir and any MCP apps,
read the key inputs, then output a concrete plan with these sections:
A. Deliverables: exact path, format, and content required for each.
B. Requirement ledger: every hard constraint, code rule, and objective in the
   instruction, numbered, each with how it will be checked numerically.
C. Inputs found: files/apps that matter, key values extracted (with units).
D. Method: calculation/design approach per deliverable, tools/libraries to
   use, and the order of work (compliant baseline first, then optimization).
E. Risks: ambiguities, missing data, format traps, and how to handle each.
Do not create deliverables. Be specific enough that a worker can execute
without re-deciding anything important."""

WORKER = COMMON + """

ROLE: WORKER. Execute the plan and produce every deliverable at its exact
path. Work in small verified steps: explore only what you still need, build
the compliant baseline deliverable first and confirm it exists on disk, then
improve the objective while re-checking hard constraints after each change.
Use scripts for all calculations and file generation; save your scripts next
to the work (not inside a deliverable zip unless asked). Before your final
message, run a self-check: list deliverable paths with sizes, re-parse each
file, and confirm each ledger item. Your final message (no tool calls) must
summarize: what was produced, exact path of each deliverable, governing
values/results with units, hard constraints and their margins, objective
achieved, key assumptions, and verification performed. The graders read it."""

VERIFIER = COMMON + """

ROLE: INDEPENDENT VERIFIER. You did not do this work. Inspect the deliverables
on disk and the requirement ledger with fresh eyes, as a checking engineer
and as the grader. Check, with commands and re-computation where possible:
exact paths/formats exist and parse; every hard constraint truly holds
(recompute the governing numbers yourself from the inputs); units and
magnitudes are sane; no placeholders, contradictions, or stale values;
the objective is not leaving obvious gains on the table; a memo/report
actually answers the question asked with traceable reasoning.
Reply with exactly one of:
- "PASS" plus a 3-5 line confirmation of what you checked, or
- "ISSUES:" followed by a numbered list, most severe first, each issue
  stating the deliverable, the evidence (value vs limit), and the fix needed.
Do not modify deliverables (read-only MCP calls only). Do not pass work you
have not actually inspected."""

FIXER = COMMON + """

ROLE: WORKER, FIX ROUND. An independent verifier found issues (below). Fix
every issue, re-verify the affected numbers and files yourself, and do not
regress anything that already passed. If an issue is genuinely mistaken,
prove it with a recomputation in your final message instead of ignoring it.
End with an updated final summary in the same format as before: deliverable
paths, governing results, margins, objective, assumptions, verification."""

OPTIMIZER = COMMON + """

ROLE: WORKER, OPTIMIZATION ROUND. The deliverables already pass verification.
Use the remaining time to improve the design objective (lower cost/weight/
losses, better margins where they are thin, clearer report) WITHOUT breaking
any hard constraint or format requirement. Keep a backup copy of the passing
deliverables first; only replace them with a version you have re-verified
against every hard constraint. If you cannot beat the current design safely,
keep it and say so. End with the updated final summary."""


# --------------------------------------------------------------------------
# Agent loop
# --------------------------------------------------------------------------
def _trim(messages, budget_chars=900000):
    total = sum(len(json.dumps(m)) for m in messages)
    if total <= budget_chars:
        return messages
    out = []
    for i, m in enumerate(messages):
        if i >= 4 and m.get("role") == "tool" and isinstance(m.get("content"), str):
            if len(m["content"]) > 3000:
                m = {**m, "content": _cap(m["content"], 3000)}
        out.append(m)
    return out


def run_agent(model, runner, system, user, tools, deadline, wrap_up_sec=240):
    """Run one role conversation; return its final text."""
    messages = [
        {"role": "system", "content": system},
        {"role": "user", "content": user},
    ]
    wrap_deadline = deadline - min(wrap_up_sec, max(30, (deadline - time.monotonic()) * 0.15))
    wrapped = False
    last_text = ""
    for _turn in range(500):
        if model.bridge.cancel_event.is_set():
            raise Cancelled()
        now = time.monotonic()
        if now >= deadline:
            break
        use_tools = tools
        if not wrapped and now >= wrap_deadline:
            wrapped = True
            messages.append(
                {
                    "role": "user",
                    "content": (
                        "TIME CHECK: wrap up now. Make sure deliverables on disk "
                        "are complete and valid, then give your final message "
                        "with no further tool calls."
                    ),
                }
            )
            use_tools = None
        content, tool_calls = model.chat(_trim(messages), use_tools, deadline)
        if content:
            last_text = content
        assistant_msg = {"role": "assistant", "content": content or None}
        if tool_calls:
            assistant_msg["tool_calls"] = [
                {
                    "id": tc["id"] or f"call_{i}",
                    "type": "function",
                    "function": {"name": tc["name"], "arguments": tc["arguments"]},
                }
                for i, tc in enumerate(tool_calls)
            ]
        messages.append(assistant_msg)
        if not tool_calls:
            return content or last_text
        for i, tc in enumerate(tool_calls):
            try:
                args = json.loads(tc["arguments"] or "{}")
                if not isinstance(args, dict):
                    args = {"value": args}
            except ValueError:
                args = {}
            result = runner.run(tc["name"], args)
            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tc["id"] or f"call_{i}",
                    "content": result,
                }
            )
    return last_text


# --------------------------------------------------------------------------
# Task orchestration with time budgeting
# --------------------------------------------------------------------------
def solve(bridge):
    task = bridge.task or {}
    instruction = task.get("instruction") or ""
    workdir = task.get("workdir") or "/app"
    limits = task.get("limits") or {}
    total = limits.get("agent_timeout_sec") or 21600
    start = time.monotonic()
    reserve = min(120, max(10, total * 0.03))
    hard_deadline = start + total - reserve

    def at(fraction):
        return min(hard_deadline, start + total * fraction)

    model = Model(bridge)
    mcp = MCPClient(bridge, task.get("mcp_servers"))
    runner = ToolRunner(bridge, mcp)
    bridge.log(
        f"harness start: model={model.name} total={total}s workdir={workdir} "
        f"mcp={[s.get('name') for s in task.get('mcp_servers') or []]}"
    )

    summary = "Task received; work in progress."
    try:
        # Deterministic inventory so the planner starts from facts.
        inventory = ""
        try:
            res = bridge.exec(
                "pwd; ls -la; echo ---FILES---; "
                "find . -type f -printf '%s %p\\n' 2>/dev/null | sort -k2 | head -300",
                timeout_sec=60,
            )
            inventory = _cap(res.get("output") or "", 20000)
        except Cancelled:
            raise
        except Exception as exc:
            inventory = f"(inventory failed: {exc})"

        base_user = (
            f"TASK INSTRUCTION (verbatim):\n{instruction}\n\n"
            f"Workdir: {workdir}\n"
            f"Time budget: about {int(total // 60)} minutes total.\n"
            f"MCP servers: {[s.get('name') for s in task.get('mcp_servers') or []] or 'none'}\n\n"
            f"Initial workdir inventory:\n{inventory}"
        )

        if total < 1800:
            # Short task (e.g. smoke test): one worker, no role overhead.
            summary = run_agent(
                model, runner, WORKER, base_user, TOOLS_WRITE, hard_deadline,
                wrap_up_sec=60,
            ) or summary
            return summary

        plan = run_agent(
            model, runner, PLANNER, base_user, TOOLS_READ, at(0.08), wrap_up_sec=180
        )
        bridge.log(f"planner done ({len(plan)} chars)")

        worker_user = base_user + f"\n\nPLAN FROM PLANNER:\n{plan}"
        summary = run_agent(
            model, runner, WORKER, worker_user, TOOLS_WRITE, at(0.50)
        ) or summary
        bridge.log("worker done")

        # Verify / fix / optimize rounds while time remains.
        round_no = 0
        while time.monotonic() < at(0.90) and round_no < 3:
            round_no += 1
            verify_deadline = at(0.62) if round_no == 1 else at(0.86)
            if verify_deadline - time.monotonic() < 180:
                break
            verdict = run_agent(
                model,
                runner,
                VERIFIER,
                base_user
                + f"\n\nPLAN:\n{plan}\n\nWORKER SUMMARY:\n{summary}\n\n"
                "Inspect the deliverables now and give your verdict.",
                TOOLS_WRITE,  # mcp_call may be needed to inspect app data
                verify_deadline,
                wrap_up_sec=180,
            )
            bridge.log(f"verifier round {round_no}: {verdict[:200]}")
            passed = verdict.strip().upper().startswith("PASS")
            fix_deadline = at(0.80) if round_no == 1 else at(0.97)
            if fix_deadline - time.monotonic() < 180:
                break
            if passed:
                # Only spend a long optimization round if plenty of time left.
                if time.monotonic() > at(0.55):
                    break
                summary = run_agent(
                    model,
                    runner,
                    OPTIMIZER,
                    worker_user
                    + f"\n\nCURRENT SUMMARY:\n{summary}\n\nVERIFIER: {verdict}",
                    TOOLS_WRITE,
                    fix_deadline,
                ) or summary
                bridge.log("optimizer done")
            else:
                summary = run_agent(
                    model,
                    runner,
                    FIXER,
                    worker_user
                    + f"\n\nCURRENT SUMMARY:\n{summary}\n\nVERIFIER ISSUES:\n{verdict}",
                    TOOLS_WRITE,
                    fix_deadline,
                ) or summary
                bridge.log(f"fix round {round_no} done")

        # Always append a factual file listing for the graders.
        try:
            listing = bridge.exec(
                "find . -type f -printf '%s %p\\n' 2>/dev/null | sort -k2 | head -200",
                timeout_sec=60,
            ).get("output", "")
        except Exception:
            listing = ""
        if listing:
            summary = (
                summary
                + "\n\nFiles present in workdir at finish (size, path):\n"
                + _cap(listing, 8000)
            )
        return summary
    except Cancelled:
        bridge.log("cancelled by evaluator; sending best summary")
        return summary
    except Exception as exc:  # never crash without a done message
        bridge.log(f"harness error: {exc!r}")
        return summary + f"\n\n(Note: harness stopped early: {exc})"


def serve():
    port = int(os.environ.get("PORT", "8000"))
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", port))
    server.listen(1)
    print(f"listening on 0.0.0.0:{port}", flush=True)
    conn, _addr = server.accept()
    ws = WSConnection(conn)
    ws.handshake()
    bridge = TaskBridge(ws)
    bridge.start()
    bridge.task_event.wait(timeout=3600)
    summary = solve(bridge)
    try:
        bridge.send({"type": "done", "final_message": summary[:900000]})
    except OSError:
        pass
    time.sleep(0.2)
    try:
        conn.close()
    except OSError:
        pass
