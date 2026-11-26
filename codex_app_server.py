"""Private Unix App Server transport for a registered Codex session."""
from base64 import b64encode
from contextlib import contextmanager
from itertools import count
import json
import os
from pathlib import Path
from socket import AF_UNIX, SOCK_STREAM, socket as connect_socket
import struct
from time import monotonic


@contextmanager
def client(path, timeout=85):
    # The Codex Unix listener uses HTTP Upgrade and WebSocket frames.
    with connect_socket(AF_UNIX, SOCK_STREAM) as connection:
        deadline = monotonic() + timeout

        def remaining():
            value = deadline - monotonic()
            if value <= 0:
                raise TimeoutError("App Server deadline exceeded")
            connection.settimeout(value)

        remaining()
        connection.connect(str(path))
        key = b64encode(os.urandom(16)).decode()
        connection.sendall(
            (f"GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
             f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
             "Sec-WebSocket-Version: 13\r\n\r\n").encode()
        )
        with connection.makefile("rb") as reader:
            remaining()
            response = reader.readline(8192)
            if b" 101 " not in response:
                raise RuntimeError(f"App Server upgrade rejected: {response!r}")
            while True:
                remaining()
                line = reader.readline(8192)
                if not line:
                    raise RuntimeError("App Server closed during the HTTP upgrade")
                if line == b"\r\n":
                    break

            def frame(opcode, payload):
                size = len(payload)
                header = bytes([0x80 | opcode, 0x80 | (size if size < 126 else 126)])
                if size >= 126:
                    header += struct.pack("!H", size)
                remaining()
                key = os.urandom(4)
                connection.sendall(header + key + bytes(value ^ key[i % 4]
                                                        for i, value in enumerate(payload)))

            def send(value):
                frame(1, json.dumps(value).encode())

            def wait(predicate):
                while True:
                    remaining()
                    header = reader.read(2)
                    if len(header) != 2 or header[0] & 0x0f == 8:
                        raise RuntimeError("App Server closed its WebSocket")
                    length = header[1] & 0x7f
                    if length == 126:
                        length = struct.unpack("!H", reader.read(2))[0]
                    elif length == 127:
                        length = struct.unpack("!Q", reader.read(8))[0]
                    if length > 16 * 1024 * 1024:
                        raise ValueError("App Server frame exceeds the supported size")
                    value = reader.read(length)
                    opcode = header[0] & 0x0f
                    if opcode == 9:
                        frame(10, value)
                    if opcode == 1:
                        event = json.loads(value)
                        if predicate(event):
                            return event
            yield send, wait



def steer(socket, session_id, workspace, notification, timeout):
    """Return fallback only when the server did not accept the steer."""
    sent = False
    try:
        with client(socket, timeout=timeout) as (send, wait):
            ids = count(1)

            def rpc(method, params):
                request = next(ids)
                send({"jsonrpc": "2.0", "id": request, "method": method, "params": params})
                return wait(lambda event: event.get("id") == request
                            and ("result" in event or "error" in event))

            init = rpc("initialize", {"clientInfo": {"name": "runtime-relay", "version": "0.2.3"}})
            if "error" in init:
                return "unavailable", "App Server initialization failed"
            send({"jsonrpc": "2.0", "method": "initialized"})
            info = rpc("thread/read", {"threadId": session_id, "includeTurns": False})
            thread = info.get("result", {}).get("thread", {})
            if (thread.get("id"), thread.get("cwd")) != (session_id, str(Path(workspace).resolve())):
                return "unavailable", "App Server could not verify the registered Codex thread"
            status = thread.get("status", {})
            if status.get("type") in {"idle", "notLoaded"}:
                return "fallback", "No active turn"
            if status.get("type") != "active":
                return "unavailable", "Codex thread status could not be verified"
            if status.get("activeFlags"):
                return "fallback", "Active turn is waiting for approval or user input"

            recent = rpc("thread/turns/list", {"threadId": session_id, "limit": 1})
            if "error" in recent:
                if recent["error"].get("code") == -32601:
                    return "fallback", "App Server does not support turn lookup"
                return "unavailable", "App Server could not read the current turn"
            turns = recent["result"]["data"]
            if not turns or turns[0]["status"] != "inProgress":
                return "fallback", "No suitable active turn"
            turn_id = turns[0]["id"]
            sent = True
            response = rpc("turn/steer", {"threadId": session_id, "expectedTurnId": turn_id,
                                          "input": [{"type": "text", "text": notification}]})
            if "result" in response and response["result"].get("turnId") == turn_id:
                return "accepted", f"Steered active turn {turn_id}"
            error = response.get("error", {})
            if error.get("code") == -32601:
                return "fallback", "App Server does not support steer"
            if error.get("code") == -32600:
                message = error.get("message", "")
                if message == "no active turn to steer":
                    return "fallback", "Active turn ended before accepting steer"
                if message.startswith(f"expected active turn id `{turn_id}` but found `"):
                    return "fallback", "Active turn changed before accepting steer"
            return "uncertain", "App Server did not confirm steer acceptance"
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError, struct.error):
        if sent:
            return "uncertain", "App Server lost a definitive steer receipt"
        return "unavailable", "App Server preflight failed before steer"
