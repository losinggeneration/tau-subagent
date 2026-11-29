#!/usr/bin/env python3
"""Exercise real Tau hosts and the native plugin against a loopback SSE provider."""
import argparse
import errno
import fcntl
import http.server
import json
import os
from pathlib import Path
import pty
import queue
import re
import select
import signal
import struct
import subprocess
import tempfile
import termios
import threading
import time


class Provider(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, cwd):
        super().__init__(("127.0.0.1", 0), Handler)
        self.cwd = cwd
        self.entered = threading.Event()
        self.disconnected = threading.Event()
        self.errors = queue.Queue()
        self.notify_gate = False
        self.notify_release = threading.Event()
        self.busy_entered = threading.Event()
        self.busy_release = threading.Event()
        self.busy_run_id = None
        self.tui_gate = False
        self.tui_entered = threading.Event()
        self.tui_release = threading.Event()


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_POST(self):
        try:
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            messages = request["messages"]
            if request["model"] == "child":
                system = " ".join(str(m.get("content", "")) for m in messages if m["role"] == "system")
                assert "GLOBAL_SAFETY_CONTEXT_SMOKE" in system, "child lost global safety instructions"
                assert "PROJECT_SAFETY_CONTEXT_SMOKE" in system, "child lost project safety instructions"

            latest = max(i for i, m in enumerate(messages) if m["role"] == "user")
            task = messages[latest]["content"]
            if isinstance(task, list):
                task = " ".join(b.get("text", "") for b in task)
            tools = [m for m in messages[latest + 1:] if m["role"] == "tool"]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            if request["model"] == "child" and task == "BLOCK":
                self.chunk({"role": "assistant", "content": ""})
                self.server.entered.set()
                self.connection.settimeout(15)
                try:
                    while self.connection.recv(1):
                        pass
                except (ConnectionResetError, BrokenPipeError):
                    pass
                self.server.disconnected.set()
                return
            if request["model"] == "child":
                if self.server.notify_gate:
                    assert self.server.notify_release.wait(15), "completion child was not released"
                if tools:
                    if self.server.tui_gate:
                        self.server.tui_entered.set()
                        assert self.server.tui_release.wait(15), "TUI did not render child progress"
                    self.text("CHILD_RESULT_OK")
                else:
                    self.tool("read", {"path": str(self.server.cwd / "marker.txt")})
            elif task.startswith("Subagent completion:"):
                self.text("AUTO_COMPLETION_ACK")
            elif task == "NOTIFY_BUSY" and len(tools) == 1:
                self.server.busy_entered.set()
                assert self.server.busy_release.wait(15), "busy parent was not released"
                self.tool("subagent_run", {"id": self.server.busy_run_id, "action": "status"})
            elif tools:
                self.text("PARENT_DONE " + str(tools[-1]["content"]))
            elif task == "PARALLEL":
                self.tool("subagent_parallel", {"tasks": [{"agent": "worker", "task": "inspect", "cwd": str(self.server.cwd)} for _ in range(2)], "foreground": True})
            elif task.startswith(("STATUS ", "RESULT ", "CANCEL ")):
                action, run_id = task.split(" ", 1)
                self.tool("subagent_run", {"id": run_id, "action": action.lower()})
            else:
                arguments = {"agent": "worker", "task": "BLOCK" if task in ("LAUNCH", "FOREGROUND_BLOCK") else "inspect", "cwd": str(self.server.cwd)}
                if task not in ("LAUNCH", "BACKGROUND_FINISH", "NOTIFY", "NOTIFY_BUSY"):
                    arguments["foreground"] = True
                if task in ("NOTIFY", "NOTIFY_BUSY"):
                    arguments["notify"] = True
                self.tool("subagent", arguments)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as error:
            self.server.errors.put(str(error))

    def chunk(self, delta, finish=None):
        data = {"id": "smoke", "object": "chat.completion.chunk", "model": "fixture", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        self.wfile.write(("data: " + json.dumps(data) + "\n\n").encode())
        self.wfile.flush()

    def finish(self):
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()

    def text(self, text):
        self.chunk({"role": "assistant", "content": text})
        self.chunk({}, "stop")
        self.finish()

    def tool(self, name, arguments):
        self.chunk({"role": "assistant", "tool_calls": [{"index": 0, "id": "smoke-call", "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}]})
        self.chunk({}, "tool_calls")
        self.finish()


class RPC:
    def __init__(self, command, env, cwd):
        self.process = subprocess.Popen(command + ["rpc"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env, cwd=cwd, start_new_session=True)
        self.frames = queue.Queue()
        self.sequence = 0
        self.errors = []
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()
        self.stderr = threading.Thread(target=lambda: self.errors.extend(self.process.stderr.read().splitlines()), daemon=True)
        self.stderr.start()

    def read(self):
        for line in self.process.stdout:
            try:
                self.frames.put(json.loads(line))
            except ValueError:
                self.frames.put({"invalid_line": line})
        self.frames.put({"eof": True})

    def next(self):
        frame = self.frames.get(timeout=20)
        assert "eof" not in frame, f"host exited: {self.errors[-5:]}"
        assert "invalid_line" not in frame, frame
        return frame

    def send(self, kind, args=None):
        self.sequence += 1
        ident = str(self.sequence)
        self.process.stdin.write(json.dumps({"id": ident, "type": kind, "args": args or {}}) + "\n")
        self.process.stdin.flush()
        return ident

    def command(self, kind, args=None):
        ident = self.send(kind, args)
        while True:
            frame = self.next()
            if frame.get("id") == ident:
                assert frame.get("ok"), frame
                return frame.get("result", {})

    def prompt(self, text):
        ident = self.send("send_message", {"text": text})
        frames = []
        while True:
            frame = self.next()
            frames.append(frame)
            if frame.get("id") == ident:
                assert frame.get("ok"), frame
            if frame.get("type") == "session_end":
                assert not any(f.get("type") == "error" for f in frames), frames
                return frames

    def close(self):
        if self.process.poll() is None:
            self.send("shutdown")
            self.process.stdin.close()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait()
                raise AssertionError("host shutdown exceeded deadline")
        self.reader.join(timeout=2)
        self.stderr.join(timeout=2)
        self.process.stdout.close()
        self.process.stderr.close()
        assert self.process.returncode == 0, self.errors[-5:]


def tool_result(frames):
    results = [f for f in frames if f.get("type") == "tool_result"]
    assert results, frames
    result = results[-1]
    assert not result.get("is_error"), result
    return result


def wait(event, message):
    assert event.wait(10), message


def check_rpc(command, env, cwd, provider, config):
    rpc = RPC(command, env, cwd)
    try:
        frames = rpc.prompt("FOREGROUND")
        assert "CHILD_RESULT_OK" in json.dumps(tool_result(frames))
        assert any(f.get("type") == "tool_progress" for f in frames), "RPC lost child progress"
        print("PASS RPC foreground output and progress", flush=True)
        frames = rpc.prompt("BACKGROUND_FINISH")
        finished_id = json.loads(tool_result(frames)["output"])["id"]
        deadline = time.monotonic() + 10
        while json.loads(tool_result(rpc.prompt("STATUS " + finished_id))["output"])["state"] != "succeeded":
            assert time.monotonic() < deadline, "background result did not finish"
        assert "CHILD_RESULT_OK" in tool_result(rpc.prompt("RESULT " + finished_id))["output"]
        print("PASS RPC completed background result retrieval", flush=True)
        provider.entered.clear()
        provider.disconnected.clear()
        rpc.send("send_message", {"text": "FOREGROUND_BLOCK"})
        wait(provider.entered, "foreground request did not reach provider")
        interrupt_id = rpc.send("interrupt")
        settled = acknowledged = False
        while not (settled and acknowledged):
            frame = rpc.next()
            settled |= frame.get("type") == "session_end"
            acknowledged |= frame.get("id") == interrupt_id and frame.get("ok", False)
        wait(provider.disconnected, "foreground interrupt did not close HTTP request")
        print("PASS RPC foreground interrupt closes observed in-flight provider request", flush=True)
        for operation in ("cancel", "switch", "reload", "shutdown"):
            provider.entered.clear()
            provider.disconnected.clear()
            frames = rpc.prompt("LAUNCH")
            run = json.loads(tool_result(frames)["output"])
            run_id = run["id"]
            wait(provider.entered, "child HTTP request did not reach provider")
            frames = rpc.prompt("STATUS " + run_id)
            assert json.loads(tool_result(frames)["output"])["state"] == "running"
            if operation == "cancel":
                rpc.prompt("CANCEL " + run_id)
            elif operation == "switch":
                rpc.command("new_session", {"cwd": str(cwd)})
            elif operation == "reload":
                rpc.command("slash_command", {"name": "reload", "args": "tau-subagent"})
            else:
                rpc.close()
            wait(provider.disconnected, operation + " did not close in-flight HTTP request")
            if operation == "cancel":
                deadline = time.monotonic() + 10
                while True:
                    status = json.loads(tool_result(rpc.prompt("STATUS " + run_id))["output"])
                    if status["state"] == "cancelled":
                        break
                    assert time.monotonic() < deadline, "cancel never settled"
                failed = [f for f in rpc.prompt("RESULT " + run_id) if f.get("type") == "tool_result"][-1]
                assert failed.get("is_error"), failed
            elif operation == "switch":
                failed = [f for f in rpc.prompt("RESULT " + run_id) if f.get("type") == "tool_result"][-1]
                assert failed.get("is_error") and "not found" in failed["output"], failed
            records = json.loads((config / "subagent" / ("host-" + str(rpc.process.pid)) / "runs.json").read_text())
            assert next(r for r in records if r["id"] == run_id)["state"] == "cancelled", records
            print("PASS RPC background " + operation + " closes observed in-flight provider request", flush=True)
    finally:
        rpc.close()


def check_independent_hosts(command, env, cwd, config):
    first = RPC(command, env, cwd)
    second = RPC(command, env, cwd)
    try:
        runs = []
        for rpc in (first, second):
            frames = rpc.prompt("BACKGROUND_FINISH")
            run_id = json.loads(tool_result(frames)["output"])["id"]
            deadline = time.monotonic() + 10
            while json.loads(tool_result(rpc.prompt("STATUS " + run_id))["output"])["state"] != "succeeded":
                assert time.monotonic() < deadline, "independent child failed to finish"
            runs.append(run_id)
        for rpc, run_id in zip((first, second), runs):
            assert "CHILD_RESULT_OK" in tool_result(rpc.prompt("RESULT " + run_id))["output"]
        first.command("slash_command", {"name": "reload", "args": "tau-subagent"})
        restored = [f for f in first.prompt("RESULT " + runs[0]) if f.get("type") == "tool_result"][-1]
        assert restored.get("is_error") and "result unavailable after plugin restart" in restored["output"], restored
        assert "CHILD_RESULT_OK" in tool_result(second.prompt("RESULT " + runs[1]))["output"]
        assert "CHILD_RESULT_OK" in json.dumps(tool_result(first.prompt("FOREGROUND")))
        for rpc in (first, second):
            assert (config / "subagent" / ("host-" + str(rpc.process.pid)) / "runs.json").is_file()
        print("PASS independent Tau hosts share config without contention; reload preserves host-local metadata and leaves sibling untouched", flush=True)
    finally:
        first.close()
        second.close()


def check_notifications(command, env, cwd, provider):
    provider.notify_gate = True
    provider.notify_release.clear()
    rpc = RPC(command, env, cwd)
    try:
        frames = rpc.prompt("NOTIFY")
        run_id = json.loads(tool_result(frames)["output"])["id"]
        provider.notify_release.set()
        frames = []
        while True:
            frame = rpc.next()
            frames.append(frame)
            if frame.get("type") == "session_end":
                break
        notices = [f for f in frames if f.get("type") == "message_end" and f.get("role") == "custom"]
        assert len(notices) == 1 and run_id in json.dumps(notices[0]), frames
        assert "AUTO_COMPLETION_ACK" in json.dumps(frames), frames
        assert "CHILD_RESULT_OK" in tool_result(rpc.prompt("RESULT " + run_id))["output"]
        print("PASS RPC automatic completion starts idle parent turn once; result remains retrievable", flush=True)
    finally:
        rpc.close()
        provider.notify_gate = False


def check_busy_notifications(command, env, cwd, provider):
    provider.notify_gate = True
    provider.notify_release.clear()
    provider.busy_entered.clear()
    provider.busy_release.clear()
    rpc = RPC(command, env, cwd)
    try:
        rpc.send("send_message", {"text": "NOTIFY_BUSY"})
        frames = []
        while True:
            frame = rpc.next()
            frames.append(frame)
            if frame.get("type") == "tool_result":
                provider.busy_run_id = json.loads(tool_result(frames)["output"])["id"]
                break
        wait(provider.busy_entered, "parent did not continue working after delegation")
        provider.notify_release.set()
        deadline = time.monotonic() + 10
        while True:
            state = rpc.command("get_state")
            if sum(state["queue"].values()):
                assert state["queue"] == {"steering": 1, "follow_up": 0}, state
                break
            assert time.monotonic() < deadline, "completion was not queued while parent was busy"
            time.sleep(0.01)
        provider.busy_release.set()
        while True:
            frame = rpc.next()
            frames.append(frame)
            if frame.get("type") == "session_end":
                break
        notices = [f for f in frames if f.get("type") == "message_end" and f.get("role") == "custom"]
        assert len(notices) == 1 and provider.busy_run_id in json.dumps(notices[0]), frames
        assert "AUTO_COMPLETION_ACK" in json.dumps(frames), frames
        assert "PARENT_DONE" not in json.dumps(frames), "parent finished its own work before processing completion"
        assert "CHILD_RESULT_OK" in tool_result(rpc.prompt("RESULT " + provider.busy_run_id))["output"]
        print("PASS RPC completion steers working parent before it finishes; exactly one notice and retrievable result", flush=True)
    finally:
        provider.busy_release.set()
        provider.notify_release.set()
        rpc.close()
        provider.notify_gate = False


def check_tui(command, env, cwd, provider, notify=False):
    provider.tui_gate = not notify
    provider.notify_gate = notify
    provider.notify_release.clear()
    provider.tui_entered.clear()
    provider.tui_release.clear()
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 45, 160, 0, 0))
    process = subprocess.Popen(command + ["NOTIFY" if notify else "FOREGROUND"], stdin=slave, stdout=slave, stderr=slave, env=env, cwd=cwd, start_new_session=True)
    os.close(slave)
    output = b""
    status_seen = False
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            ready, _, _ = select.select([master], [], [], 0.2)
            if ready:
                try:
                    data = os.read(master, 65536)
                except OSError as error:
                    if error.errno == errno.EIO:
                        break
                    raise
                output += data
                if b"\x1b[6n" in data:
                    os.write(master, b"\x1b[1;1R")
                status_visible = re.sub(rb"\s+", b"", re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", output))
                if b"Subagents:1running" in status_visible:
                    if not status_seen:
                        print("PASS TUI status area displays running subagent count", flush=True)
                    status_seen = True
                if provider.tui_entered.is_set() and status_seen and re.search(rb"running\s*tool:\s*read", re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", output)):
                    if not provider.tui_release.is_set():
                        print("PASS TUI renders child progress before final output", flush=True)
                    provider.tui_release.set()
                if notify and status_seen and b"PARENT_DONE" in output:
                    provider.notify_release.set()
                visible = re.sub(rb"\s+", b"", re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", output))
                if notify and b"AUTO_COMPLETION_ACK" in visible and b"Subagentcompletion:" in visible:
                    print("PASS TUI renders automatic completion and the triggered parent response", flush=True)
                    return
                if not notify and b"PARENT_DONE" in output and b"CHILD_RESULT_OK" in output:
                    print("PASS TUI renders delegated final output through a PTY", flush=True)
                    return
            assert process.poll() is None, output[-1500:].decode(errors="replace")
        raise AssertionError("TUI did not render expected output before deadline")
    finally:
        provider.tui_release.set()
        provider.notify_release.set()
        provider.notify_gate = False
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
        os.close(master)


def headers(config):
    for path in (config / "sessions").rglob("*.jsonl"):
        lines = path.read_text().splitlines()
        yield path, json.loads(lines[0]), "\n".join(lines[1:])


def check_session_logs(command, env, cwd, config):
    # The earlier checks ran --no-session parents.
    orphans = [path for path, header, _ in headers(config) if header.get("parent_session")]
    assert orphans and all(path.parent.parent.name.endswith(".subagents") for path in orphans), orphans
    print("PASS unsaved parents still get child session logs", flush=True)
    before = {path for path, _, _ in headers(config)}
    persisted = [arg for arg in command if arg != "--no-session"]
    result = subprocess.run(persisted + ["--mode", "json", "FOREGROUND"], cwd=cwd, env=env, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    output = tool_result([json.loads(line) for line in result.stdout.splitlines()])["output"]
    created = [item for item in headers(config) if item[0] not in before]
    parents = [item for item in created if not item[1].get("parent_session")]
    children = [item for item in created if item[1].get("parent_session")]
    assert len(parents) == 1 and len(children) == 1, created
    (parent_path, parent, _), (child_path, child, entries) = parents[0], children[0]
    assert child["parent_session"] == parent["id"], (parent, child)
    assert child_path.parent.parent == parent_path.parent / (parent["id"] + ".subagents"), (parent_path, child_path)
    assert "Session log: " + str(child_path) in output, output
    for want in ("READ_MARKER_OK", "CHILD_RESULT_OK", '"subagent_run"', '"subagent_outcome"', '"state":"succeeded"'):
        assert want in entries, (want, entries)
    print("PASS saved parent gets its child's session log beside it", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tau", type=Path, required=True)
    parser.add_argument("--plugin", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="tau-host-smoke-") as directory:
        config = Path(directory)
        cwd = config / "work"
        cwd.mkdir()
        (cwd / "marker.txt").write_text("READ_MARKER_OK")
        provider = Provider(cwd)
        thread = threading.Thread(target=provider.serve_forever, daemon=True)
        thread.start()
        try:
            (config / "agents").mkdir()
            (config / "agents" / "worker.md").write_text("---\nmodel: smoke/child\ntools: [read]\n---\nInspect the task.\n")
            (config / "models.json").write_text(json.dumps({"providers": {"smoke": {"api": "openai-completions", "baseUrl": f"http://127.0.0.1:{provider.server_port}/v1", "apiKey": "fixture-only", "models": [{"id": name, "contextWindow": 128000, "maxTokens": 1024} for name in ("parent", "child")]}}}))
            (config / "AGENTS.md").write_text("GLOBAL_SAFETY_CONTEXT_SMOKE: Never start a display server.\n")
            (cwd / "AGENTS.md").write_text("PROJECT_SAFETY_CONTEXT_SMOKE: Follow project safety instructions.\n")
            (config / "auth.json").write_text("{}")
            (config / "settings.json").write_text(json.dumps({"retry": {"enabled": False}, "defaultProvider": "smoke", "defaultModel": "parent"}))
            env = dict(os.environ, TAU_CONFIG_DIR=str(config), XDG_RUNTIME_DIR=str(config), TERM="xterm-256color", NO_COLOR="1")
            env.pop("TAU_SESSION_DIR", None)
            command = [str(args.tau.resolve()), "--no-session", "--no-approve", "--no-context-files", "--no-skills", "--no-prompt-templates", "--extension", str(args.plugin.resolve()), "--model", "smoke/parent", "--tools", "subagent,subagent_run,subagent_parallel", "--system-prompt", "Use delegation tools for tasks."]
            for mode in ("text", "json"):
                result = subprocess.run(command + ["--mode", mode, "FOREGROUND"], cwd=cwd, env=env, capture_output=True, text=True, timeout=20)
                assert result.returncode == 0, result.stderr
                assert "CHILD_RESULT_OK" in result.stdout, result.stdout
                if mode == "json":
                    frames = [json.loads(line) for line in result.stdout.splitlines()]
                    assert any(f.get("type") == "tool_progress" for f in frames), "JSON lost child progress"
                print("PASS CLI " + mode + " delegated output" + (" and progress" if mode == "json" else ""), flush=True)
            result = subprocess.run(command + ["--mode", "json", "PARALLEL"], cwd=cwd, env=env, capture_output=True, text=True, timeout=20)
            assert result.returncode == 0, result.stderr
            batch = json.loads(tool_result([json.loads(line) for line in result.stdout.splitlines()])["output"])
            assert len(batch) == 2 and all(item["run"]["state"] == "succeeded" and item["run"]["result"]["output"] == "CHILD_RESULT_OK" for item in batch), batch
            print("PASS CLI parallel convenience uses independent retrievable runs", flush=True)
            check_rpc(command, env, cwd, provider, config)
            check_independent_hosts(command, env, cwd, config)
            check_notifications(command, env, cwd, provider)
            check_busy_notifications(command, env, cwd, provider)
            check_tui(command, env, cwd, provider)
            check_tui(command, env, cwd, provider, notify=True)
            check_session_logs(command, env, cwd, config)
            assert provider.errors.empty(), list(provider.errors.queue)
        finally:
            provider.shutdown()
            provider.server_close()
            thread.join()


if __name__ == "__main__":
    main()
