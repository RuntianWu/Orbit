#!/usr/bin/env python3
"""fake_claude: a stand-in for the Claude Code CLI that speaks stream-json, for testing
orbit-runner without a model call. Python 3.6+, stdlib only.

Scenario: a prompt whose text starts with "@fake:" carries a JSON list of actions, e.g.
  @fake:[{"say":"hi"},{"tool":{"name":"Bash","input":{"command":"ls"},"output":"x"}},{"result":{}}]
Otherwise the file named by $FAKE_CLAUDE_SCENARIO ({"turns":[[actions],...],"starts":{"2":[...]},
"pre_init":{"2":[...]}}) is used: turn N (counted across restarts via $FAKE_CLAUDE_STATE/turns) runs
turns[N-1] (the last one repeats); "starts" maps a process start number to actions run right after
the init event (crash on start 2, auth failure on start 3); "pre_init" maps a start number to actions
run before anything is read or said (a Claude that dies or hangs before it says hello).

Protocol order, as the installed CLI does it (tests/fixtures/runs/real_claude_stream.jsonl, docs/UNATTENDED.md V23):
the `initialize` control_request is answered at once, and `system/init` is emitted only when the FIRST USER FRAME is
taken (init belongs to a turn), before that frame's replay echo. FAKE_INIT_EAGER=1 restores the old behaviour (init
emitted unprompted at process start) for a test that wants it.

Actions (a turn without an explicit result action ends with a success result):
  say (a string, or {"say": text, "tokens": N} to report a context size), tool{name,input,output,seconds},
  big{bytes}, ask{tool,input,reason,blocked_path} (can_use_tool round trip), rate_limit{status,resets_in,
  type,utilization}, api_error{slug,status,text,terminal_reason}, sleep, crash{signal|exit,stderr},
  hang (true, or "ignore_term"), write{path,text}, emit{<raw event>}, state, bg, result{subtype,is_error,
  terminal_reason,cost}, exec{argv,stdin} (run a command from inside the "model": {python} is this
  interpreter, $VARS expand), compact, torn{n}, ignore_eof, mem{mb}, noread{seconds} (stop reading stdin),
  plan (an ExitPlanMode request), exit{code} (leave cleanly), after{seconds,emit|exit} (a timer thread that
  emits an event or exits later, also while the fake is idle).
Environment: FAKE_CLAUDE_STATE (state dir), FAKE_CLAUDE_SCENARIO, FAKE_LOGGED_IN (1/0, else the file
$CLAUDE_CONFIG_DIR/fake_login), FAKE_INIT_MODE (the permissionMode the init event and the initialize response report, whatever was asked), FAKE_INIT_EAGER=1 (see above), FAKE_REFUSE_LIVE_MODE=1
(refuse every set_permission_mode), FAKE_LOGIN_EXPIRES (epoch seconds; `auth status` then reports loginExpiresAt as ISO text, or as
numbers with FAKE_LOGIN_EXPIRES_FMT=ms|s), FAKE_COMPACT_FAILS=1 (a /compact frame ends in "Prompt is too long"),
FAKE_COMPACT_NOTHING=1 (a /compact frame answers without a compact_boundary),
FAKE_NO_ECHO_FOR (a frame whose text contains this is processed but its --replay-user-messages echo is not emitted),
FAKE_STDOUT_SLOW (seconds slept after every emitted line),
FAKE_STDIN_PAUSE (seconds before stdin is first read), FAKE_STRICT_RESUME=1 (--resume of a session whose
transcript does not exist exits 1), CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS=1.
Every start appends {n, pid, argv, cwd, env, env_keys} to $FAKE_CLAUDE_STATE/starts.jsonl; every user frame
received appends {uuid, priority, len, text[:2000], pid} to $FAKE_CLAUDE_STATE/frames.jsonl; every control_request and control_response received appends {pid, ev} to
$FAKE_CLAUDE_STATE/controls.jsonl.
Frames: a frame carrying "priority":"now" aborts a running turn, "next" goes to the front of the queue,
anything else waits its turn; the --replay-user-messages echo is emitted when a frame is taken.
"""
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import uuid

STATE = os.environ.get("FAKE_CLAUDE_STATE") or os.path.join(os.environ.get("TMPDIR", "/tmp"), "fake-claude-state")
CFG = os.environ.get("CLAUDE_CONFIG_DIR") or os.path.expanduser("~/.claude")
OUT_LOCK = threading.Lock()
SLOW = float(os.environ.get("FAKE_STDOUT_SLOW") or 0)


def emit(obj, raw=None):
    data = raw if raw is not None else json.dumps(obj) + "\n"
    try:
        with OUT_LOCK:
            sys.stdout.write(data)
            sys.stdout.flush()
    except (BrokenPipeError, OSError):
        os._exit(0)
    if SLOW:
        time.sleep(SLOW)


def bump(name):
    os.makedirs(STATE, exist_ok=True)
    p = os.path.join(STATE, name)
    try:
        n = int(open(p).read() or 0)
    except (OSError, ValueError):
        n = 0
    n += 1
    with open(p, "w") as fh:
        fh.write(str(n))
    return n


def logged_in():
    if os.environ.get("FAKE_LOGGED_IN") is not None:
        return os.environ["FAKE_LOGGED_IN"] == "1"
    return os.path.exists(os.path.join(CFG, "fake_login"))


class Fake(object):
    def __init__(self, argv, flags):
        self.argv = argv
        self.flags = flags
        self.session = flags.get("--resume") or flags.get("--session-id") or str(uuid.uuid4())
        self.mode = flags.get("--permission-mode", "default")
        self.allow_bypass = "--allow-dangerously-skip-permissions" in flags or "--dangerously-skip-permissions" in flags
        self.replay = "--replay-user-messages" in flags
        self.emit_state = os.environ.get("CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS") == "1"
        self.scen = {}
        if os.environ.get("FAKE_CLAUDE_SCENARIO"):
            with open(os.environ["FAKE_CLAUDE_SCENARIO"]) as fh:
                self.scen = json.load(fh)
        enc = re.sub(r"[^A-Za-z0-9]", "-", os.getcwd())
        tdir = os.path.join(CFG, "projects", enc)
        os.makedirs(tdir, exist_ok=True)
        self.tpath = os.path.join(tdir, self.session + ".jsonl")
        self.parent = None
        self.cost = 0.0
        self.abort = False
        self.in_turn = False
        self.ignore_eof = False
        self.noread_until = 0.0
        self.cv = threading.Condition()
        self.frames = []            # queued user frames
        self.responses = {}         # control_response by request id (for ask)
        self.eof = False
        self.mem = []
        self.init_sent = False

    def emit_init(self):
        if self.init_sent:
            return
        self.init_sent = True
        emit({"type": "system", "subtype": "init", "session_id": self.session,
              "permissionMode": os.environ.get("FAKE_INIT_MODE") or self.mode,
              "model": self.flags.get("--model", "fake"), "claude_code_version": "2.1.999",
              "tools": ["Bash", "Read", "Write"], "mcp_servers": [], "cwd": os.getcwd()})
        for a in (self.scen.get("starts") or {}).get(str(self.start_no)) or []:
            r = self.do(a)
            if r == "eof":
                os._exit(0)

    # ---- transcript and events -------------------------------------------------
    def record(self, role, content, uid=None, **extra):
        rec = {"type": role, "uuid": uid or str(uuid.uuid4()), "parentUuid": self.parent, "sessionId": self.session,
               "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "cwd": os.getcwd(),
               "message": {"role": role, "content": content}}
        rec.update(extra)
        self.parent = rec["uuid"]
        with open(self.tpath, "a") as fh:
            fh.write(json.dumps(rec) + "\n")
        return rec

    def session_state(self, s):
        if self.emit_state:
            emit({"type": "system", "subtype": "session_state_changed", "state": s, "session_id": self.session})

    # ---- stdin reader thread ---------------------------------------------------
    def reader(self):
        pause = float(os.environ.get("FAKE_STDIN_PAUSE") or 0)
        if pause:
            time.sleep(pause)
        while True:
            while time.time() < self.noread_until:
                time.sleep(0.05)
            line = sys.stdin.readline()
            if not line:
                with self.cv:
                    self.eof = True
                    self.cv.notify_all()
                return
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            t = ev.get("type")
            if t in ("control_request", "control_response"):
                try:
                    with open(os.path.join(STATE, "controls.jsonl"), "a") as fh:
                        fh.write(json.dumps({"pid": os.getpid(), "ev": ev}) + "\n")
                except Exception:
                    pass
            if t == "control_request":
                self.handle_control(ev)
            elif t == "control_response":
                rid = (ev.get("response") or {}).get("request_id")
                with self.cv:
                    self.responses[rid] = ev
                    self.cv.notify_all()
            elif t == "user":
                try:
                    c = (ev.get("message") or {}).get("content")
                    txt = c if isinstance(c, str) else "".join(b.get("text", "") for b in c or [] if isinstance(b, dict))
                    with open(os.path.join(STATE, "frames.jsonl"), "a") as fh:
                        fh.write(json.dumps({"uuid": ev.get("uuid"), "priority": ev.get("priority"), "len": len(txt),
                                             "text": txt[:2000], "pid": os.getpid()}) + "\n")
                except Exception:
                    pass
                with self.cv:
                    if ev.get("priority") == "next":
                        self.frames.insert(0, ev)
                    else:
                        self.frames.append(ev)
                    if ev.get("priority") == "now" and self.in_turn:
                        self.abort = True
                    self.cv.notify_all()

    def handle_control(self, ev):
        r = ev.get("request") or {}
        sub = r.get("subtype")
        rid = ev.get("request_id")
        if sub == "set_permission_mode":
            m = r.get("mode")
            if os.environ.get("FAKE_REFUSE_LIVE_MODE") == "1":
                emit({"type": "control_response", "response": {"subtype": "error", "request_id": rid,
                      "error": "permission mode cannot be changed in this session"}})
            elif m == "bypassPermissions" and not self.allow_bypass:
                emit({"type": "control_response", "response": {"subtype": "error", "request_id": rid,
                      "error": "session was not launched with --dangerously-skip-permissions"}})
            elif m not in ("plan", "default", "dontAsk", "acceptEdits", "auto", "bypassPermissions"):
                emit({"type": "control_response", "response": {"subtype": "error", "request_id": rid, "error": "bad mode"}})
            else:
                self.mode = m
                emit({"type": "control_response", "response": {"subtype": "success", "request_id": rid,
                      "response": {"mode": m}}})
        elif sub == "interrupt":
            self.abort = True
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": rid, "response": {}}})
        elif sub == "initialize":
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": rid,
                  "response": {"commands": [], "agents": [], "output_style": "default", "available_output_styles": ["default"],
                               "models": [], "account": {"tokenSource": "none", "apiProvider": "firstParty"},
                               "pid": os.getpid(), "claude_code_version": "2.1.999",
                               "current_permission_mode": os.environ.get("FAKE_INIT_MODE") or self.mode,
                               "session_state": "idle", "capabilities": ["ui_surface_v1"]}}})
        else:
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": rid, "response": {}}})

    # ---- actions ---------------------------------------------------------------
    def sleep_abortable(self, secs):
        end = time.time() + float(secs)
        while time.time() < end and not self.abort:
            time.sleep(0.02)

    def tool_events(self, name, inp, output, seconds=0):
        tid = "toolu_" + uuid.uuid4().hex[:10]
        self.record("assistant", [{"type": "tool_use", "id": tid, "name": name, "input": inp}])
        emit({"type": "assistant", "message": {"id": "msg_" + tid, "model": "fake", "role": "assistant",
              "content": [{"type": "tool_use", "id": tid, "name": name, "input": inp}]},
              "session_id": self.session, "parent_tool_use_id": None})
        if seconds:
            self.sleep_abortable(seconds)
            if self.abort:
                return
        self.record("user", [{"type": "tool_result", "tool_use_id": tid, "content": output}])
        emit({"type": "user", "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": tid, "content": output}]},
              "session_id": self.session, "parent_tool_use_id": None})

    def do(self, a):
        if "say" in a:
            text = a["say"]
            usage = {"input_tokens": 10, "output_tokens": 5}
            if isinstance(text, dict):
                if text.get("tokens"):
                    usage["input_tokens"] = int(text["tokens"])
                text = text.get("text", "")
            elif a.get("tokens"):
                usage["input_tokens"] = int(a["tokens"])
            rec = self.record("assistant", [{"type": "text", "text": text}])
            emit({"type": "assistant", "message": {"id": "msg_" + rec["uuid"][:8], "model": "fake", "role": "assistant",
                  "content": [{"type": "text", "text": text}], "usage": usage},
                  "session_id": self.session, "uuid": rec["uuid"], "parent_tool_use_id": None})
        elif "tool" in a:
            t = a["tool"]
            self.tool_events(t["name"], t.get("input", {}), t.get("output", "ok"), t.get("seconds", 0))
        elif "big" in a:
            b = a["big"]
            n = int(b["bytes"] if isinstance(b, dict) else b)
            self.tool_events("Read", {"file_path": "/big"}, "x" * n)
        elif "exec" in a:
            e = a["exec"]
            argv = [sys.executable if x == "{python}" else os.path.expandvars(x) for x in e["argv"]]
            try:
                p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     universal_newlines=True)
                out = p.communicate(e.get("stdin", ""))[0]
                rc = p.returncode
            except OSError as ex:
                out, rc = str(ex), 127
            self.tool_events("Bash", {"command": " ".join(argv)[:300]}, "rc=%s\n%s" % (rc, out))
        elif "ask" in a:
            q = a["ask"]
            rid = "req_" + uuid.uuid4().hex[:8]
            emit({"type": "control_request", "request_id": rid, "request": {"subtype": "can_use_tool",
                  "tool_name": q.get("tool", "Bash"), "input": q.get("input", {}), "permission_suggestions": [],
                  "blocked_path": q.get("blocked_path"), "decision_reason": q.get("reason", "needs approval")}})
            self.session_state("requires_action")
            ev = self.wait_response(rid)
            if ev is None:
                return "eof"
            body = (ev["response"].get("response") or {})
            if body.get("behavior") == "allow":
                self.do({"say": "approved: " + q.get("tool", "Bash")})
            else:
                self.do({"say": "denied: " + str(body.get("message"))})
            self.session_state("running")
        elif "elicit" in a:
            q = a["elicit"] if isinstance(a["elicit"], dict) else {}
            rid = q.get("id") or "req_" + uuid.uuid4().hex[:8]
            emit({"type": "control_request", "request_id": rid, "request": {
                "subtype": "elicitation", "message": q.get("message", "pick one"), "mcp_server_name": q.get("server", "lab")}})
            ev = self.wait_response(rid)
            if ev is None:
                return "eof"
            body = (ev["response"].get("response") or {})
            self.do({"say": "elicitation answered: " + json.dumps(body, sort_keys=True)})
        elif "plan" in a:
            rid = "req_" + uuid.uuid4().hex[:8]
            emit({"type": "control_request", "request_id": rid, "request": {"subtype": "can_use_tool",
                  "tool_name": "ExitPlanMode", "input": {"plan": a["plan"] if isinstance(a["plan"], str) else "the plan"},
                  "permission_suggestions": [], "blocked_path": None, "decision_reason": "plan"}})
            ev = self.wait_response(rid)
            if ev is None:
                return "eof"
            body = (ev["response"].get("response") or {})
            self.do({"say": "plan " + ("accepted" if body.get("behavior") == "allow" else "rejected")})
        elif "rate_limit" in a:
            r = a["rate_limit"] if isinstance(a["rate_limit"], dict) else {}
            emit({"type": "rate_limit_event", "rate_limit_info": {"status": r.get("status", "rejected"),
                  "resetsAt": int(time.time() + float(r.get("resets_in", 5))), "rateLimitType": r.get("type", "five_hour"),
                  "utilization": r.get("utilization", 1.0)}, "session_id": self.session})
        elif "api_error" in a:
            e = a["api_error"]
            text = e.get("text", "API Error")
            self.record("assistant", [{"type": "text", "text": text}], isApiErrorMessage=True, error=e.get("slug", "unknown"),
                        apiErrorStatus=e.get("status"))
            emit({"type": "assistant", "message": {"role": "assistant", "model": "<synthetic>", "content": [{"type": "text", "text": text}]},
                  "is_api_error_message": True, "error": e.get("slug", "unknown"), "session_id": self.session})
            return ("result", {"is_error": True, "subtype": "success", "api_error_status": e.get("status"), "result": text,
                               "terminal_reason": e.get("terminal_reason", "api_error")})
        elif "sleep" in a:
            self.sleep_abortable(a["sleep"])
        elif "crash" in a:
            c = a["crash"] if isinstance(a["crash"], dict) else {}
            if c.get("stderr"):
                sys.stderr.write(c["stderr"])
                sys.stderr.flush()
            if c.get("signal"):
                os.kill(os.getpid(), int(c["signal"]))
                time.sleep(5)
            if not c.get("stderr"):
                sys.stderr.write("fake crash\n")
                sys.stderr.flush()
            os._exit(int(c.get("exit", 1)))
        elif "hang" in a:
            if a["hang"] == "ignore_term":
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
            while True:
                time.sleep(1)
        elif "write" in a:
            w = a["write"]
            os.makedirs(os.path.dirname(os.path.abspath(w["path"])), exist_ok=True)
            with open(w["path"], "w") as fh:
                fh.write(w.get("text", ""))
        elif "emit" in a:
            emit(a["emit"])
        elif "state" in a:
            self.session_state(a["state"])
        elif "bg" in a:
            emit({"type": "system", "subtype": "background_tasks_changed", "tasks": a["bg"], "session_id": self.session})
        elif "compact" in a:
            emit({"type": "system", "subtype": "status", "status": "compacting", "session_id": self.session})
            time.sleep(0.05)
            emit({"type": "system", "subtype": "compact_boundary", "session_id": self.session,
                  "compact_metadata": {"trigger": "manual", "pre_tokens": 1000}})
            emit({"type": "system", "subtype": "status", "status": None, "session_id": self.session})
        elif "torn" in a:
            n = int(a["torn"]["n"] if isinstance(a["torn"], dict) else a["torn"])
            line = json.dumps({"type": "assistant", "message": {"role": "assistant", "content": [{"type": "text", "text": "torn " * 40}]}})
            emit(None, raw=line[:n])
            os._exit(1)
        elif "ignore_eof" in a:
            self.ignore_eof = True
        elif "mem" in a:
            mb = int(a["mem"]["mb"] if isinstance(a["mem"], dict) else a["mem"])
            self.mem.append(bytearray(mb * 1024 * 1024))
            for i in range(0, len(self.mem[-1]), 4096):
                self.mem[-1][i] = 1
        elif "after" in a:
            spec = a["after"]

            def later(sp=spec):
                time.sleep(float(sp.get("seconds", 1)))
                if "emit" in sp:
                    emit(sp["emit"])
                if "exit" in sp:
                    os._exit(int(sp["exit"]))
            th = threading.Thread(target=later)
            th.daemon = True
            th.start()
        elif "noread" in a:
            self.noread_until = time.time() + float(a["noread"])
        elif "exit" in a:
            code = a["exit"].get("code", 0) if isinstance(a["exit"], dict) else int(a["exit"])
            os._exit(code)
        elif "result" in a:
            return ("result", a["result"])
        return None

    def wait_response(self, rid):
        with self.cv:
            while rid not in self.responses:
                if self.eof:
                    return None
                self.cv.wait(0.1)
            return self.responses.pop(rid)

    # ---- turns -----------------------------------------------------------------
    def run_turn(self, text, uid):
        self.in_turn = True
        self.abort = False
        n = bump("turns")
        self.session_state("running")
        self.record("user", text, uid=uid)
        actions = None
        if text.startswith("@fake:"):
            try:
                actions = json.loads(text[6:])
            except ValueError:
                actions = [{"say": "bad @fake json"}]
        elif text.strip() == "/compact" and os.environ.get("FAKE_COMPACT_FAILS") == "1":
            actions = [{"api_error": {"slug": "invalid_request", "status": 400, "text": "Prompt is too long",
                                      "terminal_reason": "prompt_too_long"}}]
        elif text.strip() == "/compact" and os.environ.get("FAKE_COMPACT_NOTHING") == "1":
            actions = [{"say": "Nothing to compact."}]
        elif text.strip() == "/compact":
            actions = [{"compact": True}]
        elif self.scen.get("turns"):
            actions = self.scen["turns"][min(n, len(self.scen["turns"])) - 1]
        else:
            actions = [{"say": "ok: " + text[:40]}]
        res = {}
        for a in actions:
            if self.abort:
                res = {"terminal_reason": "aborted_streaming", "subtype": "error_during_execution", "is_error": True}
                break
            r = self.do(a)
            if r == "eof":
                self.in_turn = False
                return
            if isinstance(r, tuple):
                res = r[1]
                break
        if self.abort and not res:
            res = {"terminal_reason": "aborted_streaming", "subtype": "error_during_execution", "is_error": True}
        self.cost += float(res.get("cost", 0.01))
        emit({"type": "result", "subtype": res.get("subtype", "success"), "is_error": bool(res.get("is_error", False)),
              "api_error_status": res.get("api_error_status"), "duration_ms": 10, "num_turns": 1,
              "result": res.get("result", "done"), "stop_reason": "end_turn", "total_cost_usd": round(self.cost, 4),
              "terminal_reason": res.get("terminal_reason", "completed"), "session_id": self.session, "uuid": str(uuid.uuid4())})
        self.in_turn = False
        self.abort = False
        self.session_state("idle")

    def start_reader(self):
        t = threading.Thread(target=self.reader)
        t.daemon = True
        t.start()

    def main_loop(self):
        while True:
            with self.cv:
                while not self.frames:
                    if self.eof:
                        if self.ignore_eof:
                            self.cv.wait(1.0)
                            continue
                        return 0
                    self.cv.wait(0.1)
                ev = self.frames.pop(0)
            c = (ev.get("message") or {}).get("content")
            text = c if isinstance(c, str) else "".join(b.get("text", "") for b in c or [] if isinstance(b, dict))
            self.emit_init()                      # init belongs to a turn: it follows the first user frame
            drop = os.environ.get("FAKE_NO_ECHO_FOR")
            if self.replay and not (drop and drop in text):
                emit({"type": "user", "message": ev.get("message"), "uuid": ev.get("uuid"), "isReplay": True,
                      "session_id": self.session, "parent_tool_use_id": None,
                      "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())})
            self.run_turn(text, ev.get("uuid"))


def main(argv):
    if "--version" in argv:
        print("2.1.999 (Claude Code fake)")
        return 0
    if argv[:2] == ["auth", "status"]:
        ok = logged_in()
        info = {"loggedIn": ok, "authMethod": "claude.ai" if ok else "none", "apiProvider": "firstParty",
                "configDirectory": CFG}
        if ok and os.environ.get("FAKE_LOGIN_EXPIRES"):
            t = float(os.environ["FAKE_LOGIN_EXPIRES"])
            fmt = os.environ.get("FAKE_LOGIN_EXPIRES_FMT", "iso")
            info["loginExpiresAt"] = (int(t * 1000) if fmt == "ms" else int(t) if fmt == "s"
                                      else time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(t)))
        print(json.dumps(info, indent=2))
        return 0 if ok else 1
    flags = {}
    i = 0
    while i < len(argv):
        a = argv[i]
        if a.startswith("--") and i + 1 < len(argv) and not argv[i + 1].startswith("--"):
            flags[a] = argv[i + 1]
            i += 2
        else:
            flags[a] = True
            i += 1
    start_no = bump("starts")
    os.makedirs(STATE, exist_ok=True)
    with open(os.path.join(STATE, "starts.jsonl"), "a") as fh:
        fh.write(json.dumps({"n": start_no, "pid": os.getpid(), "ts": time.time(), "argv": argv, "cwd": os.getcwd(),
                             "env": {k: v for k, v in os.environ.items()
                                     if k.startswith(("CLAUDE", "ANTHROPIC", "ORBIT", "DISABLE_"))},
                             "env_keys": sorted(os.environ)}) + "\n")
    fk = Fake(argv, flags)
    if os.environ.get("FAKE_STRICT_RESUME") == "1" and "--resume" in flags and not os.path.exists(fk.tpath):
        sys.stderr.write("No conversation found with session ID: %s\n" % fk.session)
        return 1
    fk.start_no = start_no
    for a in (fk.scen.get("pre_init") or {}).get(str(start_no)) or []:
        fk.do(a)
    fk.start_reader()
    if os.environ.get("FAKE_INIT_EAGER") == "1":
        fk.emit_init()
    return fk.main_loop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
