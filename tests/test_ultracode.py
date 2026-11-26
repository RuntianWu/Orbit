"""Claude Code's ultracode switch and its Workflow tool, on the server: the per-chat setting and how
it reaches the process, what a Workflow call looks like in the chat (its script collapsed), and how a
workflow's background task is tracked. Settings are stood in for and Claude Code is a stand-in
process that prints scripted events; no model is called."""
import collections, importlib.machinery, importlib.util, io, json, os, shutil, stat, sys, tempfile, threading, time, types, unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "bin"))

import qqcore as q                        # noqa: E402
import claude_engine as CE                # noqa: E402

SID = "uc-test-chat"
SCRIPT = ("export const meta = {name: 'repo-audit', description: 'audit'}\n"
          "const risky = 'sudo rm -rf / # a string in the script, not a command'\n"
          + "await agent('look at one more file')\n" * 400)


REAL_RISK_CHECK = q.risk_check


def load_ui():
    loader = importlib.machinery.SourceFileLoader("orbit_ui_ultracode_test", os.path.join(ROOT, "bin", "orbit-ui"))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


class Chats(unittest.TestCase):
    """A work folder of its own, so a chat's saved preferences never reach the real ones."""
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="orbit-uc-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        saved = CE._work_dir
        CE._work_dir = lambda: self.tmp
        self.addCleanup(setattr, CE, "_work_dir", saved)
        self.addCleanup(q.S.__setitem__, "easy_mode", q.S.get("easy_mode"))
        q.S["easy_mode"] = False
        seen = CE.known_tools()
        self.addCleanup(CE.known_tools, seen)
        CE.BG_TASKS.pop(SID, None)
        self.addCleanup(CE.BG_TASKS.pop, SID, None)
        self.addCleanup(CE.RUNS.pop, SID, None)
        self.addCleanup(CE.LIVE.pop, SID, None)

    def ultracode(self, on):
        q.set_chat_setting(SID, "ultracode", on)


class TestPerChatSwitch(Chats):
    def test_it_is_a_per_chat_setting_that_is_off_until_chosen(self):
        self.assertIn("ultracode", q.PER_CHAT)
        self.assertFalse(CE.ultracode_on(SID))
        self.ultracode(True)
        self.assertTrue(CE.ultracode_on(SID))
        self.assertFalse(CE.ultracode_on("another-chat"))
        self.ultracode(None)
        self.assertFalse(CE.ultracode_on(SID))

    def test_the_settings_file_carries_it_for_every_kind_of_chat(self):
        """On and off are both written, so the user's own Claude settings cannot decide for a chat that
        chose; a chat that never chose writes nothing and leaves it to them."""
        c = {**CE.DEFAULTS, "mcp_servers": ["*"]}
        for kind in ("subscription", "provider", "local"):
            for on in (True, False, None):
                self.ultracode(on)
                sp, _ = CE.launcher_files(c, f"t-{kind}-{on}", sid=SID)
                argv = CE.build_argv(c, settings_path=sp, kind=kind, sid=SID)
                got = json.load(open(argv[argv.index("--settings") + 1]))
                if on is None: self.assertNotIn("ultracode", got, kind)
                else: self.assertIs(got.get("ultracode"), on, kind)

    def test_the_file_exists_only_when_something_needs_it(self):
        c = {**CE.DEFAULTS, "thinking_summaries": False}
        for on, wanted in ((None, False), (False, True), (True, True)):
            self.ultracode(on)
            sp, _ = CE.launcher_files(c, f"t-bare-{on}", sid=SID)
            self.assertEqual(sp is not None, wanted, on)

    def test_another_chats_switch_is_not_this_ones(self):
        self.ultracode(True)
        sp, _ = CE.launcher_files({**CE.DEFAULTS}, "t-other", sid="another-chat")
        self.assertNotIn("ultracode", json.load(open(sp)))

    def argv(self, c, tag, on, kind="subscription"):
        self.ultracode(on)
        sp, _ = CE.launcher_files(c, tag, sid=SID)
        return CE.build_argv(c, settings_path=sp, kind=kind, sid=SID)

    def test_the_process_signature_does_not_see_the_file_outside_easy_mode(self):
        """Its path is the same either way (the file already exists for the chat's other settings), which is
        why a kept process is not restarted by the switch there, and why it is also sent live."""
        c = {**CE.DEFAULTS}
        a1 = self.argv(c, "t-sig", False)
        a2 = self.argv(c, "t-sig", True)
        self.assertEqual(a1, a2)
        self.assertEqual(a1, self.argv(c, "t-sig", None))

    def test_in_easy_mode_the_switch_changes_the_signature(self):
        """The deny list gains or loses Workflow, so the next message restarts a kept process."""
        q.S["easy_mode"] = True
        CE.known_tools(["Read", "Bash", "Workflow", "Edit"])
        c = {**CE.DEFAULTS, "easy_tools": ["Read", "Bash"], "disallowed_tools": []}
        off = self.argv(c, "t-easy", False)
        on = self.argv(c, "t-easy", True)
        self.assertNotEqual(off, on)
        self.assertIn("Workflow", off[off.index("--disallowedTools"):])
        self.assertNotIn("Workflow", on[on.index("--disallowedTools"):])

    def test_a_file_that_exists_only_for_the_switch_changes_the_signature(self):
        """With nothing else to put in it, --settings comes and goes with the switch."""
        c = {**CE.DEFAULTS, "thinking_summaries": False}
        self.assertNotIn("--settings", self.argv(c, "t-bare", None))
        self.assertIn("--settings", self.argv(c, "t-bare", True))


class TestEasyMode(Chats):
    def deny(self, kind):
        CE.known_tools(["Read", "Bash", "Workflow", "NotebookEdit"])
        argv = CE.build_argv({**CE.DEFAULTS, "easy_tools": ["Read", "Bash"], "disallowed_tools": []}, kind=kind, sid=SID)
        deny = argv[argv.index("--disallowedTools") + 1:]
        return deny[:next((i for i, a in enumerate(deny) if a.startswith("--")), len(deny))]

    def test_easy_mode_denies_workflow_unless_the_chat_asked_for_ultracode(self):
        q.S["easy_mode"] = True
        for kind in ("local", "provider", "subscription"):
            self.ultracode(None)
            self.assertIn("Workflow", self.deny(kind), kind)
            self.ultracode(True)
            deny = self.deny(kind)
            self.assertNotIn("Workflow", deny, kind)
            self.assertIn("NotebookEdit", deny, kind)         # the rest of the short bench is unchanged
            self.assertNotIn("Read", deny)

    def test_outside_easy_mode_workflow_is_not_denied_on_any_kind(self):
        CE.known_tools(["Workflow"])
        for kind in ("local", "provider", "subscription"):
            self.assertNotIn("Workflow", CE.denied_tools({**CE.DEFAULTS}, kind, SID), kind)


class FakeRun:
    """What RUNS holds for a chat that is answering."""
    def __init__(self, reply):
        self.sent, self.reply = [], reply
        self.d = {"waiters": {}, "send": self.send}

    def send(self, obj):
        self.sent.append(obj)
        w = self.d["waiters"].get(obj["request_id"])
        if w is not None:
            w["response"] = self.reply; w["event"].set()
        return True


class MuteRun(FakeRun):
    """A run that takes the request and never answers."""
    def send(self, obj):
        self.sent.append(obj)
        return True


class FakeStdin:
    """The stdin of a kept process: what is written to it is recorded, and its answer appears among the
    lines the process prints."""
    def __init__(self, lines, reply):
        self.lines, self.reply, self.sent = lines, reply, []

    def write(self, data):
        req = json.loads(data.decode())
        self.sent.append(req)
        if self.reply is not None:
            resp = {"subtype": "success" if "error" not in self.reply else "error", "request_id": req["request_id"], **self.reply}
            self.lines.append((json.dumps({"type": "control_response", "response": resp}) + "\n").encode())

    def flush(self): pass


class FakeProc:
    def __init__(self, stdin, rc=None): self.stdin, self.rc = stdin, rc
    def poll(self): return self.rc


class TestApplyLive(Chats):
    def kept(self, reply, rc=None):
        lines = collections.deque([b'{"type":"system","subtype":"init"}\n'])
        stdin = FakeStdin(lines, reply)
        CE.LIVE[SID] = {"proc": FakeProc(stdin, rc), "lines": lines, "wlock": threading.Lock(), "host": None}
        return stdin

    def test_a_chat_that_is_answering_gets_the_control_request(self):
        run = FakeRun({})
        CE.RUNS[SID] = run.d
        self.assertEqual(CE.apply_ultracode(SID, True), {"applied": True, "error": None})
        req = run.sent[0]["request"]
        self.assertEqual(req, {"subtype": "apply_flag_settings", "settings": {"ultracode": True}})
        CE.apply_ultracode(SID, False)
        self.assertEqual(run.sent[1]["request"]["settings"], {"ultracode": False})

    def test_a_success_with_nothing_in_the_reply_is_applied(self):
        CE.RUNS[SID] = FakeRun(None).d              # control() hands back None for a success without a body
        self.assertEqual(CE.apply_ultracode(SID, True), {"applied": True, "error": None})

    def test_an_answering_chat_gets_the_same_timeout_as_a_kept_one(self):
        CE.RUNS[SID] = MuteRun(None).d
        t0 = time.time()
        got = CE.apply_ultracode(SID, True, timeout=0.2)
        self.assertEqual(got, {"applied": False, "error": "no reply from Claude Code"})
        self.assertLess(time.time() - t0, 5)          # control()'s own default is 15 seconds

    def test_a_refusal_is_passed_on_in_its_own_words(self):
        CE.RUNS[SID] = FakeRun({"error": "ultracode is not available for this session (dynamic workflows are off)"}).d
        got = CE.apply_ultracode(SID, True)
        self.assertFalse(got["applied"])
        self.assertIn("dynamic workflows are off", got["error"])

    def test_a_kept_process_is_written_to_and_its_reply_read(self):
        stdin = self.kept({"response": {}})
        self.assertEqual(CE.apply_ultracode(SID, True), {"applied": True, "error": None})
        req = stdin.sent[0]
        self.assertEqual(req["type"], "control_request")
        self.assertEqual(req["request"], {"subtype": "apply_flag_settings", "settings": {"ultracode": True}})

    def test_a_kept_process_that_refuses_says_why(self):
        self.kept({"error": "ultracode is not available for this session (this model does not support it)"})
        got = CE.apply_ultracode(SID, True)
        self.assertEqual(got["applied"], False)
        self.assertIn("does not support it", got["error"])

    def test_nothing_running_is_not_an_error(self):
        self.assertEqual(CE.apply_ultracode(SID, True), {"applied": False, "error": None})
        self.kept({"response": {}}, rc=1)                 # it had already exited
        self.assertEqual(CE.apply_ultracode(SID, True), {"applied": False, "error": None})
        self.assertEqual(CE.apply_ultracode(None, True), {"applied": False, "error": None})

    def test_silence_and_broken_pipes_come_back_as_an_error_not_an_exception(self):
        self.kept(None)                                   # written to, never answered
        got = CE.apply_ultracode(SID, True, timeout=0.2)
        self.assertEqual(got, {"applied": False, "error": "no reply from Claude Code"})
        class Broken:
            def write(self, data): raise BrokenPipeError("gone")
            def flush(self): pass
        CE.LIVE[SID]["proc"] = FakeProc(Broken())
        got = CE.apply_ultracode(SID, True)
        self.assertFalse(got["applied"])
        self.assertIn("gone", got["error"])


class TestSettingEndpoint(Chats):
    @classmethod
    def setUpClass(cls):
        cls.ui = load_ui()

    def call(self, method, path, body=None):
        out = types.SimpleNamespace(code=None, body=None)
        ui = self.ui

        class Fake(ui.H):
            def __init__(self): self.path = path
            def _body(self): return body or {}
            def _send(self, code, b, ctype="application/json", headers=None):
                out.code, out.body = code, json.loads(b) if isinstance(b, (str, bytes)) else b
        getattr(Fake(), "_" + method)(path)
        return out.code, out.body

    def set(self, value):
        return self.call("post", "/api/chat/setting", {"sid": SID, "key": "ultracode", "value": value})

    def test_setting_it_keeps_the_response_shape_and_adds_live(self):
        code, d = self.set(True)
        self.assertEqual(code, 200, d)
        self.assertTrue(d["ok"])
        self.assertIs(d["prefs"].get("ultracode"), True)
        self.assertIs(d["effective"], True)
        self.assertEqual(d["live"], {"applied": False, "error": None})       # nothing running: read at the next start
        self.assertTrue(CE.ultracode_on(SID))

    def test_a_running_chat_takes_it_now_and_null_puts_it_back(self):
        run = FakeRun({})
        CE.RUNS[SID] = run.d
        code, d = self.set(True)
        self.assertEqual(d["live"], {"applied": True, "error": None})
        self.assertEqual(run.sent[-1]["request"]["settings"], {"ultracode": True})
        code, d = self.set(None)
        self.assertEqual(code, 200)
        self.assertNotIn("ultracode", d["prefs"])
        self.assertFalse(d["effective"])
        self.assertEqual(d["live"], {"applied": True, "error": None})
        self.assertEqual(run.sent[-1]["request"]["settings"], {"ultracode": False})
        self.assertFalse(CE.ultracode_on(SID))

    def test_false_is_off_not_a_reset(self):
        code, d = self.set(False)
        self.assertIs(d["prefs"].get("ultracode"), False)
        self.assertIs(d["effective"], False)

    def test_a_refusal_reaches_the_page(self):
        CE.RUNS[SID] = FakeRun({"error": "ultracode is not available for this session"}).d
        code, d = self.set(True)
        self.assertEqual(code, 200)
        self.assertFalse(d["live"]["applied"])
        self.assertIn("not available", d["live"]["error"])

    def test_other_settings_do_not_get_a_live_field(self):
        code, d = self.call("post", "/api/chat/setting", {"sid": SID, "key": "delegation", "value": True})
        self.assertEqual(code, 200)
        self.assertNotIn("live", d)

    def test_info_says_whether_it_is_on_and_whether_workflow_is_allowed(self):
        saved = (q.current_model, dict(q.S.get("claude_qwen") or {}))
        self.addCleanup(setattr, q, "current_model", saved[0])
        self.addCleanup(q.S.__setitem__, "claude_qwen", saved[1])
        q.current_model = lambda *a, **k: {"id": "local", "provider": "local", "label": "Local"}
        q.S["claude_qwen"] = {}
        code, d = self.call("get", "/api/claude/info?sid=" + SID)
        self.assertEqual(code, 200, d)
        self.assertEqual(d["ultracode"], {"on": False, "workflow_allowed": True})
        self.assertNotIn("ultracode", d["prefs"])
        self.ultracode(True)
        q.S["claude_qwen"] = {"disallowed_tools": ["WebSearch", "Workflow"]}
        code, d = self.call("get", "/api/claude/info?sid=" + SID)
        self.assertEqual(d["ultracode"], {"on": True, "workflow_allowed": False})
        self.assertIs(d["prefs"]["ultracode"], True)


class TestWorkflowView(unittest.TestCase):
    def test_an_unnamed_script_is_named_from_its_meta_and_collapsed(self):
        v = CE.workflow_view({"script": SCRIPT})
        self.assertEqual(v["name"], "repo-audit")
        self.assertEqual(v["script"], f"({len(SCRIPT.splitlines())} lines of JavaScript)")
        self.assertEqual(set(v), {"name", "script"})
        self.assertNotIn("rm -rf", json.dumps(v))

    def test_a_named_one_keeps_its_name_and_arguments(self):
        v = CE.workflow_view({"name": "deep-research", "args": "protein families in plants"})
        self.assertEqual(v, {"name": "deep-research", "args": "protein families in plants"})

    def test_long_arguments_are_cut_and_structured_ones_become_text(self):
        self.assertEqual(len(CE.workflow_view({"name": "x", "args": "a" * 5000})["args"]), 300)
        self.assertEqual(CE.workflow_view({"name": "x", "args": {"n": 3}})["args"], '{"n": 3}')
        self.assertNotIn("args", CE.workflow_view({"name": "x", "args": ""}))

    def test_the_resume_form(self):
        v = CE.workflow_view({"scriptPath": "/tmp/example/run.js", "resumeFromRunId": "wf_abc"}, "audit")
        self.assertEqual(v, {"name": "audit", "scriptPath": "/tmp/example/run.js", "runId": "wf_abc"})

    def test_no_name_anywhere_is_just_workflow(self):
        self.assertEqual(CE.workflow_view({"script": "await agent('x')"})["name"], "workflow")
        self.assertEqual(CE.workflow_view(None), {"name": "workflow"})
        self.assertEqual(CE.workflow_view("not a dict"), {"name": "workflow"})

    def test_a_huge_script_is_not_carried(self):
        big = "export const meta = {name: 'huge'}\n" + ("x" * 200 + "\n") * 5000
        v = CE.workflow_view({"script": big})
        self.assertLess(len(json.dumps(v)), 200)
        self.assertEqual(v["script"], "(5001 lines of JavaScript)")

    def test_a_script_that_is_not_text_is_dropped(self):
        v = CE.workflow_view({"script": {"steps": ["sudo rm -rf /"]}, "name": "odd"})
        self.assertEqual(v, {"name": "odd"})

    def test_a_quoted_key_and_a_late_name_are_found(self):
        self.assertEqual(CE.workflow_view({"script": "export const meta = {\"name\": 'quoted-name'}\nawait agent('x')"})["name"],
                         "quoted-name")
        late = "export const meta = {description: '" + "d" * 1500 + "', name: 'late-name', phases: []}"
        self.assertEqual(CE.workflow_view({"script": late})["name"], "late-name")

    def test_a_phases_name_is_not_the_workflows(self):
        script = "export const meta = {description: 'audit', phases: [{name: 'Scan'}, {name: 'Fix'}]}"
        self.assertEqual(CE.workflow_view({"script": script})["name"], "workflow")
        self.assertEqual(CE.workflow_view({"script": script}, "from-claude-code")["name"], "from-claude-code")

    def test_one_line_is_not_lines(self):
        self.assertEqual(CE.workflow_view({"script": "await agent('x')"})["script"], "(1 line of JavaScript)")

    def test_the_preview_is_the_head_of_the_script_and_says_when_it_is_cut(self):
        short = "export const meta = {name: 'x'}\nawait agent('a')"
        self.assertEqual(CE.workflow_preview({"script": short}), short)
        head = CE.workflow_preview({"script": "\n".join(f"line {i}" for i in range(40))})
        self.assertEqual(head.splitlines(), [f"line {i}" for i in range(11)] + ["line 11…"])
        one_line = CE.workflow_preview({"script": "x" * 5000})
        self.assertEqual(len(one_line), 900)
        self.assertTrue(one_line.endswith("…"))
        for nothing in (None, {}, {"script": ""}, {"script": {"a": 1}}, "text"):
            self.assertIsNone(CE.workflow_preview(nothing))

    def test_a_name_far_from_meta_is_not_taken_from_the_scripts_own_code(self):
        v = CE.workflow_view({"script": "const x = {name: 'not-the-workflow'}\nexport const meta = {description: 'd'}"})
        self.assertEqual(v["name"], "workflow")


class TestPermissionSeesNoScript(unittest.TestCase):
    """decide() on a Workflow call. Autonomy, the standing allow rules and the review model are pinned: the
    outcome is the code's, not this machine's Settings."""
    def setUp(self):
        self.addCleanup(q.S.__setitem__, "autonomy_mode", q.S.get("autonomy_mode"))
        q.S["autonomy_mode"] = "ask"
        self.logged, self.risked, self.emitted, self.seen = [], [], [], {}
        for name, value in (("allowed_by_rule", lambda fn, args: None), ("review_model", lambda: ""),
                            ("LOG_SAFETY", lambda fn, args, verdict, why: self.logged.append((fn, args, verdict, why))),
                            ("risk_check", self.risk_check)):
            self.addCleanup(setattr, q, name, getattr(q, name))
            setattr(q, name, value)

    def risk_check(self, fn, args):
        self.risked.append((fn, args))
        return REAL_RISK_CHECK(fn, args)

    def ctx(self, approve=True):
        def ask(fn, args, reason, info=None):
            self.seen.update(fn=fn, args=args)
            return True
        return {"cfg": {**CE.DEFAULTS, "orbit_rules": True}, "read_only": False,
                "emit": lambda kind, payload: self.emitted.append((kind, payload)),
                "approve": ask if approve else None, "roots": [], "sid": None}

    def everything_but_the_card(self):
        """What the risk rules, the events and the safety log were handed, as one string."""
        return json.dumps([self.risked, self.emitted, self.logged], default=str)

    def test_the_risk_rules_and_the_card_get_the_call_without_its_script(self):
        inp = {"script": SCRIPT}
        self.assertEqual(REAL_RISK_CHECK("Workflow", inp)[0], "block")         # what reading the script would have done
        ok, note, upd, perms = CE.decide("Workflow", inp, self.ctx())
        self.assertTrue(ok)
        self.assertEqual(self.seen["fn"], "Workflow")
        self.assertEqual(self.seen["args"]["name"], "repo-audit")
        self.assertEqual(upd, inp)                           # Claude Code gets its own call back, script and all

    def test_the_card_shows_the_head_of_the_script_and_nothing_else_does(self):
        CE.decide("Workflow", {"script": SCRIPT}, self.ctx())
        preview = self.seen["args"]["script_preview"]
        self.assertEqual(preview, CE.workflow_preview({"script": SCRIPT}))
        self.assertIn("rm -rf", preview)                     # the person approving can read what it will be told to do
        self.assertLessEqual(len(preview), 900)
        self.assertTrue(preview.endswith("…"))
        self.assertEqual(self.seen["args"]["script"], f"({len(SCRIPT.splitlines())} lines of JavaScript)")
        self.assertNotIn("script_preview", json.dumps(self.risked))
        self.assertNotIn("rm -rf", self.everything_but_the_card())
        self.assertEqual([v for _, _, v, _ in self.logged], ["approved"])

    def test_no_other_tool_gets_a_preview(self):
        CE.decide("mcp__demo__run", {"code": "1 + 1"}, self.ctx())
        self.assertEqual(self.seen["fn"], "mcp__demo__run")
        self.assertNotIn("script_preview", self.seen["args"])
        CE.decide("Workflow", {"name": "deep-research"}, self.ctx())
        self.assertNotIn("script_preview", self.seen["args"])

    def test_a_standing_yes_emits_the_call_without_its_script(self):
        q.S["autonomy_mode"] = "full"
        ok, *_ = CE.decide("Workflow", {"script": SCRIPT}, self.ctx(approve=False))
        self.assertTrue(ok)
        kind, payload = self.emitted[-1]
        self.assertEqual(kind, "auto_approved")
        self.assertEqual(payload["args"], {"name": "repo-audit", "script": f"({len(SCRIPT.splitlines())} lines of JavaScript)"})
        self.assertNotIn("rm -rf", self.everything_but_the_card())
        self.assertEqual([v for _, _, v, _ in self.logged], ["auto-approved"])

    def test_a_reviewed_yes_emits_the_call_without_its_script(self):
        q.S["autonomy_mode"] = "auto"
        for name, value in (("review_model", lambda: "some-model"), ("_auto_approvable", lambda *a: False),
                            ("review_action", lambda fn, args, reason: (True, "looks fine"))):
            self.addCleanup(setattr, q, name, getattr(q, name))
            setattr(q, name, value)
        ok, *_ = CE.decide("Workflow", {"script": SCRIPT}, self.ctx(approve=False))
        self.assertTrue(ok)
        kind, payload = self.emitted[-1]
        self.assertEqual(kind, "auto_approved")
        self.assertIn("reviewed", payload["reason"])
        self.assertEqual(payload["args"]["name"], "repo-audit")
        self.assertNotIn("rm -rf", self.everything_but_the_card())
        self.assertEqual([v for _, _, v, _ in self.logged], ["reviewed"])


# --------------------------------------------------------------------------- events through the real parser

FAKE_CLAUDE = r'''#!%(py)s
import json, sys
events = json.load(open(%(events)r))
for line in sys.stdin:
    try: msg = json.loads(line)
    except ValueError: continue
    if msg.get("type") == "user":
        for ev in events:
            sys.stdout.write(json.dumps(ev) + "\n"); sys.stdout.flush()
        break
for line in sys.stdin:         # until Orbit closes it
    pass
'''


def workflow_events(out_file, finish=True, status="completed", summary=True):
    ev = [
        {"type": "system", "subtype": "init", "session_id": "11111111-2222-3333-4444-555555555555",
         "tools": ["Workflow", "Read"], "permissionMode": "default", "mcp_servers": []},
        {"type": "assistant", "message": {"id": "m1", "role": "assistant", "model": "x", "usage": {"output_tokens": 5},
         "content": [{"type": "tool_use", "id": "toolu_wf", "name": "Workflow", "input": {"script": SCRIPT}}]}},
        {"type": "user", "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_wf",
         "content": "Workflow launched in background. Task ID: wf9\n" + ("Summary: Audit the example repo\n" if summary else "")
                    + "Transcript dir: /tmp/x\nScript file: /tmp/x/s.js\nRun ID: wf_1\nYou will be notified when it completes."}]},
         "tool_use_result": {"status": "async_launched", "taskId": "wf9", "taskType": "local_workflow"}},
        {"type": "system", "subtype": "task_started", "task_id": "wf9", "tool_use_id": "toolu_wf", "task_type": "local_workflow",
         "description": "Audit the example repo", "workflow_name": "repo-audit", "run_id": "wf_1", "prompt": SCRIPT},
        {"type": "system", "subtype": "task_progress", "task_id": "wf9", "tool_use_id": "toolu_wf",
         "description": "Scan: read b", "usage": {"total_tokens": 1200, "tool_uses": 3, "duration_ms": 4000},
         # the shape Claude Code sends: a phase entry says title, its agents say phaseTitle
         "workflow_progress": [{"type": "workflow_phase", "index": 1, "title": "Scan"},
                               {"type": "workflow_agent", "index": 0, "state": "running", "label": "scan:a", "phaseIndex": 1,
                                "phaseTitle": "Scan", "promptPreview": "read a"},
                               {"type": "workflow_agent", "index": 1, "state": "running", "label": "scan:b", "phaseIndex": 1,
                                "phaseTitle": "Scan", "promptPreview": "read b"},
                               {"type": "workflow_phase", "index": 2, "title": "Report"},
                               {"type": "workflow_log", "index": 2}]},
    ]
    if finish:
        ev.append({"type": "system", "subtype": "task_notification", "task_id": "wf9", "tool_use_id": "toolu_wf",
                   "status": status, "summary": f'Dynamic workflow "Audit the example repo" {status}',
                   "output_file": out_file, "usage": {"total_tokens": 5000, "tool_uses": 9, "duration_ms": 12000}})
    ev.append({"type": "result", "subtype": "success", "is_error": False, "result": "launched", "total_cost_usd": 0,
               "usage": {"input_tokens": 1, "output_tokens": 1}})
    return ev


class TestWorkflowEvents(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="orbit-uc-run-")
        cls.work = os.path.join(cls.tmp, "work"); os.makedirs(cls.work)
        # Everything a real run writes goes under cls.tmp: the spend record (claude_limits, under ROOT), the
        # logs, the sessions. Nothing of the person's own is touched, and nobody is notified.
        cls.saved = {k: getattr(q, k) for k in ("ROOT", "CONFIG", "LOGS", "WORKSPACE", "SESSIONS", "notify")}
        q.ROOT = os.path.join(cls.tmp, "root")
        q.CONFIG, q.LOGS = os.path.join(q.ROOT, "config"), os.path.join(q.ROOT, "logs")
        for d in (q.CONFIG, q.LOGS): os.makedirs(d)
        q.notify = lambda *a, **k: None
        q.WORKSPACE = cls.work
        q.SESSIONS = os.path.join(cls.tmp, "sessions"); os.makedirs(q.SESSIONS)
        cls.hooks = (CE.model_endpoint, CE._wake_model, CE._run_log, CE._work_dir, CE.which_claude)
        cls.settings = dict(q.S)
        CE._wake_model = lambda emit: None
        CE._run_log = lambda *a, **k: None
        wd = os.path.join(cls.tmp, "engine-files"); os.makedirs(wd)
        CE._work_dir = lambda: wd
        CE.model_endpoint = lambda: ("http://127.0.0.1:9", "test-model", 131072)
        q.S["claude_qwen"] = {"mcp_servers": [], "permission_mode": "default"}
        q.S["autonomy_mode"] = "ask"

    @classmethod
    def tearDownClass(cls):
        for k, v in cls.saved.items(): setattr(q, k, v)
        CE.model_endpoint, CE._wake_model, CE._run_log, CE._work_dir, CE.which_claude = cls.hooks
        q.S.clear(); q.S.update(cls.settings)
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        q.TURN_CTX.model = CE.BACKEND + ":default"
        CE.BG_TASKS.pop("uc-run", None)
        self.addCleanup(CE.BG_TASKS.pop, "uc-run", None)
        self.addCleanup(CE.close_live, "uc-run")
        self.ended = []
        self.addCleanup(setattr, CE, "ON_BG_DONE", CE.ON_BG_DONE)
        CE.ON_BG_DONE = lambda sid, rec: self.ended.append(rec)

    def events(self, **kw):
        return workflow_events(os.path.join(self.tmp, "wf9.output"), **kw)

    def run_turn(self, events):
        events_path = os.path.join(self.tmp, "events.json")
        json.dump(events, open(events_path, "w"))
        exe = os.path.join(self.tmp, "fake-claude")
        with open(exe, "w") as fh: fh.write(FAKE_CLAUDE % {"py": sys.executable, "events": events_path})
        os.chmod(exe, os.stat(exe).st_mode | stat.S_IXUSR)
        CE.which_claude = lambda: exe
        out, msgs = [], [{"role": "system", "content": "s"}]
        CE.run_turn(msgs, "ultracode: audit this repo", [], emit=lambda k, p: out.append((k, p)), approve=None,
                    cancel=threading.Event(), sid="uc-run", project=None, read_only=False)
        return msgs, out

    def test_a_workflow_that_finishes_in_the_turn(self):
        msgs, ev = self.run_turn(self.events(finish=True))
        # the call is shown and saved without its script
        tool = next(p for k, p in ev if k == "tool" and p["name"] == "Workflow")
        self.assertEqual(tool["args"], {"name": "repo-audit", "script": f"({len(SCRIPT.splitlines())} lines of JavaScript)"})
        calls = [c for m in msgs for c in m.get("tool_calls") or []]
        saved_args = json.loads(calls[0]["function"]["arguments"])
        self.assertEqual(saved_args, tool["args"])
        self.assertNotIn("rm -rf", json.dumps(msgs) + json.dumps([p for _, p in ev]))
        # the launch is a background row, like an Agent's
        res = next(p for k, p in ev if k == "tool_result" and p["name"] == "Workflow")
        self.assertTrue(res["subagent"]["background"])
        self.assertEqual(res["subagent"]["description"], "Audit the example repo")
        self.assertEqual(res["subagent"]["type"], "workflow")
        # its task is a workflow, with how far it got
        tasks = [p for k, p in ev if k == "bgtask"]
        self.assertTrue(tasks and all(t["kind"] == "workflow" for t in tasks), tasks)
        self.assertIn((2, "Report"), [(t.get("agents"), t.get("phase")) for t in tasks])
        rec = CE.bg_tasks("uc-run")[0]
        self.assertEqual((rec["kind"], rec["agents"], rec["phase"], rec["status"]), ("workflow", 2, "Report", "completed"))
        self.assertEqual(rec["description"], "Audit the example repo")     # not the latest agent's label from task_progress
        self.assertEqual((rec["tools"], rec["tokens"]), (9, 5000))
        # finishing comes through the subagent machinery, with the summary
        done = next(p for k, p in ev if k == "subagent_done")
        self.assertEqual(done["parent"], "toolu_wf")
        self.assertFalse(done["subagent"]["background"])
        self.assertEqual(done["subagent"]["status"], "completed")
        self.assertIn("Audit the example repo", done["subagent"]["summary"])
        tool_msg = next(m for m in msgs if m.get("role") == "tool" and m.get("tool_call_id") == "toolu_wf")
        self.assertEqual(tool_msg["subagent"]["status"], "completed")
        # and no "background task completed" notice on top of that
        self.assertFalse([p for k, p in ev if k == "notice" and "background task" in str(p.get("msg"))])

    def test_a_workflow_still_running_keeps_the_process_and_is_listed(self):
        msgs, ev = self.run_turn(self.events(finish=False))
        self.assertIn("uc-run", CE.LIVE)
        self.assertTrue(CE.bg_running("uc-run"))
        rec = CE.bg_tasks("uc-run")[0]
        self.assertEqual((rec["kind"], rec["agents"], rec["phase"]), ("workflow", 2, "Report"))
        res = next(p for k, p in ev if k == "tool_result" and p["name"] == "Workflow")
        self.assertTrue(res["subagent"]["background"])
        saved = next(m for m in msgs if m.get("role") == "tool")
        self.assertTrue(saved["subagent"]["background"])       # saved open: the task has not reported back

    def test_a_workflow_that_did_not_finish_well_says_how_it_ended(self):
        for status in ("failed", "stopped"):
            with self.subTest(status):
                CE.BG_TASKS.pop("uc-run", None)
                self.ended.clear()
                msgs, ev = self.run_turn(self.events(finish=True, status=status))
                rec = CE.bg_tasks("uc-run")[0]
                self.assertEqual((rec["kind"], rec["status"]), ("workflow", status))
                self.assertIn(status, rec["summary"])
                done = next(p for k, p in ev if k == "subagent_done")
                self.assertEqual(done["subagent"]["status"], status)
                self.assertFalse(done["subagent"]["background"])
                self.assertIn("Audit the example repo", done["subagent"]["summary"])
                tool_msg = next(m for m in msgs if m.get("role") == "tool" and m.get("tool_call_id") == "toolu_wf")
                self.assertEqual(tool_msg["subagent"]["status"], status)
                # the server is told once, with a status that is not a success, so it says "stopped"
                self.assertEqual([r["status"] for r in self.ended], [status])
                self.assertFalse(CE.bg_running("uc-run"))

    def test_a_launch_without_a_summary_line_is_named_after_the_workflow(self):
        msgs, ev = self.run_turn(self.events(finish=False, summary=False))
        res = next(p for k, p in ev if k == "tool_result" and p["name"] == "Workflow")
        self.assertEqual(res["subagent"]["description"], "repo-audit")


class TestAgentLabel(unittest.TestCase):
    def test_a_workflow_is_named_by_the_summary_line_else_by_its_name(self):
        launch = "Workflow launched in background. Task ID: wf9\nSummary:  Audit the example repo \nRun ID: wf_1\n"
        self.assertEqual(CE._agent_label("Workflow", {"script": SCRIPT}, launch), "Audit the example repo")
        self.assertEqual(CE._agent_label("Workflow", {"script": SCRIPT}, "Workflow launched in background. Task ID: wf9\n"), "repo-audit")
        self.assertEqual(CE._agent_label("Workflow", {"name": "deep-research"}), "deep-research")
        self.assertEqual(CE._agent_label("Agent", {"description": "docs"}), "docs")
        self.assertEqual(CE._agent_label("Agent", {}), "helper")


class TestWorkflowTaskRecord(Chats):
    def test_progress_does_not_rename_a_workflow(self):
        CE.bg_task(SID, "wf", kind="workflow", description="Audit the repo", status="running")
        rec = CE.bg_task(SID, "wf", progress=True, description="Scan: read utils.py", agents=1)
        self.assertEqual((rec["description"], rec["agents"]), ("Audit the repo", 1))
        rec = CE.bg_task(SID, "wf", description="Audit the whole repo")       # any other event still may
        self.assertEqual(rec["description"], "Audit the whole repo")
        CE.bg_task(SID, "ag", kind="agent", description="docs", status="running")
        self.assertEqual(CE.bg_task(SID, "ag", progress=True, description="reading")["description"], "reading")

    def test_paused_is_still_there(self):
        """A workflow resumed from an earlier run is registered paused."""
        ended = []
        self.addCleanup(setattr, CE, "ON_BG_DONE", CE.ON_BG_DONE)
        CE.ON_BG_DONE = lambda sid, rec: ended.append(rec["status"])
        CE.bg_task(SID, "wf", kind="workflow", status="running")
        rec = CE.bg_task(SID, "wf", status="paused")
        self.assertIsNone(rec["ended"])
        self.assertTrue(CE.bg_running(SID))
        self.assertEqual(ended, [])
        rec = CE.bg_task(SID, "wf", status="completed")
        self.assertTrue(rec["ended"])
        self.assertFalse(CE.bg_running(SID))
        self.assertEqual(ended, ["completed"])

    def test_a_paused_task_ends_with_its_process(self):
        CE.bg_task(SID, "wf", kind="workflow", status="paused")
        self.assertTrue(CE.bg_running(SID))
        CE.bg_ended(SID, "stopped")
        self.assertEqual(CE.bg_tasks(SID)[0]["status"], "stopped")

    def test_the_phase_is_read_from_either_spelling(self):
        got = CE._workflow_progress({"workflow_progress": [
            {"type": "workflow_phase", "index": 1, "title": "Scan"}, {"type": "workflow_agent", "index": 0}]})
        self.assertEqual(got, {"agents": 1, "phase": "Scan"})
        got = CE._workflow_progress({"workflow_progress": [{"type": "workflow_phase", "phaseTitle": "Report"}]})
        self.assertEqual(got, {"agents": 0, "phase": "Report"})
        self.assertEqual(CE._workflow_progress({"workflow_progress": [{"type": "workflow_agent", "phaseTitle": "Scan"}]}),
                         {"agents": 1})


class TestWatchLive(Chats):
    """Between answers: the kept process's own task events."""
    def setUp(self):
        super().setUp()
        self.sessions = os.path.join(self.tmp, "sessions"); os.makedirs(self.sessions)
        saved = q.SESSIONS
        q.SESSIONS = self.sessions
        self.addCleanup(setattr, q, "SESSIONS", saved)

    def feed(self, events):
        lines = collections.deque((json.dumps(e) + "\n").encode() for e in events)
        CE.LIVE[SID] = {"proc": FakeProc(None), "lines": lines, "host": None, "used": time.time()}

    def test_progress_and_completion_are_read_while_idle(self):
        json.dump({"messages": [{"role": "tool", "tool_call_id": "toolu_wf", "name": "Workflow", "content": "launched",
                                 "subagent": {"description": "Audit", "background": True}}]},
                  open(q.session_path(SID), "w"))
        self.feed([
            {"type": "system", "subtype": "task_started", "task_id": "wf9", "tool_use_id": "toolu_wf",
             "task_type": "local_workflow", "description": "Audit"},
            {"type": "system", "subtype": "task_progress", "task_id": "wf9", "tool_use_id": "toolu_wf",
             "usage": {"total_tokens": 700, "tool_uses": 2, "duration_ms": 3000},
             "workflow_progress": [{"type": "workflow_agent", "index": 0}, {"type": "workflow_phase", "index": 1, "title": "Scan"}]},
        ])
        CE.watch_live()
        rec = CE.bg_tasks(SID)[0]
        self.assertEqual((rec["kind"], rec["agents"], rec["phase"], rec["tokens"]), ("workflow", 1, "Scan", 700))
        CE.LIVE[SID]["lines"].append((json.dumps({
            "type": "system", "subtype": "task_notification", "task_id": "wf9", "tool_use_id": "toolu_wf",
            "status": "completed", "summary": 'Dynamic workflow "Audit" completed',
            "usage": {"total_tokens": 900, "tool_uses": 4, "duration_ms": 8000}}) + "\n").encode())
        CE.watch_live()
        rec = CE.bg_tasks(SID)[0]
        self.assertEqual(rec["status"], "completed")
        saved = json.load(open(q.session_path(SID)))["messages"][0]["subagent"]
        self.assertFalse(saved["background"])
        self.assertEqual(saved["status"], "completed")
        self.assertIn("Audit", saved["summary"])


class TestWorkflowOutput(Chats):
    def output_file(self, d):
        path = os.path.join(self.tmp, "wf9.output")
        with open(path, "w") as fh: fh.write(json.dumps(d))
        return path

    def test_a_finished_workflows_file_reads_as_summary_counts_and_result(self):
        path = self.output_file({
            "summary": "Audit the example repo", "agentCount": 2, "totalTokens": 12345, "totalToolCalls": 9,
            "logs": ["scanned 40 files"], "result": "Two problems found: a and b.",
            "workflowProgress": [{"type": "workflow_phase", "index": 1, "title": "Scan"},
                                 {"type": "workflow_agent", "state": "completed", "promptPreview": "read a", "tokens": 600},
                                 {"type": "workflow_agent", "state": "failed", "promptPreview": "read b", "error": "timed out"}]})
        CE.bg_task(SID, "wf9", kind="workflow", status="completed", output_file=path, description="Audit")
        out = CE.bg_output(SID, "wf9")["output"]
        self.assertTrue(out.startswith("Audit the example repo"))
        self.assertIn("2 agents · 12,345 tokens · 9 tool calls", out)
        self.assertIn("Scan", out)
        self.assertIn("completed: read a (600 tokens)", out)
        self.assertIn("timed out", out)
        self.assertIn("scanned 40 files", out)
        self.assertIn("Two problems found: a and b.", out)
        self.assertNotIn('"workflowProgress"', out)

    def test_a_phase_may_name_itself_phasetitle(self):
        path = self.output_file({"summary": "s", "result": "r", "workflowProgress": [{"type": "workflow_phase", "phaseTitle": "Scan"}]})
        CE.bg_task(SID, "wf9", kind="workflow", status="completed", output_file=path)
        self.assertIn("\nScan\n", CE.bg_output(SID, "wf9")["output"])

    def big_object(self, agents=400, result_lines=3000):
        return {"summary": "Audit the example repo", "agentCount": agents, "totalTokens": 774974, "totalToolCalls": 153,
                "logs": [f"log line {i}" for i in range(50)],
                "result": "\n".join(f"finding line {i}" for i in range(result_lines)),
                "workflowProgress": [{"type": "workflow_phase", "index": 1, "title": "Scan"}] +
                                    [{"type": "workflow_agent", "index": i, "state": "completed", "tokens": 1000,
                                      "promptPreview": "Project: a long shared preamble " * 4} for i in range(agents)]}

    def test_a_big_workflow_file_is_read_whole_not_by_its_tail(self):
        path = self.output_file(self.big_object())
        self.assertGreater(os.path.getsize(path), 100000)
        CE.bg_task(SID, "wf9", kind="workflow", status="completed", output_file=path)
        out = CE.bg_output(SID, "wf9")["output"]
        self.assertTrue(out.startswith("Audit the example repo"), out[:80])
        self.assertIn("400 agents · 774,974 tokens · 153 tool calls", out)
        self.assertIn("Scan", out)
        self.assertIn("log line 49", out)
        self.assertNotIn('"workflowProgress"', out)
        self.assertNotIn("…\n", out[:5])

    def test_a_big_workflow_file_that_cannot_be_parsed_says_so_in_one_line(self):
        whole = json.dumps(self.big_object())
        path = os.path.join(self.tmp, "wf9.output")
        with open(path, "w") as fh: fh.write(whole[:len(whole) // 2])         # cut off, as a crash would leave it
        CE.bg_task(SID, "wf9", kind="workflow", status="completed", output_file=path)
        out = CE.bg_output(SID, "wf9")["output"]
        self.assertEqual(len(out.splitlines()), 1)
        self.assertIn("could not be read as a summary", out)
        self.assertNotIn('"', out)

    def test_a_workflow_file_over_the_cap_is_not_read_into_memory(self):
        path = os.path.join(self.tmp, "wf9.output")
        with open(path, "w") as fh: fh.write('{"summary": "s", "result": "' + "x" * (CE.WORKFLOW_FILE_MAX + 10) + '"}')
        CE.bg_task(SID, "wf9", kind="workflow", status="completed", output_file=path)
        self.assertIn("could not be read as a summary", CE.bg_output(SID, "wf9")["output"])

    def test_a_long_subagent_transcript_is_still_read_by_its_tail(self):
        path = os.path.join(self.tmp, "a1.output")
        with open(path, "w") as fh:
            for i in range(2000):
                fh.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": f"said {i}"}]}}) + "\n")
        self.assertGreater(os.path.getsize(path), 60000)
        CE.bg_task(SID, "a1", kind="agent", status="completed", output_file=path)
        out = CE.bg_output(SID, "a1")["output"]
        self.assertTrue(out.startswith("…"))
        self.assertIn("said 1999", out)
        self.assertNotIn("said 0\n", out)

    def test_a_structured_result_is_pretty_printed(self):
        path = self.output_file({"summary": "s", "result": {"problems": ["a", "b"]}, "workflowProgress": []})
        CE.bg_task(SID, "wf9", kind="workflow", status="completed", output_file=path)
        out = CE.bg_output(SID, "wf9")["output"]
        self.assertIn('"problems": [', out)

    def test_a_subagent_transcript_still_reads_as_before(self):
        path = os.path.join(self.tmp, "a1.output")
        with open(path, "w") as fh:
            fh.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "hello there"}]}}) + "\n")
        CE.bg_task(SID, "a1", kind="agent", status="completed", output_file=path)
        self.assertEqual(CE.bg_output(SID, "a1")["output"], "hello there")

    def test_a_running_workflow_has_no_file_yet_and_says_how_far_it_is(self):
        CE.bg_task(SID, "wf9", kind="workflow", status="running", agents=3, phase="Scan",
                   output_file=os.path.join(self.tmp, "not-there.output"))
        out = CE.bg_output(SID, "wf9")
        self.assertEqual(out["output"], "Running · Scan · 3 agents")
        self.assertEqual((out["agents"], out["phase"]), (3, "Scan"))

    def test_the_replayed_notification_has_no_raw_result(self):
        raw = ('<task-notification><summary>Dynamic workflow "Audit" completed</summary><status>completed</status>'
               '<result>{"findings": [1, 2, 3]}</result></task-notification>')
        self.assertEqual(CE._task_notification_note(raw), 'Dynamic workflow "Audit" completed')
        agent = raw.replace("Dynamic workflow", "Agent")
        self.assertIn("findings", CE._task_notification_note(agent))


class TestTaskList(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ui = load_ui()

    def test_a_workflow_says_workflow_not_shell(self):
        sid = "uc-tasks-chat"
        CE.BG_TASKS.pop(sid, None)
        self.addCleanup(CE.BG_TASKS.pop, sid, None)
        CE.bg_task(sid, "w1", kind="workflow", description="Audit", status="running", agents=2, phase="Scan")
        CE.bg_task(sid, "s1", kind="shell", description="sleep", status="running")
        CE.bg_task(sid, "a1", kind="agent", description="docs", status="running")
        rows = {r["id"]: r for r in self.ui.background_tasks()[0] if r.get("sid") == sid}
        self.assertEqual(rows["w1"]["status"], "running · workflow")
        self.assertEqual(rows["s1"]["status"], "running · shell")
        self.assertEqual(rows["a1"]["status"], "running · subagent")
        self.assertEqual((rows["w1"]["agents"], rows["w1"]["phase"], rows["w1"]["subkind"]), (2, "Scan", "workflow"))

    def test_the_live_buffer_keeps_agents_and_phase(self):
        st = self.ui.State(); st.temp = True
        self.ui._live_record(st, "bgtask", {"id": "w1", "kind": "workflow", "description": "Audit", "status": "running",
                                            "agents": 2, "phase": "Scan"})
        self.assertEqual(st.live["bgtasks"]["w1"], {"id": "w1", "kind": "workflow", "description": "Audit",
                                                    "status": "running", "agents": 2, "phase": "Scan"})


class TestImportedHistory(unittest.TestCase):
    def test_a_transcript_workflow_call_is_collapsed_when_imported(self):
        path = os.path.join(tempfile.mkdtemp(prefix="orbit-uc-conv-"), "t.jsonl")
        self.addCleanup(shutil.rmtree, os.path.dirname(path), True)
        rows = [{"type": "user", "timestamp": "2026-01-01T00:00:00Z", "message": {"role": "user", "content": "go"}},
                {"type": "assistant", "timestamp": "2026-01-01T00:00:01Z",
                 "message": {"id": "m1", "role": "assistant", "content": [
                     {"type": "tool_use", "id": "t1", "name": "Workflow", "input": {"script": SCRIPT}}]}}]
        with open(path, "w") as fh: fh.write("\n".join(json.dumps(r) for r in rows) + "\n")
        msgs = CE.convert(path)[0]
        call = next(c for m in msgs for c in m.get("tool_calls") or [])
        self.assertEqual(json.loads(call["function"]["arguments"])["name"], "repo-audit")
        self.assertNotIn("rm -rf", call["function"]["arguments"])


if __name__ == "__main__":
    unittest.main()
