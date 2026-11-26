"""`run_backend.RunBackend`: the Backend interface of docs/UNATTENDED.md 7.7 on top of the Runs API of 5.4.3 (test ids RB-*). `FakeRuns` implements only the public surface of
`runs.Runs` that the adapter may call; nothing here touches a host, a model or Orbit's real config."""
import inspect, json, os, re, shutil, sys, tempfile, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bin"))
import run_backend as RB                                          # noqa: E402
import run_policy as RP                                           # noqa: E402

FOLDER = "/shared/example/work/peaks"
CID = "c_ab12cd34"


class FakeRunError(Exception):
    def __init__(self, code, message):
        super().__init__(message); self.code, self.message = code, message


class FakeRuns:
    """The slice of `runs.Runs` (5.4.3) the adapter calls."""
    ALLOWED = {"hosts", "start", "get", "list", "tail", "report", "files", "note", "stop", "interrupt", "extend", "stop_all", "sync_run", "sync_host", "settings"}

    def __init__(self):
        self.calls, self.cards, self.views, self.kill, self.fail, self.fail_names = [], {}, {}, {"on": False, "since_at": 0}, None, None
        self.settings_d = {"server_runs_mac_availability": "often_off", "server_runs_max_total": 3, "server_runs_alert_server": True}
        self.host_rows = [{"id": "cluster-a", "label": "Example cluster", "kind": "slurm", "state": "ready", "limits": {"max_hours": 48, "max_active": 2}, "limit": 2, "active": 1, "shared_account": False,
                           "write_roots": ["/shared/example/work"], "bypass_ok": True, "modes_allowed": ["plan", "acceptEdits", "bypassPermissions"], "grant_ok": True, "confirm_every_run": False, "gpu": "never",
                           "rules_text": "Rules here.", "doctor": {"checked_at": 990.0, "state": "ready", "checks": [{"id": "login", "status": "ok"}]}},
                          {"id": "cluster-b", "label": "Shared cluster", "kind": "ssh", "state": "needs_login", "limits": {"max_hours": 24, "max_active": 1}, "shared_account": True, "write_roots": [], "bypass_ok": False,
                           "modes_allowed": [], "grant_ok": False, "confirm_every_run": True, "gpu": "ask_person", "doctor": {"checked_at": 980.0, "state": "needs_login", "checks": [{"id": "login", "status": "fail"}]}},
                          {"id": "cluster-c", "label": "Off", "kind": "ssh", "state": "disabled", "limits": {}, "doctor": None}]

    def _log(self, name, *a, **k):
        assert name in self.ALLOWED, "the adapter called a Runs method outside the frozen interface: " + name
        self.calls.append((name, a, k))
        if self.fail and (self.fail_names is None or name in self.fail_names): raise FakeRunError(self.fail[0], self.fail[1])

    def hosts(self): self._log("hosts"); return [dict(h) for h in self.host_rows]
    def settings(self): self._log("settings"); return dict(self.settings_d)

    def start(self, spec, origin):
        self._log("start", spec, origin); rid = spec["run_id"]
        self.cards[rid] = {"id": rid, "title": spec["title"] or "auto title", "state": "launching", "host": {"id": spec["host"], "label": "Example cluster", "kind": "slurm"}, "permission": spec["permission"], "left_s": spec["duration_s"],
                           "display": {"key": "launching"}, "last_text": "", "cost_usd": 0, "turns": 0, "started_at": 0, "finished_at": 0, "last_seen_at": 1000.0, "needs_you": [], "ends_at": 1000.0 + spec["duration_s"]}
        self.views[rid] = dict(self.cards[rid], server={"sessions": ["s-1"]}, result={})
        return {"id": rid, "local_sid": "s_" + rid, "state": "launching", "steps": []}

    def list(self, filter="active", host=None, q="", client=None, since_rev=None):
        self._log("list", filter=filter, client=client); return {"runs": [dict(c) for c in self.cards.values()], "kill_switch": dict(self.kill)}

    def get(self, run_id):
        self._log("get", run_id)
        if run_id not in self.views: raise FakeRunError("not_found", "no such run")
        return dict(self.views[run_id])

    def tail(self, run_id, from_off=None, max_lines=400): self._log("tail", run_id, from_off=from_off, max_lines=max_lines); return {"lines": self.tail_lines, "next": 4242} if hasattr(self, "tail_lines") else {"lines": [], "next": 0}
    def report(self, run_id): self._log("report", run_id); return self.report_d
    def files(self, run_id): self._log("files", run_id); return [FOLDER + "/a", FOLDER + "/b"]
    def note(self, run_id, text, now=False, op_id=None, from_="you", kind=None, app_name="", attachments=()): self._log("note", run_id, text, op_id=op_id, from_=from_, kind=kind, app_name=app_name, now=now); return {"op_id": op_id, "queued": False, "applied": True, "seq": 7}
    def stop(self, run_id, how="graceful", children=True, release=False, op_id=None, by="you"): self._log("stop", run_id, how=how, by=by); return {"queued": True}
    def interrupt(self, run_id, op_id=None, by="you"): self._log("interrupt", run_id, by=by); return {}
    def extend(self, run_id, by_s=None, to_in_s=None, op_id=None, by="you"): self._log("extend", run_id, by_s=by_s, op_id=op_id, by=by); return {"queued": True}
    def stop_all(self, why="", now=False): self._log("stop_all", why=why); self.kill["on"] = True; return {"stopped": 2, "hosts": 1}
    def sync_run(self, run_id, budget_s=6): self._log("sync_run", run_id, budget_s=budget_s); return {}
    def sync_host(self, host_id, budget_s=None, force=False): self._log("sync_host", host_id, budget_s=budget_s); return {}


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.tmp, True); self.t = [1000.0]
        self.pol = RP.Policy(os.path.join(self.tmp, "p"), now=lambda: self.t[0]); self.runs = FakeRuns(); self.ptr = []
        self.be = RB.RunBackend(self.runs, self.pol, run_pointer=lambda *a: self.ptr.append(a), now=lambda: self.t[0])

    def spec(self, **kw):
        s = {"host": "cluster-a", "folder": FOLDER, "task": "Do the work.", "hours": 6, "mode": "acceptEdits", "cost": 10, "model": "sonnet", "name": "peaks", "origin": "peaks project", "follow_up_of": "", "parent_run": "",
             "allow_children": 0, "gpu": False, "thread": "", "notify": "always", "key": "peaks-batch-2", "job": "j0123abcd", "app": "Claude Code"}; s.update(kw); return s

    def approval(self, **kw):
        a = {"by": "person", "grant": None, "via": "ui", "chosen": {"permission_mode": "acceptEdits", "hours": 6, "max_cost_usd": 10, "allow_children": 0, "gpu": False, "prompts": {"kind": "never_ask", "minutes": 0}}}; a.update(kw); return a

    def started(self, key="peaks-batch-2", client=CID, **kw):
        s = self.spec(key=key, **kw); r = self.be.run_start(client, s, self.approval()); self.pol.set_run_meta(r["id"], client=client, app="Claude Code", name=s["name"], origin=s["origin"], thread=s["thread"], host=s["host"], folder=s["folder"]); return r["id"]


class TestIdentifiers(Base):
    def test_rb01_ids_come_from_the_app_and_the_key(self):
        self.assertEqual(RB.run_id_for(CID, "peaks-batch-2"), RP.run_id_for(CID, "peaks-batch-2")); self.assertRegex(RB.run_id_for(CID, "k" * 8), r"^r_[0-9a-f]{8}$"); self.assertRegex(RB.op_id_for(CID, "k" * 8), r"^o_[0-9a-f]{10}$")
        self.assertEqual(RB.op_id_for(CID, "kkkkkkkk"), "o_" + __import__("hashlib").sha256(("%s:kkkkkkkk" % CID).encode()).hexdigest()[:10])
        self.assertEqual(RB.op_id_for(CID, "kkkkkkkk", "send"), "o_" + __import__("hashlib").sha256(("%s:send:kkkkkkkk" % CID).encode()).hexdigest()[:10])
        self.assertEqual(len({RB.op_id_for(CID, "kkkkkkkk"), RB.op_id_for(CID, "kkkkkkkk", "send"), RB.op_id_for(CID, "kkkkkkkk", "extend")}), 3); self.assertNotEqual(RB.run_id_for(CID, "kkkkkkkk"), RB.run_id_for("c_00000001", "kkkkkkkk"))
        self.assertEqual(set(RB.RUN_BACKEND_METHODS), {"run_hosts", "run_start", "run_list", "run_get", "run_read", "run_events", "run_send", "run_stop", "run_extend", "run_stop_all", "run_sync", "run_counts", "run_paused", "run_login"})
        for m in RB.RUN_BACKEND_METHODS: self.assertTrue(callable(getattr(RB.RunBackend, m)))

    def test_rb02_the_adapter_calls_only_the_frozen_runs_surface(self):
        names = set(re.findall(r"self\.runs\.([a-z_]+)\(", inspect.getsource(RB))); self.assertTrue(names <= FakeRuns.ALLOWED, names - FakeRuns.ALLOWED)


class TestHosts(Base):
    def test_rb10_hosts_carry_the_fields_of_the_spec_and_never_a_private_one(self):
        d = self.be.run_hosts(CID); self.assertEqual(d["mac_availability"], "often_off"); self.assertEqual(d["global_limit"], 3); self.assertEqual([h["id"] for h in d["hosts"]], ["cluster-a", "cluster-b", "cluster-c"])
        a = d["hosts"][0]
        for k in ("id", "label", "kind", "shared_account", "login", "write_roots", "max_hours", "modes_allowed", "bypass_ok", "gpu", "grant_ok", "rules_text", "active", "limit"): self.assertIn(k, a, k)
        self.assertEqual((a["login"], a["max_hours"], a["active"], a["limit"], a["enabled"]), ({"logged_in": True, "checked_at": 990.0}, 48, 1, 2, True))
        b = d["hosts"][1]; self.assertEqual((b["login"]["logged_in"], b["shared_account"], b["grant_ok"], b["confirm_every_run"], b["gpu"]), (False, True, False, True, "ask_person")); self.assertEqual(d["hosts"][2]["login"]["logged_in"], None)
        self.assertFalse(d["hosts"][2]["enabled"]); self.assertEqual(self.be.run_hosts(None)["hosts"][0]["id"], "cluster-a")
        self.assertEqual(self.be.run_login("cluster-b"), {"logged_in": False, "checked_at": 980.0}); self.assertEqual(self.be.run_login("nowhere"), {"logged_in": None, "checked_at": 0.0})
        for h in d["hosts"]:
            for bad in ("ssh", "orbit_home", "python", "slurm", "claude_search"): self.assertNotIn(bad, h)


class TestStart(Base):
    def test_rb20_a_start_becomes_the_start_spec_of_section_7_7(self):
        r = self.be.run_start(CID, self.spec(thread="peaks-review", notify="done", parent_run="r_0000aaaa", follow_up_of="r_0000bbbb", allow_children=2),
                              self.approval(by="grant", grant="pa_12ab34cd", via="mcp:relay", chosen={"permission_mode": "plan", "hours": 3, "max_cost_usd": 5, "allow_children": 2, "gpu": False, "prompts": {"kind": "wait_then_no", "minutes": 90}}))
        rid = RB.run_id_for(CID, "peaks-batch-2"); self.assertEqual(r, {"id": rid, "state": "launching", "local_sid": "s_" + rid}); spec, origin = next(c for c in self.runs.calls if c[0] == "start")[1]
        self.assertEqual((spec["run_id"], spec["op_id"], spec["mode"], spec["duration_s"], spec["cwd"], spec["host"], spec["task"], spec["permission"], spec["title"], spec["model"]),
                         (rid, RB.op_id_for(CID, "peaks-batch-2"), "finish", 3 * 3600, FOLDER, "cluster-a", "Do the work.", "plan", "peaks", "sonnet"))
        self.assertEqual(spec["prompts"], {"kind": "wait_then_no", "minutes": 90}); self.assertEqual(spec["limits"]["max_cost_usd"], 5); self.assertEqual(spec["limits"]["spawn_budget"], 2)
        self.assertEqual((spec["follow_up_of"], spec["parent_run"], spec["bypass_confirmed"], spec["plan_first"], spec["goal_line"]), ("r_0000bbbb", "r_0000aaaa", False, False, ""))
        self.assertEqual(spec["alerts"], {"mac": True, "phone": True, "server": True}); self.assertEqual(spec["resources"]["gpu"], 0); self.assertEqual(spec["resume"], {"session_id": "", "import_from": "", "from_chat": ""})
        self.assertEqual(origin, {"kind": "app", "app": "Claude Code", "client": CID, "chat_sid": "", "thread": "peaks-review", "reply": "thread", "client_key": "peaks-batch-2", "approved_by": "grant", "approved_at": 1000.0,
                                  "grant": "pa_12ab34cd", "via": "mcp:relay", "job": "j0123abcd", "label": "peaks project", "notify": "done"})
        self.assertEqual(self.pol.run_meta(rid)["client"], CID)

    def test_rb21_the_same_key_sends_identical_ids_so_a_retry_is_harmless(self):
        self.be.run_start(CID, self.spec(), self.approval()); self.be.run_start(CID, self.spec(), self.approval()); starts = [c for c in self.runs.calls if c[0] == "start"]
        self.assertEqual(starts[0][1][0]["op_id"], starts[1][1][0]["op_id"]); self.assertEqual(starts[0][1][0]["run_id"], starts[1][1][0]["run_id"])

    def test_rb22_bypass_is_confirmed_only_when_the_person_chose_it_and_gpu_only_when_ticked(self):
        self.be.run_start(CID, self.spec(), self.approval(chosen={"permission_mode": "bypassPermissions", "hours": 6, "max_cost_usd": 10, "allow_children": 0, "gpu": True, "prompts": {"kind": "never_ask", "minutes": 0}}))
        spec = next(c for c in self.runs.calls if c[0] == "start")[1][0]; self.assertEqual((spec["permission"], spec["bypass_confirmed"], spec["resources"]["gpu"], spec["resources"]["gpu_confirmed"]), ("bypassPermissions", True, 1, True))
        self.runs.calls.clear(); self.be.run_start(CID, self.spec(key="plain-key-12"), self.approval()); spec = next(c for c in self.runs.calls if c[0] == "start")[1][0]; self.assertEqual((spec["bypass_confirmed"], spec["resources"]["gpu"]), (False, 0))

    def test_rb23_a_notify_of_never_turns_every_alert_off_and_the_server_push_follows_the_setting(self):
        self.be.run_start(CID, self.spec(notify="never"), self.approval()); self.assertEqual(next(c for c in self.runs.calls if c[0] == "start")[1][0]["alerts"], {"mac": False, "phone": False, "server": False})
        self.runs.settings_d["server_runs_alert_server"] = False; self.runs.calls.clear(); self.be.run_start(CID, self.spec(key="second-key-1"), self.approval()); self.assertEqual(next(c for c in self.runs.calls if c[0] == "start")[1][0]["alerts"], {"mac": True, "phone": True, "server": False})

    def test_rb24_a_refusal_of_the_runs_layer_becomes_a_backend_error_with_its_code(self):
        self.runs.fail = ("cap_host", "that host is full")
        with self.assertRaises(RB.BackendError) as cm: self.be.run_start(CID, self.spec(), self.approval())
        self.assertEqual((cm.exception.code, cm.exception.message), ("cap_host", "that host is full"))

    def test_rb25_nothing_secret_or_personal_is_in_what_is_sent(self):
        self.be.run_start(CID, self.spec(), self.approval()); blob = json.dumps([c for c in self.runs.calls if c[0] == "start"], default=str)
        for bad in ("token", "TOKEN", "ANTHROPIC", "ssh", "/Us" "ers/"): self.assertNotIn(bad, blob)


class TestOwnershipAndReading(Base):
    def test_rb30_a_run_belongs_to_the_app_that_started_it(self):
        rid = self.started(); self.assertIsNotNone(self.be.run_get(CID, rid)); self.assertEqual(self.be.run_get(CID, rid)["agent_state"], "starting")
        for other in ("c_00000001", "", None): self.assertIsNone(self.be.run_get(other, rid))
        self.assertIsNone(self.be.run_get(CID, "r_00000000")); self.assertIsNone(self.be.run_get(CID, 5))
        for call in (lambda: self.be.run_read("c_00000001", rid), lambda: self.be.run_send("c_00000001", rid, "x", "k"), lambda: self.be.run_stop("c_00000001", rid, "stop", ""), lambda: self.be.run_extend("c_00000001", rid, 1, "k" * 8)):
            with self.assertRaises(RB.BackendError) as cm: call()
            self.assertEqual(cm.exception.code, "not_found")
        self.assertEqual(self.runs.calls and [c for c in self.runs.calls if c[0] in ("note", "stop", "extend")], [])

    def test_rb31_list_filters_orders_and_marks_unseen(self):
        a = self.started("run-a-key-12", name="a"); self.t[0] += 10; b = self.started("run-b-key-12", name="b", origin="beta"); self.pol.set_run_meta(b, origin="beta", created=self.t[0]); self.started("run-c-key-12", client="c_00000001", name="theirs")
        self.runs.cards[a].update(state="completed", last_text="LAST A", left_s=0); self.runs.cards[b].update(state="running")
        rows = self.be.run_list(CID, "all"); self.assertEqual([r["id"] for r in rows], [b, a]); self.assertEqual(rows[1], {"id": a, "name": "a", "state": "done", "host": "cluster-a", "left_s": 0, "last_line_authored": "LAST A", "unseen": True})
        self.assertEqual([r["id"] for r in self.be.run_list(CID, "active")], [b]); self.assertEqual([r["id"] for r in self.be.run_list(CID, "finished")], [a]); self.assertEqual([r["id"] for r in self.be.run_list(CID, "all", origin="beta")], [b])
        self.assertEqual([r["id"] for r in self.be.run_list(CID, "all", unseen=True)], [a]); self.pol.mark_seen(a); self.assertEqual(self.be.run_list(CID, "all", unseen=True), []); self.assertEqual(len(self.be.run_list(CID, "all", limit=1)), 1)

    def test_rb32_read_forms_put_every_run_written_text_under_authored(self):
        rid = self.started(); self.runs.views[rid].update(state="running", permission="acceptEdits", cost_usd=3.4, turns=38, started_at=100.0, finished_at=0, last_seen_at=1000.0 - 90, needs_you=[{"tool": "Bash"}, {"tool": "X;rm -rf"}])
        self.runs.cards[rid].update(state="running", display={"key": "running"}); self.runs.tail_lines = [{"o": 1, "kind": "text", "text": "Claude: hello"}, {"o": 2, "kind": "tool", "text": "Ran `ls`"}, {"o": 3, "kind": "text", "text": "Claude: bye"}]
        r = self.be.run_read(CID, rid, "progress"); self.assertEqual(r["state"], "needs_you"); self.assertEqual(r["authored"], "Claude: hello\nRan `ls`\nClaude: bye"); self.assertEqual(r["next"], "4242"); self.assertEqual(r["files"], [FOLDER + "/a", FOLDER + "/b"]); self.assertEqual(r["stale_s"], 90.0)
        self.assertEqual((r["facts"]["name"], r["facts"]["cost_usd"], r["facts"]["turns"], r["facts"]["needs_you"], r["facts"]["terminal"]), ("peaks", 3.4, 38, ["Bash", "Xrm-rf"], False))
        self.assertEqual(self.be.run_read(CID, rid, "transcript")["authored"], "Claude: hello\nClaude: bye"); self.be.run_read(CID, rid, "progress", cursor="12"); self.assertEqual([c for c in self.runs.calls if c[0] == "tail"][-1][2]["from_off"], 12)
        self.be.run_read(CID, rid, "progress", cursor="junk"); self.assertIsNone([c for c in self.runs.calls if c[0] == "tail"][-1][2]["from_off"])
        for k in r["facts"]: self.assertNotIn("authored", k)
        self.runs.views[rid].update(state="completed", finished_at=5100.0); self.runs.cards[rid].update(state="completed"); self.runs.report_d = {"state": "completed", "summary": "s", "report_md": "REPORT BODY " + "x" * 9000, "report_source": "run", "artifacts": [{"path": FOLDER + "/out.tsv"}], "last_text": "l"}
        r = self.be.run_read(CID, rid, "report", max_chars=1000); self.assertEqual((r["state"], r["files"], r["facts"]["report_source"], r["facts"]["report_ready"], r["stale_s"], r["facts"]["wall_s"]), ("done", [FOLDER + "/out.tsv"], "run", True, 0.0, 5000.0))
        self.assertEqual(len(r["authored"]), 1000); self.assertTrue(r["authored"].startswith("REPORT BODY"))
        self.runs.report_d = {"state": "completed", "report_md": "", "last_text": "fallback line", "artifacts": []}; self.assertEqual(self.be.run_read(CID, rid, "report")["authored"], "fallback line")

    def test_rb33_events_come_from_the_policy_per_app(self):
        self.pol.events.add(CID, "r_00000001", "started", "starting", "x"); self.pol.events.add("c_00000001", "r_00000002", "done", "done", "y")
        evs, cur = self.be.run_events(CID, ""); self.assertEqual(([e["run"] for e in evs], cur), (["r_00000001"], "1")); self.assertEqual(self.be.run_events(CID, "1"), ([], "1"))


class TestControl(Base):
    def test_rb40_send_stop_interrupt_and_extend_reach_runs_with_the_apps_identity(self):
        rid = self.started(); self.assertEqual(self.be.run_send(CID, rid, "a note", "note-key-123", app_name="Claude Code"), {"ok": True, "seq": 7}); n = [c for c in self.runs.calls if c[0] == "note"][-1]
        self.assertEqual((n[1][1], n[2]["from_"], n[2]["kind"], n[2]["app_name"], n[2]["op_id"], n[2]["now"]), ("a note", "app:" + CID, "note", "Claude Code", RB.op_id_for(CID, "note-key-123", "send"), False))
        self.be.run_send(CID, rid, "again", ""); self.be.run_send(CID, rid, "again", ""); ids = [c[2]["op_id"] for c in self.runs.calls if c[0] == "note"][-2:]; self.assertTrue(all(re.match(r"^o_[0-9a-f]{10}$", i) for i in ids)); self.assertNotEqual(ids[0], ids[1])
        self.assertEqual([c for c in self.runs.calls if c[0] == "note"][-1][2]["app_name"], "Claude Code")                                # the name the bridge stored, when the caller gave none
        self.runs.cards[rid].update(state="stopped", display={"key": "stopped"}); self.assertEqual(self.be.run_stop(CID, rid, "stop", "why"), {"state": "stopped"}); s = [c for c in self.runs.calls if c[0] == "stop"][-1]
        self.assertEqual((s[2]["how"], s[2]["by"]), ("finish", "app:" + CID)); self.be.run_stop(CID, rid, "interrupt", ""); self.assertEqual([c for c in self.runs.calls if c[0] == "interrupt"][-1][2]["by"], "app:" + CID)
        out = self.be.run_extend(CID, rid, 4, "extend-key-1"); e = [c for c in self.runs.calls if c[0] == "extend"][-1]; self.assertEqual((e[2]["by_s"], e[2]["op_id"], e[2]["by"]), (4 * 3600, RB.op_id_for(CID, "extend-key-1", "extend"), "app:" + CID))
        self.assertEqual(out, {"ends_at": 1000.0 + 6 * 3600 + 4 * 3600})

    def test_rb41_a_failure_in_the_runs_layer_is_a_backend_error(self):
        rid = self.started(); self.runs.fail = ("bad_state", "the run has ended")
        for call in (lambda: self.be.run_send(CID, rid, "x", "k"), lambda: self.be.run_stop(CID, rid, "stop", ""), lambda: self.be.run_extend(CID, rid, 1, "k" * 8)):
            with self.assertRaises(RB.BackendError) as cm: call()
            self.assertEqual(cm.exception.code, "bad_state")

    def test_rb42_the_kill_switch_stops_everything_and_is_readable(self):
        self.assertFalse(self.be.run_paused()); self.assertEqual(self.be.run_stop_all("test"), {"stopped": 2}); self.assertTrue(self.be.run_paused()); self.assertEqual([c for c in self.runs.calls if c[0] == "stop_all"][0][2], {"why": "test"})
        self.runs.kill_switch = {"on": False}; self.assertFalse(self.be.run_paused()); self.runs.kill_switch = lambda: {"on": True}; self.assertTrue(self.be.run_paused())

    def test_rb43_counts_use_the_non_terminal_definition_and_add_the_apps_open_cards(self):
        a = self.started("run-a-key-12"); b = self.started("run-b-key-12"); c = self.started("run-c-key-12"); o = self.started("run-o-key-12", client="c_00000001"); self.runs.cards[c]["state"] = "completed"
        self.runs.cards[b]["state"] = "idle"; self.runs.cards[o]["host"] = {"id": "cluster-b"}
        for st in ("waiting_limit", "needs_login", "paused", "finishing"): self.runs.cards[a]["state"] = st; self.assertEqual(self.be.run_counts(CID, "cluster-a")["app"], 2, st)
        self.runs.cards[a]["state"] = "lost"; self.assertEqual(self.be.run_counts(CID, "cluster-a"), {"app": 1, "host": 1, "global": 2}); self.pol.card_open(CID, "j1"); self.assertEqual(self.be.run_counts(CID, "cluster-a")["app"], 2)
        self.assertEqual(self.be.run_counts(None, None), {"app": 0, "host": 0, "global": 2})

    def test_rb44_sync_pulls_the_host_and_reports_how_stale_the_mirror_is(self):
        rid = self.started(); self.runs.cards[rid].update(state="running", last_seen_at=1000.0 - 300); self.t[0] = 1000.0; self.assertEqual(self.be.run_sync(None, 6)["stale_s"], 300.0)
        self.assertIn(("sync_host", ("cluster-a",), {"budget_s": 6}), self.runs.calls); self.be.run_sync(rid, 3); self.assertIn(("sync_run", (rid,), {"budget_s": 3}), self.runs.calls)
        self.runs.fail, self.runs.fail_names = ("host_unreachable", "no route"), {"sync_host", "sync_run"}; self.assertEqual(self.be.run_sync(None, 6)["stale_s"], 300.0)               # a failing sync is not an error: the mirror is just old


class TestEvents(Base):
    KINDS = {"started": "started", "running": "running", "needs_you": "needs_you", "needs_login": "needs_you", "resumed": "resumed", "finished": "done", "failed": "failed", "lost": "failed", "stopped": "stopped", "expired": "expired",
             "unreachable": "unreachable", "reachable": "reachable", "flag": "flag", "child": "child", "extended": "extended", "note_delivered": "note_delivered", "report": "report"}

    def test_rb50_every_runs_event_kind_maps_to_one_app_event_with_orbits_own_words(self):
        rid = self.started(thread="peaks-review")
        for k in self.KINDS: self.be.on_event({"run": rid, "kind": k, "state": "running", "text": "HOSTILE words from the run", "title": "HOSTILE"})
        got = [(e["kind"], e["text"]) for e in self.pol.events.since(CID, "")[0]]; self.assertEqual([k for k, _ in got], [self.KINDS[k] for k in self.KINDS])
        for _k, t in got: self.assertNotIn("HOSTILE", t); self.assertTrue(t.endswith(".")); self.assertLessEqual(len(t), 200)
        for k in ("limit", "restart", "ending_soon", "spend_alert", "mode_changed", "nonsense"): self.be.on_event({"run": rid, "kind": k, "state": "running"})
        self.assertEqual(len(self.pol.events.since(CID, "")[0]), len(self.KINDS)); self.assertEqual(set(self.KINDS.values()) - {"started"} <= set(RP.EVENT_KINDS), True)

    def test_rb51_terminal_events_write_the_audit_and_a_pointer_and_update_the_metadata(self):
        rid = self.started(thread="peaks-review"); self.be.on_event({"run": rid, "kind": "finished", "state": "completed"}); self.be.on_event({"run": rid, "kind": "flag", "state": "running"}); self.be.on_event({"run": rid, "kind": "child", "state": "running"})
        evs = [l["ev"] for l in reversed(self.pol.audit.tail())]; self.assertEqual(evs, ["finished", "flag", "spawn_child"]); self.assertEqual(self.pol.audit.tail()[2]["via"], "supervisor")
        self.assertEqual(self.ptr, [(CID, "peaks-review", f"[Orbit run {rid} finished: done. Read it with orbit_run_read.]")]); self.assertEqual(self.pol.run_meta(rid)["state"], "done")
        self.be.on_event({"run": rid, "kind": "needs_you", "state": "waiting_approval"}); self.assertEqual(self.ptr[-1][2], f"[Orbit run {rid} needs the person. Read it with orbit_run_read.]")
        for k, word in (("failed", "finished: failed"), ("lost", "finished: failed"), ("stopped", "stopped"), ("expired", "ran out of time")): self.be.on_event({"run": rid, "kind": k, "state": "failed"}); self.assertTrue(self.ptr[-1][2].startswith(f"[Orbit run {rid} {word}"), k)

    def test_rb52_no_thread_means_no_pointer_and_a_failing_pointer_hook_is_harmless(self):
        rid = self.started(); self.be.on_event({"run": rid, "kind": "finished", "state": "completed"}); self.assertEqual(self.ptr, [])
        rid2 = self.started("other-key-12", thread="t1"); self.be.run_pointer = lambda *a: 1 / 0; self.be.on_event({"run": rid2, "kind": "finished", "state": "completed"}); self.assertEqual(self.pol.events.since(CID, "")[0][-1]["kind"], "done")

    def test_rb53_the_tool_name_of_a_waiting_prompt_comes_from_the_run_view(self):
        rid = self.started(); self.runs.views[rid]["needs_you"] = [{"tool": "Bash"}]; self.be.on_event({"run": rid, "kind": "needs_you", "state": "waiting_approval"}); self.assertEqual(self.pol.events.since(CID, "")[0][-1]["text"], "A tool permission prompt is waiting for the person (Bash).")
        self.be.on_event({"run": rid, "kind": "needs_login", "state": "needs_login"}); self.assertIn("signed out", self.pol.events.since(CID, "")[0][-1]["text"])

    def test_rb54_runs_of_the_person_and_junk_events_are_ignored(self):
        self.be.on_event({"run": "r_12345678", "kind": "finished"}); self.be.on_event(None); self.be.on_event({"kind": "finished"}); self.be.on_event({"run": 5, "kind": "finished"}); self.assertEqual(self.pol.events.latest(CID), 0)


if __name__ == "__main__":
    unittest.main()
