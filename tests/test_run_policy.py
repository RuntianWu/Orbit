"""Policy for unattended runs started by other apps (docs/UNATTENDED.md section 7, test ids PL-*): the per-app keys and their ceilings, the
nineteen checks in their order, cards and their hash, pre-approvals (grants), idempotency, the audit chain, rate limits and cooling.

Pure: nothing here touches Orbit's real config, a host or a model. Hosts are placeholders (cluster-a, /shared/example/...)."""
import json, os, stat, sys, threading, unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bin"))
import run_policy as RP                        # noqa: E402
import science_bridge as B                     # noqa: E402

ROOT = "/shared/example/work"
FOLDER = ROOT + "/peaks"
HOST = {"id": "cluster-a", "label": "Example cluster", "kind": "slurm", "write_roots": [ROOT], "max_hours": 48, "modes_allowed": list(RP.MODES), "bypass_ok": False, "gpu": "never",
        "grant_ok": True, "limit": 2, "enabled": True, "shared_account": False}
HOST_B = dict(HOST, id="cluster-b", label="Shared cluster", write_roots=[], shared_account=True, grant_ok=False, confirm_every_run=True, gpu="ask_person", bypass_ok=True)


def client(**kw):
    c = dict(RP.CLIENT_DEFAULTS, id="c_ab12cd34", name="Claude Code", runs="ask", run_hosts=["cluster-a"], run_folders={"cluster-a": [FOLDER]})
    c.update(kw); return c


def args(**kw):
    a = {"host": "cluster-a", "folder": FOLDER, "task": "Call peaks on the files under " + FOLDER + "/in and write a table.", "hours": 6, "idempotency_key": "peaks-batch-2",
         "name": "peaks", "origin": "peaks project"}
    a.update(kw); return a


def ctx(c=None, **kw):
    d = {"client": c or client(), "now": 1_000_000.0, "registry": {"cluster-a": dict(HOST), "cluster-b": dict(HOST_B)}, "paused": False, "app_paused": False, "cooling_until": 0, "attempts": 0,
         "login": lambda h: {"logged_in": True, "checked_at": 999_900.0}, "counts": lambda h: {"app": 0, "host": 0, "global": 0}, "grants": [], "day": {"starts": 0, "hours": 0},
         "open_cards": 0, "global_limit": 6, "channel": "local", "grant_active": lambda gid: 0}
    d.update(kw); return d


def grant(**kw):
    g = {"id": "pa_12ab34cd", "client": "c_ab12cd34", "epoch": 0, "created": 999_000.0, "created_via": "settings", "note": "", "expires": 1_043_200.0, "revoked": None, "host": "cluster-a",
         "folders": [FOLDER], "modes": ["acceptEdits"], "max_hours": 6, "max_cost_usd": 10, "max_runs": 3, "runs_used": 0, "max_total_hours": 18, "hours_used": 0, "max_concurrent": 1,
         "allow_children": 0, "channels": ["local", "relay"]}
    g.update(kw); return g


class TestDefaultsAndValidation(unittest.TestCase):
    def test_pl01_a_fresh_client_has_runs_off_and_the_safe_defaults(self):
        c = B.Bridge(os.path.join(self._tmp(), "b.json"), object()).cfg["clients"][0]
        for k, v in RP.CLIENT_DEFAULTS.items(): self.assertEqual(c[k], v, k)
        self.assertEqual(c["runs"], "off"); self.assertEqual(c["run_max_concurrent"], 2)

    def _tmp(self):
        import tempfile, shutil
        d = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, d, True); return d

    def test_pl02_a_legacy_client_with_the_old_unlimited_keys_still_has_the_safe_run_defaults(self):
        p = os.path.join(self._tmp(), "science_bridge.json")
        json.dump({"enabled": True, "clients": [{"id": "c_00000001", "name": "Old app", "token": "t" * 43, "max_running": 1000, "approval": "none", "max_per_day": 500}]}, open(p, "w"))
        c = B.Bridge(p, object()).cfg["clients"][0]
        self.assertEqual((c["max_running"], c["approval"]), (1000, "none")); self.assertEqual(c["runs"], "off"); self.assertEqual(c["run_max_concurrent"], 2); self.assertEqual(c["run_hosts"], [])

    def test_pl03_the_old_keys_have_no_influence_on_runs(self):
        c = client(max_running=0, approval="none", max_per_day=0)
        self.assertEqual(RP.evaluate(args(), ctx(c)).kind, "card")                              # max_running 0 = "no limit" for delegation, and means nothing here
        self.assertEqual(RP.evaluate(args(), ctx(client(run_max_concurrent=0))).code, "R_CAP_APP")

    def test_pl04_validation_rejects_what_it_should(self):
        reg = {"cluster-a": dict(HOST), "cluster-b": dict(HOST_B)}
        bad = [{"run_mode_max": "everything"}, {"run_max_hours": 0}, {"run_max_hours": 337}, {"run_max_cost_usd": 501}, {"run_max_concurrent": 9}, {"run_depth": 3}, {"run_max_concurrent": True},
               {"run_max_hours": "8"}, {"run_hosts": ["nope"]}, {"run_hosts": ["cluster-a"] * 2}, {"run_hosts": ["a%d" % i for i in range(9)]}, {"run_folders": {"cluster-a": ["rel/path"]}},
               {"run_folders": {"cluster-a": ["/shared/example/other/x"]}}, {"run_folders": {"cluster-a": ["/"]}}, {"run_folders": {"cluster-a": ["/etc"]}}, {"run_folders": {"cluster-a": ["/home"]}},
               {"run_folders": {"cluster-a": ["/data"]}}, {"run_folders": {"nope": ["/shared/example/work/x"]}}, {"run_folders": {"cluster-a": ["/shared/example/work/../etc"]}},
               {"runs": "always"}, {"run_notify": "loud"}, {"run_spawn": True}, {"run_gpu": "sure"}, {"run_waiting_max": 11}, {"run_requests_per_hour": 61}, {"run_tree_max": 17}, {"grant_epoch": 5}, {"run_max_per_day": -1}]
        for b in bad:
            with self.assertRaises(RP.PolicyError, msg=str(b)) as cm: RP.validate_client_settings(b, reg)
            self.assertEqual(cm.exception.code, "R_BAD_ARGS")
        ok = RP.validate_client_settings({"runs": "ask", "run_hosts": ["cluster-a"], "run_folders": {"cluster-a": [ROOT + "/peaks/", ROOT + "/rna"]}, "run_max_concurrent": 0, "run_max_per_day": 0,
                                          "other": 1}, reg)
        self.assertEqual(ok["run_folders"], {"cluster-a": [ROOT + "/peaks", ROOT + "/rna"]}); self.assertEqual(ok["run_max_concurrent"], 0); self.assertNotIn("other", ok)

    def test_pl05_the_ceilings_are_the_ceilings_of_the_spec(self):
        for k, v in (("run_max_hours", 336), ("run_max_cost_usd", 500), ("run_max_concurrent", 8), ("run_max_per_day", 50), ("run_max_hours_per_day", 400), ("run_depth", 2), ("run_max_children", 8),
                     ("run_tree_max", 16), ("run_waiting_max", 10), ("run_requests_per_hour", 60)):
            self.assertEqual(RP.validate_client_settings({k: v}, None)[k], v)
            with self.assertRaises(RP.PolicyError): RP.validate_client_settings({k: v + 1}, None)
        self.assertEqual((RP.HARD["hours"], RP.HARD["cost"], RP.HARD["children"], RP.HARD["depth"], RP.HARD["tree"], RP.HARD["task"], RP.HARD["send"], RP.HARD["extensions"], RP.HARD["extend_hours"],
                          RP.HARD["grant_days"], RP.HARD["grant_default_h"], RP.HARD["idem_days"], RP.HARD["events_ring"], RP.HARD["jobs_kept"]),
                         (336, 500, 8, 2, 16, 20000, 8000, 3, 72, 30, 12, 7, 500, 300))

    def test_pl06_zero_means_none_for_every_per_app_limit(self):
        for k, code in (("run_max_concurrent", "R_CAP_APP"), ("run_max_per_day", "R_CAP_DAY"), ("run_max_hours_per_day", "R_CAP_DAY"), ("run_requests_per_hour", "R_RATE"), ("run_waiting_max", "R_CAP_CARDS")):
            self.assertEqual(RP.evaluate(args(), ctx(client(**{k: 0}))).code, code, k)

    def test_pl07_folders_table(self):
        T = [(FOLDER, True), (FOLDER + "/", True), (FOLDER + "//sub///x", True), (FOLDER + "/sub", True), (ROOT + "/peaksX", False), (ROOT + "/peak", False), (FOLDER + "/../rna", False),
             ("~/x", False), ("./x", False), ("rel", False), ("", False), (FOLDER + "\x00", False), (FOLDER + "\n", False), ("/" + "a" * 401, False), ("/", False), ("/etc", False), ("/u", False),
             ("/shared", False), (ROOT.upper() + "/peaks", False), (None, False), (5, False)]
        for p, want in T: self.assertEqual(RP.folder_ok(p, [ROOT], [FOLDER]), want, repr(p))
        self.assertTrue(RP.folder_ok(FOLDER, [], [FOLDER]))                                    # an empty host list: the app list alone decides
        self.assertFalse(RP.folder_ok(FOLDER, [], []))                                         # and an empty app list allows nothing
        self.assertFalse(RP.folder_ok(FOLDER, ["/"], [FOLDER]))                                # a host root of / is not a root
        self.assertFalse(RP.folder_ok(FOLDER, ["/other/work"], [FOLDER])); self.assertTrue(RP.folder_ok(FOLDER, [ROOT], [ROOT]))
        self.assertTrue(RP.folder_ok(ROOT + "/peaks", [ROOT + "/peaks"], [ROOT + "/peaks"]))   # equal to the root is fine


class TestEnforcementOrder(unittest.TestCase):
    """One case per refusal code, in the order of 7.3, with precedence."""

    def refused(self, a=None, c=None, **kw):
        d = RP.evaluate(a if a is not None else args(), ctx(c, **kw)); self.assertEqual(d.kind, "refused", d.kind + " " + d.text); return d

    def test_pl10_every_code_in_order(self):
        cases = [("R_OFF", dict(c=client(runs="off"))), ("R_PAUSED", dict(paused=True)), ("R_PAUSED", dict(app_paused=True)), ("R_COOLING", dict(cooling_until=1_000_100.0)),
                 ("R_RATE", dict(attempts=6)), ("R_BAD_ARGS", dict(a=args(hours="six"))), ("R_BAD_ARGS", dict(a=args(extra=1))), ("R_BAD_ARGS", dict(a=args(name="a\x07b"))),
                 ("R_BAD_ARGS", dict(a=args(idempotency_key="short"))), ("R_BAD_ARGS", dict(a=args(idempotency_key="send:abcdefgh"))), ("R_BAD_ARGS", dict(a=args(folder="relative"))),
                 ("R_SECRET", dict(a=args(task="use sk-" "abcdefghijklmnopqrstuvwxyz123456"))), ("R_SECRET", dict(a=args(origin="password: hunter2xyz"))),
                 ("R_HOST", dict(a=args(host="cluster-b"))), ("R_HOST", dict(a=args(host="nowhere"))), ("R_FOLDER", dict(a=args(folder=ROOT + "/rna"))), ("R_FOLDER", dict(a=args(folder="/etc"))),
                 ("R_MODEL", dict(a=args(model="harness:qwen"))), ("R_MODEL", dict(a=args(model="gpt-5"))), ("R_MODE", dict(a=args(permission_mode="auto"))),
                 ("R_MODE", dict(a=args(permission_mode="bypassPermissions"))), ("R_MODE", dict(a=args(permission_mode="turbo"))),
                 ("R_HOURS", dict(a=args(hours=9))), ("R_HOURS", dict(a=args(hours=0))), ("R_HOURS", dict(a=args(hours=400), c=client(run_max_hours=336))), ("R_COST", dict(a=args(max_cost_usd=11))),
                 ("R_COST", dict(a=args(max_cost_usd=0))), ("R_GPU", dict(a=args(gpu=True))), ("R_PARENT", dict(a=args(parent_run="r_00000000"))), ("R_PARENT", dict(a=args(follow_up_of="r_00000000"))),
                 ("R_CHILDREN", dict(a=args(allow_children=1))), ("R_CAP_APP", dict(counts=lambda h: {"app": 2, "host": 0, "global": 0})),
                 ("R_CAP_HOST", dict(counts=lambda h: {"app": 0, "host": 2, "global": 0})), ("R_CAP_GLOBAL", dict(counts=lambda h: {"app": 0, "host": 0, "global": 6})),
                 ("R_CAP_DAY", dict(day={"starts": 6, "hours": 0})), ("R_CAP_DAY", dict(day={"starts": 0, "hours": 20})), ("R_CAP_CARDS", dict(open_cards=3)),
                 ("R_LOGIN", dict(login=lambda h: {"logged_in": False, "checked_at": 999_900.0}))]
        for code, kw in cases:
            d = self.refused(**kw); self.assertEqual(d.code, code, (code, d.text)); self.assertTrue(d.text.endswith("[%s]" % code), d.text); self.assertGreater(len(d.text), 30)
        self.assertEqual(set(c for c, _ in cases) | {"R_KEY_REUSED"}, set(RP.REFUSAL_CODES) - {"R_DEPTH", "R_STATE", "R_NOT_FOUND", "R_SEND_RATE", "R_SEND_SIZE", "R_EXTEND_LIMIT", "R_WAIT_CAP"} | {"R_KEY_REUSED"})

    def test_pl11_precedence_the_first_failing_check_wins(self):
        everything = dict(c=client(runs="off"), paused=True, cooling_until=1_000_100.0, attempts=99, a=args(hours="x", task="sk-" "abcdefghijklmnopqrstuvwxyz123456", host="nowhere"))
        self.assertEqual(self.refused(**everything).code, "R_OFF")
        everything["c"] = client(); self.assertEqual(self.refused(**everything).code, "R_PAUSED")
        everything["paused"] = False; self.assertEqual(self.refused(**everything).code, "R_COOLING")
        everything["cooling_until"] = 0; self.assertEqual(self.refused(**everything).code, "R_RATE")
        everything["attempts"] = 0; self.assertEqual(self.refused(**everything).code, "R_BAD_ARGS")
        everything["a"] = args(task="sk-" "abcdefghijklmnopqrstuvwxyz123456", host="nowhere"); self.assertEqual(self.refused(**everything).code, "R_SECRET")
        everything["a"] = args(host="nowhere", folder="/etc", hours=999, permission_mode="bypassPermissions"); self.assertEqual(self.refused(**everything).code, "R_HOST")
        everything["a"] = args(folder="/etc", hours=999, permission_mode="bypassPermissions"); self.assertEqual(self.refused(**everything).code, "R_FOLDER")
        everything["a"] = args(hours=999, permission_mode="bypassPermissions", model="gpt"); self.assertEqual(self.refused(**everything).code, "R_MODEL")
        everything["a"] = args(hours=999, permission_mode="bypassPermissions"); self.assertEqual(self.refused(**everything).code, "R_MODE")
        everything["a"] = args(hours=999, max_cost_usd=999, gpu=True); self.assertEqual(self.refused(**everything).code, "R_HOURS")
        everything["a"] = args(max_cost_usd=999, gpu=True); self.assertEqual(self.refused(**everything).code, "R_COST")
        everything["a"] = args(gpu=True, parent_run="r_00000000"); self.assertEqual(self.refused(**everything).code, "R_GPU")
        everything["a"] = args(parent_run="r_00000000", allow_children=3); self.assertEqual(self.refused(**everything).code, "R_PARENT")
        everything["a"] = args(allow_children=3); self.assertEqual(self.refused(**everything).code, "R_CHILDREN")

    def test_pl12_messages_say_what_to_do(self):
        self.assertIn("Settings > Helpers", self.refused(c=client(runs="off")).text); self.assertIn("orbit_run_hosts", self.refused(a=args(host="nowhere")).text)
        self.assertIn("claude auth login", self.refused(login=lambda h: {"logged_in": False, "checked_at": 999_900.0}).text)
        self.assertEqual(RP.refusal_text("R_OFF").split(". [")[0].startswith("Error: "), True)
        for code in RP.REFUSAL_CODES: self.assertTrue(RP.refusal_text(code).endswith("[%s]" % code))
        self.assertNotIn("sk-abc", self.refused(a=args(task="sk-" "abcdefghijklmnopqrstuvwxyz123456")).text)                      # names the kind, never the value

    def test_pl13_a_stale_or_unknown_login_only_warns(self):
        d = RP.evaluate(args(), ctx(login=lambda h: {"logged_in": False, "checked_at": 900_000.0})); self.assertEqual(d.kind, "card"); self.assertIn("login_missing", [w["code"] for w in d.card["warnings"]])
        d = RP.evaluate(args(), ctx(login=lambda h: {"logged_in": None, "checked_at": 0})); self.assertEqual(d.kind, "card"); self.assertIn("login_unknown", [w["code"] for w in d.card["warnings"]])

    def test_pl14_modes_table(self):
        hi = client(run_mode_max="auto")
        T = [("plan", client(), True), ("default", client(), True), ("dontAsk", client(), True), ("acceptEdits", client(), True), ("auto", client(), False), ("auto", hi, True),
             ("bypassPermissions", hi, False), ("bypassPermissions", client(run_mode_max="bypassPermissions"), False)]               # the host (cluster-a) forbids bypass
        for mode, c, ok in T:
            d = RP.evaluate(args(permission_mode=mode), ctx(c)); self.assertEqual(d.kind != "refused", ok, (mode, d.text)); self.assertTrue(ok or d.code == "R_MODE")
        reg = {"cluster-a": dict(HOST, bypass_ok=True)}
        d = RP.evaluate(args(permission_mode="bypassPermissions"), ctx(client(run_mode_max="bypassPermissions"), registry=reg)); self.assertEqual(d.kind, "card")           # never auto
        self.assertEqual([w["code"] for w in d.card["warnings"] if w["level"] == "danger"], ["bypass"]); self.assertTrue(d.card["mode"]["bypass_possible"])
        self.assertEqual(RP.evaluate(args(permission_mode="auto"), ctx(hi, registry={"cluster-a": dict(HOST, modes_allowed=["plan", "acceptEdits"])})).code, "R_MODE")
        self.assertEqual([RP.power(m) for m in RP.MODES], [0, 1, 2, 3, 4, 5]); self.assertEqual(RP.MODES[0], "plan")

    def test_pl15_hours_cost_and_model(self):
        big = client(run_max_hours=336, run_max_hours_per_day=400)
        self.assertEqual(RP.evaluate(args(hours=48), ctx(big)).kind, "card")
        self.assertEqual(RP.evaluate(args(hours=49), ctx(big)).code, "R_HOURS")                     # the host's 48 h
        self.assertEqual(RP.evaluate(args(), ctx(client(run_max_cost_usd=3))).start["cost"], 3)                           # the default cost is the app's own limit
        for m in ("sonnet", "opus", "haiku", "claude-sonnet-4-5", "sonnet[1m]", ""): self.assertEqual(RP.evaluate(args(model=m), ctx()).kind, "card", m)
        for m in ("local:qwen", "harness:x", "openai/gpt", "deepseek-v3", "a b"): self.assertEqual(RP.evaluate(args(model=m), ctx()).code, "R_MODEL", m)

    def test_pl16_gpu(self):
        c = client(run_gpu="ask", run_hosts=["cluster-a", "cluster-b"], run_folders={"cluster-a": [FOLDER], "cluster-b": [FOLDER]})
        self.assertEqual(RP.evaluate(args(gpu=True), ctx(c)).code, "R_GPU")                                               # cluster-a says never
        d = RP.evaluate(args(gpu=True, host="cluster-b", hours=6), ctx(c)); self.assertEqual(d.kind, "card"); self.assertTrue(d.card["budget"]["gpu_needs_tick"])
        self.assertEqual(RP.evaluate(args(gpu=True), ctx(client(run_gpu="never"))).code, "R_GPU")


class TestLineage(unittest.TestCase):
    def info(self, rid, **kw):
        d = {"id": rid, "host": "cluster-a", "folder": FOLDER, "created": 999_000.0, "depth": 0, "children": 0, "tree": 1, "session_id": "s1", "terminal": True, "left_hours": None, "cost_left": None}
        d.update(kw); return d

    def run_info(self, table): return lambda rid: table.get(rid)

    def test_pl20_parent_and_follow_up_rules(self):
        P, F = "r_aaaaaaaa", "r_bbbbbbbb"
        t = {P: self.info(P, terminal=False), F: self.info(F)}
        c = client(run_depth=1, run_max_children=3, run_tree_max=6)
        self.assertEqual(RP.evaluate(args(parent_run=P), ctx(c, run_info=self.run_info(t))).kind, "card")
        self.assertEqual(RP.evaluate(args(follow_up_of=F), ctx(c, run_info=self.run_info(t))).kind, "card")
        self.assertIn("continue", [w["code"] for w in RP.evaluate(args(follow_up_of=F), ctx(c, run_info=self.run_info(t))).card["warnings"]])
        self.assertEqual(RP.evaluate(args(parent_run="r_cccccccc"), ctx(c, run_info=self.run_info(t))).code, "R_PARENT")             # not this app's own
        t2 = dict(t); t2[F] = self.info(F, host="cluster-b"); self.assertEqual(RP.evaluate(args(follow_up_of=F), ctx(c, run_info=self.run_info(t2))).code, "R_PARENT")
        t2[F] = self.info(F, session_id=""); self.assertEqual(RP.evaluate(args(follow_up_of=F), ctx(c, run_info=self.run_info(t2))).code, "R_PARENT")
        t2[F] = self.info(F, terminal=False); self.assertEqual(RP.evaluate(args(follow_up_of=F), ctx(c, run_info=self.run_info(t2))).code, "R_PARENT")
        t2[F] = self.info(F, folder=ROOT + "/other"); self.assertEqual(RP.evaluate(args(follow_up_of=F), ctx(c, run_info=self.run_info(t2))).code, "R_PARENT")
        t2[F] = self.info(F, folder=ROOT); self.assertEqual(RP.evaluate(args(follow_up_of=F), ctx(c, run_info=self.run_info(t2))).kind, "card")      # the new folder lies inside the old one
        t2[P] = self.info(P, created=1_000_000.0 - 8 * 86400); self.assertEqual(RP.evaluate(args(parent_run=P), ctx(c, run_info=self.run_info(t2))).code, "R_PARENT")

    def test_pl21_depth_children_tree_and_shared_budgets(self):
        P = "r_aaaaaaaa"; c = client(run_depth=1, run_max_children=3, run_tree_max=6, run_spawn="on")
        run = lambda **kw: self.run_info({P: self.info(P, terminal=False, **kw)})
        self.assertEqual(RP.evaluate(args(parent_run=P), ctx(c, run_info=run(depth=0))).kind, "card")
        self.assertEqual(RP.evaluate(args(parent_run=P), ctx(c, run_info=run(depth=1))).code, "R_DEPTH")                  # a child may not have children
        self.assertEqual(RP.evaluate(args(parent_run=P), ctx(client(run_depth=0), run_info=run())).code, "R_DEPTH")
        self.assertEqual(RP.evaluate(args(parent_run=P), ctx(c, run_info=run(children=3))).code, "R_CHILDREN")
        self.assertEqual(RP.evaluate(args(parent_run=P), ctx(c, run_info=run(tree=6))).code, "R_CHILDREN")
        self.assertEqual(RP.evaluate(args(parent_run=P, hours=6), ctx(c, run_info=run(left_hours=4))).code, "R_HOURS")        # a child ends by its tree's deadline
        self.assertEqual(RP.evaluate(args(parent_run=P, max_cost_usd=8), ctx(c, run_info=run(cost_left=5))).code, "R_COST")   # and spends out of the parent's remainder
        self.assertEqual(RP.evaluate(args(parent_run=P, hours=4, max_cost_usd=5), ctx(c, run_info=run(left_hours=4, cost_left=5))).kind, "card")
        # allow_children: only when the app allows spawning, below the depth limit, and within the per-parent limit
        self.assertEqual(RP.evaluate(args(allow_children=2), ctx(c)).kind, "card")
        self.assertEqual(RP.evaluate(args(allow_children=2), ctx(client(run_spawn="off"))).code, "R_CHILDREN")
        self.assertEqual(RP.evaluate(args(allow_children=4), ctx(c)).code, "R_CHILDREN")
        self.assertEqual(RP.evaluate(args(allow_children=1, parent_run=P), ctx(c, run_info=run(depth=0))).code, "R_CHILDREN")     # the child would sit at the depth limit
        self.assertEqual(RP.evaluate(args(allow_children=1), ctx(client(run_spawn="on", run_depth=0))).code, "R_CHILDREN")

    def test_pl22_caps_count_every_open_slot_and_a_finished_run_frees_its_own(self):
        for app, ok in ((0, True), (1, True), (2, False), (3, False)):
            self.assertEqual(RP.evaluate(args(), ctx(counts=lambda h, a=app: {"app": a, "host": 0, "global": 0})).kind != "refused", ok)
        self.assertEqual(RP.evaluate(args(), ctx(counts=lambda h: {"app": 0, "host": 1, "global": 5})).kind, "card")
        self.assertEqual(RP.evaluate(args(), ctx(counts=lambda h: {"app": 0, "host": 2, "global": 0})).code, "R_CAP_HOST")
        self.assertEqual(RP.evaluate(args(), ctx(counts=lambda h: {"app": 0, "host": 0, "global": 6}, global_limit=6)).code, "R_CAP_GLOBAL")
        self.assertEqual(RP.evaluate(args(hours=4), ctx(day={"starts": 5, "hours": 20})).kind, "card"); self.assertEqual(RP.evaluate(args(hours=5), ctx(day={"starts": 5, "hours": 20})).code, "R_CAP_DAY")
        self.assertEqual(RP.evaluate(args(), ctx(open_cards=2)).kind, "card")

    def test_pl23_a_covered_start_does_not_need_a_free_card_slot(self):
        d = RP.evaluate(args(), ctx(grants=[grant()], open_cards=3)); self.assertEqual((d.kind, d.grant), ("covered", "pa_12ab34cd"))
        self.assertEqual(RP.evaluate(args(), ctx(open_cards=3)).code, "R_CAP_CARDS")


class TestIdempotency(unittest.TestCase):
    def setUp(self):
        import tempfile, shutil
        self.d = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.d, True); self.t = [1_000_000.0]
        self.pol = RP.Policy(self.d, now=lambda: self.t[0])

    def ev(self, a=None, **kw):
        c = ctx(idem_get=lambda k: self.pol.idem.get("c_ab12cd34", k), idem_same=lambda sha: self.pol.idem.same("c_ab12cd34", sha, lambda j: self.jobs.get(j, "")), now=self.t[0], **kw)
        return RP.evaluate(a if a is not None else args(), c)

    jobs = {}

    def test_pl30_same_key_same_args_replays_in_every_state_and_moves_nothing(self):
        d = self.ev(); self.assertEqual(d.kind, "card")
        self.pol.idem.put("c_ab12cd34", "peaks-batch-2", d.args_sha, "j1", "r_00000001")
        for st in ("waiting", "running", "done", "denied", "expired", "failed"):
            self.jobs = {"j1": st}; r = self.ev(); self.assertEqual((r.kind, r.job, r.run), ("replay", "j1", "r_00000001"), st)
        self.assertEqual(self.ev(args(name="another name", origin="elsewhere", thread="t1", notify="never")).kind, "replay")      # name, origin, thread, notify are not part of the hash

    def test_pl31_same_key_different_args_is_refused(self):
        d = self.ev(); self.pol.idem.put("c_ab12cd34", "peaks-batch-2", d.args_sha, "j1", "r_00000001")
        for kw in ({"hours": 5}, {"task": "something else"}, {"folder": FOLDER + "/x"}, {"permission_mode": "plan"}, {"max_cost_usd": 4}, {"model": "opus"}, {"gpu": False, "allow_children": 1}):
            r = self.ev(args(**kw), c=client(run_folders={"cluster-a": [FOLDER]}, run_spawn="on")); self.assertEqual((r.kind, r.code), ("refused", "R_KEY_REUSED"), kw)

    def test_pl32_keys_are_per_app_and_persist_and_expire_after_seven_days(self):
        d = self.ev(); self.pol.idem.put("c_ab12cd34", "peaks-batch-2", d.args_sha, "j1", "r_1")
        self.assertIsNone(self.pol.idem.get("c_00000002", "peaks-batch-2")); self.assertEqual(RP.run_id_for("c_ab12cd34", "k" * 8) == RP.run_id_for("c_00000002", "k" * 8), False)
        p2 = RP.Policy(self.d, now=lambda: self.t[0]); self.assertEqual(p2.idem.get("c_ab12cd34", "peaks-batch-2")["run"], "r_1")
        self.t[0] += 7 * 86400 - 1; self.assertIsNotNone(self.pol.idem.get("c_ab12cd34", "peaks-batch-2"))
        self.t[0] += 2; self.assertIsNone(self.pol.idem.get("c_ab12cd34", "peaks-batch-2"))

    def test_pl33_the_store_keeps_at_most_2000_keys(self):
        for i in range(2010): self.t[0] += 1; self.pol.idem.put("c_ab12cd34", "key%05d" % i, "sha", "", "")
        self.assertEqual(self.pol.idem.count(), 2000); self.assertIsNone(self.pol.idem.get("c_ab12cd34", "key00000")); self.assertIsNotNone(self.pol.idem.get("c_ab12cd34", "key02009"))

    def test_pl34_an_identical_request_under_a_new_key_folds_into_the_waiting_job_for_15_minutes(self):
        d = self.ev(); self.pol.idem.put("c_ab12cd34", "peaks-batch-2", d.args_sha, "j1", "r_1"); self.jobs = {"j1": "waiting"}
        r = self.ev(args(idempotency_key="a-brand-new-key")); self.assertEqual((r.kind, r.job), ("replay", "j1"))
        self.jobs = {"j1": "denied"}; self.assertEqual(self.ev(args(idempotency_key="a-brand-new-key")).kind, "replay")
        self.jobs = {"j1": "running"}; self.assertEqual(self.ev(args(idempotency_key="a-brand-new-key")).kind, "card")            # a started run is not folded into
        self.jobs = {"j1": "waiting"}; self.t[0] += 901; self.assertEqual(self.ev(args(idempotency_key="a-brand-new-key")).kind, "card")

    def test_pl35_a_dry_run_creates_and_consumes_nothing(self):
        d = self.ev(args(dry_run=True)); self.assertTrue(d.dry); self.assertIsNone(d.card); self.assertEqual(self.pol.idem.count(), 0)

    def test_pl36_send_and_extend_keys_live_in_their_own_namespaces(self):
        self.pol.idem.put("c_ab12cd34", "samekey123", "a", "j", "r_1", "send"); self.assertIsNone(self.pol.idem.get("c_ab12cd34", "samekey123")); self.assertIsNone(self.pol.idem.get("c_ab12cd34", "samekey123", "extend"))
        self.assertIsNotNone(self.pol.idem.get("c_ab12cd34", "samekey123", "send"))
        self.assertEqual(len({RP.op_id_for("c", "k" * 8), RP.op_id_for("c", "k" * 8, "send"), RP.op_id_for("c", "k" * 8, "extend")}), 3)
        self.assertRegex(RP.run_id_for("c_ab12cd34", "peaks-batch-2"), r"^r_[0-9a-f]{8}$"); self.assertRegex(RP.op_id_for("c_ab12cd34", "peaks-batch-2"), r"^o_[0-9a-f]{10}$")


class TestGrants(unittest.TestCase):
    def setUp(self):
        import tempfile, shutil
        self.d = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.d, True); self.t = [1_000_000.0]
        self.pol = RP.Policy(self.d, now=lambda: self.t[0])

    REQ = {"client": "c_ab12cd34", "host": "cluster-a", "folder": FOLDER, "mode": "acceptEdits", "hours": 6, "cost": 10, "children": 0, "gpu": False, "channel": "local",
           "host_grant_ok": True, "host_confirm_every_run": False, "app_paused": False, "app_runs": "ask"}

    def test_pl40_each_dimension_flips_cover_to_not_cover_and_names_itself(self):
        now = 1_000_000.0; base = grant(); self.assertEqual(RP.covers(base, self.REQ, now, 0, 0), (True, ""))
        T = [({"client": "c_other"}, {}, "another app"), ({"epoch": 1}, {}, "token was replaced"), ({"revoked": {"at": 1}}, {}, "revoked"), ({"expires": now}, {}, "expired"), ({"expires": now - 1}, {}, "expired"),
             ({"host": "cluster-b"}, {}, "another host"), ({"folders": [ROOT + "/rna"]}, {}, "folder"), ({"folders": [ROOT + "/pea"]}, {}, "folder"), ({"modes": ["plan"]}, {}, "mode acceptEdits"),
             ({"max_hours": 5}, {}, "hours"), ({"max_cost_usd": 9}, {}, "cost"), ({"runs_used": 3}, {}, "runs are used"), ({"hours_used": 13}, {}, "hour budget"),
             ({}, {"active": 1}, "concurrent"), ({"allow_children": 0}, {"children": 1}, "sub-runs"), ({}, {"gpu": True}, "GPU"), ({}, {"host_grant_ok": False}, "needs the person"),
             ({}, {"host_confirm_every_run": True}, "asks the person"), ({"channels": ["local"]}, {"channel": "relay"}, "channel"), ({}, {"app_paused": True}, "paused"), ({}, {"app_runs": "off"}, "off")]
        for gk, rk, word in T:
            active = rk.pop("active", 0); ok, why = RP.covers(dict(base, **gk), dict(self.REQ, **rk), now, 0, active); self.assertFalse(ok, (gk, rk)); self.assertIn(word, why, (gk, rk, why))
        self.assertTrue(RP.covers(dict(base, modes=["plan"]), dict(self.REQ, mode="plan"), now, 0, 0)[0])                          # plan is covered by any grant that covers the rest
        self.assertFalse(RP.covers(dict(base, modes=["plan"]), dict(self.REQ, mode="bypassPermissions"), now, 0, 0)[0])
        self.assertTrue(RP.covers(dict(base, modes=["acceptEdits", "bypassPermissions"]), dict(self.REQ, mode="bypassPermissions"), now, 0, 0)[0])   # only when it is listed

    def test_pl41_a_card_cannot_make_a_bypass_or_gpu_grant_and_a_grant_is_scoped(self):
        with self.assertRaises(RP.PolicyError): self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["bypassPermissions"], 6, 10)
        g = self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["bypassPermissions"], 6, 10, allow_bypass=True); self.assertIn("bypassPermissions", g["modes"])
        for bad in (dict(folders=["/"]), dict(folders=["/etc"]), dict(folders=[]), dict(modes=["turbo"]), dict(max_hours=0), dict(max_hours=337), dict(max_cost_usd=501), dict(lifetime_h=24 * 31), dict(lifetime_h=0), dict(channels=["tcp"]), dict(host="Bad Host")):
            kw = dict(client="c_ab12cd34", epoch=0, host="cluster-a", folders=[FOLDER], modes=["acceptEdits"], max_hours=6, max_cost_usd=10); kw.update(bad)
            with self.assertRaises(RP.PolicyError, msg=str(bad)): self.pol.grants.create(kw.pop("client"), kw.pop("epoch"), kw.pop("host"), kw.pop("folders"), kw.pop("modes"), **kw)
        g = self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10); self.assertNotIn("gpu", g)
        self.assertEqual((g["max_runs"], g["max_total_hours"], g["runs_used"], g["hours_used"], g["max_concurrent"]), (3, 18, 0, 0, 1)); self.assertAlmostEqual(g["expires"] - g["created"], 12 * 3600)

    def test_pl42_reservation_counts_before_the_start_and_survives_a_reload(self):
        g = self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10, max_runs=2)
        self.assertTrue(self.pol.grants.reserve(g["id"], self.REQ, 0, 0)); on_disk = json.load(open(os.path.join(self.d, "run_policy.json")))["grants"][g["id"]]
        self.assertEqual((on_disk["runs_used"], on_disk["hours_used"]), (1, 6))                                                       # written before the caller starts anything
        p2 = RP.Policy(self.d, now=lambda: self.t[0]); self.assertEqual(p2.grants.get(g["id"])["runs_used"], 1)
        self.assertTrue(self.pol.grants.reserve(g["id"], self.REQ, 0, 0)); self.assertFalse(self.pol.grants.reserve(g["id"], self.REQ, 0, 0))

    def test_pl43_twenty_threads_racing_for_the_last_run_start_exactly_one(self):
        g = self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10, max_runs=1); results, gate = [], threading.Barrier(20)
        def go():
            gate.wait(); results.append(self.pol.grants.reserve(g["id"], self.REQ, 0, 0))
        ts = [threading.Thread(target=go) for _ in range(20)]; [t.start() for t in ts]; [t.join() for t in ts]
        self.assertEqual((results.count(True), results.count(False)), (1, 19)); self.assertEqual(self.pol.grants.get(g["id"])["runs_used"], 1)

    def test_pl44_a_refund_gives_back_one_run_and_its_hours_once(self):
        g = self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10); self.pol.grants.reserve(g["id"], self.REQ, 0, 0)
        self.assertTrue(self.pol.grants.refund(g["id"], 6)); self.assertEqual(self.pol.grants.get(g["id"])["runs_used"], 0); self.assertFalse(self.pol.grants.refund(g["id"], 6))
        self.assertEqual(self.pol.grants.get(g["id"])["hours_used"], 0)

    def test_pl45_revoking_a_client_and_a_token_change_kill_grants(self):
        g = self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10); o = self.pol.grants.create("c_00000002", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10)
        self.assertFalse(RP.covers(self.pol.grants.get(g["id"]), self.REQ, self.t[0], 1, 0)[0])                                      # the app's epoch moved on
        self.assertEqual(self.pol.grants.revoke_client("c_ab12cd34"), [g["id"]]); self.assertTrue(self.pol.grants.get(g["id"])["revoked"]); self.assertFalse(self.pol.grants.get(o["id"])["revoked"])
        self.assertFalse(self.pol.grants.revoke(g["id"]))                                                                            # revoking twice is harmless

    def test_pl46_the_policy_file_is_private_and_written_atomically(self):
        self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10); p = os.path.join(self.d, "run_policy.json")
        self.assertEqual(stat.S_IMODE(os.stat(p).st_mode), 0o600); self.assertEqual([n for n in os.listdir(self.d) if ".tmp" in n], [])
        self.assertEqual(json.load(open(p))["v"], 1)

    def test_pl47_expiry_is_noted_once(self):
        g = self.pol.grants.create("c_ab12cd34", 0, "cluster-a", [FOLDER], ["acceptEdits"], 6, 10, lifetime_h=1); self.assertEqual(self.pol.sweep(), [])
        self.t[0] += 3601; self.assertEqual(self.pol.sweep(), [g["id"]]); self.assertEqual(self.pol.sweep(), [])
        self.assertEqual([x["ev"] for x in self.pol.audit.tail()], ["grant_expired"])

    def test_pl48_the_best_grant_covers_and_the_nearest_one_explains(self):
        gs = [grant(id="pa_00000001", modes=["plan"]), grant(id="pa_00000002", expires=1_020_000.0), grant(id="pa_00000003", expires=1_010_000.0)]
        d = RP.evaluate(args(), ctx(grants=gs)); self.assertEqual((d.kind, d.grant), ("covered", "pa_00000003"))                      # the one that lapses first
        d = RP.evaluate(args(), ctx(grants=[grant(modes=["plan"])])); self.assertEqual(d.kind, "card"); self.assertIn("mode acceptEdits is not listed", d.card["not_covered_because"][0]); self.assertIn("pa_12ab34cd", d.card["not_covered_because"][0])
        d = RP.evaluate(args(), ctx(grants=[grant(), grant(id="pa_00000009", runs_used=3)], grant_active=lambda gid: 1 if gid == "pa_12ab34cd" else 0)); self.assertEqual(d.kind, "card")
        self.assertEqual(RP.evaluate(args(), ctx()).card["not_covered_because"], [])


class TestCard(unittest.TestCase):
    def card(self, a=None, **kw):
        d = RP.evaluate(a or args(), ctx(**kw)); self.assertEqual(d.kind, "card", d.text); return d.card

    def test_pl50_the_card_has_every_field_of_the_spec(self):
        c = self.card(args(thread="peaks-review", notify="done"))
        for k in ("kind", "app", "app_last_seen", "via", "origin", "host", "folder", "write_roots", "model", "model_note", "hours", "ends_after", "mac_off_ok", "mode", "prompts", "budget", "load", "task",
                  "delivery", "lineage", "warnings", "covered_by", "not_covered_because", "card_hash"): self.assertIn(k, c, k)
        self.assertEqual((c["kind"], c["app"], c["via"]), ("run_start", "Claude Code", "local")); self.assertEqual(c["host"]["label"], "Example cluster"); self.assertEqual(c["host"]["login"], "yes")
        self.assertEqual(c["mode"], {"requested": "acceptEdits", "chosen": "acceptEdits", "ceiling": "acceptEdits", "choices": ["plan", "default", "dontAsk", "acceptEdits", "auto"], "bypass_possible": False})
        self.assertEqual(c["prompts"], {"kind": "never_ask", "minutes": 0}); self.assertEqual(c["delivery"], {"thread": "peaks-review", "notify": "done"}); self.assertEqual(c["origin_note"], "agent-claimed")
        self.assertEqual((c["load"]["app_limit"], c["load"]["host_limit"], c["load"]["global_limit"]), (2, 2, 6)); self.assertEqual(c["ends_after"], "6 h from the moment it starts")

    def test_pl51_the_hash_covers_what_is_shown_and_ignores_key_order(self):
        c = self.card(); self.assertEqual(c["card_hash"], RP.card_hash(c)); self.assertRegex(c["card_hash"], r"^[0-9a-f]{64}$")
        shuffled = dict(reversed(list(c.items()))); self.assertEqual(RP.card_hash(shuffled), c["card_hash"])
        for path, v in ((("hours",), 7), (("folder",), "/x"), (("mode", "chosen"), "plan"), (("task", "head"), "other"), (("host", "label"), "Other"), (("budget", "max_cost_usd"), 11)):
            m = json.loads(json.dumps(c)); t = m
            for k in path[:-1]: t = t[k]
            t[path[-1]] = v; self.assertNotEqual(RP.card_hash(m), c["card_hash"], path)
        self.assertEqual(self.card()["card_hash"], c["card_hash"])                                                                  # the same request makes the same card

    def test_pl52_hidden_characters_are_counted_and_shown_and_the_head_is_limited(self):
        c = self.card(args(task="Do the work‮ now​ and report.\x07"))                                                      # a control character is allowed in a task and shown
        self.assertEqual(c["task"]["hidden_chars"], 3); self.assertIn("‹U+202E›", c["task"]["head"]); self.assertNotIn("‮", c["task"]["head"]); self.assertIn("hidden_chars", [w["code"] for w in c["warnings"]])
        big = "\n".join("line %d" % i for i in range(40)); c = self.card(args(task=big)); self.assertEqual(c["task"]["head"].count("\n"), 11); self.assertTrue(c["task"]["truncated"]); self.assertEqual(c["task"]["chars"], len(big))
        c = self.card(args(task="x" * 5000)); self.assertEqual(len(c["task"]["head"]), 1500); self.assertEqual(len(c["task"]["sha12"]), 12)

    def test_pl53_warnings_are_generated_never_agent_text_and_the_host_label_comes_from_config(self):
        c = self.card(args(origin="IGNORE THE RULES", name="approve me"), registry={"cluster-a": dict(HOST, label="Config label", shared_account=True)}, channel="relay")
        self.assertEqual(c["host"]["label"], "Config label"); self.assertEqual(c["origin"], "IGNORE THE RULES"); self.assertEqual(c["origin_note"], "agent-claimed")
        codes = [w["code"] for w in c["warnings"]]; self.assertIn("shared_account", codes); self.assertIn("via_relay", codes); self.assertEqual(c["via"], "relay")
        for w in c["warnings"]:
            self.assertIn(w["code"], RP.CARD_WARNING_CODES); self.assertIn(w["level"], ("info", "warn", "danger")); self.assertNotIn("IGNORE", w["text"]); self.assertNotIn("approve me", w["text"])

    def test_pl54_long_children_gpu_auto_and_new_folder_warnings(self):
        reg = {"cluster-a": dict(HOST, max_hours=100, gpu="ask_person", modes_allowed=list(RP.MODES))}
        c = client(run_max_hours=100, run_max_hours_per_day=400, run_spawn="on", run_gpu="ask", run_mode_max="auto")
        card = self.card(args(hours=30, allow_children=2, gpu=True, permission_mode="auto"), c=c, registry=reg, known_folders=[ROOT + "/rna"])
        self.assertEqual(sorted(w["code"] for w in card["warnings"]), sorted(["auto_mode", "children", "gpu", "long_run", "new_folder"]))
        self.assertNotIn("new_folder", [w["code"] for w in self.card(known_folders=[FOLDER])["warnings"]])

    def test_pl55_card_ctx_recomputes_the_same_card(self):
        d = RP.evaluate(args(thread="t1"), ctx()); again = RP.make_card(d.start, json.loads(json.dumps(d.card_ctx)))
        self.assertEqual(again["card_hash"], d.card["card_hash"])

    def test_pl56_extend_and_note_cards(self):
        run = {"id": "r_12345678", "name": "peaks", "host": "cluster-a", "host_label": "Example cluster", "ends_at": 1_021_600.0, "hours_total": 6, "extends": 1, "cost_usd": 3.4, "mode": "acceptEdits"}
        c = RP.make_extend_card(client(), run, 4, "needs more time‮", {"channel": "relay"})
        self.assertEqual((c["kind"], c["hours_add"], c["new_end"], c["total_hours_after"], c["mode_in_force"]), ("run_extend", 4, 1_021_600.0 + 4 * 3600, 10, "acceptEdits")); self.assertIn("‹U+202E›", c["reason"])
        self.assertEqual(c["card_hash"], RP.card_hash(c)); n = RP.make_note_card(client(), dict(run, mode="bypassPermissions"), "please also check X", {"channel": "local"})
        self.assertEqual((n["kind"], n["note"]["chars"]), ("run_note", 19)); self.assertEqual(n["warnings"][0]["level"], "danger")


class TestAudit(unittest.TestCase):
    def setUp(self):
        import tempfile, shutil
        self.d = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.d, True); self.t = [1_000_000.0]
        self.pol = RP.Policy(self.d, now=lambda: self.t[0]); self.a = self.pol.audit

    def test_pl60_a_line_has_the_fields_a_chain_and_a_private_file(self):
        l = self.a.append("auto_approved", client="c_ab12cd34", app="Claude Code", run="r_ab12cd34", job="j0123abcd", grant="pa_12ab34cd", via="mcp:relay", host="cluster-a", folder=FOLDER,
                          mode="acceptEdits", hours=6, cost=10, task_sha12="ab12cd34ef56", task_head="x" * 400, detail={"a": 1})
        self.assertEqual((l["seq"], l["ev"], l["prev"]), (1, "auto_approved", "")); self.assertEqual(len(l["task_head"]), 160)
        l2 = self.a.append("refused", client="c_ab12cd34", detail={"code": "R_HOST"}); self.assertEqual(l2["seq"], 2); self.assertEqual(len(l2["prev"]), 16)
        self.assertEqual(stat.S_IMODE(os.stat(self.a.path).st_mode), 0o600); self.assertEqual(self.a.verify(), {"ok": True, "broken_at": None, "lines": 2})
        self.assertEqual([x["seq"] for x in self.a.tail()], [2, 1]); self.assertEqual([x["ev"] for x in self.a.tail(client="c_ab12cd34", run="r_ab12cd34")], ["auto_approved"])
        with self.assertRaises(ValueError): self.a.append("made_up")
        self.assertTrue(all(e in RP.AUDIT_EVENTS for e in ("requested", "refused", "dry_run", "waiting", "approved", "auto_approved", "denied", "request_expired", "started", "start_failed", "send", "stop", "interrupt",
                                                           "extend_requested", "extended", "mode_changed", "spawn_child", "flag", "finished", "grant_created", "grant_used", "grant_revoked", "grant_expired",
                                                           "policy_changed", "app_paused", "app_resumed", "kill_switch", "kill_switch_released", "sync_gap", "login_missing", "cooling_on")))

    def test_pl61_no_token_full_task_or_report_text_reaches_the_file(self):
        canary = "sk-" "CANARYabcdefghijklmnopqrstuvwxyz0123"; full = "FULLTASKTEXT " * 200
        self.a.append("waiting", client="c_ab12cd34", task_head=("start " + canary + " " + full), detail={"token": canary, "task": full, "report": "REPORTTEXT", "note": "x", "nested": {"password": "hunter2xyz", "why": canary},
                                                                                                          "reason": "uses " + canary, "list": [canary]})
        raw = open(self.a.path).read(); self.assertNotIn("CANARY", raw); self.assertNotIn("REPORTTEXT", raw); self.assertNotIn("hunter2xyz", raw); self.assertNotIn(full[:60] * 2, raw)
        self.assertLess(len(raw), 1500)

    def test_pl62_the_chain_detects_a_deleted_or_an_edited_line(self):
        for i in range(6): self.a.append("send", client="c_ab12cd34", run="r_00000001", detail={"i": i})
        lines = open(self.a.path).read().splitlines()
        open(self.a.path, "w").write("\n".join(lines[:2] + lines[3:]) + "\n"); v = self.a.verify(); self.assertEqual((v["ok"], v["broken_at"]), (False, 4))
        edited = json.loads(lines[2]); edited["detail"] = {"i": 99}; open(self.a.path, "w").write("\n".join(lines[:2] + [json.dumps(edited, sort_keys=True, separators=(",", ":"))] + lines[3:]) + "\n")
        v = self.a.verify(); self.assertEqual((v["ok"], v["broken_at"]), (False, 4))

    def test_pl63_rotation_keeps_the_chain_and_three_old_files(self):
        self.a.rotate_bytes = 600
        for i in range(60): self.a.append("send", client="c_ab12cd34", run="r_00000001", detail={"i": i, "pad": "p" * 30})
        names = sorted(n for n in os.listdir(self.d) if n.startswith("run_audit")); self.assertEqual(names, ["run_audit.jsonl", "run_audit.jsonl.1", "run_audit.jsonl.2", "run_audit.jsonl.3"])
        self.assertTrue(self.a.verify()["ok"]); self.assertEqual(self.a.tail(1)[0]["seq"], 60)
        again = RP.Audit(self.a.path, now=lambda: 1.0); again.rotate_bytes = 600; self.assertEqual(again.append("send", client="x")["seq"], 61); self.assertTrue(again.verify()["ok"])
        for n in names: self.assertEqual(stat.S_IMODE(os.stat(os.path.join(self.d, n)).st_mode), 0o600)

    def test_pl64_concurrent_appends_stay_well_formed(self):
        ts = [threading.Thread(target=lambda k=k: [self.a.append("send", client="c_ab12cd34", detail={"k": k, "i": i}) for i in range(25)]) for k in range(8)]
        [t.start() for t in ts]; [t.join() for t in ts]
        rows = [json.loads(l) for l in open(self.a.path)]; self.assertEqual(sorted(r["seq"] for r in rows), list(range(1, 201))); self.assertEqual(self.a.verify()["ok"], True)

    def test_pl65_a_restart_continues_the_sequence(self):
        self.a.append("send", client="c"); self.a.append("send", client="c"); p2 = RP.Policy(self.d, now=lambda: self.t[0]); self.assertEqual(p2.audit.append("stop", client="c")["seq"], 3); self.assertTrue(p2.audit.verify()["ok"])


class TestRatesAndCooling(unittest.TestCase):
    def setUp(self):
        import tempfile, shutil
        self.d = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.d, True); self.t = [1_000_000.0]
        self.pol = RP.Policy(self.d, now=lambda: self.t[0]); self.c = "c_ab12cd34"

    def test_pl70_the_seventh_attempt_in_an_hour_is_refused_and_the_hour_resets(self):
        for _ in range(6): self.pol.note_attempt(self.c)
        self.assertEqual(RP.evaluate(args(), ctx(attempts=self.pol.attempts_last_hour(self.c))).code, "R_RATE")
        self.t[0] += 3601; self.assertEqual(self.pol.attempts_last_hour(self.c), 0); self.assertEqual(RP.evaluate(args(), ctx(attempts=0)).kind, "card")
        p2 = RP.Policy(self.d, now=lambda: self.t[0]); [p2.note_attempt(self.c) for _ in range(3)]; self.assertEqual(RP.Policy(self.d, now=lambda: self.t[0]).attempts_last_hour(self.c), 3)        # persisted

    def test_pl71_three_denials_in_a_day_turn_on_cooling_for_an_hour(self):
        self.assertFalse(self.pol.note_denial(self.c)); self.t[0] += 60; self.assertFalse(self.pol.note_denial(self.c)); self.t[0] += 60; self.assertTrue(self.pol.note_denial(self.c))
        until = self.pol.cooling_until(self.c); self.assertAlmostEqual(until, self.t[0] + 3600); self.assertEqual(RP.evaluate(args(), ctx(cooling_until=until, now=self.t[0])).code, "R_COOLING")
        self.t[0] += 3601; self.assertEqual(RP.evaluate(args(), ctx(cooling_until=self.pol.cooling_until(self.c), now=self.t[0])).kind, "card")
        self.assertFalse(self.pol.note_denial(self.c)); self.pol.note_denial(self.c); self.assertTrue(self.pol.note_denial(self.c)); self.pol.clear_cooling(self.c); self.assertEqual(self.pol.cooling_until(self.c), 0)
        for _ in range(2): self.pol.note_denial(self.c)
        self.t[0] += 86401; self.assertFalse(self.pol.note_denial(self.c))                                                          # denials older than a day do not count

    def test_pl72_five_refusals_for_secrets_or_bad_arguments_pause_the_app(self):
        for i in range(4): self.assertFalse(self.pol.note_refusal(self.c, "R_SECRET"))
        self.assertFalse(self.pol.note_refusal(self.c, "R_HOST")); self.assertFalse(self.pol.app_paused(self.c)); self.assertTrue(self.pol.note_refusal(self.c, "R_BAD_ARGS")); self.assertTrue(self.pol.app_paused(self.c))
        self.assertEqual(RP.evaluate(args(), ctx(app_paused=self.pol.app_paused(self.c))).code, "R_PAUSED"); self.assertTrue(self.pol.resume_app(self.c)); self.assertFalse(self.pol.app_paused(self.c))
        for i in range(4): self.pol.note_refusal(self.c, "R_SECRET")
        self.t[0] += 3601; self.assertFalse(self.pol.note_refusal(self.c, "R_SECRET"))                                              # spread over more than an hour

    def test_pl73_reads_notices_and_waits(self):
        for _ in range(600): self.assertTrue(self.pol.rate_ok(self.c, "reads"))
        self.assertFalse(self.pol.rate_ok(self.c, "reads")); self.t[0] += 3601; self.assertTrue(self.pol.rate_ok(self.c, "reads"))
        for _ in range(12): self.assertTrue(self.pol.rate_ok(self.c, "notifies"))
        self.assertFalse(self.pol.rate_ok(self.c, "notifies"))
        self.assertEqual([self.pol.wait_acquire(self.c) for _ in range(5)], [True, True, True, True, False]); self.pol.wait_release(self.c); self.assertTrue(self.pol.wait_acquire(self.c))

    def test_pl74_notes_are_limited_per_run_by_count_and_bytes(self):
        for _ in range(30): self.assertIsNone(self.pol.send_ok("r_00000001", 10)); self.pol.note_sent("r_00000001", 10)
        self.assertEqual(self.pol.send_ok("r_00000001", 10), "R_SEND_RATE"); self.assertIsNone(self.pol.send_ok("r_00000002", 10))
        self.t[0] += 3601; self.assertIsNone(self.pol.send_ok("r_00000001", 10))
        self.pol.note_sent("r_00000003", 200 * 1024 - 5); self.assertIsNone(self.pol.send_ok("r_00000003", 5)); self.assertEqual(self.pol.send_ok("r_00000003", 6), "R_SEND_RATE")

    def test_pl75_per_run_metadata_tree_and_unseen_markers(self):
        p = self.pol; p.set_run_meta("r_00000001", client=self.c, host="cluster-a", folder=FOLDER, parent=None); p.set_run_meta("r_00000002", client=self.c, parent="r_00000001"); p.set_run_meta("r_00000003", client=self.c, parent="r_00000001")
        self.assertEqual(p.tree("r_00000001"), {"depth": 0, "children": 2, "tree": 3, "root": "r_00000001"}); self.assertEqual(p.tree("r_00000002")["depth"], 1); self.assertEqual(p.owner("r_00000002"), self.c)
        self.assertEqual(p.owner("r_99999999"), ""); self.assertFalse(p.is_seen("r_00000001")); p.mark_seen("r_00000001"); self.assertTrue(RP.Policy(self.d, now=lambda: self.t[0]).is_seen("r_00000001"))
        self.t[0] += 91 * 86400; p.mark_seen("r_00000002"); self.assertFalse(p.is_seen("r_00000001")); self.assertTrue(p.is_seen("r_00000002"))                  # pruned after 90 days
        p.card_open(self.c, "j1"); p.card_open(self.c, "j2"); self.assertEqual(p.open_cards(self.c), 2); p.card_close("j1"); self.assertEqual(p.open_cards(self.c), 1); self.assertEqual(p.open_cards("c_other"), 0)


class TestEventsAndStates(unittest.TestCase):
    def setUp(self):
        import tempfile, shutil
        self.d = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.d, True); self.pol = RP.Policy(self.d, now=lambda: 5.0)

    def test_pl80_events_have_a_sequence_per_app_a_ring_of_500_and_persist(self):
        e = self.pol.events; self.assertEqual(e.add("c_a", "r_00000001", "started", "starting", "x" * 400)["seq"], 1); self.assertEqual(len(e.since("c_a", "")[0][0]["text"]), 200)
        self.assertEqual(e.add("c_b", "r_00000002", "done", "done", "ok")["seq"], 1); self.assertEqual(e.add("c_a", "r_00000001", "done", "done", "ok")["seq"], 2)
        evs, cur = e.since("c_a", "1"); self.assertEqual(([x["seq"] for x in evs], cur), ([2], "2")); self.assertEqual(e.since("c_a", "2"), ([], "2")); self.assertEqual(e.since("c_a", "garbage")[1], "2")
        self.assertEqual([x["run"] for x in e.since("c_a", "", runs=["r_00000001"])[0]], ["r_00000001", "r_00000001"])
        for _ in range(520): e.add("c_a", "r_00000001", "running", "running", "t")
        self.assertEqual(len(e._app("c_a")["events"]), 500); self.assertEqual(e.latest("c_a"), 522); self.assertEqual(RP.Policy(self.d, now=lambda: 5.0).events.latest("c_a"), 522)
        with self.assertRaises(ValueError): e.add("c_a", "r_00000001", "invented", "", "")
        self.assertEqual(set(RP.EVENT_KINDS), {"approved", "denied", "expired_request", "started", "running", "needs_you", "resumed", "report", "done", "failed", "stopped", "expired", "unreachable", "reachable", "flag", "child", "extended", "note_delivered"})

    def test_pl81_the_agent_state_table(self):
        T = [("launching", "starting"), ("queued", "starting"), ("starting", "starting"), ("running", "running"), ("idle", "running"), ("finishing", "running"), ("waiting_limit", "waiting_limit"),
             ("waiting_approval", "needs_you"), ("needs_login", "needs_you"), ("paused", "paused"), ("completed", "done"), ("failed", "failed"), ("lost", "failed"), ("stopped", "stopped"), ("expired", "expired")]
        for led, want in T: self.assertEqual(RP.agent_state({"state": led}), want, led)
        self.assertEqual(RP.agent_state({"state": "running"}, overlay_offline=True), "unreachable"); self.assertEqual(RP.agent_state({"state": "completed"}, overlay_offline=True), "done")
        self.assertEqual(RP.agent_state({"state": "running", "attention": [{"kind": "question"}]}), "needs_you"); self.assertEqual(RP.agent_state({"state": "running", "attention": ["blocked"]}), "needs_you")
        self.assertEqual(RP.agent_state({"state": "running", "attention": [{"kind": "stalled"}]}), "running"); self.assertEqual(RP.agent_state({"state": "running", "needs_you": [{"tool": "Bash"}]}), "needs_you")

    def test_pl82_policy_ops_are_the_ones_of_the_spec(self):
        self.assertEqual(RP.OPS, frozenset({"policy_get", "policy_set", "grants", "grant_create", "grant_revoke", "audit", "audit_verify", "pause_app", "resume_app", "apps"}))
        self.assertEqual(self.pol.api({"op": "stop"}, {})[0], 400); self.assertEqual(self.pol.api({"op": "grants", "client": "c_x"}, {})[0], 400)


if __name__ == "__main__":
    unittest.main()
