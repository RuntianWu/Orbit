"""A phone paired for chats only must not reach the controls that decide what other apps may do: the helper door
(its tokens, approvals and per-app limits) and the unattended runs. Those routes are on the admin list."""
import os, re, sys, types, unittest
from importlib.machinery import SourceFileLoader

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "bin"))


class AdminScope(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ui = SourceFileLoader("orbit_ui_scope", os.path.join(os.path.dirname(HERE), "bin", "orbit-ui")).load_module()

    def blocked(self, path):
        return any(path.startswith(p) for p in self.ui.H.ADMIN_PREFIXES)

    def test_the_helper_door_and_runs_are_admin_only(self):
        for path in ("/api/sciencebridge", "/api/claudescience", "/api/runs", "/api/runs/start"):
            self.assertTrue(self.blocked(path), path)

    def test_ordinary_chat_routes_stay_open_to_a_chats_only_device(self):
        for path in ("/api/chat", "/api/sessions", "/api/session/cq-x"):
            self.assertFalse(self.blocked(path), path)


class RunRoutesAreAdminOnly(unittest.TestCase):
    """Docs/UNATTENDED.md 10.1 (RR-03): every route of `orbit-ui` that is about unattended runs, the helper door or its grants sits under an
    admin prefix, and a chats-only device is refused each of them with every HTTP method and with a query string."""

    # first path segments (after /api/) and any segment that name those things
    WORDS = {"runs", "runner", "sciencebridge", "claudescience", "helper", "helpers", "grant", "grants"}
    # what a handler block mentions when it touches runs, the policy or the door
    TOUCHES = re.compile(r"(?<![\w.])(_runs?\w*|_run_\w+|_RUN\w*|RUNS|RUNS_MOD|POLICY\w*|_policy|_approve_run|_chat_run|SCIENCE)\b")
    # the routes that may touch runs although a chats-only device reaches them: chat traffic, which means a message to the run, Stop
    # (interrupt the turn) and reading state; a parked prompt is refused for such a device inside the handler (10.2)
    OPEN_BUT_RUN_AWARE = {"/api/queue", "/api/interject", "/api/cancel", "/api/running", "/api/stamp/", "/api/approve", "/api/delete", "/api/session/flag"}

    @classmethod
    def setUpClass(cls):
        cls.ui = SourceFileLoader("orbit_ui_scope_scan", os.path.join(os.path.dirname(HERE), "bin", "orbit-ui")).load_module()
        cls.src = open(os.path.join(os.path.dirname(HERE), "bin", "orbit-ui"), encoding="utf-8").read()

    def covered(self, path):
        return path.startswith(self.ui.H.ADMIN_PREFIXES)

    def route_literals(self):
        lits = set()
        for ln in self.src.split("\n"):
            if re.search(r"\bp\b\s*(==|\.startswith|in\b)|\bpath\b\s*(==|\.startswith)|p\.split", ln):
                lits.update(re.findall(r'"(/[A-Za-z0-9_\-/.?]*)"', ln))
        return lits

    def about_runs(self, path):
        segs = [x for x in re.split(r"[/?]", path.lower()) if x]
        if len(segs) >= 2 and segs[0] == "api" and segs[1] in ("run",): return True        # a bare /api/run would be one more run route
        return bool(self.WORDS & set(segs))

    def test_every_route_literal_about_runs_the_helper_door_or_grants_is_under_an_admin_prefix(self):
        lits = self.route_literals()
        self.assertGreater(len(lits), 100, "the scan found too few routes to mean anything")
        flagged = sorted(p for p in lits if self.about_runs(p))
        self.assertIn("/api/runs", flagged)
        self.assertIn("/api/sciencebridge", flagged)
        for p in flagged:
            self.assertTrue(self.covered(p), f"{p} is about runs or the helper door but a chats-only device can reach it")

    def test_every_handler_that_touches_runs_is_admin_only_or_on_the_short_open_list(self):
        cond = re.compile(r"^ {8}(?:el)?if (.*):\s*(.*)$")
        cur, hits = None, {}
        for i, ln in enumerate(self.src.split("\n")):
            m = cond.match(ln)
            if m and re.search(r"\bp\b", m.group(1)) and '"/' in m.group(1):
                cur, body = re.findall(r'"(/[A-Za-z0-9_\-/.?]*)"', m.group(1)), m.group(2)
            elif re.match(r"^ {0,7}\S", ln) and not ln.strip().startswith("#"):
                cur, body = None, ""
            else:
                body = ln
            if cur and not body.lstrip().startswith("#") and self.TOUCHES.search(body):
                for r in cur: hits.setdefault(r, []).append(i + 1)
        self.assertIn("/api/runs", hits)
        for route, lines in sorted(hits.items()):
            self.assertTrue(self.covered(route) or route in self.OPEN_BUT_RUN_AWARE,
                            f"{route} (orbit-ui line {lines[0]}) touches runs, the policy or the door but is neither admin-only nor on the open list")

    def test_the_open_list_is_really_open_and_is_exactly_what_the_hooks_need(self):
        for p in self.OPEN_BUT_RUN_AWARE:
            self.assertFalse(self.covered(p), f"{p} must stay reachable by a chats-only device (a message, Stop, the stamp)")

    def test_the_parked_prompt_route_refuses_a_chats_only_device_inside_the_handler(self):
        body = re.search(r"def _approve_run\(self, d\):(.*?)\n    def ", self.src, re.S).group(1)
        self.assertLess(body.index("_is_admin()"), body.index("answer_parked"), "the scope check must come before the answer")

    def test_a_chats_only_device_is_refused_every_method_and_query_form(self):
        saved = self.ui.REMOTE.device_scope
        self.ui.REMOTE.device_scope = lambda root, did: "full" if did is None else "chat"
        try:
            for path in ("/api/runs", "/api/runs?x=1", "/api/runs/", "/api/runs/start", "/api/sciencebridge", "/api/sciencebridge?op=decide",
                         "/api/claudescience", "/api/claudescience?op=list"):
                for method in ("GET", "POST", "PUT", "DELETE", "HEAD", "PATCH", "OPTIONS"):
                    h = self.ui.H.__new__(self.ui.H)
                    h.device, h.path, h.command = "d_chat", path, method
                    self.assertFalse(h._scope_ok(), (method, path))
                    h.device = None
                    self.assertTrue(h._scope_ok(), (method, path, "loopback"))
        finally:
            self.ui.REMOTE.device_scope = saved

    def test_run_routes_all_live_under_the_one_prefix(self):
        self.assertEqual([p for p in self.route_literals() if self.about_runs(p) and "/api/run" in p and not p.startswith("/api/runs")], [])


if __name__ == "__main__":
    unittest.main()
