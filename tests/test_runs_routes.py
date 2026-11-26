"""Server runs, routes (docs/UNATTENDED.md 6 and 12.3, RR-01, RR-02, RR-09, RR-12, RR-13, RR-14): the /api/runs route and its
dispatch, admin scope, the approval path for parked prompts, the settings defaults, the helper door's `decide` and the startup
wiring. `Runs` is replaced by a stub (a fake that records what it is asked); nothing here touches a real ledger, host, ssh or
model, and the settings, chats and devices all live in temporary files."""
import importlib.machinery, importlib.util, inspect, io, json, os, re, sys, types

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "bin"))

import runs as RUNS
import run_policy as POLICY_MOD


def _load_ui():
    loader = importlib.machinery.SourceFileLoader("orbit_ui_runs_routes", os.path.join(ROOT, "bin", "orbit-ui"))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


UI = _load_ui()
q = UI.q


# ---- doubles -----------------------------------------------------------------------------------------------------------------
class StubRuns:
    """Records what the routes ask of Runs. `api` answers the way the real dispatcher does (a key outside the op's row is a 400)."""

    def __init__(self):
        self.api_calls, self.parked, self.calls = [], [], []
        self.parked_error = None
        self.parked_reply = {"op_id": "o_0123456789", "queued": False, "applied": True, "state": "running"}

    def api(self, d, ctx=None):
        self.api_calls.append((dict(d), dict(ctx or {})))
        op = d.get("op")
        if op not in RUNS.OPS:
            return 400, {"error": "unknown request", "code": "bad_request"}
        method, renames = RUNS.OPS[op]
        params = set(inspect.signature(getattr(RUNS.Runs, method)).parameters) - {"self"}
        if "*" not in renames:
            for k in d:
                if k == "op": continue
                if k in ("by", "via", "origin") or (k not in renames and k not in params):
                    return 400, {"error": f"{k} is not a field of {op}", "code": "bad_request", "field": k}
        return 200, {"ok": True, "op": op}

    def answer_parked(self, pending_id, allow, always=False, pattern="", note="", message="", op_id=None, by="you", via="ui"):
        self.parked.append(dict(pending_id=pending_id, allow=allow, always=always, pattern=pattern, note=note, message=message,
                                op_id=op_id, by=by, via=via))
        if self.parked_error is not None: raise self.parked_error
        return dict(self.parked_reply)


class StubPolicy:
    def __init__(self): self.calls = []

    def api(self, d, ctx):
        self.calls.append((dict(d), dict(ctx)))
        return 200, {"ok": True, "policy_op": d.get("op")}


def make_call(device=None, path="/api/runs", body=None, method="POST", phones=None, headers=None):
    """One request through a handler with no socket: -> (status, parsed body, handler)."""
    out = types.SimpleNamespace(code=None, body=None, stream=None)

    class Fake(UI.H):
        def __init__(self):
            self.path = path
            self.device = device
            self.command = method
            self.headers = dict(headers or {})
            self.client_address = ("127.0.0.1", 1)
            self.wfile = io.BytesIO()
            self.close_connection = False

        def _body(self): return body if body is not None else {}

        def _send(self, code, b, ctype="application/json", headers=None):
            out.code = code
            out.body = json.loads(b) if isinstance(b, (str, bytes)) and ctype == "application/json" else b

        def send_response(self, code, *a): out.code = code
        def send_header(self, *a): pass
        def end_headers(self): pass
        def _origin_ok(self): return True
        def _authorised(self): return True

    h = Fake()
    getattr(h, "_post" if method == "POST" else "_get")(path.split("?")[0])
    return out.code, out.body, h


def stream_events(h):
    return [json.loads(ln[6:]) for ln in h.wfile.getvalue().decode().split("\n\n") if ln.startswith("data: ")]


@pytest.fixture
def setbox():
    """Set the one value of a one-item list (the module's lazy singletons) and put the old one back afterwards."""
    saved = []
    def put(box, val):
        saved.append((box, box[0])); box[0] = val
    yield put
    for box, old in reversed(saved): box[0] = old


@pytest.fixture
def stub(monkeypatch, setbox):
    s = StubRuns()
    setbox(UI._RUNS_OBJ, s)
    pol = StubPolicy()
    setbox(UI._POLICY_OBJ, pol)
    s.policy = pol
    return s


@pytest.fixture
def devices(monkeypatch):
    """Two paired devices: one for chats only, one for everything; neither reads a real device file."""
    scopes = {"d_chat": "chat", "d_admin": "full", "legacy": "full"}
    names = {"d_chat": "Example Phone", "d_admin": "Admin Phone"}
    monkeypatch.setattr(UI.REMOTE, "device_scope", lambda root, did: "full" if did is None else scopes.get(did, "chat"))
    monkeypatch.setattr(UI.REMOTE, "list_devices",
                        lambda root: {"devices": [{"id": k, "name": v, "scope": scopes[k]} for k, v in names.items()], "legacy": False})
    return scopes


# ---- RR-01 -------------------------------------------------------------------------------------------------------------------
class TestRR01Dispatch:
    def test_every_op_of_the_table_reaches_runs_api_with_a_loopback_context(self, stub, devices):
        assert len(RUNS.OPS) > 40
        for op in RUNS.OPS:
            code, body, _ = make_call(body={"op": op})
            assert code == 200, (op, code, body)
        assert [c[0]["op"] for c in stub.api_calls] == list(RUNS.OPS)
        assert all(c[1] == {"via": "ui", "by": "you"} for c in stub.api_calls)

    def test_a_paired_device_is_phone_with_its_label(self, stub, devices):
        code, body, _ = make_call(device="d_admin", body={"op": "list"})
        assert code == 200
        assert stub.api_calls[-1][1] == {"via": "phone:Admin Phone", "by": "you"}
        code, _, _ = make_call(device="legacy", body={"op": "list"})
        assert stub.api_calls[-1][1]["via"] == "phone:legacy"

    def test_a_label_cannot_smuggle_text_into_the_audit(self, stub, devices, monkeypatch):
        monkeypatch.setattr(UI.REMOTE, "list_devices", lambda root: {"devices": [{"id": "d_admin", "name": "x\nvia: ui‮" + "y" * 90}]})
        make_call(device="d_admin", body={"op": "list"})
        via = stub.api_calls[-1][1]["via"]
        assert via.startswith("phone:") and "\n" not in via and "‮" not in via and len(via) <= len("phone:") + 40

    def test_a_request_cannot_set_by_via_or_origin(self, stub, devices):
        for key in ("by", "via", "origin"):
            code, body, _ = make_call(body={"op": "stop", "id": "r_0123abcd", key: "phone:someone-else"})
            assert code == 400 and body["code"] == "bad_request" and body["field"] == key
            # what the stub was handed is the whole request; the context is still the handler's own
            assert stub.api_calls[-1][1] == {"via": "ui", "by": "you"}

    def test_a_key_outside_the_row_answers_400_naming_it(self, stub, devices):
        code, body, _ = make_call(body={"op": "get", "id": "r_0123abcd", "colour": "blue"})
        assert (code, body["code"], body["field"]) == (400, "bad_request", "colour")

    def test_start_passes_the_whole_body_and_never_a_via(self, stub, devices):
        code, body, _ = make_call(device="d_admin", body={"op": "start", "host": "cluster-a", "task": "do it", "via": "ui"})
        assert code == 200            # the "*" row takes the whole body: the real Runs sets origin.via from the context only
        assert stub.api_calls[-1][1]["via"] == "phone:Admin Phone"

    def test_policy_ops_reach_the_policy_object_with_runs_and_the_bridge(self, stub, devices):
        assert POLICY_MOD.OPS
        for op in sorted(POLICY_MOD.OPS):
            code, body, _ = make_call(device="d_admin", body={"op": op, "client": "c_0123abcd"})
            assert (code, body.get("policy_op")) == (200, op), op
        assert [c[0]["op"] for c in stub.policy.calls] == sorted(POLICY_MOD.OPS)
        d, ctx = stub.policy.calls[0]
        assert ctx["via"] == "phone:Admin Phone" and ctx["by"] == "you"
        assert ctx["runs"] is stub and ctx["bridge"] is UI.SCIENCE
        assert not stub.api_calls            # a policy op never goes to Runs

    def test_unknown_or_missing_op_is_400(self, stub, devices):
        for body in ({"op": "no_such_op"}, {}, {"op": ""}, {"op": 5}, {"op": ["list"]}):
            code, resp, _ = make_call(body=body)
            assert code == 400 and resp["error"] == "unknown request", body
        assert not stub.api_calls and not stub.policy.calls

    def test_a_failure_inside_runs_is_a_500_not_a_crash(self, stub, devices):
        def boom(d, ctx=None): raise RuntimeError("disk on fire")
        stub.api = boom
        code, body, _ = make_call(body={"op": "list"})
        assert code == 500 and body["code"] == "internal"

    def test_without_runs_the_route_says_so(self, devices, monkeypatch, setbox):
        setbox(UI._RUNS_OBJ, None)
        setbox(UI._RUNS_ERR, "it broke")          # built once and failed: no retry per request
        code, body, _ = make_call(body={"op": "list"})
        assert code == 503 and "not available" in body["error"]

    def test_the_real_dispatcher_agrees_when_it_is_built(self, devices, monkeypatch, setbox):
        """The same table through the real Runs.api (skipped while that is still a skeleton)."""
        try:
            probe = RUNS.Runs.api
            r = RUNS.Runs(client=None, settings=lambda: {}, chats=None, engine=None)
            code, body = r.api({"op": "get", "id": "r_0123abcd", "colour": "blue"}, {"via": "ui", "by": "you"})
        except NotImplementedError:
            pytest.skip("Runs.api is not built yet")
        except Exception as e:
            pytest.skip(f"Runs cannot be built without its collaborators here: {type(e).__name__}")
        setbox(UI._RUNS_OBJ, r)
        c2, b2, _ = make_call(body={"op": "get", "id": "r_0123abcd", "colour": "blue"})
        assert (c2, b2.get("field")) == (code, body.get("field")) == (400, "colour")


# ---- RR-02 -------------------------------------------------------------------------------------------------------------------
class TestRR02Scope:
    PATHS = ("/api/runs", "/api/runs?x=1", "/api/runs?op=list&id=r_0123abcd", "/api/runs/", "/api/runs/start", "/api/sciencebridge",
             "/api/sciencebridge?op=decide", "/api/claudescience")
    METHODS = ("GET", "POST", "PUT", "DELETE", "HEAD", "PATCH", "OPTIONS")

    def _scope(self, device, path, method):
        h = UI.H.__new__(UI.H)
        h.device, h.path, h.command = device, path, method
        return h._scope_ok()

    def test_a_chats_only_device_is_refused_every_op_method_and_query_form(self, devices):
        for path in self.PATHS:
            for method in self.METHODS:
                assert self._scope("d_chat", path, method) is False, (method, path)

    def test_loopback_and_an_admin_device_pass(self, devices):
        for path in self.PATHS:
            for method in self.METHODS:
                assert self._scope(None, path, method) is True, (method, path)
                assert self._scope("d_admin", path, method) is True, (method, path)
                assert self._scope("legacy", path, method) is True, (method, path)

    def test_every_op_through_do_post_gives_403_to_a_chats_only_device(self, stub, devices):
        """The whole door, not just _scope_ok: authorisation passes, scope refuses, Runs is never asked."""
        for op in list(RUNS.OPS) + sorted(POLICY_MOD.OPS):
            out = types.SimpleNamespace(code=None)

            class Fake(UI.H):
                def __init__(self):
                    self.path = "/api/runs"; self.device = "d_chat"; self.command = "POST"; self.headers = {}
                    self.client_address = ("10.0.0.2", 1)
                def _origin_ok(self): return True
                def _authorised(self): return True
                def _body(self): return {"op": op}
                def _send(self, code, b, ctype="application/json", headers=None): out.code = code
            Fake().do_POST()
            assert out.code == 403, op
        assert not stub.api_calls and not stub.policy.calls

    def test_the_admin_device_reaches_runs_through_do_post(self, stub, devices):
        out = types.SimpleNamespace(code=None)

        class Fake(UI.H):
            def __init__(self):
                self.path = "/api/runs"; self.device = "d_admin"; self.command = "POST"; self.headers = {}
                self.client_address = ("10.0.0.2", 1)
            def _origin_ok(self): return True
            def _authorised(self): return True
            def _body(self): return {"op": "list"}
            def _send(self, code, b, ctype="application/json", headers=None): out.code = code
        Fake().do_POST()
        assert out.code == 200 and stub.api_calls[-1][1]["via"] == "phone:Admin Phone"

    def test_runs_is_not_a_get_route(self, stub, devices):
        """GET /api/runs is not defined (6): nothing answers it with data."""
        out = types.SimpleNamespace(code=None, body=None)

        class Fake(UI.H):
            def __init__(self):
                self.path = "/api/runs"; self.device = None; self.command = "GET"; self.headers = {}
                self.client_address = ("127.0.0.1", 1)
            def _send(self, code, b, ctype="application/json", headers=None): out.code, out.body = code, b
            def _send_file(self, *a, **k): out.code = 404
        try: Fake()._get("/api/runs")
        except Exception: out.code = out.code or 500
        assert not stub.api_calls and out.code != 200


# ---- RR-09 -------------------------------------------------------------------------------------------------------------------
class TestRR09Approve:
    def test_a_run_id_goes_to_answer_parked_and_not_to_the_chat_queue(self, stub, devices):
        code, body, _ = make_call(path="/api/approve", body={"id": "run:r_0123abcd:req_0a1b2c3d", "allow": True, "always": False,
                                                                 "message": "go ahead", "pattern": " Bash(ls *) "})
        assert code == 200 and body["ok"] is True
        got = stub.parked[-1]
        assert got["pending_id"] == "run:r_0123abcd:req_0a1b2c3d" and got["allow"] is True and got["message"] == "go ahead"
        assert got["pattern"] == "Bash(ls *)" and got["by"] == "you" and got["via"] == "ui"

    def test_a_deny_is_a_deny(self, stub, devices):
        make_call(path="/api/approve", body={"id": "run:r_0123abcd:req_0a1b2c3d", "allow": False})
        assert stub.parked[-1]["allow"] is False

    def test_via_names_the_paired_device(self, stub, devices):
        make_call(device="d_admin", path="/api/approve", body={"id": "run:r_0123abcd:req_0a1b2c3d", "allow": True})
        assert stub.parked[-1]["via"] == "phone:Admin Phone"

    def test_a_chats_only_device_gets_403_and_nothing_is_answered(self, stub, devices):
        code, body, _ = make_call(device="d_chat", path="/api/approve", body={"id": "run:r_0123abcd:req_0a1b2c3d", "allow": True})
        assert code == 403 and not stub.parked

    def test_already_answered_is_409_with_the_automatic_denial_text(self, stub, devices):
        stub.parked_error = RUNS.RunError("conflict", "It was denied automatically after 20 minutes without an answer.")
        code, body, _ = make_call(path="/api/approve", body={"id": "run:r_0123abcd:req_0a1b2c3d", "allow": True})
        assert code == 409 and body["error"] == "already answered"
        assert "denied automatically after 20 minutes" in body["detail"]

    def test_a_reply_that_says_already_is_also_409(self, stub, devices):
        stub.parked_reply = {"already": True, "allow": False, "text": "Denied automatically after 20 minutes."}
        code, body, _ = make_call(path="/api/approve", body={"id": "run:r_0123abcd:req_0a1b2c3d", "allow": True})
        assert code == 409 and body["allow"] is False and "Denied automatically" in body["detail"]

    def test_an_unknown_request_is_404(self, stub, devices):
        stub.parked_error = RUNS.RunError("not_found", "no such run")
        code, body, _ = make_call(path="/api/approve", body={"id": "run:r_0123abcd:req_0a1b2c3d", "allow": True})
        assert code == 404

    def test_an_ordinary_prompt_still_takes_the_old_path(self, stub, devices):
        code, body, _ = make_call(path="/api/approve", body={"id": "ap_not_there", "allow": True})
        assert code == 404 and body["error"] == "no such request" and not stub.parked

    def test_a_chat_prompt_still_has_one_answer(self, stub, devices):
        ev = UI.threading.Event()
        UI.PENDING["ap_rr09"] = {"event": ev, "allow": False}
        try:
            c1, _, _ = make_call(path="/api/approve", body={"id": "ap_rr09", "allow": True})
            c2, b2, _ = make_call(path="/api/approve", body={"id": "ap_rr09", "allow": False})
        finally:
            UI.PENDING.pop("ap_rr09", None)
        assert (c1, c2, b2["error"]) == (200, 409, "already answered")


# ---- RR-12 -------------------------------------------------------------------------------------------------------------------
SECTION_9 = {
    "server_runs_enabled": True, "server_runs_max_total": 3, "server_runs_max_per_host": 2, "server_runs_default_host": "",
    "server_runs_default_hours": 8, "server_runs_default_permission": "acceptEdits", "server_runs_prompt_kind": "wait_then_no",
    "server_runs_prompt_minutes": 20, "server_runs_alert_mac": True, "server_runs_alert_phone": True, "server_runs_alert_server": False,
    "server_runs_notify_limit": False, "server_runs_quiet": {"on": False, "from": "22:00", "to": "07:00"}, "server_runs_keep_days": 30,
    "server_runs_ledger_days": 180, "server_runs_autoarchive_days": 14, "server_runs_mac_availability": "sometimes_off",
    "server_runs_auto_recover": True, "server_runs_import_max_mb": 50, "server_runs_poll_visible_s": 15, "server_runs_poll_active_s": 60,
    "server_runs_poll_idle_s": 300, "server_runs_daily_hours": 0, "server_runs_daily_cost_usd": 0,
}


class TestRR12Defaults:
    def test_defaults_hold_every_key_of_section_9_with_the_stated_value_and_type(self):
        for k, v in SECTION_9.items():
            assert k in q.DEFAULTS, k
            assert q.DEFAULTS[k] == v and type(q.DEFAULTS[k]) is type(v), k

    def test_no_other_server_runs_key_hides_in_defaults(self):
        assert {k for k in q.DEFAULTS if k.startswith("server_runs_")} == set(SECTION_9)

    def test_the_runs_module_agrees(self):
        assert RUNS.SETTINGS_DEFAULTS == SECTION_9

    def test_a_loaded_settings_file_without_the_keys_still_has_them(self, tmp_path, monkeypatch):
        monkeypatch.setattr(q, "SETTINGS", str(tmp_path / "settings.json"))
        (tmp_path / "settings.json").write_text(json.dumps({"keep_awake": False}))
        got = q.load_settings()
        assert got["server_runs_max_total"] == 3 and got["server_runs_quiet"]["from"] == "22:00" and got["keep_awake"] is False

    def test_the_settings_callable_gives_runs_its_keys_and_the_push_settings(self, monkeypatch):
        monkeypatch.setattr(q, "S", dict(q.DEFAULTS, server_runs_max_total=5, push_ntfy_url="https://ntfy.example.org/t", push_private=True))
        s = UI._runs_settings()
        assert s["server_runs_max_total"] == 5 and s["push_ntfy_url"] == "https://ntfy.example.org/t" and s["push_private"] is True
        assert set(SECTION_9) <= set(s)

    def test_saving_a_patch_writes_only_server_runs_keys(self, tmp_path, monkeypatch):
        monkeypatch.setattr(q, "SETTINGS", str(tmp_path / "settings.json"))
        monkeypatch.setattr(q, "snapshot_config", lambda *a, **k: None)
        monkeypatch.setattr(q, "S", dict(q.DEFAULTS))
        UI._runs_save_settings({"server_runs_max_total": 4, "autonomy_mode": "full", "server_runs_quiet": {"on": True}})
        saved = json.load(open(tmp_path / "settings.json"))
        assert saved["server_runs_max_total"] == 4 and saved["server_runs_quiet"] == {"on": True, "from": "22:00", "to": "07:00"}
        assert saved.get("autonomy_mode") == q.DEFAULTS["autonomy_mode"]       # a key that is not a run setting never gets through


# ---- RR-13 -------------------------------------------------------------------------------------------------------------------
class TestRR13Decide:
    class Fake:
        def __init__(self): self.calls = []
        def decide(self, job, approve, card_hash=None, overrides=None, ack=None, save_grant=None, via="ui"):
            self.calls.append(dict(job=job, approve=approve, card_hash=card_hash, overrides=overrides, ack=ack, save_grant=save_grant, via=via))
            return {"ok": True, "run": "r_0123abcd"}

    BODY = {"op": "decide", "job": "j0123abcd", "approve": True, "card_hash": "ab" * 32,
            "overrides": {"permission_mode": "acceptEdits", "hours": 6, "max_cost_usd": 10, "allow_children": 0, "gpu": False,
                          "prompts": {"kind": "never_ask", "minutes": 0}},
            "ack": {"bypass": True, "host": "cluster-a"}, "save_grant": {"lifetime_h": 12, "max_runs": 3}}

    def test_decide_passes_the_card_parameters_and_who_decided(self, monkeypatch):
        fake = self.Fake()
        monkeypatch.setattr(UI, "SCIENCE", fake)
        status, raw = UI._science_helper_route(dict(self.BODY), via="phone:Example Phone")
        assert status == 200 and json.loads(raw) == {"ok": True, "run": "r_0123abcd"}
        got = fake.calls[-1]
        for k in ("card_hash", "overrides", "ack", "save_grant"):
            assert got[k] == self.BODY[k], k
        assert got["via"] == "phone:Example Phone" and got["approve"] is True and got["job"] == "j0123abcd"

    def test_through_the_handler_via_is_ui_for_loopback_and_the_phone_otherwise(self, monkeypatch, devices):
        fake = self.Fake()
        monkeypatch.setattr(UI, "SCIENCE", fake)
        make_call(path="/api/sciencebridge", body=dict(self.BODY))
        make_call(device="d_admin", path="/api/sciencebridge", body=dict(self.BODY))
        assert [c["via"] for c in fake.calls] == ["ui", "phone:Admin Phone"]

    def test_keys_that_were_not_sent_stay_none(self, monkeypatch):
        fake = self.Fake()
        monkeypatch.setattr(UI, "SCIENCE", fake)
        UI._science_helper_route({"op": "decide", "job": "j0123abcd", "approve": False})
        got = fake.calls[-1]
        assert got["approve"] is False and got["card_hash"] is None and got["overrides"] is None and got["ack"] is None and got["save_grant"] is None

    def test_approve_only_counts_when_it_is_true(self, monkeypatch):
        fake = self.Fake()
        monkeypatch.setattr(UI, "SCIENCE", fake)
        UI._science_helper_route({"op": "decide", "job": "j1", "approve": "yes"})
        assert fake.calls[-1]["approve"] is False

    def test_an_older_decide_that_takes_two_arguments_still_works(self, monkeypatch):
        class Old:
            def decide(self, job, approve): return {"ok": True, "job": job}
        monkeypatch.setattr(UI, "SCIENCE", Old())
        status, raw = UI._science_helper_route(dict(self.BODY))
        assert status == 200 and json.loads(raw)["job"] == "j0123abcd"

    def test_the_existing_single_argument_call_still_works(self, monkeypatch):
        monkeypatch.setattr(UI, "SCIENCE", self.Fake())
        status, raw = UI._science_helper_route({"op": "decide", "job": "j1", "approve": True})
        assert status == 200


# ---- RR-14 -------------------------------------------------------------------------------------------------------------------
class TestRR14Startup:
    def _fakes(self, monkeypatch, setbox):
        log = types.SimpleNamespace(runs=[], backends=[], policies=[], clients=[], listeners=[], started=0)

        class FakeRuns:
            def __init__(self, **kw): self.kw = kw; log.runs.append(self)
            def add_listener(self, fn): log.listeners.append(fn)
            def start_background(self): log.started += 1
            def stop_background(self): raise AssertionError("a quit must never stop the runs' sync loop")
            def bound(self, sid): return None

        class FakeBackend:
            def __init__(self, runs, policy, **kw): self.runs, self.policy, self.kw = runs, policy, kw; log.backends.append(self)
            def on_event(self, ev): pass

        class FakePolicy:
            def __init__(self, dir="", now=None): self.dir = dir; log.policies.append(self)

        class FakeClient:
            def __init__(self, transport, path): self.transport, self.path = transport, path; log.clients.append(self)

        monkeypatch.setattr(UI, "RUNS_MOD", types.SimpleNamespace(Runs=FakeRuns, OPS=RUNS.OPS, RunError=RUNS.RunError))
        monkeypatch.setattr(UI, "RUNS_CLIENT", types.SimpleNamespace(RunnerClient=FakeClient, SshTransport=lambda: "ssh-transport"))
        monkeypatch.setattr(UI, "RUN_BACKEND_MOD", types.SimpleNamespace(RunBackend=FakeBackend, RUN_BACKEND_METHODS=()))
        monkeypatch.setattr(UI, "RUN_POLICY", types.SimpleNamespace(Policy=FakePolicy, POLICY_FILE=os.path.join("/shared/example", "p.json"), OPS=frozenset()))
        for box, val in ((UI._RUNS_OBJ, None), (UI._POLICY_OBJ, None), (UI._RUNBE_OBJ, None), (UI._RUNS_BOOTED, False), (UI._RUNS_ERR, "")):
            setbox(box, val)
        return log

    def test_boot_builds_runs_and_the_backend_registers_the_listener_and_starts_the_loop_once(self, monkeypatch, setbox):
        log = self._fakes(monkeypatch, setbox)
        r1 = UI._runs_boot()
        r2 = UI._runs_boot()
        assert r1 is r2 and len(log.runs) == 1 and len(log.backends) == 1 and len(log.policies) == 1
        assert log.started == 1 and len(log.listeners) == 1
        run = log.runs[0]
        assert set(run.kw) == {"client", "settings", "save_settings", "chats", "engine", "emit"}
        assert run.kw["settings"] is UI._runs_settings and run.kw["save_settings"] is UI._runs_save_settings and run.kw["emit"] is UI._runs_emit
        assert isinstance(run.kw["chats"], UI._RunChats) and isinstance(run.kw["engine"], UI._RunEngine)
        assert log.clients[0].path.endswith(os.path.join("bin", "orbit-runner"))
        assert log.backends[0].runs is run and log.backends[0].policy is log.policies[0]
        assert log.listeners[0] == log.backends[0].on_event
        assert log.policies[0].dir == "/shared/example"

    def test_a_run_that_cannot_be_built_does_not_stop_orbit(self, monkeypatch, setbox):
        self._fakes(monkeypatch, setbox)
        def boom(**kw): raise RuntimeError("no")
        monkeypatch.setattr(UI.RUNS_MOD, "Runs", boom)
        assert UI._runs_boot() is None and UI._runs() is None and UI._RUNS_ERR[0].startswith("RuntimeError")

    def test_quitting_never_stops_or_mentions_the_runs(self):
        src = open(os.path.join(ROOT, "bin", "orbit-ui"), encoding="utf-8").read()
        assert not re.search(r"\.stop_background\(", src)
        bow = inspect.getsource(UI._bow_out)
        assert not re.search(r"RUNS|_runs|stop_all|resume_all|stop_background", bow.split('"""', 2)[-1])
        assert "never touch" not in bow and "deliberately not touched" in bow

    def test_the_main_block_boots_runs_once(self):
        src = open(os.path.join(ROOT, "bin", "orbit-ui"), encoding="utf-8").read()
        main = src.split('if __name__ == "__main__":')[-1]
        assert main.count("_runs_boot()") == 1

    def test_importing_the_module_builds_nothing(self):
        """The module was imported at the top of this file: no Runs, no policy, no connection."""
        fresh = _load_ui()
        assert fresh._RUNS_OBJ[0] is None and fresh._POLICY_OBJ[0] is None and fresh._RUNBE_OBJ[0] is None and fresh._RUNS_BOOTED[0] is False

    def test_the_helper_door_delegates_the_run_methods(self):
        for name in ("run_hosts", "run_start", "run_list", "run_get", "run_read", "run_events", "run_send", "run_stop", "run_extend",
                     "run_stop_all", "run_sync", "run_counts", "run_paused", "run_login"):
            assert callable(getattr(UI._ScienceBackend, name, None)), name

    def test_delegation_goes_to_the_one_backend(self, monkeypatch, setbox):
        seen = []
        be = types.SimpleNamespace(run_paused=lambda: seen.append("paused") or True)
        setbox(UI._RUNBE_OBJ, be)
        assert UI._ScienceBackend().run_paused() is True and seen == ["paused"]

    def test_without_a_backend_the_door_says_so(self, monkeypatch, setbox):
        setbox(UI._RUNBE_OBJ, None)
        monkeypatch.setattr(UI, "RUN_BACKEND_MOD", None)
        with pytest.raises(UI.SBR.BridgeError) as e:
            UI._ScienceBackend().run_paused()
        assert "not available" in str(e.value)

    def test_the_lazy_policy_builds_nothing_until_used(self):
        fresh = _load_ui()
        assert fresh._POLICY_OBJ[0] is None
        assert bool(fresh.POLICY) is True


class TestEmit:
    def test_a_finished_run_reaches_the_mac_and_the_phone(self, monkeypatch):
        sent = []
        monkeypatch.setattr(q, "S", dict(q.DEFAULTS))
        monkeypatch.setattr(q, "notify", lambda t, x: sent.append(("mac", t, x)))
        monkeypatch.setattr(q, "push_notify", lambda t, x, sid=None: sent.append(("phone", t, x, sid)))
        UI._runs_emit({"kind": "finished", "title": "Example run", "text": "Done.", "sid": "chat1"})
        assert sent == [("mac", "Example run", "Done."), ("phone", "Example run", "Done.", "chat1")]

    def test_a_restart_is_silent_and_a_limit_wait_follows_its_switch(self, monkeypatch):
        sent = []
        s = dict(q.DEFAULTS)
        monkeypatch.setattr(q, "S", s)
        monkeypatch.setattr(q, "notify", lambda t, x: sent.append("mac"))
        monkeypatch.setattr(q, "push_notify", lambda t, x, sid=None: sent.append("phone"))
        UI._runs_emit({"kind": "restart", "title": "t", "text": "x"})
        UI._runs_emit({"kind": "limit", "title": "t", "text": "x"})
        assert sent == []
        s["server_runs_notify_limit"] = True
        UI._runs_emit({"kind": "limit", "title": "t", "text": "x"})
        assert sent == ["phone"]

    def test_the_switches_apply_and_an_explicit_decision_wins(self, monkeypatch):
        sent = []
        s = dict(q.DEFAULTS, server_runs_alert_mac=False)
        monkeypatch.setattr(q, "S", s)
        monkeypatch.setattr(q, "notify", lambda t, x: sent.append("mac"))
        monkeypatch.setattr(q, "push_notify", lambda t, x, sid=None: sent.append("phone"))
        UI._runs_emit({"kind": "failed", "title": "t", "text": "x"})
        assert sent == ["phone"]
        sent.clear()
        UI._runs_emit({"kind": "restart", "title": "t", "text": "x", "mac": True, "phone": False})
        assert sent == ["mac"]

    def test_a_sink_that_fails_never_raises(self, monkeypatch):
        monkeypatch.setattr(q, "S", dict(q.DEFAULTS))
        def boom(*a, **k): raise OSError("no")
        monkeypatch.setattr(q, "notify", boom)
        UI._runs_emit({"kind": "finished", "title": "t", "text": "x"})
