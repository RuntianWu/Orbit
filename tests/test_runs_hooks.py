"""Server runs, hooks (docs/UNATTENDED.md 5.10 and 12.3, RR-04 to RR-08, RR-10, RR-11, RR-15, RR-16): what the chat routes, the
sidebar, the restart and recovery checks and the engine do for a chat that belongs to a run. `Runs` is replaced by a stub; chats are
temporary files; no model, ssh or network is used."""
import importlib.machinery, importlib.util, io, json, os, subprocess, sys, threading, time, types

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "bin"))

import runs as RUNS
import ssh_remote


def _load_ui():
    loader = importlib.machinery.SourceFileLoader("orbit_ui_runs_hooks", os.path.join(ROOT, "bin", "orbit-ui"))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


UI = _load_ui()
q = UI.q
RID = "r_0123abcd"
ENDED = "This run has ended. Re-run it, or continue the conversation here from the run's banner."


class StubRuns:
    def __init__(self):
        self.bound_map, self.flags, self.needs = {}, {}, []
        self.notes, self.interrupts, self.stops = [], [], []
        self.note_reply = {"op_id": "o_0123456789", "queued": False, "applied": True, "state": "running"}
        self.note_error = None
        self.lookup_error = None

    def bound(self, sid):
        if self.lookup_error: raise self.lookup_error
        return self.bound_map.get(sid)

    def chat_flags(self): return dict(self.flags)
    def needs_you_sids(self): return list(self.needs)
    def hosts(self): return [{"id": "cluster-a", "label": "Cluster A"}, {"id": "example-host", "label": "Example host"}]

    def note(self, run_id, text, now=False, op_id=None, from_="you", kind=None, app_name="", attachments=()):
        if self.note_error: raise self.note_error
        self.notes.append(dict(run_id=run_id, text=text, now=now, op_id=op_id, from_=from_, kind=kind))
        return dict(self.note_reply)

    def interrupt(self, run_id, op_id=None, by="you"):
        self.interrupts.append(run_id); return {"op_id": "o_0123456789", "queued": False, "applied": True, "state": "running"}

    def stop(self, *a, **k): self.stops.append((a, k))
    def stop_all(self, *a, **k): self.stops.append((a, k))
    def pause(self, *a, **k): self.stops.append((a, k))


@pytest.fixture
def setbox():
    saved = []
    def put(box, val):
        saved.append((box, box[0])); box[0] = val
    yield put
    for box, old in reversed(saved): box[0] = old


@pytest.fixture
def stub(setbox):
    s = StubRuns()
    setbox(UI._RUNS_OBJ, s)
    return s


@pytest.fixture
def sessions(tmp_path, monkeypatch):
    """Chats in a folder of this test's own."""
    d = tmp_path / "sessions"
    d.mkdir()
    monkeypatch.setattr(q, "SESSIONS", str(d))
    return d


@pytest.fixture
def spy_turn(monkeypatch):
    """No engine turn may start: any call fails the test."""
    calls = []
    def never(*a, **k):
        calls.append(a); raise AssertionError("an engine turn was started for a chat that belongs to a run")
    monkeypatch.setattr(UI, "start_turn", never)
    return calls


def run_chat(stub, sessions, state="running", terminal=False, needs_you=False, rid=RID, host="cluster-a", text="Do the task"):
    sid = UI._RunChats().create("⇢ Example run", "/shared/example", "example-host", rid, text)
    stub.bound_map[sid] = {"id": rid, "state": state, "terminal": terminal, "host_id": host, "needs_you": needs_you}
    return sid


def make_call(path, body=None, method="POST", device=None):
    out = types.SimpleNamespace(code=None, body=None)

    class Fake(UI.H):
        def __init__(self):
            self.path = path; self.device = device; self.command = method; self.headers = {}
            self.client_address = ("127.0.0.1", 1); self.wfile = io.BytesIO(); self.close_connection = False
        def _body(self): return body if body is not None else {}
        def _send(self, code, b, ctype="application/json", headers=None):
            out.code = code
            out.body = json.loads(b) if isinstance(b, (str, bytes)) and ctype == "application/json" else b
        def send_response(self, code, *a): out.code = code
        def send_header(self, *a): pass
        def end_headers(self): pass

    h = Fake()
    getattr(h, "_post" if method == "POST" else "_get")(path.split("?")[0])
    return out.code, out.body, h


def events(h):
    return [json.loads(ln[6:]) for ln in h.wfile.getvalue().decode().split("\n\n") if ln.startswith("data: ")]


# ---- RR-04 -------------------------------------------------------------------------------------------------------------------
class TestRR04Chat:
    def test_a_message_becomes_a_note_and_the_stream_says_so(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        code, _, h = make_call("/api/chat", {"sid": sid, "message": "please also check the logs"})
        assert code == 200
        ev = events(h)
        assert [e["k"] for e in ev] == ["queued_message", "done", "end"]
        qm = ev[0]["p"]
        assert qm["why"] == "Sent to the run on Cluster A. It reads it after its current step."
        assert qm["item"]["text"] == "please also check the logs" and qm["item"]["run"] == RID and qm["item"]["id"] == "o_0123456789"
        assert ev[-1]["p"]["queued"] is True and ev[-1]["p"]["run"] == RID
        assert stub.notes == [dict(run_id=RID, text="please also check the logs", now=False, op_id=None, from_="you", kind=None)]
        assert not spy_turn and sid not in UI.STATES          # no engine turn, no State for the chat to answer in

    def test_run_now_interrupts_and_says_so(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        _, _, h = make_call("/api/chat", {"sid": sid, "message": "stop that, do this", "run_now": True})
        assert events(h)[0]["p"]["why"] == "Sent to the run on Cluster A. Interrupting its current step."
        assert stub.notes[-1]["now"] is True

    def test_only_a_true_run_now_counts(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        make_call("/api/chat", {"sid": sid, "message": "hello", "run_now": "yes"})
        assert stub.notes[-1]["now"] is False

    def test_a_terminal_run_answers_with_the_error_event_and_sends_nothing(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions, state="completed", terminal=True)
        _, _, h = make_call("/api/chat", {"sid": sid, "message": "one more thing"})
        ev = events(h)
        assert ev[0] == {"k": "error", "p": ENDED}
        assert ev[-1]["k"] == "end" and not stub.notes and not spy_turn

    def test_offline_the_note_is_saved_and_the_text_says_so(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        stub.note_reply = {"op_id": "o_1111111111", "queued": True, "applied": False, "state": "running"}
        _, _, h = make_call("/api/chat", {"sid": sid, "message": "when you can"})
        ev = events(h)
        assert ev[0]["k"] == "queued_message" and ev[0]["p"]["why"] == "Saved. Will send when Orbit can reach Cluster A."
        assert ev[0]["p"]["item"]["queued"] is True and ev[0]["p"]["item"]["applied"] is False

    def test_the_run_ending_between_the_lookup_and_the_send_gives_the_ended_text(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        stub.note_error = RUNS.RunError("bad_state", "the run has ended")
        _, _, h = make_call("/api/chat", {"sid": sid, "message": "late"})
        assert events(h)[0] == {"k": "error", "p": ENDED}

    def test_an_empty_message_sends_nothing(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        _, _, h = make_call("/api/chat", {"sid": sid, "message": "   "})
        assert events(h)[0]["k"] == "error" and not stub.notes

    def test_a_chat_that_says_run_but_cannot_be_looked_up_is_refused_not_answered(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        stub.lookup_error = RuntimeError("ledger unreadable")
        _, _, h = make_call("/api/chat", {"sid": sid, "message": "hello"})
        ev = events(h)
        assert ev[0]["k"] == "error" and "not available" in ev[0]["p"] and not stub.notes and not spy_turn

    def test_without_runs_built_the_same(self, sessions, spy_turn, setbox):
        setbox(UI._RUNS_OBJ, None); setbox(UI._RUNS_ERR, "x")
        sid = UI._RunChats().create("⇢ Example run", "/shared/example", "example-host", RID, "task")
        _, _, h = make_call("/api/chat", {"sid": sid, "message": "hello"})
        assert events(h)[0]["k"] == "error" and not spy_turn

    def test_an_ordinary_chat_is_not_bound(self, stub, sessions):
        q.session_save("plain-1", [{"role": "user", "content": "hi"}], "A normal chat", {})
        assert UI._run_bound("plain-1") is None and UI._run_bound("no-such-chat") is None and UI._run_bound(None) is None
        assert not UI._is_run_chat("plain-1")

    def test_a_marker_whose_run_is_gone_is_an_ordinary_chat(self, stub, sessions):
        sid = UI._RunChats().create("⇢ Example run", "/shared/example", "example-host", RID, "task")
        assert UI._is_run_chat(sid) and UI._run_bound(sid) is None      # Runs.bound says there is no such run


# ---- RR-05 and RR-06 ---------------------------------------------------------------------------------------------------------
class TestRR05Queue:
    def test_queue_add_goes_to_the_run(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        code, body, _ = make_call("/api/queue", {"sid": sid, "op": "add", "text": "after that, summarise"})
        assert code == 200 and body["ok"] is True and body["run"] == RID and body["queue"] == []
        assert body["why"].startswith("Sent to the run on Cluster A.")
        assert [(n["run_id"], n["text"], n["now"], n["from_"]) for n in stub.notes] == [(RID, "after that, summarise", False, "you")]
        assert sid not in UI.STATES

    def test_the_other_queue_ops_have_nothing_to_do(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        for op in ("get", "clear", "remove", "order", "pause", "resume", "now", "edit", "schedule", "update"):
            code, body, _ = make_call("/api/queue", {"sid": sid, "op": op, "id": "x", "text": "t"})
            assert code == 200 and body["queue"] == [], op
        assert not stub.notes and sid not in UI.STATES

    def test_scheduling_and_files_are_refused_in_plain_words(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        c1, b1, _ = make_call("/api/queue", {"sid": sid, "op": "add", "text": "later", "at": time.time() + 3600})
        c2, b2, _ = make_call("/api/queue", {"sid": sid, "op": "add", "text": "again", "repeat": "daily"})
        c3, b3, _ = make_call("/api/queue", {"sid": sid, "op": "add", "text": "see this", "attachments": [{"name": "a.txt"}]})
        assert (c1, c2, c3) == (400, 400, 400) and "scheduled" in b1["error"] and "Files" in b3["error"] and not stub.notes

    def test_a_terminal_run_is_409(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions, terminal=True, state="failed")
        code, body, _ = make_call("/api/queue", {"sid": sid, "op": "add", "text": "hello"})
        assert code == 409 and body["error"] == ENDED and not stub.notes


class TestRR05Interject:
    def test_interject_is_a_note_with_now(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        code, body, _ = make_call("/api/interject", {"sid": sid, "message": "change of plan"})
        assert code == 200 and body["ok"] is True and body["run"] == RID and body["queued"] == 1
        assert body["why"] == "Sent to the run on Cluster A. Interrupting its current step."
        assert stub.notes == [dict(run_id=RID, text="change of plan", now=True, op_id=None, from_="you", kind=None)]

    def test_interject_into_an_ended_run(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions, terminal=True, state="stopped")
        code, body, _ = make_call("/api/interject", {"sid": sid, "message": "hello"})
        assert code == 409 and body["ok"] is False and body["error"] == ENDED

    def test_an_empty_note_is_still_400(self, stub, sessions, spy_turn):
        sid = run_chat(stub, sessions)
        code, body, _ = make_call("/api/interject", {"sid": sid, "message": " "})
        assert code == 400 and not stub.notes

    def test_an_ordinary_chat_that_is_not_answering_is_unchanged(self, stub, sessions):
        q.session_save("plain-2", [{"role": "user", "content": "hi"}], "A normal chat", {})
        code, body, _ = make_call("/api/interject", {"sid": "plain-2", "message": "hello"})
        assert code == 200 and body == {"ok": False, "running": False} and not stub.notes


class TestRR06Cancel:
    def test_stop_in_a_run_chat_interrupts_the_turn_and_never_stops_the_run(self, stub, sessions):
        sid = run_chat(stub, sessions)
        code, body, _ = make_call("/api/cancel", {"sid": sid})
        assert code == 200 and body == {"ok": True, "sid": sid, "run": RID, "interrupted": True}
        assert stub.interrupts == [RID] and stub.stops == []

    def test_a_chats_only_device_may_press_stop(self, stub, sessions, monkeypatch):
        monkeypatch.setattr(UI.REMOTE, "device_scope", lambda root, did: "chat")
        sid = run_chat(stub, sessions)
        h = UI.H.__new__(UI.H); h.device, h.path, h.command = "d_chat", "/api/cancel", "POST"
        assert h._scope_ok() is True                                       # the route is open to a chats-only device
        code, body, _ = make_call("/api/cancel", {"sid": sid}, device="d_chat")
        assert code == 200 and stub.interrupts == [RID] and stub.stops == []

    def test_the_run_having_ended_is_a_409(self, stub, sessions):
        sid = run_chat(stub, sessions)
        stub.interrupt = lambda *a, **k: (_ for _ in ()).throw(RUNS.RunError("bad_state", "no"))
        code, body, _ = make_call("/api/cancel", {"sid": sid})
        assert code == 409 and body["error"] == ENDED

    def test_an_ordinary_chat_that_is_not_answering_is_still_404(self, stub, sessions):
        q.session_save("plain-3", [{"role": "user", "content": "hi"}], "A normal chat", {})
        code, body, _ = make_call("/api/cancel", {"sid": "plain-3"})
        assert code == 404 and not stub.interrupts


# ---- RR-07 -------------------------------------------------------------------------------------------------------------------
class TestRR07StampAndRunning:
    def test_stamp_says_not_running_and_adds_the_run(self, stub, sessions):
        sid = run_chat(stub, sessions, needs_you=True)
        stub.flags[sid] = {"run": RID, "state": "needs_you", "needs_you": True}
        code, body, _ = make_call(f"/api/stamp/{sid}", method="GET")
        assert code == 200
        assert body["running"] is False and body["run"] == {"id": RID, "state": "needs_you", "needs_you": True}
        assert body["n"] == 1 and body["mtime"] == pytest.approx(os.path.getmtime(q.session_path(sid)), abs=1)
        assert body["sid"] == sid

    def test_stamp_is_not_running_even_if_something_holds_the_chats_lock(self, stub, sessions):
        sid = run_chat(stub, sessions)
        st = UI.State(); st.sid = sid; st.msgs = q.session_load(sid)[0]
        UI.STATES[sid] = st
        st.lock.acquire()
        try:
            _, body, _ = make_call(f"/api/stamp/{sid}", method="GET")
        finally:
            st.lock.release(); UI.STATES.pop(sid, None)
        assert body["running"] is False and body["run"]["id"] == RID

    def test_stamp_of_an_ordinary_chat_has_no_run(self, stub, sessions):
        q.session_save("plain-4", [{"role": "user", "content": "hi"}], "A normal chat", {})
        _, body, _ = make_call("/api/stamp/plain-4", method="GET")
        assert body["running"] is False and "run" not in body

    def test_running_leaves_run_chats_out_and_lists_parked_ones_as_waiting(self, stub, sessions):
        a = run_chat(stub, sessions, needs_you=True)
        b = run_chat(stub, sessions, rid="r_89abcdef")
        stub.flags = {a: {"run": RID, "state": "needs_you", "needs_you": True}, b: {"run": "r_89abcdef", "state": "running", "needs_you": False}}
        stub.needs = [a]
        plain = UI.State(); plain.sid = "plain-5"
        UI.STATES["plain-5"] = plain
        for sid in (a, b):                          # even a lock held on a run chat does not make it "answering"
            st = UI.State(); st.sid = sid; UI.STATES[sid] = st; st.lock.acquire()
        plain.lock.acquire()
        try:
            code, body, _ = make_call("/api/running", method="GET")
        finally:
            for sid in (a, b, "plain-5"):
                st = UI.STATES.pop(sid, None)
                if st is not None and st.lock.locked(): st.lock.release()
        assert code == 200
        assert body["running"] == ["plain-5"]
        assert body["waiting"] == [a]
        assert body["runs"] == {a: {"id": RID, "state": "needs_you", "needs_you": True},
                                b: {"id": "r_89abcdef", "state": "running", "needs_you": False}}

    def test_running_without_runs_has_an_empty_map(self, sessions, setbox):
        setbox(UI._RUNS_OBJ, None)
        code, body, _ = make_call("/api/running", method="GET")
        assert code == 200 and body["runs"] == {} and isinstance(body["running"], list)

    def test_post_running_filters_the_same_way(self, stub, sessions):
        a = run_chat(stub, sessions)
        stub.flags = {a: {"run": RID, "state": "running", "needs_you": False}}
        st = UI.State(); st.sid = a; UI.STATES[a] = st; st.lock.acquire()
        try:
            code, body, _ = make_call("/api/running", {})
        finally:
            UI.STATES.pop(a, None); st.lock.release()
        assert a not in body["running"] and body["runs"][a]["id"] == RID


# ---- RR-08 -------------------------------------------------------------------------------------------------------------------
class TestRR08Rows:
    @pytest.fixture(autouse=True)
    def _isolated_rows(self, monkeypatch, tmp_path):
        monkeypatch.setattr(q, "_sess_index_path", lambda: str(tmp_path / "index.json"))
        monkeypatch.setattr(q, "_SESS_ROWS", {})
        monkeypatch.setattr(q, "seen_load", lambda: {})
        monkeypatch.setitem(q._SESS_INDEX, "loaded", True)
        monkeypatch.setitem(q._SESS_CACHE, "key", None)

    def test_rows_carry_the_run_and_its_state(self, stub, sessions):
        sid = run_chat(stub, sessions)
        q.session_save("plain-6", [{"role": "user", "content": "hi"}], "A normal chat", {})
        UI._RunChats().set_extra(sid, run_state="running")
        rows = {r["id"]: r for r in q._session_list_before_engine()}
        assert rows[sid]["run"] == RID and rows[sid]["run_state"] == "running" and rows[sid]["host"] == "example-host"
        assert rows["plain-6"]["run"] is None and rows["plain-6"]["run_state"] is None
        assert rows[sid]["title"] == "⇢ Example run"

    def test_a_state_change_changes_the_row_so_the_sidebar_repaints(self, stub, sessions):
        sid = run_chat(stub, sessions)
        UI._RunChats().set_extra(sid, run_state="running")
        a = {r["id"]: r for r in q._session_list_before_engine()}[sid]
        time.sleep(0.02)
        UI._RunChats().set_extra(sid, run_state="needs_you")
        b = {r["id"]: r for r in q._session_list_before_engine()}[sid]
        assert (a["run_state"], b["run_state"]) == ("running", "needs_you")


# ---- RR-10 -------------------------------------------------------------------------------------------------------------------
class TestRR10Recovery:
    def test_recover_never_touches_a_chat_with_a_run(self, sessions, monkeypatch):
        jobs, notes = [], []
        monkeypatch.setattr(q, "sched_load", lambda: {"jobs": []})
        monkeypatch.setattr(q, "sched_save", lambda cfg: jobs.extend(cfg.get("jobs", [])))
        monkeypatch.setattr(q, "notify", lambda *a, **k: notes.append(a))
        now = time.time()
        q.session_save("run-chat", [{"role": "user", "content": "task"}, {"role": "assistant", "content": "x",
                       "tool_calls": [{"id": "t1", "function": {"name": "f"}}]}], "⇢ Example run",
                       {"run": RID, "host": "example-host", "cwd": "/shared/example", "running_since": now - 30})
        q.session_save("plain-chat", [{"role": "user", "content": "task"}], "A normal chat", {"running_since": now - 30})
        before = open(q.session_path("run-chat"), "rb").read()
        got = q.recover_interrupted_sessions(now)
        assert [sid for sid, _ in got] == ["plain-chat"]                       # the control chat is still recovered
        assert open(q.session_path("run-chat"), "rb").read() == before         # the run chat is byte for byte as it was
        assert [j["sid"] for j in jobs] == ["plain-chat"]

    def test_restart_blockers_exclude_a_run_chat(self, stub, sessions):
        sid = run_chat(stub, sessions)
        q.session_save("plain-7", [{"role": "user", "content": "hi"}], "A normal chat", {})
        held = []
        for s_ in (sid, "plain-7"):
            st = UI.State(); st.sid = s_; UI.STATES[s_] = st; st.lock.acquire(); held.append((s_, st))
        try:
            blockers = UI.restart_blockers()
        finally:
            for s_, st in held: UI.STATES.pop(s_, None); st.lock.release()
        assert "plain-7" in blockers and sid not in blockers

    def test_a_running_background_task_of_a_run_chat_blocks_no_restart(self, stub, sessions, monkeypatch):
        sid = run_chat(stub, sessions)
        q.session_save("plain-8", [{"role": "user", "content": "hi"}], "A normal chat", {})
        now = time.time()
        for s_ in (sid, "plain-8"):
            q.CE.BG_TASKS[s_] = {"t1": {"id": "t1", "kind": "task", "description": "", "status": "running", "since": now, "ended": None, "seen": now}}
        try:
            blockers = UI.restart_blockers()
        finally:
            for s_ in (sid, "plain-8"): q.CE.BG_TASKS.pop(s_, None)
        assert "plain-8" in blockers and sid not in blockers

    def test_reconcile_does_not_mark_a_run_chats_tasks_stopped(self, stub, sessions):
        sid = run_chat(stub, sessions)
        q.session_save("plain-9", [{"role": "user", "content": "hi"}], "A normal chat", {})
        old = time.time() - 3600
        for s_ in (sid, "plain-9"):
            q.CE.BG_TASKS[s_] = {"t1": {"id": "t1", "kind": "task", "description": "", "status": "running", "since": old, "ended": None, "seen": old}}
        try:
            q.CE._reconcile_tasks()
            assert q.CE.BG_TASKS[sid]["t1"]["status"] == "running" and not q.CE.BG_TASKS[sid]["t1"].get("ended")
            assert q.CE.BG_TASKS["plain-9"]["t1"]["status"] == "stopped"           # an ordinary chat's orphaned task is still written off
            assert q.CE.bg_running(sid) is False
            assert q.CE._claude_alive(sid) is True and q.CE._claude_alive("plain-9") is False
        finally:
            for s_ in (sid, "plain-9"): q.CE.BG_TASKS.pop(s_, None)

    def test_reap_live_leaves_a_run_chats_session_alone(self, stub, sessions, monkeypatch):
        sid = run_chat(stub, sessions)
        closed = []
        monkeypatch.setattr(q.CE, "close_live", lambda s=None, why="": closed.append(s))
        monkeypatch.setattr(q.CE, "watch_live", lambda: None)
        dead = types.SimpleNamespace(poll=lambda: 1)
        monkeypatch.setitem(q.CE.LIVE, sid, {"proc": dead, "lines": [], "host": None, "used": 0})
        monkeypatch.setitem(q.CE.LIVE, "plain-10", {"proc": dead, "lines": [], "host": None, "used": 0})
        try:
            q.CE.reap_live()
        finally:
            q.CE.LIVE.pop(sid, None); q.CE.LIVE.pop("plain-10", None)
        assert closed == ["plain-10"]

    def test_the_chat_sync_from_a_terminal_session_skips_a_run_chat(self, stub, sessions, monkeypatch):
        sid = run_chat(stub, sessions)
        seen = []
        monkeypatch.setattr(q.CE, "sync_session", lambda s: seen.append(s) or False)
        UI._claude_sync(sid)
        UI._claude_sync("plain-11")
        assert seen == ["plain-11"]


# ---- RR-11 -------------------------------------------------------------------------------------------------------------------
class TestRR11DeleteArchive:
    def test_deleting_a_live_runs_chat_is_409(self, stub, sessions):
        sid = run_chat(stub, sessions)
        code, body, _ = make_call("/api/delete", {"id": sid})
        assert code == 409 and body["code"] == "run_live" and body["run"] == RID and "Stop the run first" in body["error"]
        assert os.path.exists(q.session_path(sid))

    def test_archiving_it_is_409_but_pinning_and_unarchiving_are_fine(self, stub, sessions):
        sid = run_chat(stub, sessions)
        code, body, _ = make_call("/api/session/flag", {"id": sid, "archived": True})
        assert code == 409 and body["code"] == "run_live" and body["run"] == RID
        assert not q.chat_fields(sid).get("archived")
        c2, _, _ = make_call("/api/session/flag", {"id": sid, "pinned": True})
        c3, _, _ = make_call("/api/session/flag", {"id": sid, "archived": False})
        assert (c2, c3) == (200, 200) and q.chat_fields(sid).get("pinned") is True

    def test_after_the_run_ends_both_work(self, stub, sessions):
        sid = run_chat(stub, sessions, state="completed", terminal=True)
        c1, _, _ = make_call("/api/session/flag", {"id": sid, "archived": True})
        assert c1 == 200 and q.chat_fields(sid).get("archived") is True
        c2, b2, _ = make_call("/api/delete", {"id": sid})
        assert c2 == 200 and not os.path.exists(q.session_path(sid))

    def test_a_chat_that_cannot_be_looked_up_is_not_deleted(self, stub, sessions):
        sid = run_chat(stub, sessions)
        stub.lookup_error = RuntimeError("ledger unreadable")
        code, body, _ = make_call("/api/delete", {"id": sid})
        assert code == 409 and body["code"] == "run_live" and os.path.exists(q.session_path(sid))

    def test_an_ordinary_chat_is_deleted_as_before(self, stub, sessions):
        q.session_save("plain-12", [{"role": "user", "content": "hi"}], "A normal chat", {})
        code, body, _ = make_call("/api/delete", {"id": "plain-12"})
        assert code == 200 and body["ok"] is True


# ---- RR-15 -------------------------------------------------------------------------------------------------------------------
SESSION = "0a1b2c3d-4e5f-6789-abcd-ef0123456789"


class TestRR15SessionHolders:
    def _holders(self, tmp_path, monkeypatch, listing):
        table = tmp_path / "ps.txt"
        table.write_text(listing)
        seen = []
        def run_here(host, cmd, timeout=60, **kw):
            seen.append(cmd)
            script = f'ps() {{ cat "{table}"; }}\n{cmd}'
            p = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30)
            return p.returncode, p.stdout, p.stderr
        monkeypatch.setattr(ssh_remote, "run", run_here)
        return ssh_remote.session_holders("example-host", SESSION), seen

    def test_both_forms_of_both_flags_match_and_a_longer_id_does_not(self, tmp_path, monkeypatch):
        listing = "\n".join([
            f"  1001   5000 /usr/bin/claude --output-format stream-json --resume={SESSION} --verbose",
            f"  1002     60 /usr/bin/claude --resume {SESSION} --output-format stream-json",
            f"  1003     70 /usr/bin/claude --session-id={SESSION}",
            f"  1004     80 /usr/bin/claude -p --session-id {SESSION} --model m",
            f"  1005     90 /usr/bin/claude --resume {SESSION}",                      # ends the line
            f"  1006     10 /usr/bin/claude --resume {SESSION}ffff --x",                 # a longer id that starts the same
            f"  1007     10 /usr/bin/claude --resume 99999999-aaaa-bbbb-cccc-dddddddddddd",
            f"  1008     10 grep -E --resume {SESSION}",
            f"  1009     10 /usr/bin/claude --other {SESSION}",
            ""])
        got, seen = self._holders(tmp_path, monkeypatch, listing)
        assert got == [(1001, 5000), (1002, 60), (1003, 70), (1004, 80), (1005, 90)]
        assert len(seen) == 1 and SESSION in seen[0]

    def test_an_invalid_host_or_session_asks_nobody(self, monkeypatch):
        monkeypatch.setattr(ssh_remote, "run", lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not run")))
        assert ssh_remote.session_holders("bad host", SESSION) == []
        assert ssh_remote.session_holders("example-host", "x; rm -rf /") == []
        assert ssh_remote.session_holders("example-host", "") == []

    def test_nothing_running_is_an_empty_list(self, tmp_path, monkeypatch):
        got, _ = self._holders(tmp_path, monkeypatch, f"  5   5 /usr/bin/vim notes.txt\n")
        assert got == []


# ---- RR-16 -------------------------------------------------------------------------------------------------------------------
class TestRR16ChatStore:
    def test_create_writes_the_extras_and_never_running_since(self, sessions):
        store = UI._RunChats()
        sid = store.create("⇢ Example run", "/shared/example", "example-host", RID, "Do the task")
        raw = json.load(open(q.session_path(sid)))
        assert raw["run"] == RID and raw["host"] == "example-host" and raw["cwd"] == "/shared/example" and raw["title"] == "⇢ Example run"
        assert "running_since" not in raw and raw["title_auto"] is False
        assert [(m["role"], m["content"]) for m in raw["messages"]] == [("user", "Do the task")] and raw["messages"][0]["run_pending"] is True
        assert store.exists(sid) and not store.exists("no-such-chat") and store.title(sid) == "⇢ Example run"
        assert store.load(sid) == raw["messages"] and store.load("no-such-chat") == []

    def test_create_without_text_starts_empty(self, sessions):
        sid = UI._RunChats().create("⇢ x", "/shared/example", "example-host", RID)
        assert q.session_load(sid)[0] == []

    def test_save_keeps_the_title_and_every_extra_and_never_sets_running_since(self, sessions):
        store = UI._RunChats()
        sid = store.create("⇢ Example run", "/shared/example", "example-host", RID, "Do the task")
        q.session_meta(sid, pinned=True, tags=["a"], project="p1", run_state="running", running_since=123.0)
        msgs = [{"role": "user", "content": "Do the task"}, {"role": "assistant", "content": "Done.", "claude_uuid": "u1"}]
        store.save(sid, msgs)
        raw = json.load(open(q.session_path(sid)))
        assert raw["messages"] == msgs and raw["title"] == "⇢ Example run"
        assert (raw["run"], raw["host"], raw["cwd"]) == (RID, "example-host", "/shared/example")
        assert raw["pinned"] is True and raw["tags"] == ["a"] and raw["project"] == "p1" and raw["run_state"] == "running"
        assert "running_since" not in raw                               # even one that was there is not carried forward

    def test_save_updates_a_state_that_has_the_chat_open_unless_it_is_answering(self, sessions):
        store = UI._RunChats()
        sid = store.create("⇢ Example run", "/shared/example", "example-host", RID, "Do the task")
        st = UI.State(); st.sid = sid; st.msgs = [{"role": "user", "content": "Do the task"}]
        UI.STATES[sid] = st
        try:
            store.save(sid, [{"role": "user", "content": "Do the task"}, {"role": "assistant", "content": "ok"}])
            assert len(st.msgs) == 2
            st.lock.acquire()
            try:
                store.save(sid, [{"role": "user", "content": "x"}])
                assert len(st.msgs) == 2                                # an answering chat's memory is its own
            finally:
                st.lock.release()
        finally:
            UI.STATES.pop(sid, None)

    def test_set_extra_merges_without_touching_the_messages(self, sessions):
        store = UI._RunChats()
        sid = store.create("⇢ Example run", "/shared/example", "example-host", RID, "Do the task")
        store.set_extra(sid, run_state="needs_you", running_since=5)
        raw = json.load(open(q.session_path(sid)))
        assert raw["run_state"] == "needs_you" and "running_since" not in raw and raw["run"] == RID and len(raw["messages"]) == 1

    def test_a_new_chat_of_each_run_is_its_own_file(self, sessions):
        store = UI._RunChats()
        a = store.create("⇢ a", "/shared/example", "example-host", "r_aaaaaaaa", "t")
        b = store.create("⇢ b", "/shared/example", "example-host", "r_bbbbbbbb", "t")
        assert a != b and q.chat_fields(a)["run"] == "r_aaaaaaaa" and q.chat_fields(b)["run"] == "r_bbbbbbbb"


class TestEngineAdapter:
    def test_is_busy_and_interrupt_follow_the_chats_state(self, sessions):
        eng = UI._RunEngine()
        st = UI.State(); st.sid = "plain-13"
        UI.STATES["plain-13"] = st
        try:
            assert eng.is_busy("plain-13") is False and eng.is_busy("nope") is False
            st.lock.acquire()
            try:
                assert eng.is_busy("plain-13") is True
                eng.interrupt("plain-13")
                assert st.cancel.is_set()
            finally:
                st.lock.release()
        finally:
            UI.STATES.pop("plain-13", None)

    def test_handoff_text_is_the_last_six_messages_for_a_chat_that_is_not_claude(self, sessions):
        msgs = [{"role": "user" if i % 2 == 0 else "assistant", "content": f"message {i}"} for i in range(10)]
        q.session_save("plain-14", msgs, "A normal chat", {})
        text = UI._RunEngine().handoff_text("plain-14")
        lines = text.splitlines()
        assert len(lines) == 6 and lines[0] == "You: message 4" and lines[-1] == "Assistant: message 9"

    def test_remote_transcript_is_empty_for_a_chat_that_is_not_remote(self, sessions):
        q.session_save("plain-15", [{"role": "user", "content": "hi"}], "A normal chat", {})
        assert UI._RunEngine().remote_transcript("plain-15") == {}

    def test_remote_transcript_names_the_file_on_the_host(self, sessions):
        marker = {"claude": {"session": SESSION, "cwd": "/shared/example/work", "host": "example-host"}}
        q.session_save("plain-16", [{"role": "user", "content": "hi"}, dict({"role": "assistant", "content": "ok"}, **marker)], "A remote chat", {})
        got = UI._RunEngine().remote_transcript("plain-16")
        assert got["session_id"] == SESSION and got["host_ssh"] == "example-host" and got["cwd"] == "/shared/example/work"
        assert got["host_path"].startswith("~/.claude/projects/") and got["host_path"].endswith(f"{SESSION}.jsonl")

    def test_session_holders_goes_to_ssh_remote(self, monkeypatch):
        monkeypatch.setattr(ssh_remote, "session_holders", lambda host, session: [(1, 2)] if (host, session) == ("example-host", SESSION) else [])
        assert UI._RunEngine().session_holders("example-host", SESSION) == [(1, 2)]


class TestTheDoorRefusesRunChats:
    def test_the_helper_door_does_not_list_read_or_write_a_run_chat(self, stub, sessions, monkeypatch):
        sid = run_chat(stub, sessions)
        q.session_save("plain-17", [{"role": "user", "content": "hi"}], "A normal chat", {})
        be = UI._ScienceBackend()
        ids = [r["id"] for r in be.chats("", "", 50, True)]
        assert sid not in ids and "plain-17" in ids
        for call in (lambda: be.chat_info(sid), lambda: be.chat_messages(sid, 5), lambda: be.act("chat_send", {"sid": sid, "text": "hi"}, "An App")):
            with pytest.raises(UI.SBR.BridgeError) as e:
                call()
            assert str(e.value) == "that chat is an unattended run; use orbit_run_send (only the app that started it may)."

    def test_orbits_own_chat_tools_cannot_write_to_a_run_chat(self, stub, sessions):
        sid = run_chat(stub, sessions)
        out = UI.CHATS.send(None, [], sid, "hello")
        assert out.startswith("Error:") and "server run" in out and not stub.notes and sid not in UI.STATES
