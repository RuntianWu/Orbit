"""RN-F: errors inside Claude (docs/UNATTENDED.md 4.6.7, 4.6.10, 4.3.1, 12.1 RN-F01..F12).

Authentication, the context ladder, crash loops and their budgets, hangs, out-of-memory, an unsupported node, a full
disk, soft errors and Claude's own budget flags, all against the fake Claude."""
import json
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER, PushSink  # noqa: E402,F401

AUTH_ERR = {"api_error": {"slug": "authentication_failed", "status": 401, "text": "Please run /login"}}
TOO_LONG = {"api_error": {"slug": "invalid_request", "status": 400, "text": "Prompt is too long",
                          "terminal_reason": "prompt_too_long"}}
REFILL = {"api_error": {"slug": "invalid_request", "status": 400, "text": "context refilled instantly",
                        "terminal_reason": "rapid_refill_breaker"}}


def tids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


def spawn(rh, turns, mode="interactive", start=True, rid=None, **over):
    rid = rid or rh.new_id()
    rh.scenario(turns=turns)
    over.setdefault("duration_s", 86400 * 30)              # the scaled clock must not end the run before the scenario does
    rh.create(rid, mode=mode, prompt="work", **over)
    if start:
        rh.start(rid)
    return rid


def alive(pid):
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    import subprocess
    out = subprocess.check_output(["ps", "-o", "stat=", "-p", str(pid)]).decode().strip()
    return bool(out) and not out.startswith("Z")


def sj(rh, rid):
    """state.json (the summary of `status` leaves the budget counters out)."""
    return json.load(open(os.path.join(rh.rundir(rid), "state.json")))


def login_file(rh):
    return os.path.join(rh.home, "claude", "fake_login")


def log_in(rh, yes=True):
    os.makedirs(os.path.dirname(login_file(rh)), exist_ok=True)
    if yes:
        open(login_file(rh), "w").write("1")
    elif os.path.exists(login_file(rh)):
        os.unlink(login_file(rh))


def sessions(rh, rid):
    return json.load(open(os.path.join(rh.rundir(rid), "sessions.json")))


# ---- RN-F01 -----------------------------------------------------------------------------------------------------------------

@covers("T17", "T39")
def test_f01_authentication_failed_stops_everything_and_pushes(rh):
    sink = PushSink()
    try:
        rh.cli("secret", "set", "ntfy_url", stdin=sink.url)
        rh.env.pop("FAKE_LOGGED_IN")
        log_in(rh)
        rid = spawn(rh, [[{"say": "a"}, AUTH_ERR], [{"say": "signed in again"}]], label="night run",
                    notify={"ntfy": True, "private": True, "on": ["needs_login"]})
        st = rh.wait_state(rid, "needs_login", 30)
        log_in(rh, False)                                       # the login really is gone: the poll must not restart anything
        assert "T17" in tids(rh, rid)
        assert st["login"]["logged_in"] is False
        n = [x for x in rh.notices(rid) if x["kind"] == "login"]
        assert len(n) == 1 and n[0]["level"] == "action"
        rh.wait_for(lambda: sink.reqs, 15, "needs_login push", rid)
        assert sink.reqs[0]["body"] == "needs sign-in" and sink.reqs[0]["title"] == "night run"
        frames_before = len(rh.frames())
        time.sleep(8.0)                                         # three poll intervals pass (3 s each on the 0.05 clock)
        assert len(rh.frames()) == frames_before == 1           # zero further API-shaped frames: only the very first prompt
        assert len(rh.starts()) == 1 and rh.status(rid)["state"] == "needs_login"
        assert not [t for t in tids(rh, rid) if t in ("T18", "T11")]
        # the person signs in: the run resumes by itself, with the crash-resume prompt
        log_in(rh)
        rh.wait_state(rid, "idle", 40)
        assert "T39" in tids(rh, rid) and len(rh.starts()) == 2
        assert "--resume" in rh.starts()[1]["argv"]
        assert rh.status(rid)["login"]["logged_in"] is True
        rh.check_invariants(rid)
        rh.cli("stop", rid, "--wait", 20)
    finally:
        sink.close()


def test_f01b_the_other_ways_to_say_not_logged_in(rh):
    for text, status in (("Not logged in · Please run /login", None), ("OAuth session expired", None),
                         ("Failed to authenticate. API Error: 401", 401)):
        rh.reset_fake()
        rh.env.pop("FAKE_LOGGED_IN", None)
        log_in(rh)                                               # signed in at the start; the "model" signs itself out
        rid = spawn(rh, [[{"say": "a"}, {"exec": {"argv": ["rm", "-f", login_file(rh)]}},
                          {"api_error": {"slug": "unknown", "status": status, "text": text}}]])
        rh.wait_state(rid, "needs_login", 30)
        assert len(rh.frames()) == 1 and len(rh.starts()) == 1
        rh.cli("stop", rid, "--wait", 20)
        rh.wait_terminal(rid)
        rh.check_invariants(rid)


# ---- RN-F02 -----------------------------------------------------------------------------------------------------------------

def test_f02_login_polls_start_at_a_minute_and_stretch_to_ten_after_flaps(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"                  # 60 s -> 1.2 s, 10 min -> 12 s
    rh.env.pop("FAKE_LOGGED_IN")
    log_in(rh)                                                  # `auth status` says yes every time, the turn says no every time
    rid = spawn(rh, [[{"say": "a"}, AUTH_ERR]])
    rh.wait_for(lambda: len(rh.starts()) >= 5, 90, "five starts (four flaps)", rid)
    ts = [s["ts"] for s in rh.starts()[:5]]
    gaps = [b - a for a, b in zip(ts, ts[1:])]
    assert all(0.8 <= g <= 6.0 for g in gaps[:3]), gaps          # the first three waits are the short poll
    assert gaps[3] >= 9.0, gaps                                  # after three flaps: the long poll
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid, 30)
    ids = tids(rh, rid)
    assert ids.count("T17") >= 4 and ids.count("T39") >= 3


# ---- login expiry (4.6.3): refused at create, flagged a day before, noticed when it passes --------------------------------------

def test_f02b_create_refuses_a_run_that_outlasts_the_login_unless_allowed(rh):
    rh.env["FAKE_LOGIN_EXPIRES"] = str(time.time() + 600)                    # the login ends in ten minutes
    rid = rh.new_id()
    env = rh.cli("create", "--run-id", rid, stdin=rh.spec(rid, duration_s=3600))
    assert env["_rc"] == 7 and env["error"]["code"] == "needs_login"
    assert not os.path.exists(rh.rundir(rid))                                  # nothing was created
    ok = rh.cli("create", "--run-id", rid, stdin=rh.spec(rid, duration_s=3600, claude={"allow_expiring_login": True}))
    assert ok["ok"] and ok["data"]["created"] is True
    rid2 = rh.new_id()
    assert rh.cli("create", "--run-id", rid2, stdin=rh.spec(rid2, duration_s=300))["ok"]       # it fits
    rh.env["FAKE_LOGIN_EXPIRES"] = str(time.time() + 30 * 86400)
    rid3 = rh.new_id()
    assert rh.cli("create", "--run-id", rid3, stdin=rh.spec(rid3, duration_s=86400))["ok"]
    for fmt in ("ms", "s"):                                                    # the other shapes a login expiry may take
        rh.env["FAKE_LOGIN_EXPIRES"] = str(time.time() + 600)
        rh.env["FAKE_LOGIN_EXPIRES_FMT"] = fmt
        rid4 = rh.new_id()
        assert rh.cli("create", "--run-id", rid4, stdin=rh.spec(rid4, duration_s=3600))["_rc"] == 7
    rh.env["FAKE_LOGIN_EXPIRES_FMT"] = "iso"
    rh.env.pop("FAKE_LOGGED_IN")
    rid5 = rh.new_id()                                                         # not signed in at all: the supervisor deals with that
    assert rh.cli("create", "--run-id", rid5, stdin=rh.spec(rid5, duration_s=3600))["ok"]
    rh.env["FAKE_LOGGED_IN"] = "1"
    rid6 = rh.new_id()                                                         # a token login has no such expiry
    assert rh.cli("create", "--run-id", rid6, stdin=rh.spec(rid6, duration_s=3600, claude={"auth": "token"}))["ok"]


def test_f02c_the_summary_flags_a_login_that_ends_within_a_day(rh):
    rh.env["FAKE_LOGIN_EXPIRES"] = str(time.time() + 1800)                     # 30 min left; a day on the 0.05 clock is 72 min
    rid = spawn(rh, [[{"say": "up"}]], claude={"allow_expiring_login": True})
    st = rh.wait_state(rid, "idle", 30)
    assert any(a["kind"] == "login_expires_soon" for a in st["attention"])
    assert st["login"]["logged_in"] is True and abs(st["login"]["expires_at"] - (time.time() + 1800)) < 60
    assert [n for n in rh.notices(rid) if n["data"].get("flag") == "login_expires_soon"]
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    rh.reset_fake()
    rh.env["FAKE_LOGIN_EXPIRES"] = str(time.time() + 30 * 86400)
    rid2 = spawn(rh, [[{"say": "up"}]], claude={"allow_expiring_login": True})
    st2 = rh.wait_state(rid2, "idle", 30)
    assert not any(a["kind"] == "login_expires_soon" for a in st2["attention"])
    rh.cli("stop", rid2, "--wait", 20)


def test_f02d_an_idle_run_notices_the_moment_its_login_expires(rh):
    rh.env.pop("FAKE_LOGGED_IN")
    log_in(rh)
    rh.env["FAKE_LOGIN_EXPIRES"] = str(time.time() + 3)                        # the login ends in 3 s
    rid = spawn(rh, [[{"say": "up"}]], claude={"allow_expiring_login": True})
    rh.wait_state(rid, "idle", 30)
    log_in(rh, False)                                                          # and it really is over
    t0 = time.time()
    st = rh.wait_state(rid, "needs_login", 30)                                 # not after the 10 minutes (30 s here) of the routine check
    assert time.time() - t0 < 25
    assert "T27" in tids(rh, rid) and st["login"]["logged_in"] is False
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)


# ---- RN-F03 / F04: the context ladder ---------------------------------------------------------------------------------------

def test_f03_prompt_too_long_compacts_and_a_second_error_compacts_again(rh):
    rid = spawn(rh, [[{"say": "a"}, TOO_LONG], [{"say": "compact turn"}], [{"say": "fine"}], [{"say": "b"}, TOO_LONG],
                     [{"say": "compact turn"}], [{"say": "fine"}]])
    rh.wait_state(rid, "idle", 30)
    rh.wait_for(lambda: [f for f in rh.frames() if f["text"] == "/compact"], 30, "compact frame", rid)
    f = [f for f in rh.frames() if f["text"] == "/compact"][0]
    assert f["priority"] == "now"                                # a priority-now frame
    rh.wait_state(rid, "idle", 30)
    assert len(sessions(rh, rid)) == 1 and len(rh.starts()) == 1  # compaction worked: no reseed, same Claude
    rh.send(rid, "carry on")                                     # a good turn: the compaction proved itself
    rh.wait_for(lambda: rh.status(rid)["turns"] >= 3, 30, "good turn", rid)
    rh.wait_state(rid, "idle", 30)
    rh.send(rid, "more")                                         # the context fills again
    rh.wait_for(lambda: len([f for f in rh.frames() if f["text"] == "/compact"]) == 2, 40, "second compaction", rid)
    rh.wait_state(rid, "idle", 30)
    assert len(sessions(rh, rid)) == 1 and not [n for n in rh.notices(rid) if n["kind"] == "restart"]
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_f03b_a_compaction_that_fails_ends_in_a_reseed_with_a_new_session(rh):
    rid = rh.new_id()
    notes = os.path.join(rh.rundir(rid), "notes.md")
    rh.env["FAKE_COMPACT_FAILS"] = "1"
    spawn(rh, [[{"say": "step one done"}, {"write": {"path": notes, "text": "NOTES-TAIL-MARK: step one done\n"}}, TOO_LONG],
               [{"say": "back on track"}]], rid=rid, mode="goal",
          policy={"drive": {"goal": "Run the pipeline", "done_criteria": "report.md exists"}})
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "the reseeded Claude", rid)
    rh.wait_state(rid, ("running", "idle"), 30)
    sess = sessions(rh, rid)
    assert len(sess) == 2 and sess[1]["reason"] == "reseed" and sess[0]["ended"] is not None
    assert sess[0]["id"] != sess[1]["id"]
    a1 = rh.starts()[1]["argv"]
    assert a1[a1.index("--session-id") + 1] == sess[1]["id"]    # a fresh session, not a resume
    assert [f for f in rh.frames() if f["text"] == "/compact"]   # the compaction was tried first
    seed = [f for f in rh.frames() if f["text"].startswith("Goal: ")][0]["text"]
    assert "Run the pipeline" in seed and "Done when: report.md exists" in seed and "NOTES-TAIL-MARK" in seed
    assert "You are continuing an earlier session whose context filled up" in seed
    n = [x for x in rh.notices(rid) if x["kind"] == "restart"]
    assert len(n) == 1 and n[0]["data"]["session"] == sess[1]["id"] and n[0]["data"]["reseed"] == 1
    assert rh.status(rid)["session_id"] == sess[1]["id"]
    ids = tids(rh, rid)
    assert "T18" in ids
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_f03c_a_compact_frame_answered_without_compacting_reseeds(rh):
    rh.env["FAKE_COMPACT_NOTHING"] = "1"
    rid = spawn(rh, [[{"say": "a"}, TOO_LONG], [{"say": "ok"}]])
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "reseed", rid)
    assert sessions(rh, rid)[-1]["reason"] == "reseed"
    rh.wait_state(rid, ("running", "idle"), 30)
    rh.cli("stop", rid, "--wait", 20)


@covers("T18")
def test_f04_rapid_refill_reseeds_at_once_and_the_fourth_is_context_exhausted(rh):
    rid = spawn(rh, [[{"say": "a"}, REFILL]])                  # every turn, including each reseeded one, errors again
    st = rh.wait_terminal(rid, 90)
    assert st["state"] == "failed" and st["exit_reason"] == "context_exhausted" and st["finish_reason"] == "context_exhausted"
    sess = sessions(rh, rid)
    assert [s["reason"] for s in sess][1:] == ["reseed"] * 3 and len(sess) == 4      # at most three reseeds
    ids = [s["id"] for s in sess]
    assert len(set(ids)) == 4
    assert not [f for f in rh.frames() if f["text"] == "/compact"]                   # no compaction for the breaker
    assert len([n for n in rh.notices(rid) if n["kind"] == "restart"]) == 3
    assert len(rh.starts()) == 4
    res = json.loads(rh.read(rid, "result.json"))
    assert res["state"] == "failed" and res["exit_reason"] == "context_exhausted" and len(res["sessions"]) == 4
    rh.check_invariants(rid)


# ---- RN-F05 / F06: crashes ---------------------------------------------------------------------------------------------------

@covers("T18", "T23")
def test_f05_crash_loop_backs_off_spends_the_budget_and_writes_failure_json(rh):
    rid = spawn(rh, [[{"say": "about to fall over"}, {"crash": {"exit": 1, "stderr": "boom: something broke"}}]],
                policy={"budgets": {"max_crashes_30m": 2}})
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "failed" and st["exit_reason"] == "crash_loop"
    starts = rh.run_events(rid, "claude_start")
    assert len(starts) == 3                                      # the first start and two restarts, then the budget is spent
    gaps = [b["ts"] - a["ts"] for a, b in zip(starts, starts[1:])]
    assert 0.2 <= gaps[0] <= 2.5 and 1.0 <= gaps[1] <= 4.0 and gaps[1] > gaps[0], gaps   # 10 s then 30 s, x0.8..1.2, on the 0.05 clock
    exits = [e for e in rh.run_events(rid, "claude_exit") if e.get("class") == "crash"]
    assert len(exits) == 3 and all(e["rc"] == 1 for e in exits)
    n = [x for x in rh.notices(rid) if x["kind"] == "restart"]
    assert len(n) == 2 and all("restarting in" in x["text"] for x in n)
    fj = json.load(open(os.path.join(rh.rundir(rid), "failure.json")))
    assert fj["class"] == "crash" and fj["rc"] == 1 and any("boom" in l for l in fj["stderr_tail"])
    assert len(fj["last_events"]) > 3 and len(fj["crash_times"]) == 3
    t = tids(rh, rid)
    assert t.count("T18") == 2 and t[-1] == "T23"
    assert sj(rh, rid)["budgets"]["crashes_30m"] == 3
    rh.check_invariants(rid)


def test_f06_a_crash_is_forgotten_after_thirty_stable_minutes(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.01"                   # the 30 minute window is 18 s here
    crash = [{"say": "x"}, {"crash": {"exit": 1}}]
    rid = spawn(rh, [crash, [{"say": "ok again"}], crash, [{"say": "ok again"}]], policy={"budgets": {"max_crashes_30m": 1}})
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "restart", rid)
    st = rh.wait_state(rid, "idle", 30)
    assert sj(rh, rid)["budgets"]["crashes_30m"] == 1
    time.sleep(19.5)                                             # a stable half hour (scaled)
    rh.wait_for(lambda: sj(rh, rid)["budgets"]["crashes_30m"] == 0, 10, "crash forgotten", rid)    # forgotten
    rh.send(rid, "again")                                        # the second crash: with one allowed, only forgetting saves the run
    rh.wait_for(lambda: len(rh.starts()) >= 3, 30, "second restart", rid)
    st = rh.wait_state(rid, "idle", 30)
    assert st["state"] == "idle" and sj(rh, rid)["budgets"]["crashes_30m"] == 1
    assert "T23" not in tids(rh, rid)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_f06b_without_the_wait_the_same_crashes_end_the_run(rh):
    crash = [{"say": "x"}, {"crash": {"exit": 1}}]
    rid = spawn(rh, [crash], policy={"budgets": {"max_crashes_30m": 1}})
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "failed" and st["exit_reason"] == "crash_loop"


# ---- RN-F07: hangs -----------------------------------------------------------------------------------------------------------

def test_f07_a_silent_claude_with_flat_cpu_is_interrupted_then_terminated_and_restarted(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.01"                   # silence 18 s, flat CPU 6 s, interrupt grace 0.6 s
    rid = spawn(rh, [[{"say": "going quiet"}, {"hang": True}], [{"say": "back"}]])
    rh.wait_for(lambda: rh.run_events(rid, "hang"), 60, "hang detected", rid)
    assert rh.run_events(rid, "hang")[0]["silent_s"] >= 17
    assert [n for n in rh.notices(rid) if n["kind"] == "alert" and n["data"].get("reason") == "hang"]
    ctl = [e for e in rh.controls("control_request") if e["request"].get("subtype") == "interrupt"]
    assert ctl                                                   # it was asked to stop first
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "restart", rid)
    exits = rh.run_events(rid, "claude_exit")
    assert exits[0]["class"] == "killed_by_us"
    st = rh.wait_state(rid, "idle", 40)
    assert sj(rh, rid)["budgets"]["hangs"] == 1 and "--resume" in rh.starts()[1]["argv"]
    assert "T18" in tids(rh, rid)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_f07b_a_long_silent_tool_is_not_a_hang(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.01"                   # 18 s of silence is a hang, 54 s is a hang with a tool running
    rid = spawn(rh, [[{"say": "starting the long step"},
                      {"tool": {"name": "Bash", "input": {"command": "sleep 30"}, "output": "done", "seconds": 30}},
                      {"say": "the long step is over"}]])
    time.sleep(24.0)                                              # well past the plain hang limit
    assert not rh.run_events(rid, "hang") and rh.status(rid)["state"] == "running"
    st = rh.wait_state(rid, "idle", 40)
    assert not rh.run_events(rid, "hang") and len(rh.starts()) == 1
    assert sj(rh, rid)["budgets"]["hangs"] == 0
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-F08: out of memory ---------------------------------------------------------------------------------------------------

def test_f08_oom_twice_warns_and_the_third_is_failed_oom(rh):
    mem = os.path.join(rh.tmp, "memory.events")
    open(mem, "w").write("low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n")
    rh.env["ORBIT_RUNNER_MEMORY_EVENTS"] = mem
    bump = ("import re;p=%r;t=open(p).read();n=int(re.search(r'oom_kill (\\d+)',t).group(1))+1;"
            "open(p,'w').write(re.sub(r'oom_kill \\d+','oom_kill %%d'%%n,t))" % mem)
    die = [{"say": "allocating"}, {"exec": {"argv": ["{python}", "-c", bump]}}, {"crash": {"signal": 9}}]
    rid = spawn(rh, [die])
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "failed" and st["exit_reason"] == "oom"
    classes = [e["class"] for e in rh.run_events(rid, "claude_exit")]
    assert classes == ["oom_killed"] * 3
    warn = [n for n in rh.notices(rid) if n["kind"] == "alert" and n["data"].get("reason") == "oom"]
    assert len(warn) == 1 and "more memory" in warn[0]["text"]                         # after the second one, once
    fj = json.load(open(os.path.join(rh.rundir(rid), "failure.json")))
    assert fj["class"] == "oom_killed" and fj["rc"] == -9
    assert "T23" in tids(rh, rid)
    rh.check_invariants(rid)


def test_f08b_a_kill_without_an_oom_event_is_an_ordinary_crash(rh):
    mem = os.path.join(rh.tmp, "memory.events")
    open(mem, "w").write("oom_kill 0\n")
    rh.env["ORBIT_RUNNER_MEMORY_EVENTS"] = mem
    rid = spawn(rh, [[{"say": "x"}, {"crash": {"signal": 9}}], [{"say": "back"}]])
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "restart", rid)
    rh.wait_state(rid, "idle", 30)
    assert [e["class"] for e in rh.run_events(rid, "claude_exit")][0] == "crash"
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-F09 ------------------------------------------------------------------------------------------------------------------

def test_f09_the_login_node_symptom_is_an_unsupported_node(rh):
    rid = spawn(rh, [[{"say": "x"}, {"crash": {"exit": 1, "stderr": "Bun has crashed: 0xBBADBEEF\n"}}]])
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "failed" and st["exit_reason"] == "unsupported_node"
    assert len(rh.starts()) == 1                                  # not retried
    assert [e["class"] for e in rh.run_events(rid, "claude_exit")] == ["segfault_env"]
    rh.check_invariants(rid)


def test_f09b_the_same_stderr_on_a_later_start_is_an_ordinary_crash(rh):
    rid = spawn(rh, [[{"say": "x"}, {"crash": {"exit": 1, "stderr": "boom"}}],
                     [{"say": "ok"}, {"crash": {"exit": 1, "stderr": "stopped abruptly 0xBBADBEEF"}}], [{"say": "fine"}]])
    rh.wait_for(lambda: len(rh.starts()) >= 3, 60, "third start", rid)
    classes = [e["class"] for e in rh.run_events(rid, "claude_exit")]
    assert classes[:2] == ["crash", "crash"]
    rh.wait_state(rid, "idle", 40)
    rh.cli("stop", rid, "--wait", 20)


def test_f09c_the_supervisor_exits_77_for_an_unsupported_node(rh):
    rid = rh.new_id()
    rh.scenario(turns=[[{"say": "x"}, {"crash": {"exit": 1, "stderr": "0xBBADBEEF"}}]])
    rh.create(rid, mode="interactive", prompt="work")
    p = rh.start(rid)
    assert p.wait(timeout=40) == 77


# ---- RN-F10: a full disk -------------------------------------------------------------------------------------------------------

def test_f10_enospc_frees_the_reserve_and_writes_the_final_state(rh):
    fault = os.path.join(rh.tmp, "disk-room")
    rh.env["ORBIT_RUNNER_FAULT_DISK"] = fault                    # appears when the "disk" fills; holds the bytes still free
    rid = spawn(rh, [[{"say": "working"}]])
    rh.wait_state(rid, "idle", 30)
    reserve = os.path.join(rh.rundir(rid), "reserve.bin")
    assert os.path.getsize(reserve) == 1024 * 1024
    open(fault, "w").write("0")                                   # the disk is full
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "failed" and st["exit_reason"] == "disk_full" and st["finish_reason"] == "disk_full"
    assert not os.path.exists(reserve)                            # freed to make room
    res = json.loads(rh.read(rid, "result.json"))                 # the final state really was written
    assert res["state"] == "failed" and res["exit_reason"] == "disk_full" and res["report_md"]
    assert os.path.exists(os.path.join(rh.rundir(rid), "report.md"))
    cpid = rh.starts()[0]["pid"]
    time.sleep(0.5)
    assert not alive(cpid)                                        # Claude was stopped
    assert [n for n in rh.notices(rid) if n["kind"] == "alert" and n["data"].get("reason") == "disk_full"]
    last = rh.run_events(rid, "state")[-1]
    assert last["to"] == "failed" and last["id"] in ("T23", "T31")
    rh.check_invariants(rid)


def test_f10b_the_cli_reports_a_full_disk_as_exit_8(rh):
    fault = os.path.join(rh.tmp, "disk-room")
    rh.env["ORBIT_RUNNER_FAULT_DISK"] = fault
    open(fault, "w").write("0")
    env = rh.cli("secret", "set", "ntfy_url", stdin="http://127.0.0.1:9/x")
    assert env["_rc"] == 8 and env["error"]["code"] == "disk_full" and env["error"]["retryable"] is True


# ---- RN-F11 / F12 ------------------------------------------------------------------------------------------------------------------

def test_f11_two_soft_errors_in_a_row_raise_stalled_and_stop_driving(rh):
    soft = {"result": {"subtype": "error_during_execution", "is_error": True, "terminal_reason": "model_error"}}
    rid = spawn(rh, [[{"say": "x"}, soft], [{"say": "x"}, soft], [{"say": "fine now"}]])
    rh.wait_for(lambda: any(a["kind"] == "stalled" for a in rh.status(rid)["attention"]), 40, "stalled", rid)
    st = rh.wait_state(rid, "idle", 30)
    assert [f["text"] for f in rh.frames()].count("continue") == 1          # one re-drive after 60 s, not two
    n = [x for x in rh.notices(rid) if x["data"].get("flag") == "stalled"]
    assert len(n) == 1
    count = len(rh.frames())
    time.sleep(5.0)                                                          # two more retry periods
    assert len(rh.frames()) == count and not st["terminal"]                  # it stopped driving; the state stays idle
    rh.check_invariants(rid)
    rh.send(rid, "please look at this")                                      # a person's message re-opens it
    rh.wait_for(lambda: not any(a["kind"] == "stalled" for a in rh.status(rid)["attention"]), 20, "stalled cleared", rid)
    rh.cli("stop", rid, "--wait", 20)


def test_f11c_in_goal_mode_two_soft_errors_stop_the_goal_loop(rh):
    soft = {"result": {"subtype": "error_during_execution", "is_error": True, "terminal_reason": "model_error"}}
    rid = spawn(rh, [[{"say": "x"}, soft]], mode="goal", policy={"drive": {"goal": "g", "done_criteria": "d"}})
    rh.wait_for(lambda: any(a["kind"] == "stalled" for a in rh.status(rid)["attention"]), 40, "stalled", rid)
    rh.wait_state(rid, "idle", 30)
    count = len(rh.frames())
    time.sleep(3.0)
    assert len(rh.frames()) == count                                         # no more re-drives
    rh.cli("stop", rid, "--wait", 20)


def test_f11b_a_soft_error_followed_by_a_good_turn_is_forgotten(rh):
    soft = {"result": {"subtype": "error_during_execution", "is_error": True, "terminal_reason": "model_error"}}
    rid = spawn(rh, [[{"say": "x"}, soft], [{"say": "fine now"}], [{"say": "again"}, soft], [{"say": "fine"}]])
    rh.wait_for(lambda: rh.status(rid)["turns"] >= 2, 30, "recovery", rid)
    rh.wait_state(rid, "idle", 30)
    rh.send(rid, "next")
    rh.wait_for(lambda: rh.status(rid)["turns"] >= 4, 40, "second recovery", rid)
    rh.wait_state(rid, "idle", 30)
    assert not any(a["kind"] == "stalled" for a in rh.status(rid)["attention"])
    rh.cli("stop", rid, "--wait", 20)


def test_f12_error_max_turns_is_treated_as_the_turn_budget(rh):
    hit = {"result": {"subtype": "error_max_turns", "is_error": True, "terminal_reason": "max_turns"}}
    rid = spawn(rh, [[{"say": "x"}, hit], [{"say": "wrapping up"}]], policy={"deadline": {"grace_s": 20, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "expired" and st["finish_reason"] == "turn_budget"
    t = tids(rh, rid)
    assert "T19" in t and t[-1] == "T44"                                     # through finishing, like any budget
    assert any(f["text"].startswith("[orbit: wrap up]") for f in rh.frames())
    assert not any(a["kind"] == "stalled" for a in st["attention"])          # not a soft error
    rh.check_invariants(rid)


def test_f12b_error_max_budget_usd_is_the_cost_budget(rh):
    hit = {"result": {"subtype": "error_max_budget_usd", "is_error": True, "terminal_reason": "max_budget"}}
    rid = spawn(rh, [[{"say": "x"}, hit], [{"say": "wrapping up"}]], policy={"deadline": {"grace_s": 20, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "expired" and st["finish_reason"] == "cost_budget"
    rh.check_invariants(rid)
