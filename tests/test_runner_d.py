"""RN-D: the state machine, one test per transition of docs/UNATTENDED.md 4.5 that the supervisor can show without
Slurm (the Slurm and limit-hibernation rows belong to later milestones). Each test is marked @covers("T..") and the
invariant checker runs at the end of every test (states in the closed set, every transition in the table, ...)."""
import json
import os
import signal
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def tids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


def path(rh, rid):
    return rh.path_states(rid)


def spawn(rh, *, mode="interactive", turns=None, starts=None, pre_init=None, rid=None, prompt=None,
          start=True, **over):
    rid = rid or rh.new_id()
    if turns is not None or starts is not None or pre_init is not None:
        rh.scenario(turns=turns, starts=starts, pre_init=pre_init)
        prompt = prompt or "work"                                  # the scenario file drives the turns
    prompt = prompt or ("work" if "FAKE_CLAUDE_SCENARIO" in rh.env else "@fake:[{\"say\":\"hi\"}]")
    rh.create(rid, mode=mode, prompt=prompt, **over)
    if start:
        rh.start(rid)
    return rid


def sup_pid(rh, rid):
    return rh.holder(rid)["pid"]


@covers("T01", "T02", "T07", "T13")
def test_d02_queued_to_running_to_idle(rh):
    rid = spawn(rh, start=False)
    assert tids(rh, rid) == ["T01"] and rh.status(rid)["state"] == "queued"
    rh.start(rid)
    rh.wait_state(rid, "idle")
    assert tids(rh, rid) == ["T01", "T02", "T07", "T13"]
    st = rh.status(rid)
    assert st["deadline_ts"] and st["deadline_in_s"] > 0 and st["queue_wait_left_s"] is None
    rh.check_invariants(rid)
    rh.cli("stop", rid)
    rh.wait_terminal(rid)


@covers("T03")
def test_d03_stop_before_any_supervisor(rh):
    rid = spawn(rh, start=False)
    env = rh.cli("stop", rid)
    assert env["ok"] and env["data"]["applied"] is True and env["data"]["by"] == "cli" and env["data"]["stopped"] == [rid]
    assert tids(rh, rid) == ["T01", "T03"]
    st = rh.status(rid)
    assert st["state"] == "stopped" and st["terminal"] and st["finish_reason"] == "user_stop"
    assert json.loads(rh.read(rid, "result.json"))["state"] == "stopped"
    rh.check_invariants(rid)
    again = rh.cli("stop", rid)
    assert again["_rc"] == 4 and again["error"]["code"] == "run_ended"


@covers("T04")
def test_d04_backend_refuses_the_launch(rh):
    stub = os.path.join(rh.bin, "sbatch")
    with open(stub, "w") as fh:
        fh.write('#!/bin/sh\necho "sbatch: error: Invalid account or account/partition combination" >&2\nexit 1\n')
    os.chmod(stub, 0o755)
    rh.cluster.update(kind="slurm", profiles=[{"name": "p", "account": "ACCT_A", "qos": "long",
                                                "partition": "example-partition", "max_wall_s": 86400 * 14}])
    rh.write_cluster()
    rid = rh.new_id()
    env = rh.cli("create", "--launch", "--run-id", rid, stdin=rh.spec(rid, backend="sbatch"))
    assert not env["ok"] and env["_rc"] == 4 and env["error"]["code"] == "launch_failed"
    assert "Invalid account" in env["error"]["message"]
    st = rh.status(rid)
    assert st["state"] == "failed" and st["exit_reason"] == "launch_failed"
    assert tids(rh, rid) == ["T01", "T04"]
    rh.check_invariants(rid)


@covers("T06")
def test_d06_queue_wait_expires(rh):
    rid = spawn(rh, start=False, policy={"deadline": {"max_queue_wait_s": 1}})
    st0 = rh.status(rid)
    assert 0 < st0["queue_wait_left_s"] <= 1 and st0["deadline_ts"] is None       # RN-X21: counts down, no deadline
    time.sleep(1.3)
    assert rh.status(rid)["queue_wait_left_s"] == 0
    p = rh.start(rid)
    st = rh.wait_terminal(rid, 20)
    assert st["state"] == "expired" and st["finish_reason"] == "never_started"
    assert tids(rh, rid) == ["T01", "T06"]
    assert not rh.starts()
    rh.check_invariants(rid)


@covers("T08", "T48")
def test_d08_restart_with_nothing_to_send_goes_idle(rh):
    rid = spawn(rh)
    rh.wait_state(rid, "idle")
    rh.kill9(sup_pid(rh, rid))
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 20, "restart", rid)
    rh.wait_state(rid, "idle")
    t = tids(rh, rid)
    assert t[-3:] == ["T48", "T02", "T08"], t
    assert rh.starts()[1]["argv"].count("--resume") == 1
    rh.check_invariants(rid)
    rh.cli("stop", rid)
    rh.wait_terminal(rid)


@covers("T09", "T39", "T40")
def test_d09_needs_login_then_resumes_by_itself(rh):
    rh.env.pop("FAKE_LOGGED_IN")
    rid = spawn(rh)
    rh.wait_state(rid, "needs_login", 20)
    assert not rh.starts()
    nt = [n for n in rh.notices(rid) if n["kind"] == "login"]
    assert nt and nt[0]["level"] == "action"
    os.makedirs(os.path.join(rh.home, "claude"), exist_ok=True)
    open(os.path.join(rh.home, "claude", "fake_login"), "w").write("1")
    rh.wait_state(rid, "idle", 30)
    assert tids(rh, rid)[:4] == ["T01", "T02", "T09", "T39"]
    rh.check_invariants(rid)
    rh.cli("stop", rid)
    rh.wait_terminal(rid)


@covers("T40")
def test_d40_needs_login_ends_by_timeout_deadline_and_stop(rh):
    rh.env.pop("FAKE_LOGGED_IN")
    rid = spawn(rh, policy={"deadline": {"login_wait_s": 1}})                    # login_timeout -> failed
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "failed" and st["exit_reason"] == "login_timeout"
    rid2 = spawn(rh)                                                               # a stop ends it
    rh.wait_state(rid2, "needs_login", 20)
    rh.cli("stop", rid2, "--wait", 10)
    st2 = rh.wait_terminal(rid2, 20)
    assert st2["state"] == "stopped"
    assert tids(rh, rid2)[-1] == "T40"
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"                                     # the deadline ends it
    rid3 = spawn(rh, duration_s=300, policy={"deadline": {"grace_s": 100, "warn_at_s": []}})
    st3 = rh.wait_terminal(rid3, 30)
    assert st3["state"] == "expired" and st3["finish_reason"] == "deadline_needs_login"
    for r in (rid, rid2, rid3):
        rh.check_invariants(r)


@covers("T10")
def test_d10_fatal_preflight(rh):
    rid = spawn(rh, start=False)
    p = rh.start(rid, env={"ORBIT_RUNNER_FAKE_ULIMIT_D": "1000000"})
    assert p.wait(timeout=20) == 77
    st = rh.status(rid)
    assert st["state"] == "failed" and st["exit_reason"] == "unsupported_node" and tids(rh, rid) == ["T01", "T02", "T10"]
    assert not rh.starts()
    out = json.loads(p.stdout.read().decode())
    assert out["ok"] is False and out["error"]["code"] == "env"
    rid2 = spawn(rh, start=False)                                                 # no claude binary at all
    rh.env["PATH"] = "/usr/bin:/bin"
    p2 = rh.start(rid2)
    p2.wait(timeout=20)
    assert rh.status(rid2)["state"] == "failed" and rh.status(rid2)["exit_reason"] == "launch_failed"
    rid3 = spawn(rh, start=False)                                                 # a spec nobody can read: exit 78
    open(os.path.join(rh.rundir(rid3), "spec.json"), "w").write("{ not json")
    assert rh.start(rid3).wait(timeout=20) == 78
    for r in (rid, rid2):
        rh.check_invariants(r)


@covers("T11")
def test_d11_claude_exits_before_init_and_is_restarted(rh):
    rid = spawn(rh, pre_init={1: [{"crash": {"exit": 1, "stderr": "dies at birth\n"}}]})
    rh.wait_state(rid, "idle", 30)
    assert len(rh.starts()) == 2
    t = tids(rh, rid)
    assert t[:5] == ["T01", "T02", "T11", "T07", "T13"] or t[:4] == ["T01", "T02", "T11", "T08"] or "T11" in t, t
    assert [e["class"] for e in rh.run_events(rid, "claude_exit")][0] == "crash"
    assert any(n["kind"] == "restart" for n in rh.notices(rid))
    rh.check_invariants(rid)
    rh.cli("stop", rid)
    rh.wait_terminal(rid)


@covers("T12")
def test_d12_stop_while_starting(rh):
    rid = spawn(rh, pre_init={1: [{"hang": True}]})
    rh.wait_for(lambda: len(rh.starts()) >= 1, 20, "claude started", rid)
    rh.wait_state(rid, "starting", 10)
    env = rh.cli("stop", rid, "--now", "--wait", 20)
    assert env["ok"]
    st = rh.wait_terminal(rid, 20)
    assert st["state"] == "stopped" and tids(rh, rid)[-1] == "T12"
    rh.check_invariants(rid)


@covers("T14")
def test_d14_api_retry_and_compacting_are_substates(rh):
    rid = spawn(rh, turns=[[{"say": "a"}, {"emit": {"type": "system", "subtype": "api_retry", "attempt": 1}},
                            {"sleep": 0.3}, {"compact": True}, {"say": "b"}]])
    rh.wait_state(rid, "idle", 30)
    ev = [e for e in rh.run_events(rid, "state") if e["id"] == "T14"]
    assert len(ev) >= 2 and all(e["from"] == "running" and e["to"] == "running" for e in ev)
    notes = [n for n in rh.notices(rid) if n["data"].get("id") == "T14"]
    assert notes
    assert rh.status(rid)["substate"] is None
    rh.check_invariants(rid)
    rh.cli("stop", rid)


@covers("T16", "T36")
def test_d16_parked_request_then_answer(rh):
    rid = spawn(rh, turns=[[{"say": "before"}, {"ask": {"tool": "Bash", "input": {"command": "git push origin main"}}},
                            {"say": "after"}]])
    st = rh.wait_state(rid, "waiting_approval", 30)
    assert st["parked"][0]["tool"] == "Bash" and "git push" in st["parked"][0]["input"]
    assert [a["kind"] for a in st["attention"]] == ["approval"]
    req = st["parked"][0]["req"]
    ap = rh.cli("approvals", rid)["data"]["approvals"]
    assert ap[0]["req"] == req and ap[0]["status"] == "pending"
    nt = [n for n in rh.notices(rid) if n["kind"] == "approval"][0]
    assert nt["level"] == "action" and nt["data"]["req"] == req
    a = rh.cli("answer", rid, req, "--allow")
    assert a["ok"] and a["data"] == {"req": req, "applied": False, "queued": True}
    second = rh.cli("answer", rid, req, "--deny")
    assert second["_rc"] == 4 and second["error"]["code"] == "already_answered"
    rh.wait_state(rid, "idle", 30)
    assert "T36" in tids(rh, rid) and rh.status(rid)["attention"] == []
    assert rh.cli("approvals", rid, "--all")["data"]["approvals"][0]["status"] == "allowed"
    rh.check_invariants(rid)
    rh.cli("stop", rid)


@covers("T15", "T32")
def test_d15_rejected_limit_waits_then_resumes(rh):
    rid = spawn(rh, turns=[[{"say": "working"}, {"rate_limit": {"status": "rejected", "resets_in": 1}},
                            {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached"}}],
                           [{"say": "resumed"}]])
    st = rh.wait_state(rid, "waiting_limit", 30)
    assert st["limits"]["wait_until"] > time.time() - 5
    rh.wait_state(rid, "idle", 40)
    t = tids(rh, rid)
    assert "T15" in t and "T32" in t
    assert any("limit has reset" in f["text"] for f in rh.frames())
    assert any(n["kind"] == "limit" for n in rh.notices(rid))
    rh.check_invariants(rid)
    rh.cli("stop", rid)


@covers("T17")
def test_d17_auth_failure_mid_turn_is_never_retried(rh):
    rid = spawn(rh, turns=[[{"say": "x"}, {"api_error": {"slug": "authentication_failed", "status": 401,
                                                           "text": "Please run /login"}}]])
    rh.wait_state(rid, "needs_login", 30)
    n_frames = len(rh.frames())
    time.sleep(1.0)
    assert len(rh.frames()) == n_frames and len(rh.starts()) == 1                # no further API-shaped frames
    assert tids(rh, rid)[-1] == "T17"
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 10)


@covers("T19", "T43")
def test_d19_done_while_running_finishes_the_run(rh):
    rid = rh.new_id()
    rh.scenario(turns=[[{"say": "starting"}, rh.report_action(rid), rh.done_action("done", "all good"), {"sleep": 0.5},
                        {"say": "bye"}]])
    spawn(rh, rid=rid, mode="goal")
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "completed" and st["finish_reason"] == "done"
    t = tids(rh, rid)
    assert t[-2:] in (["T19", "T43"], ["T29", "T43"]), t
    res = json.loads(rh.read(rid, "result.json"))
    assert res["summary"] == "all good" and res["report_source"] == "run"
    done = [n for n in rh.notices(rid) if n["kind"] == "done"][0]
    assert done["data"]["status"] == "done" and done["data"].get("authored") is True and len(done["text"]) <= 220
    rh.check_invariants(rid)


@covers("T21", "T41")
def test_d21_pause_after_the_turn_and_resume(rh):
    rid = spawn(rh, turns=[[{"say": "a"}, {"sleep": 1.5}, {"say": "b"}]], mode="interactive")
    rh.wait_state(rid, "running", 20)
    assert rh.cli("pause", rid, "--wait", 10)["ok"]
    assert rh.status(rid)["state"] == "running"                                # the turn finishes first
    st = rh.wait_state(rid, "paused", 30)
    assert "T21" in tids(rh, rid)
    rh.send(rid, "while paused")
    time.sleep(0.7)
    assert not any(f["text"] == "while paused" for f in rh.frames())
    assert rh.cli("resume", rid, "--wait", 10)["ok"]
    rh.wait_for(lambda: any(f["text"] == "while paused" for f in rh.frames()), 20, "delivery", rid)
    assert "T41" in tids(rh, rid)
    rh.check_invariants(rid)
    rh.cli("stop", rid)


@covers("T22")
def test_d22_stop_while_running(rh):
    rid = spawn(rh, turns=[[{"say": "long"}, {"sleep": 30}]])
    rh.wait_state(rid, "running", 20)
    env = rh.cli("stop", rid, "--wait", 20)
    assert env["ok"]
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "stopped" and st["finish_reason"] == "user_stop" and tids(rh, rid)[-1] == "T22"
    # a graceful stop still writes a fallback report and leaves no Claude behind
    assert json.loads(rh.read(rid, "result.json"))["report_source"] == "fallback"
    time.sleep(0.5)
    cpid = rh.starts()[0]["pid"]
    with pytest.raises(OSError):
        os.kill(cpid, 0)
    rh.check_invariants(rid)


@covers("T23")
def test_d23_crash_budget_spent_fails_the_run(rh):
    rid = spawn(rh, turns=[[{"say": "boom"}, {"crash": {"exit": 2, "stderr": "segv\n"}}]],
                policy={"budgets": {"max_crashes_30m": 1}})
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "failed" and st["exit_reason"] == "crash_loop"
    assert tids(rh, rid)[-1] in ("T23", "T10")
    f = json.loads(rh.read(rid, "failure.json"))
    assert f["class"] == "crash" and any("segv" in l for l in f["stderr_tail"]) and f["last_events"]
    rh.check_invariants(rid)


@covers("T24", "T31")
def test_d24_hard_deadline_without_a_wrap_up_grace(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"
    rid = spawn(rh, turns=[[{"say": "long"}, {"sleep": 60}]], duration_s=300,
                policy={"deadline": {"grace_s": 0, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "expired" and st["finish_reason"] == "deadline" and tids(rh, rid)[-1] == "T24"
    rh.env.pop("FAKE_CLAUDE_SCENARIO")
    rid2 = spawn(rh, duration_s=300, policy={"deadline": {"grace_s": 0, "warn_at_s": []}})
    st2 = rh.wait_terminal(rid2, 30)
    assert st2["state"] == "expired" and tids(rh, rid2)[-1] == "T31"
    for r in (rid, rid2):
        rh.check_invariants(r)


@covers("T25")
def test_d25_message_wakes_an_idle_run(rh):
    rid = spawn(rh)
    rh.wait_state(rid, "idle")
    rh.send(rid, "hello again")
    rh.wait_for(lambda: tids(rh, rid).count("T25") >= 1, 20, "T25", rid)
    rh.wait_state(rid, "idle")
    rh.check_invariants(rid)
    rh.cli("stop", rid)


@covers("T26", "T35")
def test_d26_limit_event_while_idle_then_stop_while_waiting(rh):
    rid = spawn(rh, turns=[[{"say": "x"}, {"after": {"seconds": 0.8, "emit": {
        "type": "rate_limit_event", "rate_limit_info": {"status": "rejected", "resetsAt": int(time.time()) + 100,
                                                          "rateLimitType": "five_hour", "utilization": 1.0}}}}]])
    rh.wait_state(rid, "waiting_limit", 30)
    assert "T26" in tids(rh, rid)
    assert rh.cli("stop", rid, "--wait", 20)["ok"]
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "stopped" and tids(rh, rid)[-1] == "T35"
    rh.check_invariants(rid)


@covers("T27")
def test_d27_periodic_login_check_while_idle(rh):
    rh.env.pop("FAKE_LOGGED_IN")
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.01"
    os.makedirs(os.path.join(rh.home, "claude"), exist_ok=True)
    flag = os.path.join(rh.home, "claude", "fake_login")
    open(flag, "w").write("1")
    rid = spawn(rh)
    rh.wait_state(rid, "idle", 30)
    os.unlink(flag)
    rh.wait_state(rid, "needs_login", 30)
    assert tids(rh, rid)[-1] == "T27"
    rh.check_invariants(rid)
    rh.cli("stop", rid)


@covers("T28", "T42")
def test_d28_pause_while_idle(rh):
    rid = spawn(rh)
    rh.wait_state(rid, "idle")
    assert rh.cli("pause", rid, "--wait", 10)["ok"]
    rh.wait_state(rid, "paused", 10)
    assert tids(rh, rid)[-1] == "T28"
    assert rh.cli("stop", rid, "--wait", 10)["ok"]
    st = rh.wait_terminal(rid, 20)
    assert tids(rh, rid)[-1] == "T42" and st["state"] == "stopped"
    rh.check_invariants(rid)


@covers("T29", "T37", "T38")
def test_d37_deadline_wrap_up_while_a_request_is_parked(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"
    rid = spawn(rh, turns=[[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "rm -rf build"}}}]], duration_s=300,
                policy={"deadline": {"grace_s": 100, "warn_at_s": []}})
    rh.wait_state(rid, "waiting_approval", 30)
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "expired" and st["finish_reason"] == "deadline"
    t = tids(rh, rid)
    assert "T37" in t and t[-1] == "T44"
    assert rh.cli("approvals", rid, "--all")["data"]["approvals"][0]["status"] in ("orphaned", "auto_denied", "denied")
    rid2 = spawn(rh, turns=[[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "ls"}}}]])
    rh.wait_state(rid2, "waiting_approval", 30)
    rh.cli("stop", rid2, "--wait", 20)
    st2 = rh.wait_terminal(rid2, 30)
    assert st2["state"] == "stopped" and tids(rh, rid2)[-1] == "T38"
    for r in (rid, rid2):
        rh.check_invariants(r)


@covers("T44")
def test_d44_stop_finish_waits_for_the_report(rh):
    rid = rh.new_id()
    rh.scenario(turns=[[{"say": "working"}, {"sleep": 2}],
                       [{"say": "wrapping up"}, rh.report_action(rid), rh.done_action("done", "wrapped")]])
    spawn(rh, rid=rid)
    rh.wait_state(rid, "running", 20)
    assert rh.cli("stop", rid, "--finish", "--wait", 20)["ok"]
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "stopped" and st["finish_reason"] == "user_stop"
    t = tids(rh, rid)
    assert "T19" in t and t[-1] == "T44"
    assert any("wrap up" in f["text"] and f["priority"] == "now" for f in rh.frames())
    assert json.loads(rh.read(rid, "result.json"))["report_source"] == "run"
    rh.check_invariants(rid)


@covers("T47")
def test_d47_continue_reopens_a_terminal_run(rh):
    rid = spawn(rh, start=False)
    rh.cli("stop", rid)
    st = rh.status(rid)
    assert st["state"] == "stopped"
    c = rh.cli("continue", rid, "--duration", "2h")
    assert c["ok"] and c["data"]["segment"] == 1
    st2 = rh.status(rid)
    assert st2["state"] == "queued" and st2["deadline_ts"] is None and st2["finish_reason"] is None
    assert tids(rh, rid)[-1] == "T47" and not os.path.exists(os.path.join(rh.rundir(rid), "result.json"))
    again = rh.cli("continue", rid)                                              # idempotent while queued
    assert again["data"]["segment"] == 1
    rh.start(rid)
    rh.wait_state(rid, "idle", 20)
    assert 7200 * 0.05 - 20 < rh.status(rid)["deadline_in_s"] <= 7200 * 0.05 + 2          # 2 h on the scaled clock
    rh.check_invariants(rid)
    rh.cli("stop", rid)


@covers("T50")
def test_d50_new_segment_while_paused_starts_paused(rh):
    rid = spawn(rh)
    rh.wait_state(rid, "idle")
    rh.cli("pause", rid, "--wait", 10)
    rh.wait_state(rid, "paused", 10)
    rh.kill9(sup_pid(rh, rid))
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: tids(rh, rid).count("T50") >= 1, 30, "T50", rid)
    assert rh.status(rid)["state"] == "paused"
    rh.cli("stop", rid, "--wait", 10)
    rh.wait_terminal(rid, 20)
    rh.check_invariants(rid)


@covers("T51")
def test_d51_limit_wait_survives_a_new_segment(rh):
    rid = spawn(rh, turns=[[{"say": "x"}, {"rate_limit": {"status": "rejected", "resets_in": 100}},
                            {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached"}}]])
    rh.wait_state(rid, "waiting_limit", 30)
    rh.kill9(sup_pid(rh, rid))
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: tids(rh, rid).count("T51") >= 1, 30, "T51", rid)
    st = rh.status(rid)
    assert st["state"] == "waiting_limit" and len(rh.starts()) == 1               # Claude is not started again
    rh.cli("stop", rid, "--wait", 10)
    rh.wait_terminal(rid, 20)
    rh.check_invariants(rid)


@covers("T52")
def test_d52_wrap_up_continues_after_a_restart(rh):
    rid = spawn(rh, turns=[[{"say": "x"}, {"sleep": 60}]], policy={"deadline": {"grace_s": 60, "warn_at_s": []}})
    rh.wait_state(rid, "running", 20)
    rh.cli("stop", rid, "--finish", "--wait", 10)
    rh.wait_state(rid, "finishing", 10)
    rh.kill9(sup_pid(rh, rid))
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: tids(rh, rid).count("T52") >= 1, 30, "T52", rid)
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "stopped" and st["finish_reason"] == "user_stop"
    rh.check_invariants(rid)


@covers("T34")
def test_d34_a_reset_beyond_the_deadline_expires_with_a_resume_hint(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"
    rid = spawn(rh, turns=[[{"say": "x"}, {"rate_limit": {"status": "rejected", "resets_in": 3600}},
                            {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached"}}], [{"say": "wrapping"}]],
                duration_s=300, policy={"deadline": {"grace_s": 100, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "expired" and st["finish_reason"] == "limit_beyond_deadline"
    t = tids(rh, rid)
    assert t[t.index("T15"):t.index("T15") + 2] == ["T15", "T34"]
    res = json.loads(rh.read(rid, "result.json"))
    assert res["resume_hint"]["resets_at"] > time.time() + 3000
    rh.check_invariants(rid)
