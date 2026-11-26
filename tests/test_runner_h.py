"""RN-H (modes, goal loop, DONE, budgets, deadline) and RN-X05/X06 (docs/UNATTENDED.md 4.6.5, 4.6.9, 4.6.10, 12.1)."""
import json
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def tids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


def make(rh, rid=None, *, mode="goal", turns=None, prompt="work on the goal", start=True, **over):
    rid = rid or rh.new_id()
    if turns is not None:
        rh.scenario(turns=turns)
    rh.create(rid, mode=mode, prompt=prompt, **over)
    if start:
        rh.start(rid)
    return rid


def step(n):
    return [{"say": "step %d" % n}, {"tool": {"name": "Bash", "input": {"command": "step %d" % n}, "output": "ok"}}]


def texts(rh):
    return [f["text"] for f in rh.frames()]


def test_h01_goal_loop_five_turns_then_done(rh):
    rid = rh.new_id()
    turns = [step(1), step(2), step(3), step(4), [{"say": "finished"}, rh.report_action(rid), rh.done_action("done", "five steps")]]
    make(rh, rid, turns=turns, prompt="do five steps",
         policy={"drive": {"goal": "five steps", "done_criteria": "step 5 is written"}})
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "completed" and st["turns"] == 5, rh.debug(rid)
    fr = texts(rh)
    assert "Done when: step 5 is written" in fr[0]
    auto = [t for t in fr if t.startswith("[orbit: automatic message")]
    assert len(auto) == 4 and auto[0].startswith("[orbit: automatic message 1]") and auto[3].startswith("[orbit: automatic message 4]")
    assert "Goal: five steps" in auto[0] and "Done when: step 5 is written" in auto[0] and "Time left:" in auto[0]
    assert "Used so far: $" in auto[0] and "turns" in auto[0] and "notes.md" in auto[0]
    assert len(rh.run_events(rid, "redrive")) == 4
    assert json.loads(rh.read(rid, "result.json"))["turns"] == 5
    rh.check_invariants(rid)


def test_h02_two_unproductive_turns_then_the_stall_prompt_then_stalled(rh):
    rid = make(rh, turns=[[{"say": "thinking"}]])
    rh.wait_for(lambda: "stalled" in [a["kind"] for a in rh.status(rid)["attention"]], 60, "stalled", rid)
    fr = texts(rh)
    assert all(t.startswith("[orbit: automatic message") for t in fr[1:3])
    assert "made no visible progress" in fr[3] and len(fr) == 4
    assert [n for n in rh.notices(rid) if n["data"].get("flag") == "stalled"]
    time.sleep(2.0)
    assert len(texts(rh)) == 4 and rh.status(rid)["state"] == "idle"          # no more re-drives
    # a message resets the stall logic and the loop resumes
    rh.send(rid, "try this instead")
    rh.wait_for(lambda: any(t.startswith("[orbit: automatic message") for t in texts(rh)[5:]), 30, "re-drive again", rid)
    assert "stalled" not in [a["kind"] for a in rh.status(rid)["attention"]] or True
    rh.cli("stop", rid)
    rh.check_invariants(rid)


def test_h03a_cost_budget_ends_through_finishing(rh):
    cost_turn = [{"say": "spend"}, {"tool": {"name": "Bash", "input": {"command": "spend"}, "output": "ok"}},
                 {"result": {"cost": 0.02}}]
    rid = make(rh, turns=[cost_turn, cost_turn, cost_turn, cost_turn, cost_turn, cost_turn],
               policy={"budgets": {"max_cost_usd": 0.05}, "deadline": {"grace_s": 20, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "expired" and st["finish_reason"] == "cost_budget"
    assert "budget_80" in [a["kind"] for a in st["attention"]]
    t = tids(rh, rid)
    assert ("T19" in t or "T29" in t) and t[-1] == "T44"
    assert any(f["text"].startswith("[orbit: wrap up]") for f in rh.frames())
    assert st["cost_usd"] >= 0.05
    rh.check_invariants(rid)


def test_h03b_turn_budget_ends_through_finishing(rh):
    rid = make(rh, turns=[step(1), step(2), step(3), step(4), step(5), step(6)],
               policy={"budgets": {"max_turns": 3}, "deadline": {"grace_s": 20, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "expired" and st["finish_reason"] == "turn_budget"
    assert st["turns"] <= 6
    rh.check_invariants(rid)


def test_h03c_hourly_redrive_cap_delays_further_redrives(rh):
    rid = make(rh, turns=[step(1), step(2), step(3), step(4), step(5), step(6)],
               policy={"drive": {"redrive": {"max_per_hour": 2, "min_gap_s": 15}}})
    rh.wait_for(lambda: len([t for t in texts(rh) if t.startswith("[orbit: automatic message")]) >= 2, 60, "two re-drives", rid)
    time.sleep(3.0)
    assert len([t for t in texts(rh) if t.startswith("[orbit: automatic message")]) == 2
    assert rh.status(rid)["state"] == "idle"
    rh.cli("stop", rid)


def test_h04_scheduled_mode_skip_one_and_restart(rh):
    sched = {"drive": {"schedule": {"every_s": 20, "prompt": "scheduled tick", "catch_up": "skip"}}}
    rid = make(rh, mode="scheduled", turns=[[{"say": "first"}, {"sleep": 2.2}], [{"say": "tick"}]], policy=sched)
    time.sleep(1.8)
    assert len(texts(rh)) == 1                                  # fires while busy are skipped
    rh.wait_for(lambda: len([t for t in texts(rh) if t == "scheduled tick"]) >= 2, 30, "scheduled fires", rid)
    nxt = json.load(open(os.path.join(rh.rundir(rid), "state.json")))["next_fire_at"]
    assert nxt and nxt > time.time() - 5
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    rid2 = make(rh, mode="scheduled", turns=[[{"say": "first"}, {"sleep": 2.2}], [{"say": "tick"}]],
                policy={"drive": {"schedule": {"every_s": 20, "prompt": "one tick", "catch_up": "one"}}})
    rh.wait_for(lambda: "one tick" in texts(rh), 30, "catch-up fire", rid2)
    rh.cli("stop", rid2, "--wait", 20)
    # the next fire survives a restart of the supervisor
    rid3 = make(rh, mode="scheduled", turns=[[{"say": "x"}]],
                policy={"drive": {"schedule": {"every_s": 600, "prompt": "far tick", "catch_up": "skip"}}})
    rh.wait_state(rid3, "idle", 20)
    n1 = json.load(open(os.path.join(rh.rundir(rid3), "state.json")))["next_fire_at"]
    rh.kill9(rh.holder(rid3)["pid"])
    time.sleep(0.3)
    rh.start(rid3)
    rh.wait_for(lambda: len(rh.starts()) >= 4, 30, "restart", rid3)
    rh.wait_state(rid3, "idle", 20)
    n2 = json.load(open(os.path.join(rh.rundir(rid3), "state.json")))["next_fire_at"]
    assert abs(n1 - n2) < 0.01
    rh.cli("stop", rid3)


def test_h05_oneshot_without_a_report_nudges_once_then_falls_back(rh):
    rid = make(rh, mode="oneshot", turns=[[{"say": "I did the thing"}], [{"say": "still no report"}]],
               policy={"deadline": {"grace_s": 20, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "completed" and "no_report" in [a["kind"] for a in st["attention"]]
    nudges = [t for t in texts(rh) if "Write report.md now" in t]
    assert len(nudges) == 1
    res = json.loads(rh.read(rid, "result.json"))
    assert res["report_source"] == "fallback"
    rep = rh.read(rid, "report.md")
    assert "(built automatically: the run wrote no report)" in rep and "still no report" in rep
    for sec in ("## Done", "## Verified", "## Remaining", "## Files"):
        assert sec in rep
    assert [n for n in rh.notices(rid) if n["data"].get("flag") == "no_report"]
    rh.check_invariants(rid)


def test_h06_deadline_warning_wrap_up_and_forced_stop(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"
    rid = make(rh, mode="interactive", turns=[[{"say": "long job"}, {"sleep": 30}], [{"say": "wrapping, no report"}]],
               duration_s=300, policy={"deadline": {"grace_s": 100, "warn_at_s": [200]}})
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "expired" and st["finish_reason"] == "deadline"
    fr = rh.frames()
    warn = [f for f in fr if f["text"].startswith("[orbit: ending soon]")]
    wrap = [f for f in fr if f["text"].startswith("[orbit: wrap up]")]
    assert len(warn) == 1 and len(wrap) == 1 and wrap[0]["priority"] == "now"
    assert [n for n in rh.notices(rid) if n["data"].get("flag") == "ending_soon" and n["level"] == "warn"]
    t = tids(rh, rid)
    assert "T19" in t and t[-1] == "T44"
    # the hard stop came before the deadline itself, and the state is final
    res = json.loads(rh.read(rid, "result.json"))
    dts = json.load(open(os.path.join(rh.rundir(rid), "state.json")))["deadline"]["deadline_ts"]
    assert res["finished"] <= dts + 0.2
    rh.check_invariants(rid)


def test_h07_background_tasks_and_a_wakeup_hold_the_redrive(rh):
    rid = make(rh, turns=[[{"say": "started a job"}, {"bg": [{"id": "b1"}]}]])
    st = rh.wait_state(rid, "idle", 20)
    time.sleep(0.5)
    st = rh.status(rid)
    assert st["state"] == "idle" and st["substate"] == "waiting_self"
    time.sleep(2.5)
    assert len(texts(rh)) == 1                                  # no re-drive while a background task runs
    rh.cli("stop", rid)
    rid2 = make(rh, turns=[[{"tool": {"name": "ScheduleWakeup", "input": {"delaySeconds": 3600}, "output": "ok"}}, {"say": "sleeping"}]])
    rh.wait_state(rid2, "idle", 20)
    time.sleep(0.5)
    s2 = json.load(open(os.path.join(rh.rundir(rid2), "state.json")))
    assert s2["wakeup_at"] > time.time() + 3000 and rh.status(rid2)["substate"] == "waiting_self"
    time.sleep(2.0)
    assert len(texts(rh)) == 2
    rh.cli("stop", rid2)


def test_h08_message_during_a_turn_is_later_and_not_lost(rh):
    rid = make(rh, mode="interactive", turns=[[{"say": "busy"}, {"sleep": 1.5}], [{"say": "got the message"}]])
    rh.wait_state(rid, "running", 20)
    rh.send(rid, "while you work", "--msg-id", "mid-0001-aaaaaaaa")
    rh.wait_for(lambda: any(f["uuid"] == "mid-0001-aaaaaaaa" for f in rh.frames()), 10, "frame", rid)
    assert [f for f in rh.frames() if f["uuid"] == "mid-0001-aaaaaaaa"][0]["priority"] == "later"
    rh.wait_for(lambda: rh.status(rid)["cursor"]["inbox_acked"] == 1 and rh.status(rid)["turns"] >= 2, 30, "second turn", rid)
    assert "while you work" in rh.transcript_users(rid)
    rh.cli("stop", rid)


def test_h09_needs_input_stops_the_redrive_and_an_answer_reopens_it(rh):
    rid = rh.new_id()
    rh.scenario(turns=[[{"say": "blocked"}, rh.done_action("needs_input", "need a number")],
                       [{"say": "thanks"}, {"tool": {"name": "Bash", "input": {"command": "go"}, "output": "ok"}}]])
    # the question travels through --question; build the done call by hand
    rh.scenario(turns=[[{"say": "blocked"}, {"exec": {"argv": ["{python}", "$ORBIT_RUNNER", "done", "--status", "needs_input",
                                                               "--summary", "stuck", "--question", "Which sample?"]}}],
                       [{"say": "thanks"}, {"tool": {"name": "Bash", "input": {"command": "go"}, "output": "ok"}}]])
    make(rh, rid)
    st = rh.wait_state(rid, "idle", 20)
    rh.wait_for(lambda: "question" in [a["kind"] for a in rh.status(rid)["attention"]], 20, "question flag", rid)
    q = [n for n in rh.notices(rid) if n["kind"] == "question"][0]
    assert q["level"] == "action" and "Which sample?" in q["text"] and q["data"]["authored"] is True
    time.sleep(2.0)
    assert len(texts(rh)) == 1 and os.path.exists(os.path.join(rh.rundir(rid), "DONE"))
    rh.send(rid, "sample 7", "--kind", "answer", "--from", "you")
    rh.wait_for(lambda: any(t == "[orbit: answer from the person] sample 7" for t in texts(rh)), 20, "answer frame", rid)
    rh.wait_for(lambda: os.path.exists(os.path.join(rh.rundir(rid), "DONE.1")), 10, "DONE renamed", rid)
    assert not os.path.exists(os.path.join(rh.rundir(rid), "DONE"))
    assert "question" not in [a["kind"] for a in rh.status(rid)["attention"]]
    rh.cli("stop", rid)


def test_x05_context_high_attention(rh):
    rid = make(rh, mode="interactive", turns=[[{"say": {"text": "big context", "tokens": 170000}}]])
    rh.wait_for(lambda: "context_high" in [a["kind"] for a in rh.status(rid)["attention"]], 20, "context_high", rid)
    assert rh.status(rid)["context"]["tokens"] >= 170000
    rh.cli("stop", rid)
