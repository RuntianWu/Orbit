"""RN-E: usage limits (docs/UNATTENDED.md 4.6.6, 4.5 T15/T26/T32/T33/T34/T51, 12.1 RN-E01..E08).

The fake Claude emits real-shaped `rate_limit_event` records and synthetic API-error results. Hibernation (which needs
Slurm) is exercised against stub `sbatch`/`scontrol`/`squeue`/`sacct` programs on the PATH; the full fake Slurm and the
reaper belong to the launch milestone."""
import json
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401

RESET_TEXT = "[orbit: automatic message] Your usage limit has reset."
LIMIT_429 = {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached",
                           "terminal_reason": "blocking_limit"}}


def tids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


def spawn(rh, turns, mode="interactive", start=True, **over):
    rid = rh.new_id()
    rh.scenario(turns=turns)
    over.setdefault("duration_s", 86400 * 30)              # the scaled clock must not end the run before the wait does
    rh.create(rid, mode=mode, prompt="work", **over)
    if start:
        rh.start(rid)
    return rid


def reset_frames(rh):
    return [f for f in rh.frames() if f["text"].startswith(RESET_TEXT)]


# ---- RN-E01 -----------------------------------------------------------------------------------------------------------------

@covers("T15", "T32")
def test_e01_rejected_event_mid_turn_then_output_resumes_sends_no_frame(rh):
    rid = spawn(rh, [[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 3600}}, {"sleep": 1.0},
                      {"say": "b: the CLI waited it out itself"}]])
    st = rh.wait_state(rid, "waiting_limit", 30)
    assert st["substate"] == "in_flight" and st["limits"]["wait_until"] is not None     # the turn is still going
    rh.wait_state(rid, "idle", 30)
    t = tids(rh, rid)
    assert t.index("T15") < t.index("T32") < t.index("T13")                              # back to running by itself
    assert reset_frames(rh) == [] and len(rh.frames()) == 1                              # nothing was sent: only the first prompt
    st = rh.status(rid)
    assert st["limits"]["wait_until"] is None and st["substate"] is None
    lim = rh.run_events(rid, "limit")
    assert lim and lim[0]["status"] == "rejected" and lim[0]["kind"] == "five_hour"
    assert [n for n in rh.notices(rid) if n["kind"] == "limit" and n["level"] == "warn"]
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-E02 -----------------------------------------------------------------------------------------------------------------

def test_e02_a_429_result_waits_for_the_reset_plus_grace_then_one_frame(rh):
    rid = spawn(rh, [[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 4}}, LIMIT_429],
                     [{"say": "resumed"}]])
    st = rh.wait_state(rid, "waiting_limit", 30)
    ev = rh.wait_for(lambda: rh.run_events(rid, "limit"), 10, "limit event", rid)[0]
    assert ev["resets_at"] <= time.time() + 4.5
    grace = ev["wait_until"] - ev["resets_at"]
    assert 3.0 <= grace <= 4.6                                                           # 60 s + 0..30 s on the 0.05 clock
    assert rh.status(rid)["limits"]["wait_until"] == pytest.approx(ev["wait_until"], abs=0.01)
    time.sleep(max(0, ev["resets_at"] + 1.0 - time.time()))
    assert reset_frames(rh) == []                                                        # not at the reset itself: the grace first
    rh.wait_for(lambda: reset_frames(rh), 30, "reset frame", rid)
    assert time.time() >= ev["wait_until"] - 0.2
    rh.wait_state(rid, "idle", 30)
    assert len(reset_frames(rh)) == 1                                                    # exactly one
    assert rh.status(rid)["limits"]["wait_until"] is None and len(rh.starts()) == 1      # the same Claude, held alive
    t = tids(rh, rid)
    assert "T15" in t and "T32" in t
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_e02b_a_limit_while_idle_waits_too(rh):
    rid = spawn(rh, [[{"say": "a"}, {"after": {"seconds": 1.0, "emit": {
        "type": "rate_limit_event", "rate_limit_info": {"status": "rejected", "resetsAt": int(time.time()) + 300,
                                                        "rateLimitType": "five_hour", "utilization": 1.0}}}}], [{"say": "x"}]])
    rh.wait_state(rid, "idle", 30)
    st = rh.wait_state(rid, "waiting_limit", 30)
    assert "T26" in tids(rh, rid) and st["limits"]["wait_until"] > time.time() + 200
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    assert "T35" in tids(rh, rid)


# ---- RN-E03 -----------------------------------------------------------------------------------------------------------------

@covers("T34")
def test_e03_a_reset_beyond_the_deadline_expires_with_a_resume_hint(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"
    rid = spawn(rh, [[{"say": "x"}, {"rate_limit": {"status": "rejected", "resets_in": 7200}}, LIMIT_429],
                     [{"say": "wrapping up"}]], duration_s=300, policy={"deadline": {"grace_s": 100, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "expired" and st["finish_reason"] == "limit_beyond_deadline"
    t = tids(rh, rid)
    assert t[t.index("T15"):t.index("T15") + 2] == ["T15", "T34"]
    res = json.loads(rh.read(rid, "result.json"))
    assert res["state"] == "expired" and res["resume_hint"]["resets_at"] > time.time() + 6000
    assert res["finish_reason"] == "limit_beyond_deadline" and res["report_md"]
    rh.check_invariants(rid)


def test_e03b_on_limit_beyond_deadline_wait_keeps_waiting_until_the_deadline(rh):
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = "0.02"
    rid = spawn(rh, [[{"say": "x"}, {"rate_limit": {"status": "rejected", "resets_in": 7200}}, LIMIT_429]],
                duration_s=300, policy={"deadline": {"grace_s": 100, "warn_at_s": []},
                                        "limit_policy": {"on_limit_beyond_deadline": "wait"}})
    rh.wait_state(rid, "waiting_limit", 30)
    time.sleep(2.0)                                                                      # the wait is longer than the run's time
    assert rh.status(rid)["state"] == "waiting_limit"
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "expired" and st["finish_reason"] == "deadline"                # the deadline still ends it
    assert json.loads(rh.read(rid, "result.json"))["resume_hint"]["resets_at"] > time.time() + 6000
    rh.check_invariants(rid)


# ---- RN-E04 / E09: hibernation, against stub Slurm programs ------------------------------------------------------------------

def sbatch_spec(rh, **over):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt="work", backend="sbatch", duration_s=86400 * 30, **over)
    open(os.path.join(rh.rundir(rid), "launch.sbatch"), "w").write("#!/bin/bash\nexit 0\n")
    return rid


def start_job(rh, rid, job="1900123"):
    return rh.start(rid, "--job-id", job, "--restart-count", "0", "--node", "n0001")


@covers("T33", "T51")
def test_e04_a_long_wait_hibernates_and_the_next_segment_resumes_with_the_reset_prompt(rh):
    rh.stub_slurm()
    rh.scenario(turns=[[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 5}}, LIMIT_429],
                       [{"say": "resumed"}]])
    rid = sbatch_spec(rh, policy={"limit_policy": {"release_after_s": 20}})              # 1 s on the scaled clock
    p = start_job(rh, rid)
    assert p.wait(timeout=60) == 10                                                      # hibernated: allocation released
    st = rh.status(rid)
    assert st["state"] == "queued" and st["substate"] == "hibernating"
    assert "T33" in tids(rh, rid)
    argv = rh.slurm_calls("sbatch")[0].split()
    assert any(a.startswith("--begin=") for a in argv) and "--dependency=afterany:1900123" in argv
    assert os.path.join(rh.rundir(rid), "launch.sbatch") in argv
    succ = json.load(open(os.path.join(rh.rundir(rid), "successor.json")))
    assert succ["job_id"] == "1900456" and succ["begin"] is not None
    wait_until = st["limits"]["wait_until"]
    assert wait_until > time.time()
    assert len(rh.starts()) == 1                                                         # Claude stopped, and has not run since
    # the --begin job starts (here: at once; the real scheduler would hold it until the reset)
    start_job(rh, rid, "1900456")
    rh.wait_for(lambda: "T51" in tids(rh, rid), 30, "T51", rid)
    assert rh.status(rid)["state"] == "waiting_limit" and len(rh.starts()) == 1          # segment 2 holds without Claude
    rh.wait_state(rid, "idle", 40)
    assert time.time() >= wait_until - 0.5
    assert len(rh.starts()) == 2 and len(reset_frames(rh)) == 1                          # resumed, told once
    argv2 = rh.starts()[1]["argv"]
    assert "--resume" in argv2
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


@covers("T33")
def test_e09_a_short_wait_that_straddles_the_job_end_hibernates_too(rh):
    rh.stub_slurm(job_end_in=40)                                                         # job ends in 40 s; lead 600 s = 30 s
    rh.scenario(turns=[[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 12}}, LIMIT_429]])
    rid = sbatch_spec(rh)                                                                # release_after_s stays 7200 s (360 s)
    t0 = time.time()
    p = start_job(rh, rid)
    assert p.wait(timeout=30) == 10
    assert time.time() - t0 < 25                                                         # at the limit, not at the job end
    st = rh.status(rid)
    assert st["state"] == "queued" and st["substate"] == "hibernating"
    assert st["limits"]["wait_until"] - time.time() < 360                                # far under release_after_s
    assert "--begin=" in " ".join(rh.slurm_calls("sbatch"))
    rh.check_invariants(rid)


def test_e09b_a_wait_that_ends_well_before_the_job_end_just_holds(rh):
    rh.stub_slurm(job_end_in=86400)
    rh.scenario(turns=[[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 3}}, LIMIT_429], [{"say": "back"}]])
    rid = sbatch_spec(rh)
    p = start_job(rh, rid)
    rh.wait_state(rid, "waiting_limit", 30)
    rh.wait_state(rid, "idle", 40)                                                       # woke by itself: never released
    assert p.poll() is None and "T33" not in tids(rh, rid) and len(rh.starts()) == 1
    rh.cli("stop", rid, "--wait", 20)


def test_e09c_a_detached_run_cannot_release_so_a_long_wait_holds(rh):
    rid = spawn(rh, [[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 7200}}, LIMIT_429]],
                policy={"limit_policy": {"release_after_s": 20}})
    rh.wait_state(rid, "waiting_limit", 30)
    time.sleep(2.0)
    st = rh.status(rid)
    assert st["state"] == "waiting_limit" and "T33" not in tids(rh, rid)
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-E05 -----------------------------------------------------------------------------------------------------------------

def test_e05_temporarily_limiting_is_transient_not_a_limit(rh):
    rid = spawn(rh, [[{"say": "a"}, {"api_error": {"slug": "rate_limit", "status": 429,
                                                   "text": "API Error: 429 Server is temporarily limiting requests"}}],
                     [{"say": "all good again"}]])
    rh.wait_state(rid, "idle", 30)
    rh.wait_for(lambda: any(f["text"] == "continue" for f in rh.frames()), 30, "the retry", rid)
    rh.wait_state(rid, "idle", 30)
    t = tids(rh, rid)
    assert "T15" not in t and "T26" not in t                                             # never a usage-limit wait
    assert rh.status(rid)["limits"]["wait_until"] is None
    assert not [n for n in rh.notices(rid) if n["kind"] == "limit"]
    assert [f["text"] for f in rh.frames()].count("continue") == 1
    rh.cli("stop", rid, "--wait", 20)


def test_e05b_a_server_error_keeps_retrying_and_flags_api_trouble_but_never_ends_the_run(rh):
    err = {"api_error": {"slug": "server_error", "status": 529, "text": "overloaded"}}
    rid = spawn(rh, [[{"say": "a"}, err]], policy={"limit_policy": {"transient_max_attempts": 2}})
    rh.wait_for(lambda: any(a["kind"] == "api_trouble" for a in rh.status(rid)["attention"]), 40, "api_trouble", rid)
    st = rh.status(rid)
    assert st["state"] in ("idle", "running") and not st["terminal"]
    assert [n for n in rh.notices(rid) if n["kind"] == "attention" and n["data"].get("flag") == "api_trouble"]
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-E06 -----------------------------------------------------------------------------------------------------------------

def test_e06_utilization_above_the_reserve_raises_limit_high_and_clears(rh):
    def ev(util, typ="five_hour"):
        return {"rate_limit": {"status": "allowed", "utilization": util, "type": typ}}
    rid = spawn(rh, [[{"say": "a"}, ev(0.5)], [{"say": "b"}, ev(0.9)], [{"say": "c"}, ev(97, "seven_day")],
                     [{"say": "d"}, ev(0.2)]])
    rh.wait_state(rid, "idle", 30)
    assert rh.status(rid)["limits"]["five_hour"] == 0.5 and not rh.status(rid)["attention"]
    rh.send(rid, "next")
    rh.wait_for(lambda: any(a["kind"] == "limit_high" for a in rh.status(rid)["attention"]), 30, "limit_high", rid)
    assert rh.status(rid)["limits"]["five_hour"] == 0.9
    assert [n for n in rh.notices(rid) if n["data"].get("flag") == "limit_high"]
    rh.wait_state(rid, "idle", 30)
    rh.send(rid, "next")                                                                 # a weekly figure of 97 percent (read as 0.97)
    rh.wait_for(lambda: rh.status(rid)["limits"]["seven_day"] == 0.97, 30, "weekly figure", rid)
    rh.wait_state(rid, "idle", 30)
    assert any(a["kind"] == "limit_high" for a in rh.status(rid)["attention"])           # it does not clear the five-hour flag
    rh.send(rid, "next")
    rh.wait_for(lambda: not any(a["kind"] == "limit_high" for a in rh.status(rid)["attention"]), 30, "cleared", rid)
    assert "T15" not in tids(rh, rid)                                                    # throttle, never a wait
    rh.cli("stop", rid, "--wait", 20)


def test_e06b_limit_high_stretches_redrive_gaps_and_skips_scheduled_fires(rh):
    hi = {"rate_limit": {"status": "allowed", "utilization": 0.95}}
    rid = spawn(rh, [[{"say": "a"}, hi, {"tool": {"name": "Bash", "input": {"command": "x"}, "output": "o"}}]], mode="goal",
                policy={"drive": {"goal": "g", "done_criteria": "d"}})
    rh.wait_for(lambda: any(a["kind"] == "limit_high" for a in rh.status(rid)["attention"]), 30, "limit_high", rid)
    rh.wait_state(rid, "idle", 30)
    time.sleep(3.0)                                                                      # a normal gap is 0.75 s; a stretched one 15 s
    assert len(rh.frames()) == 1 and rh.status(rid)["state"] == "idle"
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    rid2 = spawn(rh, [[{"say": "a"}, hi]], mode="scheduled",
                 policy={"drive": {"schedule": {"every_s": 20, "prompt": "tick", "catch_up": "skip"}}})
    rh.wait_for(lambda: any(a["kind"] == "limit_high" for a in rh.status(rid2)["attention"]), 30, "limit_high", rid2)
    rh.wait_state(rid2, "idle", 30)
    time.sleep(3.0)                                                                      # several 1 s slots pass
    assert [f for f in rh.frames() if f["text"] == "tick"] == []
    assert rh.run_events(rid2, "schedule_skip")
    rh.cli("stop", rid2, "--wait", 20)


# ---- RN-E07 -----------------------------------------------------------------------------------------------------------------

def date_shim(rh, answer_in=6, fail=False):
    log = os.path.join(rh.tmp, "date-calls.txt")
    body = '#!/bin/sh\necho "TZ=$TZ $@" >> "%s"\n' % log
    body += "exit 1\n" if fail else '"%s" -c "import time;print(int(time.time()+%s))"\n' % (rh.py, answer_in)
    rh.shim("date", body)
    return log


def text_only_limit(text):
    return [[{"say": "a"}, {"api_error": {"slug": "rate_limit", "status": 429, "text": text,
                                          "terminal_reason": "blocking_limit"}}], [{"say": "resumed"}]]


@covers("T15", "T32")
def test_e07_text_only_reset_with_a_zone_is_parsed_by_date(rh):
    log = date_shim(rh, answer_in=6)
    t0 = time.time()
    rid = spawn(rh, text_only_limit("You've hit your limit · resets 3pm (America/Los_Angeles)"))
    rh.wait_state(rid, "waiting_limit", 30)
    st = rh.status(rid)
    wu = st["limits"]["wait_until"]
    assert t0 + 6 + 2.0 <= wu <= time.time() + 6 + 4.6                                   # the date answer (whole seconds) plus the grace
    assert open(log).read().strip() == "TZ=America/Los_Angeles -d 3pm +%s"
    rh.wait_state(rid, "idle", 40)
    assert len(reset_frames(rh)) == 1 and time.time() >= wu - 0.2
    rh.cli("stop", rid, "--wait", 20)


def test_e07b_text_without_a_zone_or_a_failing_date_falls_back_to_the_probe_schedule(rh):
    log = date_shim(rh, fail=True)
    t0 = time.time()
    rid = spawn(rh, text_only_limit("You've hit your limit · resets 3pm (America/Los_Angeles)"))
    rh.wait_state(rid, "waiting_limit", 30)
    wu = rh.status(rid)["limits"]["wait_until"]
    assert t0 + 55 <= wu <= time.time() + 61                                             # the first probe: 20 minutes = 60 s here
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    rh.reset_fake()
    rid2 = spawn(rh, text_only_limit("You've hit your limit, try again later"))
    rh.wait_state(rid2, "waiting_limit", 30)
    assert rh.status(rid2)["limits"]["wait_until"] - time.time() > 50
    assert len(open(log).read().splitlines()) == 1                                       # no zone, no `date` call
    rh.cli("stop", rid2, "--wait", 20)


def test_e07c_a_seen_resets_at_beats_the_text(rh):
    log = date_shim(rh, answer_in=3000)
    rid = spawn(rh, [[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 2}},
                      {"api_error": {"slug": "rate_limit", "status": 429, "text": "resets 3pm (America/Los_Angeles)",
                                     "terminal_reason": "blocking_limit"}}], [{"say": "resumed"}]])
    rh.wait_state(rid, "waiting_limit", 30)
    rh.wait_state(rid, "idle", 40)                                                       # waited about 2 s + grace, not 3000 s
    assert not os.path.exists(log)
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-E08 -----------------------------------------------------------------------------------------------------------------

@covers("T48", "T51", "T18", "T32")
def test_e08_a_multi_day_wait_survives_node_failures_and_resumes_at_the_end(rh):
    rid = spawn(rh, [[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 2 * 86400}}, LIMIT_429],
                     [{"say": "resumed after two days"}]], duration_s=86400 * 90)
    st = rh.wait_state(rid, "waiting_limit", 30)
    assert st["limits"]["wait_until"] > time.time() + 2 * 86400 - 60                      # a wait of two days (real seconds)
    assert st["deadline_in_s"] > 3 * 86400 and not st["terminal"]
    # node failure 1: supervisor and Claude vanish together
    rh.kill9(rh.holder(rid)["pid"])
    rh.kill9(rh.starts()[0]["pid"])
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: "T51" in tids(rh, rid), 30, "T51", rid)
    assert rh.status(rid)["state"] == "waiting_limit" and len(rh.starts()) == 1           # held, no Claude started
    assert rh.holder(rid)["epoch"] == 2
    # node failure 2, and the reset time arrives while the node is down (the state file says the wait ends in 3 s)
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(0.3)
    sp = os.path.join(rh.rundir(rid), "state.json")
    state = json.load(open(sp))
    state["limits"]["wait_until"] = round(time.time() + 3, 3)
    with open(sp, "w") as fh:
        json.dump(state, fh)
    rh.start(rid)
    rh.wait_for(lambda: tids(rh, rid).count("T51") == 2, 30, "second T51", rid)
    assert len(rh.starts()) == 1                                                         # still waiting for the reset
    rh.wait_state(rid, "idle", 40)
    assert len(rh.starts()) == 2 and "--resume" in rh.starts()[1]["argv"]
    assert len(reset_frames(rh)) == 1                                                    # one reset prompt, after the wait
    assert rh.starts()[1]["env"].get("CLAUDE_CODE_RESUME_INTERRUPTED_TURN") == "1"       # a resume after a crash
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_e10_on_limit_stop_ends_the_run_with_a_report_and_a_resume_hint(rh):
    rid = spawn(rh, [[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 3600}}, LIMIT_429],
                     [{"say": "wrapping up"}]], policy={"limit_policy": {"on_limit": "stop"},
                                                         "deadline": {"grace_s": 20, "warn_at_s": []}})
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "stopped" and st["finish_reason"] == "user_stop"
    t = tids(rh, rid)
    assert t[t.index("T15"):t.index("T15") + 2] == ["T15", "T34"] and t[-1] == "T44"
    assert any(f["text"].startswith("[orbit: wrap up]") for f in rh.frames())             # it was asked for a report first
    res = json.loads(rh.read(rid, "result.json"))
    assert res["resume_hint"]["resets_at"] > time.time() + 3000 and res["report_md"]
    rh.check_invariants(rid)
