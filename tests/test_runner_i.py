"""RN-I (the parts that need no Slurm): one supervisor per run, the epoch, the lease and self-fencing, signals
(docs/UNATTENDED.md 4.6.2, 4.6.9, 4.7.3 F4, F10)."""
import json
import os
import signal
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def alive(pid):
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    try:
        import subprocess
        out = subprocess.check_output(["ps", "-o", "stat=", "-p", str(pid)]).decode().strip()
        return bool(out) and not out.startswith("Z")
    except Exception:
        return True


def up(rh, **over):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"up"}]', **over)
    p = rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    return rid, p


def test_i07_two_starts_at_once_exactly_one_runs(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"up"}]')
    a, b = rh.start(rid), rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    time.sleep(1.0)
    codes = sorted([x.returncode for x in (a, b) if x.poll() is not None])
    assert codes == [75]                                         # the loser exits 75, the winner is still running
    assert len(rh.starts()) == 1 and rh.holder(rid)["epoch"] == 1
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)


def test_i08_kill9_then_restart_after_the_lease_and_leftover_claude_is_killed(rh):
    rid, p = up(rh)
    first_claude = rh.starts()[0]["pid"]
    sup = rh.holder(rid)["pid"]
    rh.kill9(sup)
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "second claude", rid)
    rh.wait_state(rid, "idle", 30)
    assert not alive(first_claude)                               # one Claude per session
    assert rh.holder(rid)["epoch"] == 2
    assert [t[2] for t in rh.transitions(rid)].count("T48") == 1
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_i09_a_higher_epoch_supersedes_the_old_holder(rh):
    rid, p = up(rh)
    cpid = rh.starts()[0]["pid"]
    open(os.path.join(rh.rundir(rid), "epoch", "000099"), "w").write("{}")      # a successor claimed the run
    assert p.wait(timeout=20) == 75
    time.sleep(0.5)
    assert not alive(cpid)                                       # the old holder's Claude is dead: one writer left


def test_i10_failing_heartbeat_writes_fence_the_supervisor(rh):
    fault = os.path.join(rh.tmp, "hb-fail")
    rh.env["ORBIT_RUNNER_HB_FAIL_FILE"] = fault
    rid, p = up(rh)
    cpid = rh.starts()[0]["pid"]
    open(fault, "w").write("1")
    assert p.wait(timeout=30) == 76
    time.sleep(0.5)
    assert not alive(cpid)


def test_i11_sigterm_without_a_stop_is_a_cancellation_from_outside(rh):
    rid, p = up(rh)
    os.kill(rh.holder(rid)["pid"], signal.SIGTERM)
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "stopped" and st["finish_reason"] == "cancelled_external"
    assert p.wait(timeout=10) == 0
    rh.check_invariants(rid)


def test_i12_a_stale_heartbeat_makes_the_cli_apply_ops_itself(rh):
    rid, p = up(rh)
    rh.sigstop(rh.holder(rid)["pid"])                            # frozen supervisor: its lease runs out (6 s on this clock)
    try:
        time.sleep(6.5)
        env = rh.cli("pause", rid)
        assert env["ok"] and env["data"]["by"] == "cli" and env["data"]["applied"] is True
    finally:
        rh.sigcont(rh.holder(rid)["pid"])
        rh.kill9(rh.holder(rid)["pid"])


# ---- the rest of RN-I that needs no Slurm: epochs, leases, fencing, requeue rules, walltime signals -----------------------------
# A second node is simulated by editing holder.json's `host`: the flock is then not trusted and only the lease rules of 4.6.2 count.

def sbatch_spec(rh, prompt='@fake:[{"say":"up"}]', **over):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt=prompt, backend="sbatch", duration_s=86400 * 30, **over)
    open(os.path.join(rh.rundir(rid), "launch.sbatch"), "w").write("#!/bin/bash\nexit 0\n")
    return rid


def start_job(rh, rid, job="1900123", restart="0", node="n0001"):
    return rh.start(rid, "--job-id", job, "--restart-count", restart, "--node", node)


def move_holder(rh, rid, host="other-node"):
    p = os.path.join(rh.rundir(rid), "holder.json")
    h = json.load(open(p))
    h["host"] = host
    with open(p, "w") as fh:
        json.dump(h, fh)


def last_epoch(rh, rid):
    return max(int(n) for n in os.listdir(os.path.join(rh.rundir(rid), "epoch")) if n.isdigit())


def test_i04_usr1_hands_the_segment_to_a_successor_that_resumes_the_same_session(rh):
    rh.stub_slurm(job_end_in=3600)
    rid = sbatch_spec(rh)
    p = start_job(rh, rid)
    st = rh.wait_state(rid, "idle", 30)
    sid, first_claude = st["session_id"], rh.starts()[0]["pid"]
    os.kill(p.pid, signal.SIGUSR1)                               # `--signal=B:USR1@600`: the segment is ending
    assert p.wait(timeout=40) == 10                              # handed off, allocation released
    st = rh.status(rid)
    assert st["state"] == "queued" and st["substate"] == "segment_handoff" and not st["terminal"]
    assert [t[2] for t in rh.transitions(rid)][-1] == "T30"
    assert any(f["text"].startswith("[orbit: segment ending]") for f in rh.frames())    # Claude was asked for a checkpoint
    argv = rh.slurm_calls("sbatch")[0].split()
    assert "--dependency=afterany:1900123" in argv and os.path.join(rh.rundir(rid), "launch.sbatch") in argv
    assert not any(a.startswith("--begin") for a in argv)
    succ = json.load(open(os.path.join(rh.rundir(rid), "successor.json")))
    assert succ["job_id"] == "1900456" and succ["kind"] == "afterany"
    assert not alive(first_claude)
    assert [n for n in rh.notices(rid) if n["kind"] == "successor"]
    # the successor job starts: same session, resumed, deadline not extended
    dl = st["deadline_ts"]
    start_job(rh, rid, "1900456")
    st2 = rh.wait_state(rid, "idle", 40)
    assert st2["session_id"] == sid and st2["segment"] == 2 and st["segment"] == 1      # a new segment, the same session
    assert len(rh.starts()) == 2 and "--resume" in rh.starts()[1]["argv"]
    assert rh.starts()[1]["argv"][rh.starts()[1]["argv"].index("--resume") + 1] == sid
    assert st2["deadline_ts"] == dl
    assert rh.holder(rid)["epoch"] == 2 and rh.holder(rid)["job_id"] == "1900456"
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_i04b_usr1_while_a_turn_runs_waits_for_the_checkpoint_then_hands_off(rh):
    rh.stub_slurm(job_end_in=3600)
    rh.scenario(turns=[[{"say": "busy"}, {"tool": {"name": "Bash", "input": {"command": "x"}, "output": "o", "seconds": 3}},
                        {"say": "checkpoint saved"}]])
    rid = sbatch_spec(rh, prompt="work")
    p = start_job(rh, rid)
    rh.wait_state(rid, "running", 30)
    os.kill(p.pid, signal.SIGUSR1)
    assert p.wait(timeout=60) == 10
    assert [t[2] for t in rh.transitions(rid)][-1] == "T30"          # the turn finished first, so it was idle at the hand-off
    assert "checkpoint saved" in [t for t in transcript_texts(rh, rid)]       # the turn was allowed to finish
    rh.check_invariants(rid)


def transcript_texts(rh, rid):
    sid = (rh.status(rid) or {}).get("session_id")
    out = []
    root = os.path.join(rh.home, "claude", "projects")
    for d in os.listdir(root) if os.path.isdir(root) else []:
        f = os.path.join(root, d, "%s.jsonl" % sid)
        if os.path.exists(f):
            for line in open(f):
                rec = json.loads(line)
                if rec.get("type") == "assistant":
                    out += [b["text"] for b in rec["message"]["content"] if b.get("type") == "text"]
    return out


def test_i05_a_requeue_takes_over_at_once_but_an_unrelated_start_waits_for_the_lease(rh):
    rh.stub_slurm()
    rid = sbatch_spec(rh)
    p = start_job(rh, rid)
    rh.wait_state(rid, "idle", 30)
    rh.kill9(rh.holder(rid)["pid"])                              # the node fails
    rh.kill9(rh.starts()[0]["pid"])
    time.sleep(0.3)
    move_holder(rh, rid)                                         # the holder lived on another node: its pid says nothing here
    t0 = time.time()
    start_job(rh, rid, "1900123", restart="1")                   # Slurm requeued the same job: SLURM_RESTART_COUNT 1
    rh.wait_for(lambda: rh.holder(rid)["epoch"] == 2, 20, "takeover", rid)
    assert time.time() - t0 < 4.0                                # R1: no waiting for a lease
    assert rh.holder(rid)["rule"] == "R1" and rh.holder(rid)["restart_count"] == 1
    st = rh.wait_state(rid, "idle", 30)
    ids = [t[2] for t in rh.transitions(rid)]
    assert ids.count("T48") == 1 and "--resume" in rh.starts()[1]["argv"]
    assert rh.starts()[1]["env"].get("CLAUDE_CODE_RESUME_INTERRUPTED_TURN") == "1"
    assert st["session_id"]
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_i05b_a_start_with_no_rule_waits_until_the_heartbeat_is_a_lease_old(rh):
    rid, p = up(rh)
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(0.2)
    move_holder(rh, rid)
    killed_at = time.time()
    rh.start(rid)                                                # no job ids, no way to tell: only the lease (R3) applies
    time.sleep(2.0)
    assert rh.holder(rid)["epoch"] == 1                          # still waiting
    rh.wait_for(lambda: rh.holder(rid)["epoch"] == 2, 30, "R3 takeover", rid)
    assert time.time() - killed_at >= 5.0                        # 120 s on the 0.05 clock, from the last heartbeat
    assert rh.holder(rid)["rule"] == "R3"
    rh.wait_state(rid, "idle", 30)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_i05c_a_job_that_is_gone_from_the_queue_is_taken_over_at_once(rh):
    rh.stub_slurm()
    rid = sbatch_spec(rh)
    start_job(rh, rid)
    rh.wait_state(rid, "idle", 30)
    rh.kill9(rh.holder(rid)["pid"])
    rh.kill9(rh.starts()[0]["pid"])
    time.sleep(0.2)
    move_holder(rh, rid)
    rh.slurm_set("alive", "1900123")                             # the old job is still listed: not gone, so no R2
    t0 = time.time()
    q = start_job(rh, rid, "1900456")
    time.sleep(2.0)
    assert rh.holder(rid)["epoch"] == 1
    rh.slurm_set("alive", "")                                    # now squeue lists nothing and sacct says COMPLETED
    rh.wait_for(lambda: rh.holder(rid)["epoch"] == 2, 20, "R2 takeover", rid)
    assert time.time() - t0 < 12 and rh.holder(rid)["rule"] == "R2"
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 20)


def test_i06_sigterm_with_a_stop_waiting_is_a_user_stop_not_a_cancellation(rh):
    rid, p = up(rh)
    rh.sigstop(rh.holder(rid)["pid"])
    try:
        env = rh.cli("stop", rid)                                # the supervisor is frozen: the stop is only written down
        assert env["ok"] and env["data"]["applied"] is False
        os.kill(rh.holder(rid)["pid"], signal.SIGTERM)           # and then the signal arrives
    finally:
        rh.sigcont(rh.holder(rid)["pid"])
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "stopped" and st["finish_reason"] == "user_stop"
    assert p.wait(timeout=10) == 0
    rh.check_invariants(rid)


def test_i06b_a_cancelled_run_is_not_continued_by_itself(rh):
    rid, p = up(rh)
    os.kill(rh.holder(rid)["pid"], signal.SIGTERM)
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "stopped" and st["finish_reason"] == "cancelled_external"
    time.sleep(1.0)
    assert len(rh.starts()) == 1 and rh.status(rid)["state"] == "stopped"
    res = json.loads(rh.read(rid, "result.json"))
    assert res["state"] == "stopped" and res["finish_reason"] == "cancelled_external"
    assert rh.start(rid).wait(timeout=20) == 0                   # a start after a terminal state ends harmlessly
    assert rh.status(rid)["state"] == "stopped" and len(rh.starts()) == 1


def test_i06c_sigterm_at_the_walltime_hands_off_when_the_deadline_is_later(rh):
    rh.stub_slurm(job_end_in=3)                                  # the job ends in 3 s: SIGTERM is the walltime kill
    rid = sbatch_spec(rh)
    p = start_job(rh, rid)
    rh.wait_state(rid, "idle", 30)
    cpid = rh.starts()[0]["pid"]
    os.kill(p.pid, signal.SIGTERM)
    assert p.wait(timeout=30) == 10                              # successor submitted, nothing left running
    st = rh.status(rid)
    assert st["state"] == "queued" and st["substate"] == "segment_handoff"
    assert "--dependency=afterany:1900123" in rh.slurm_calls("sbatch")[0]
    assert not alive(cpid)                                       # no zombie Claude
    rh.check_invariants(rid)


def test_i06d_no_successor_means_expired_with_a_report(rh):
    rh.stub_slurm(job_end_in=3)
    open(os.path.join(rh.slurm_dir, "sbatch_fail"), "w").write("QOSMaxSubmitJobPerUserLimit")
    rid = sbatch_spec(rh)
    p = start_job(rh, rid)
    rh.wait_state(rid, "idle", 30)
    cpid = rh.starts()[0]["pid"]
    os.kill(p.pid, signal.SIGTERM)
    st = rh.wait_terminal(rid, 30)
    assert st["state"] == "expired" and st["finish_reason"] == "walltime_no_successor"
    assert os.path.exists(os.path.join(rh.rundir(rid), "report.md"))
    succ = json.load(open(os.path.join(rh.rundir(rid), "successor.json")))
    assert not succ.get("job_id") and "QOSMaxSubmit" in (succ.get("last_error") or "")
    assert p.wait(timeout=20) == 0 and not alive(cpid)
    rh.check_invariants(rid)


def test_i09_a_frozen_supervisor_is_superseded_and_self_fences_when_it_wakes(rh):
    rid, p = up(rh)
    old_sup, old_claude = rh.holder(rid)["pid"], rh.starts()[0]["pid"]
    rh.sigstop(old_sup)                                          # frozen (a stalled node, a paused VM): no heartbeat
    try:
        move_holder(rh, rid)                                     # the successor runs on another node
        time.sleep(7.0)                                          # longer than the 6 s lease
        b = rh.start(rid)
        rh.wait_for(lambda: last_epoch(rh, rid) == 2, 30, "successor epoch", rid)
        assert rh.holder(rid)["rule"] == "R3" and rh.holder(rid)["pid"] == b.pid
        rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "successor's Claude", rid)
        assert not alive(old_claude)                             # the old session's Claude was killed by the successor
    finally:
        rh.sigcont(old_sup)
    assert p.wait(timeout=30) == 75                              # it wakes, sees epoch 2 at its next heartbeat and leaves
    rh.wait_state(rid, "idle", 30)
    assert rh.holder(rid)["pid"] == b.pid and last_epoch(rh, rid) == 2
    alive_claudes = [s["pid"] for s in rh.starts() if alive(s["pid"])]
    assert alive_claudes == [rh.starts()[-1]["pid"]]             # exactly one Claude, one writer on the session file
    epochs = [e["epoch"] for e in rh.events(rid) if e.get("type") == "orbit_run" and "epoch" in e]
    assert 2 in epochs and epochs == sorted(epochs), " ".join("%s:%s:%s" % (e.get("sub"), e.get("epoch"), e.get("to") or e.get("class") or "") for e in rh.events(rid) if e.get("type") == "orbit_run")
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_i09b_a_holder_whose_heartbeat_is_alive_is_never_taken_over(rh):
    rid, p = up(rh)
    move_holder(rh, rid)                                         # pretend it lives on another node: only the heartbeat speaks
    t0 = time.time()
    b = rh.start(rid)
    assert b.wait(timeout=60) == 75                              # it sees the heartbeat move and leaves
    assert 0.2 <= time.time() - t0 < 20
    assert rh.holder(rid)["epoch"] == 1 and p.poll() is None and last_epoch(rh, rid) == 1
    assert rh.status(rid)["state"] == "idle" and len(rh.starts()) == 1
    rh.cli("stop", rid, "--wait", 20)


def test_i10_a_supervisor_that_cannot_write_fences_itself_before_a_successor_may_take_over(rh):
    fault = os.path.join(rh.tmp, "hb-fail")
    rh.env["ORBIT_RUNNER_HB_FAIL_FILE"] = fault
    rid, p = up(rh)
    cpid = rh.starts()[0]["pid"]
    open(fault, "w").write("1")
    t0 = time.time()
    assert p.wait(timeout=40) == 76
    took = time.time() - t0
    assert 3.0 <= took <= 6.0                                    # 90 s on the 0.05 clock: before the lease (120 s = 6 s) runs out
    assert not alive(cpid)
    assert "self-fencing" in rh.read(rid, "logs/supervisor.log")
    # a successor on "another node" takes over after the lease, and the fenced one stays gone
    os.unlink(fault)
    move_holder(rh, rid)
    rh.start(rid)
    rh.wait_for(lambda: last_epoch(rh, rid) == 2, 40, "takeover after the fence", rid)
    rh.wait_state(rid, "idle", 30)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)
