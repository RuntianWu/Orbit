"""RN-I13: `reap`, the table of docs/UNATTENDED.md 4.8, row by row (and rows T05, T06, T45, T46, T48 of 4.5).

The runs here are PLANTED: `create` makes a real run directory, then its state, heartbeat and holder are set to what a dead
supervisor would have left behind, and the fake Slurm's job is put into the state the row names (`ctl finish`, `hold`,
`suspend`, `cancel-by`). That keeps every row to a second or two; the end-to-end versions with real supervisors are in
test_runner_slurm.py (hibernation, node failure) and test_runner_i.py (kill -9)."""
import json
import os
import socket
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401

HOST = socket.gethostname().split(".")[0]                 # what the runner calls this host
JOB_SCRIPT = "#!/bin/bash\n#SBATCH -J orbit_planted\nsleep 600\n"


def sh(rh, *argv):
    p = subprocess.run(list(argv), env=rh.cmd_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30, cwd=rh.tmp)
    return p.returncode, p.stdout.decode(), p.stderr.decode()


def submit(rh, hold=False):
    path = os.path.join(rh.tmp, "planted.sh")
    open(path, "w").write(JOB_SCRIPT)
    rc, out, err = sh(rh, "sbatch", "--parsable", "-t", "60", *(["-H"] if hold else []), path)
    assert rc == 0, err
    return out.strip()


def job_in(rh, final=None, hold=False):
    """A fake job in the state a row needs: None = running, 'PENDING' = held, 'SUSPENDED', or a final Slurm state."""
    jid = submit(rh, hold=(final == "PENDING"))
    if final == "PENDING":
        rh.wait_for(lambda: rh.job_state(jid) == "PENDING", 10, "pending")
        return jid
    rh.wait_job(jid, "RUNNING", 10)
    if final == "SUSPENDED":
        rh.slurm_ctl("suspend", jid)
        rh.wait_job(jid, "SUSPENDED", 10)
    elif final:
        rh.slurm_ctl("finish", jid, final)
        rh.wait_job(jid, final, 10)
    return jid


def planted(rh, state="running", job=None, hb_age=100.0, substate=None, backend="sbatch", segment=1, started=True,
            create_over=None, state_over=None):
    """A run that looks like a supervisor left it: `hb_age` seconds since its last heartbeat (None: never wrote one)."""
    rid = rh.new_id()
    rh.create(rid, backend=backend, mode="interactive", prompt="x", duration_s=86400, **(create_over or {}))
    rd = rh.rundir(rid)
    sp = os.path.join(rd, "state.json")
    st = json.load(open(sp))
    st.update(state=state, substate=substate, job_id=job, segment=segment, since=time.time() - 200)
    if started:
        st["deadline"]["started"] = time.time() - 100
        st["deadline"]["deadline_ts"] = time.time() + 86400 * 0.05
    for k, v in (state_over or {}).items():
        st[k] = v
    json.dump(st, open(sp, "w"))
    if hb_age is not None:
        hb = os.path.join(rd, "heartbeat")
        open(hb, "w").write("{}")
        t = time.time() - hb_age
        os.utime(hb, (t, t))
    return rid


def reap(rh, rid, *flags):
    env = rh.cli("reap", rid, *flags)
    assert env["ok"], env
    return env["data"]


def one(rh, rid, apply=True):
    data = reap(rh, rid, *(["--apply"] if apply else []))
    assert len(data["findings"]) == 1, data
    return data["findings"][0]


def in_table(rh, rid, final_to):
    tr = [t for t in rh.transitions(rid)][-1]
    assert (tr[0], tr[1], tr[2]) in rh.table(), tr
    assert tr[1] == final_to


# ---- a live holder is left alone, a dry run changes nothing ------------------------------------------------------------------------------

def test_reap_leaves_a_run_with_a_fresh_heartbeat_alone(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh), hb_age=0.0)
    assert reap(rh, rid, "--apply")["findings"] == []
    assert rh.status(rid)["state"] == "running"


def test_reap_is_dry_by_default(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh, "COMPLETED"))
    f = one(rh, rid, apply=False)
    assert f["to"] == "lost" and "applied" not in f
    assert rh.status(rid)["state"] == "running"


# ---- 4.8, row by row ----------------------------------------------------------------------------------------------------------------------

@covers("T48")
def test_row_job_pending_again_is_a_requeue(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh, "PENDING"))
    f = one(rh, rid)
    assert f["finding"] == "requeued" and f["to"] == "queued" and f["tid"] == "T48" and f["applied"] is True
    st = rh.status(rid)
    assert st["state"] == "queued" and st["substate"] == "requeued" and not st["terminal"]
    in_table(rh, rid, "queued")


def test_row_job_running_with_a_stale_heartbeat_is_attention_not_a_state_change(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh), hb_age=8.0)               # over the 6 s lease, under the 45 s of "suspect"
    f = one(rh, rid)
    assert f["finding"] == "stale" and f["to"] is None and not f.get("suspect")
    st = rh.status(rid)
    assert st["state"] == "running" and [a["kind"] for a in st["attention"]] == ["stale"]
    assert rh.transitions(rid)[-1][2] == "T01"                        # nothing was written to the state machine


def test_row_job_running_and_silent_for_15_minutes_is_suspect(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh), hb_age=100.0)             # 15 minutes is 45 s on this clock
    f = one(rh, rid)
    assert f["finding"] == "stale" and f["suspect"] is True
    notes = [n for n in rh.notices(rid) if n["kind"] == "attention"]
    assert notes and notes[-1]["data"]["suspect"] is True
    again = one(rh, rid)                                                 # a second reap says it again but does not repeat the notice
    assert len([n for n in rh.notices(rid) if n["kind"] == "attention"]) == len(notes)


def test_row_job_suspended_is_expected_silence(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh, "SUSPENDED"))
    f = one(rh, rid)
    assert f["finding"] == "suspended" and f["to"] is None
    assert rh.status(rid)["attention"] == []


@covers("T45")
@pytest.mark.parametrize("final,state,to,reason", [
    ("COMPLETED", "running", "lost", "supervisor_exit"),
    ("TIMEOUT", "idle", "lost", "walltime"),
    ("NODE_FAIL", "idle", "lost", "node_fail"),
    ("BOOT_FAIL", "starting", "lost", "boot_fail"),
    ("PREEMPTED", "waiting_approval", "lost", "preempted"),
])
def test_rows_job_gone_and_the_run_is_not_finished_is_lost(rh, final, state, to, reason):
    rh.fake_slurm("account")
    rid = planted(rh, state, job_in(rh, final))
    f = one(rh, rid)
    assert f["to"] == to and f["reason"] == reason and f["tid"] == "T45" and f["observed"]["final"] == final
    st = rh.status(rid)
    assert st["state"] == "lost" and st["terminal"] is True
    res = json.load(open(os.path.join(rh.rundir(rid), "result.json")))
    assert res["state"] == "lost" and res["lost_reason"] == reason
    in_table(rh, rid, "lost")
    assert [n for n in rh.notices(rid) if n["kind"] == "state" and n["data"]["to"] == "lost"]


@covers("T44")
def test_row_timeout_during_the_wrap_up_is_expired(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "finishing", job_in(rh, "TIMEOUT"), state_over={"finish_reason": "deadline"})
    f = one(rh, rid)
    assert f["to"] == "expired" and f["tid"] == "T44"
    st = rh.status(rid)
    assert st["state"] == "expired" and st["finish_reason"] == "deadline"
    in_table(rh, rid, "expired")


def test_row_out_of_memory_is_failed_oom(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh, "OUT_OF_MEMORY"))
    f = one(rh, rid)
    assert f["to"] == "failed" and f["reason"] == "oom"
    assert rh.status(rid)["exit_reason"] == "oom"
    in_table(rh, rid, "failed")


def test_row_cancelled_by_our_uid_with_no_stop_is_cancelled_external(rh):
    rh.fake_slurm("account")
    jid = job_in(rh)
    sh(rh, "scancel", jid)
    rh.wait_job(jid, "CANCELLED", 10)
    rid = planted(rh, "running", jid)
    f = one(rh, rid)
    assert f["to"] == "stopped" and f["reason"] == "cancelled_external"
    st = rh.status(rid)
    assert st["state"] == "stopped" and st["finish_reason"] == "cancelled_external" and st["attention"] == []
    in_table(rh, rid, "stopped")


def test_row_cancelled_by_another_user_also_raises_attention(rh):
    rh.fake_slurm("account")
    jid = job_in(rh)
    rh.slurm_ctl("cancel-by", 4242, jid)
    rh.wait_job(jid, "CANCELLED", 10)
    rid = planted(rh, "running", jid)
    f = one(rh, rid)
    assert f["to"] == "stopped" and f["reason"] == "cancelled_external"
    notes = [n for n in rh.notices(rid) if n["kind"] == "attention"]
    assert notes and notes[-1]["data"]["uid"] == 4242
    assert [a["kind"] for a in rh.status(rid)["attention"]] == ["blocked"]


def test_row_cancelled_while_a_stop_was_asked_is_the_persons_stop(rh):
    rh.fake_slurm("account")
    jid = job_in(rh)
    sh(rh, "scancel", jid)
    rh.wait_job(jid, "CANCELLED", 10)
    rid = planted(rh, "running", jid)
    ids = os.path.join(rh.rundir(rid), "ctl", "ids")
    os.makedirs(ids, exist_ok=True)
    open(os.path.join(ids, "o_0123456789"), "w").write(json.dumps({"op": "stop", "ts": time.time()}))
    f = one(rh, rid)
    assert f["to"] == "stopped" and f["reason"] == "user_stop"


def test_row_failed_with_no_failure_record_is_a_dead_supervisor_that_is_lost_unless_failure_json_says_more(rh):
    """S5: a supervisor killed from outside (scancel -b -s KILL: FAILED 0:9) is `lost`, which Orbit's recovery acts on; the run did
    not fail. A deliberate crash writes failed/supervisor_bug itself before it exits, so that never reaches reap."""
    rh.fake_slurm("account")
    rid = planted(rh, "running", job_in(rh, "FAILED"))
    f = one(rh, rid)
    assert f["to"] == "lost" and f["reason"] == "supervisor_died" and f["tid"] == "T45"
    rid2 = planted(rh, "running", job_in(rh, "FAILED"))
    json.dump({"class": "crash", "exit_reason": "crash_loop"}, open(os.path.join(rh.rundir(rid2), "failure.json"), "w"))
    f2 = one(rh, rid2)
    assert f2["to"] == "failed" and f2["reason"] == "crash_loop"


def test_row_a_job_that_accounting_has_forgotten_is_lost_with_no_reason(rh):
    rh.fake_slurm("account")
    jid = job_in(rh, "COMPLETED")
    rh.slurm_ctl("purge", jid)
    rid = planted(rh, "running", jid)
    f = one(rh, rid)
    assert f["to"] == "lost" and f["reason"] == "unknown"


@covers("T45")
def test_row_detached_with_a_dead_holder_is_lost(rh):
    dead = subprocess.Popen(["true"])
    dead.wait()
    rid = planted(rh, "running", backend="local")
    json.dump({"epoch": 1, "pid": dead.pid, "start_ticks": "1", "host": HOST},
              open(os.path.join(rh.rundir(rid), "holder.json"), "w"))
    f = one(rh, rid)
    assert f["to"] == "lost" and f["reason"] == "supervisor_exit" and f["finding"] == "supervisor_gone"
    assert rh.status(rid)["state"] == "lost"


def test_row_detached_with_a_live_holder_and_a_stale_heartbeat_is_only_attention(rh):
    rid = planted(rh, "running", backend="local", hb_age=8.0)
    sleeper = subprocess.Popen(["sleep", "60"])                         # a live process that is not this one
    try:
        json.dump({"epoch": 1, "pid": sleeper.pid, "start_ticks": None, "host": HOST},
                  open(os.path.join(rh.rundir(rid), "holder.json"), "w"))
        f = one(rh, rid)
        assert f["finding"] == "stale" and rh.status(rid)["state"] == "running"
    finally:
        sleeper.kill()
        sleeper.wait()


# ---- queued runs (T05, T06) ------------------------------------------------------------------------------------------------------------------

def test_a_queued_run_whose_job_waits_in_the_queue_is_healthy(rh):
    rh.fake_slurm("account")
    rid = planted(rh, "queued", job_in(rh, "PENDING"), hb_age=None, started=False)
    assert reap(rh, rid, "--apply")["findings"] == []


@covers("T05")
def test_t05_a_queued_job_that_vanished_before_it_started_is_lost(rh):
    rh.fake_slurm("account")
    jid = job_in(rh, "COMPLETED")
    rid = planted(rh, "queued", jid, hb_age=None, started=False)
    f = one(rh, rid)
    assert f["to"] == "lost" and f["tid"] == "T05" and f["finding"] == "job_gone_before_start"
    in_table(rh, rid, "lost")


@covers("T05")
def test_t05_a_queued_job_cancelled_before_it_started_is_cancelled_external(rh):
    rh.fake_slurm("account")
    jid = job_in(rh, "PENDING")
    sh(rh, "scancel", jid)
    rh.wait_job(jid, "CANCELLED", 10)
    rid = planted(rh, "queued", jid, hb_age=None, started=False)
    f = one(rh, rid)
    assert f["to"] == "stopped" and f["tid"] == "T05" and f["reason"] == "cancelled_external"
    in_table(rh, rid, "stopped")


@covers("T06")
def test_t06_reap_expires_a_run_that_waited_too_long_for_a_slot_and_cancels_its_job(rh):
    rh.fake_slurm("account")
    jid = job_in(rh, "PENDING")
    rid = planted(rh, "queued", jid, hb_age=None, started=False, create_over={"policy": {"deadline": {"max_queue_wait_s": 1}}})
    time.sleep(1.3)
    f = one(rh, rid)
    assert f["to"] == "expired" and f["tid"] == "T06" and f["reason"] == "never_started"
    rh.wait_job(jid, "CANCELLED", 10)
    st = rh.status(rid)
    assert st["state"] == "expired" and st["finish_reason"] == "never_started"
    in_table(rh, rid, "expired")


@covers("T06")
def test_t06_the_deadline_passing_while_queued_between_segments_expires_the_run(rh):
    rh.fake_slurm("account")
    jid = job_in(rh, "PENDING")
    rid = planted(rh, "queued", jid, hb_age=None, substate="segment_handoff", segment=2,
                  state_over={"deadline": {"started": time.time() - 100, "duration_s": 86400, "deadline_ts": time.time() - 5,
                                           "warned": [], "extended_s": 0}})
    f = one(rh, rid)
    assert f["to"] == "expired" and f["reason"] == "deadline"


def test_a_hibernating_run_looks_at_its_successor_job_not_the_finished_one(rh):
    rh.fake_slurm("account")
    old = job_in(rh, "COMPLETED")
    new = job_in(rh, "PENDING")
    rid = planted(rh, "queued", old, hb_age=None, substate="hibernating", segment=1)
    json.dump({"job_id": new, "kind": "afterany", "begin": time.time() + 100},
              open(os.path.join(rh.rundir(rid), "successor.json"), "w"))
    assert reap(rh, rid, "--apply")["findings"] == []                       # the successor still waits: healthy
    sh(rh, "scancel", new)
    rh.wait_job(new, "CANCELLED", 10)
    f = one(rh, rid)
    assert f["to"] == "lost" and f["finding"] == "job_vanished"


# ---- --resubmit (T46) --------------------------------------------------------------------------------------------------------------------------

@covers("T46")
def test_t46_resubmit_continues_a_lost_run_with_its_deadline_and_a_new_job(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = planted(rh, "running", job_in(rh, "NODE_FAIL"))
    dl = rh.status(rid)["deadline_ts"]
    assert one(rh, rid)["to"] == "lost"
    data = reap(rh, rid, "--apply", "--resubmit")
    rec = [a for a in data["applied"] if a.get("resubmitted")][0]
    assert rec["launch"]["job_id"] and rec["launch"]["segment"] == 2
    st = rh.status(rid)
    assert st["state"] == "queued" and not st["terminal"] and st["deadline_ts"] == dl
    assert not os.path.exists(os.path.join(rh.rundir(rid), "result.json"))
    assert json.load(open(os.path.join(rh.rundir(rid), "state.json")))["recover_count"] == 1
    in_table(rh, rid, "queued")
    assert rh.transitions(rid)[-1][2] == "T46"


def test_resubmit_skips_a_run_whose_time_is_over_and_one_recovered_three_times(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    old = planted(rh, "lost", None, hb_age=None, state_over={"deadline": {"started": time.time() - 100, "duration_s": 100,
                                                                         "deadline_ts": time.time() - 10, "warned": [],
                                                                         "extended_s": 0}})
    tired = planted(rh, "lost", None, hb_age=None, state_over={"recover_count": 3})
    data = reap(rh, old, "--apply", "--resubmit")
    assert data["applied"][0]["skipped"] == "the run's time is over"
    data = reap(rh, tired, "--apply", "--resubmit")
    assert "three times" in data["applied"][0]["skipped"]
    assert rh.status(old)["state"] == "lost" and rh.status(tired)["state"] == "lost"


def test_reap_all_covers_every_run_of_the_home(rh):
    rh.fake_slurm("account")
    a = planted(rh, "running", job_in(rh, "COMPLETED"))
    b = planted(rh, "running", job_in(rh), hb_age=0.0)
    c = planted(rh, "running", job_in(rh, "OUT_OF_MEMORY"))
    data = reap(rh, "--all", "--apply")
    assert sorted(f["id"] for f in data["findings"]) == sorted([a, c])
    assert sorted(x["id"] for x in data["applied"]) == sorted([a, c])
    assert rh.status(b)["state"] == "running"


def test_reap_refuses_an_id_together_with_all(rh):
    env = rh.cli("reap", "r_00000000", "--all")
    assert not env["ok"] and env["_rc"] == 2
    assert rh.cli("reap", "r_00000000")["error"]["code"] == "not_found"
