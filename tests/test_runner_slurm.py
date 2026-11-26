"""RN-I against the fake Slurm (tests/fakes/fake_slurm.py): the generated job script, a run from `create --launch` to
`completed`, walltime signals, requeue, cancellation, hibernation and the successor chain (docs/UNATTENDED.md 4.5 rule S,
4.6.2, 4.6.9, 4.7.1, 4.7.3 F1..F4, F16, F20).

Time: the harness scale is 0.05, so a profile of 900 s is a 45 s allocation, the signal lead (600 s) is 30 s and the
supervisor's lease is 6 s."""
import json
import os
import re
import signal
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def tids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


def goal_run(rh, rid=None, prompt='@fake:[{"say":"hello"}]', **over):
    rid = rid or rh.new_id()
    over.setdefault("mode", "interactive")
    over.setdefault("backend", "sbatch")
    rh.create(rid, prompt=prompt, **over)
    return rid


def launch(rh, rid):
    env = rh.cli("launch", rid)
    assert env["ok"], env
    return env["data"]


def alive(pid):
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    import subprocess
    try:
        out = subprocess.check_output(["ps", "-o", "stat=", "-p", str(pid)]).decode().strip()
        return bool(out) and not out.startswith("Z")
    except Exception:
        return True


GOLDEN_ACCOUNT = """#!/bin/bash
#SBATCH -J orbit_{id8}
#SBATCH -A ACCT_A
#SBATCH --qos=long
#SBATCH -p example-partition
#SBATCH -t 0-00:15:00
#SBATCH -c 2
#SBATCH --mem=8G
#SBATCH --requeue
#SBATCH --open-mode=append
#SBATCH --signal=B:USR1@600
#SBATCH -o {run}/logs/slurm-%j.out
#SBATCH -e {run}/logs/slurm-%j.out
# Orbit run {id}, segment 1. Idempotent: a requeue or a successor starts the same way.
umask 077
for v in $(env | grep -E '^(ANTHROPIC_|CLAUDE_)' | cut -d= -f1); do unset "$v"; done
export ORBIT_HOME="{home}"
cd "{run}" || exit 78
PY="{python}"; [ -x "$PY" ] || PY="$(command -v python3)"
exec "$PY" "{run}/bin/orbit-runner" start {id} --job-id "${{SLURM_JOB_ID}}" --restart-count "${{SLURM_RESTART_COUNT:-0}}" --node "$(hostname -s)"
"""

GOLDEN_WRAPPER = """#!/bin/bash
#SBATCH -J orbit_{id8}
#SBATCH -p example-partition
#SBATCH -t 0-00:15:00
#SBATCH -c 2
#SBATCH --mem=8G
#SBATCH --requeue
#SBATCH --open-mode=append
#SBATCH --signal=B:USR1@600
# Orbit run {id}, segment 1. Idempotent: a requeue or a successor starts the same way.
umask 077
for v in $(env | grep -E '^(ANTHROPIC_|CLAUDE_)' | cut -d= -f1); do unset "$v"; done
export ORBIT_HOME="{home}"
cd "{run}" || exit 78
PY="{python}"; [ -x "$PY" ] || PY="$(command -v python3)"
exec "$PY" "{run}/bin/orbit-runner" start {id} --job-id "${{SLURM_JOB_ID}}" --restart-count "${{SLURM_RESTART_COUNT:-0}}" --node "$(hostname -s)"
"""


def golden(rh, text, rid):
    return text.format(id=rid, id8=rid[2:], run=rh.rundir(rid), home=rh.home, python=rh.py)


def test_i01_golden_launch_script_for_an_account_style_cluster(rh):
    rh.fake_slurm("account")
    rid = goal_run(rh)
    info = rh.cli("launch", rid, "--dry-run")
    assert info["ok"] and info["data"]["backend"] == "sbatch" and info["data"]["walltime"] == "0-00:15:00"
    assert info["data"]["profile"] == "group-long" and info["data"]["segment"] == 1
    script = open(os.path.join(rh.rundir(rid), "launch.sbatch")).read()
    assert script == golden(rh, GOLDEN_ACCOUNT, rid)
    assert os.stat(os.path.join(rh.rundir(rid), "launch.sbatch")).st_mode & 0o777 == 0o700
    assert not rh.slurm_calls("sbatch")                      # a dry run submits nothing
    assert rh.jobs() == {}


def test_i01_golden_launch_script_for_a_submit_wrapper_cluster(rh):
    rh.fake_slurm("wrapper")
    rid = goal_run(rh)
    info = rh.cli("launch", rid, "--dry-run")
    assert info["ok"], info
    script = open(os.path.join(rh.rundir(rid), "launch.sbatch")).read()
    assert script == golden(rh, GOLDEN_WRAPPER, rid)
    assert "-A " not in script and "--qos" not in script and "-o " not in script and "-e " not in script
    # the wrapper gets the time and the memory explicitly, and the prefixed job name
    env = rh.cli("launch", rid)
    assert env["ok"], env
    call = rh.slurm_calls("sbatch")[-1].split()
    assert "-t" in call and call[call.index("-t") + 1] == "0-00:15:00"
    assert "--mem" in call and call[call.index("--mem") + 1] == "8G"
    assert rh.job(env["data"]["job_id"])["name"] == "orbit_" + rid[2:]


def test_i02_a_run_from_create_launch_to_completed_under_the_fake_slurm(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = rh.new_id()
    steps = '@fake:[{"say":"working"},%s,%s]' % (json.dumps(rh.report_action(rid)),
                                                  json.dumps(rh.done_action("done", "all done")))
    rh.create(rid, launch=True, backend="sbatch", mode="oneshot", duration_s=600, prompt=steps)
    launched = rh.last_create["data"]["launch"]
    assert launched["backend"] == "sbatch" and launched["job_id"] and launched["segment"] == 1
    assert launched["profile"] == "group-long" and launched["walltime"] == "0-00:30:00"
    jid = launched["job_id"]
    st = rh.wait_terminal(rid, 60)
    assert st["state"] == "completed" and st["job_id"] == jid and st["backend"] == "sbatch"
    assert st["node"]
    job = rh.wait_job(jid, "COMPLETED", 20)
    assert job["name"] == "orbit_" + rid[2:] and job["account"] == "ACCT_A" and job["qos"] == "long"
    assert job["partition"] == "example-partition" and job["requeue"] is True
    assert job["signal"] == {"sig": int(signal.SIGUSR1), "lead_s": 600.0, "batch": True}
    # the job log is where the script says
    assert os.path.exists(os.path.join(rh.rundir(rid), "logs", "slurm-%s.out" % jid))
    assert rh.holder(rid)["job_id"] == jid
    res = json.load(open(os.path.join(rh.rundir(rid), "result.json")))
    assert res["state"] == "completed"
    rh.check_invariants(rid)
    # sbatch --test-only came first, then the real submit, and nothing else (no cancel, no resubmit)
    calls = rh.slurm_calls("sbatch")
    assert len(calls) == 2 and "--test-only" in calls[0] and "--parsable" in calls[1]
    assert not rh.slurm_calls("scancel")


def test_i02_the_job_environment_carries_no_mac_secret_and_no_anthropic_key(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rh.env["ANTHROPIC_API_KEY"] = "sk-ant-not-a-real-key-0000"
    rh.env["CLAUDE_CODE_OAUTH_TOKEN"] = "token-not-real-0000"
    rid = rh.new_id()
    rh.create(rid, launch=True, backend="sbatch", mode="interactive", prompt='@fake:[{"say":"up"}]')
    rh.wait_state(rid, "idle", 40)
    start = rh.starts()[0]
    keys = set(start["env_keys"]) if "env_keys" in start else set(start["env"])
    assert "ANTHROPIC_API_KEY" not in keys and "CLAUDE_CODE_OAUTH_TOKEN" not in keys
    assert "ORBIT_RUN_ID" in keys and "CLAUDE_CONFIG_DIR" in keys
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)


def test_i03_walltime_sigterm_then_sigkill_leaves_no_claude_behind(rh):
    # a supervisor that ignores the TERM (a hung one) is killed after KillWait, and the epilog takes Claude with it
    rh.fake_slurm("account", max_wall_s=900)
    rid = goal_run(rh, duration_s=3600)
    rh.cli("launch", rid)
    st = rh.wait_state(rid, "idle", 40)
    sup = rh.holder(rid)["pid"]
    cl = rh.starts()[0]["pid"]
    os.kill(sup, signal.SIGSTOP)                   # frozen: it cannot answer the TERM
    try:
        job = rh.wait_job(rh.run_job(rid), "TIMEOUT", 90)
    finally:
        try:
            os.kill(sup, signal.SIGCONT)
        except OSError:
            pass
    assert job["exit"].endswith(":15") or job["exit"] == "0:15"
    time.sleep(0.5)
    assert not alive(sup) and not alive(cl)


def test_i03b_the_deadline_ends_a_run_before_the_walltime_and_leaves_no_claude(rh):
    rh.fake_slurm("account", max_wall_s=900)
    rid = goal_run(rh, duration_s=300)
    rh.cli("launch", rid)
    rh.wait_for(lambda: rh.starts(), 40, "claude")
    cl = rh.starts()[0]["pid"]
    st = rh.wait_terminal(rid, 90)
    assert st["state"] == "expired" and st["finish_reason"] == "deadline"
    time.sleep(0.3)
    assert not alive(cl)
    rh.check_invariants(rid)


# ---- hand-off chains, requeue, cancellation, refusal, hibernation ----------------------------------------------------------

import subprocess  # noqa: E402

LIMIT_429 = {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached",
                           "terminal_reason": "blocking_limit"}}


def sh(rh, *argv):
    p = subprocess.run(list(argv), env=rh.cmd_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30, cwd=rh.tmp)
    return p.returncode, p.stdout.decode(), p.stderr.decode()


def table_has(rh, frm, to, tid):
    return (frm, to, tid) in rh.table()


@covers("T20", "T30", "T02")
def test_i04_a_chain_of_segments_keeps_one_session_and_links_each_job_to_the_last(rh):
    rh.fake_slurm("account", max_wall_s=900)
    rid = goal_run(rh, duration_s=86400)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    sid = st["session_id"]
    rh.wait_for(lambda: ((rh.status(rid) or {}).get("segment") or 0) >= 3, 200, "the third segment", rid)
    st = rh.status(rid)
    assert st["session_id"] == sid
    jobs = sorted(rh.jobs().values(), key=lambda j: int(j["id"]))
    assert len(jobs) >= 3 and len({j["name"] for j in jobs}) == 1
    assert jobs[1]["deps"] == [jobs[0]["id"]] and jobs[2]["deps"] == [jobs[1]["id"]]
    assert jobs[0]["state"] == "COMPLETED" and jobs[1]["state"] == "COMPLETED"           # the hand-off exits 0 (10 is mapped)
    assert [t[2] for t in rh.transitions(rid)].count("T20") + [t[2] for t in rh.transitions(rid)].count("T30") >= 2
    assert len(rh.starts()) >= 2 and all("--resume" in s["argv"] for s in rh.starts()[1:])
    assert len([n for n in rh.notices(rid) if n["kind"] == "successor"]) >= 4            # one per queued job and per hand-off
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 30)


def test_i04d_the_successor_asks_for_the_time_left_not_the_whole_first_walltime(rh):
    rh.fake_slurm("account", max_wall_s=900)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    rh.wait_for(lambda: (rh.status(rid) or {}).get("segment") == 2, 90, "the second job", rid)
    jobs = sorted(rh.jobs().values(), key=lambda j: int(j["id"]))
    call = [c for c in rh.slurm_calls("sbatch") if "--dependency" in c][0].split()
    assert "-t" in call
    asked = call[call.index("-t") + 1]
    assert re.match(r"^\d+-\d\d:\d\d:\d\d$", asked) and asked <= "0-00:15:00"
    rh.cli("stop", rid, "--wait", 30)


@covers("T48")
def test_i05_a_node_failure_with_requeue_resumes_at_once_in_the_same_job(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    jid, sid, dl = st["job_id"], st["session_id"], st["deadline_ts"]
    rh.slurm_ctl("nodefail", jid)
    rh.wait_for(lambda: (rh.job(jid) or {}).get("restart_count") == 1 and rh.job_state(jid) == "RUNNING", 30,
                "the requeued job", rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "the second Claude", rid)
    st2 = rh.wait_state(rid, "idle", 40)
    assert st2["job_id"] == jid and st2["session_id"] == sid and st2["deadline_ts"] == dl, \
        rh.debug(rid) + json.dumps(rh.jobs(), default=str)[:3000]     # not extended
    assert rh.holder(rid)["epoch"] == 2 and rh.holder(rid)["restart_count"] == 1 and rh.holder(rid)["rule"] in ("R0", "R1")
    assert "--resume" in rh.starts()[1]["argv"]
    assert [t[2] for t in rh.transitions(rid)].count("T48") == 1
    assert table_has(rh, "idle", "queued", "T48") or table_has(rh, "running", "queued", "T48")
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 30)


def test_i05b_a_node_failure_without_requeue_leaves_a_lost_run_that_reap_finds(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    jid = st["job_id"]
    rh.slurm_ctl("nodefail", "--no-requeue", jid)
    rh.wait_job(jid, "NODE_FAIL", 30)
    time.sleep(7)                                                  # the lease (6 s on this clock) runs out
    env = rh.cli("reap", rid, "--apply")
    assert env["ok"], env
    f = env["data"]["findings"][0]
    assert f["finding"] == "node_fail" and f["to"] == "lost" and f["applied"] is True
    assert rh.status(rid)["state"] == "lost"


def test_i06_scancel_of_a_running_job_is_a_cancellation_from_outside(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    jid = st["job_id"]
    cl = rh.starts()[0]["pid"]
    rc, out, err = sh(rh, "scancel", jid)
    assert rc == 0, err
    # a TERM nobody asked for is not decided inside the job (it could be a requeue): the run is left for the queue to explain
    rh.wait_job(jid, "CANCELLED", 20)
    rh.wait_for(lambda: not os.path.exists(os.path.join(rh.rundir(rid), "heartbeat")), 20, "the heartbeat removed", rid)
    env = rh.cli("reap", rid, "--apply")
    assert env["ok"] and env["data"]["findings"][0]["finding"] == "cancelled_external", env
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "stopped" and st["finish_reason"] == "cancelled_external"
    assert "CANCELLED by %d" % os.getuid() in sh(rh, "sacct", "-j", jid, "-X", "-n", "-P", "-o", "State")[1]
    time.sleep(0.5)
    assert not alive(cl)
    time.sleep(1.0)
    assert len(rh.starts()) == 1 and rh.status(rid)["state"] == "stopped"           # not continued by itself
    rh.check_invariants(rid)


def test_i06_cancel_by_another_user_is_the_same_to_the_run_but_not_to_sacct(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = goal_run(rh, duration_s=3600)
    launch(rh, rid)
    st = rh.wait_state(rid, "idle", 40)
    jid = st["job_id"]
    rh.slurm_ctl("cancel-by", 4242, jid)
    rh.wait_job(jid, "CANCELLED", 20)
    rh.wait_for(lambda: not os.path.exists(os.path.join(rh.rundir(rid), "heartbeat")), 20, "the heartbeat removed", rid)
    env = rh.cli("reap", rid, "--apply")
    assert env["ok"] and env["data"]["findings"][0]["finding"] == "cancelled_external", env
    st = rh.wait_terminal(rid, 40)
    assert st["state"] == "stopped" and st["finish_reason"] == "cancelled_external"
    assert "CANCELLED by 4242" in sh(rh, "sacct", "-j", jid, "-X", "-n", "-P", "-o", "State")[1]


def test_i11_no_successor_when_the_scheduler_refuses_ends_expired_with_a_report_and_an_attention(rh):
    rh.fake_slurm("account", max_wall_s=900)
    rid = goal_run(rh, duration_s=86400)
    launch(rh, rid)
    rh.wait_state(rid, "idle", 40)
    rh.slurm_ctl("refuse", "sbatch", "--in-job", "QOSMaxSubmitJobPerUserLimit")
    with open(os.path.join(rh.rundir(rid), "successor.json"), "w") as fh:
        json.dump({"attempts": 2, "last_error": "earlier"}, fh)              # this is the third failed attempt
    st = rh.wait_terminal(rid, 90)
    assert st["state"] == "expired" and st["finish_reason"] == "walltime_no_successor"
    assert any(a["kind"] == "successor_failed" for a in st["attention"])
    assert os.path.exists(os.path.join(rh.rundir(rid), "report.md"))
    succ = json.load(open(os.path.join(rh.rundir(rid), "successor.json")))
    assert succ["attempts"] >= 3 and "QOSMaxSubmit" in succ["last_error"]
    rh.check_invariants(rid)


def test_i11b_the_submit_host_is_the_fallback_when_compute_nodes_may_not_submit(rh):
    rh.fake_slurm("account", max_wall_s=900)
    ssh_log = os.path.join(rh.tmp, "ssh_calls.txt")
    rh.shim("ssh", '#!/bin/sh\necho "$@" >> "%s"\nshift; shift; shift\nunset SLURM_JOB_ID\nexec "$@"\n' % ssh_log)
    rh.cluster["submit"] = {"cmd": "sbatch", "extra": [], "host": "submit-host"}
    rh.write_cluster()
    rid = goal_run(rh, duration_s=86400)
    launch(rh, rid)
    rh.wait_state(rid, "idle", 40)
    rh.slurm_ctl("refuse", "sbatch", "--in-job", "sbatch: not allowed on compute nodes")
    rh.wait_for(lambda: (rh.status(rid) or {}).get("segment") == 2, 90, "the successor through the submit host", rid)
    line = open(ssh_log).read().split("\n")[0]
    assert line.startswith("-o BatchMode=yes submit-host sbatch") and "--dependency=afterany:" in line
    rh.cli("stop", rid, "--wait", 30)


def test_i14_a_flag_the_wrapper_refuses_is_dropped_once_and_recorded(rh):
    rh.fake_slurm("wrapper")
    rh.slurm_ctl("refuse-flag", "--signal")
    rid = goal_run(rh)
    env = rh.cli("launch", rid)
    assert env["ok"], env
    assert env["data"]["features_missing"] == ["--signal"]
    job = rh.job(env["data"]["job_id"])
    assert job["signal"] is None and job["requeue"] is True
    assert "--signal" not in open(os.path.join(rh.rundir(rid), "launch.sbatch")).read()
    assert json.load(open(os.path.join(rh.rundir(rid), "state.json")))["job"]["features_missing"] == ["--signal"]


def test_i14b_a_second_refusal_is_a_failed_launch(rh):
    rh.fake_slurm("wrapper")
    rh.slurm_ctl("refuse-flag", "--signal")
    rh.slurm_ctl("refuse-flag", "--requeue")
    rid = goal_run(rh)
    env = rh.cli("launch", rid)
    assert not env["ok"] and env["error"]["code"] == "launch_failed" and env["_rc"] == 4
    assert rh.status(rid)["state"] == "failed" and rh.status(rid)["exit_reason"] == "launch_failed"
    assert rh.jobs() == {}


@covers("T04")
def test_i14c_a_wrong_account_fails_at_create_with_the_schedulers_message(rh):
    rh.fake_slurm("account")
    rh.slurm_ctl("refuse", "sbatch", "Invalid account or account/partition combination specified")
    rid = rh.new_id()
    rh.create(rid, backend="sbatch", prompt="x")
    env = rh.cli("launch", rid)
    assert not env["ok"] and env["error"]["code"] == "launch_failed" and "Invalid account" in env["error"]["message"]
    st = rh.status(rid)
    assert st["state"] == "failed" and st["exit_reason"] == "launch_failed"
    assert [t[2] for t in rh.transitions(rid)] == ["T01", "T04"]


def test_i15_a_finished_job_that_squeue_still_lists_is_not_a_live_job(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rh.slurm_ctl("squeue-finished", "on")
    rid = rh.new_id()
    steps = '@fake:[{"say":"x"},%s,%s]' % (json.dumps(rh.report_action(rid)), json.dumps(rh.done_action("done", "ok")))
    rh.create(rid, backend="sbatch", mode="oneshot", duration_s=600, prompt=steps)
    jid = rh.cli("launch", rid)["data"]["job_id"]
    rh.wait_terminal(rid, 60)
    rh.wait_job(jid, "COMPLETED", 20)
    assert jid in sh(rh, "squeue", "-j", jid, "-h", "-o", "%i")[1]               # this Slurm still lists it...
    cont = rh.cli("continue", rid, "--launch")                                     # ...but a new segment is not "already active"
    assert cont["ok"], cont
    assert cont["data"]["launch"]["job_id"] != jid


@covers("T33", "T05")
def test_i12_hibernation_job_cancelled_reap_writes_lost_and_resubmit_repairs_it(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rh.scenario(turns=[[{"say": "a"}, {"rate_limit": {"status": "rejected", "resets_in": 6}}, LIMIT_429], [{"say": "resumed"}]])
    rid = rh.new_id()
    rh.create(rid, backend="sbatch", mode="interactive", prompt="work", duration_s=86400 * 30,
              policy={"limit_policy": {"release_after_s": 20}})
    jid = rh.cli("launch", rid)["data"]["job_id"]
    st = rh.wait_for(lambda: (rh.status(rid) or {}).get("substate") == "hibernating" and rh.status(rid), 60, "hibernation", rid)
    assert st["state"] == "queued"
    succ = json.load(open(os.path.join(rh.rundir(rid), "successor.json")))
    sjob = rh.job(succ["job_id"])
    assert sjob["state"] == "PENDING" and sjob["begin"] and sjob["deps"] == [jid]        # --begin and afterany
    rh.wait_job(jid, "COMPLETED", 20)                                                    # exit 10 became exit 0
    assert len(rh.starts()) == 1
    rc, out, err = sh(rh, "scancel", succ["job_id"])                                     # someone cancels the waiting job
    assert rc == 0, err
    rh.wait_job(succ["job_id"], "CANCELLED", 10)
    dry = rh.cli("reap", rid)
    assert dry["ok"] and dry["data"]["applied"] == []
    f = dry["data"]["findings"][0]
    assert f["finding"] == "job_vanished" and f["to"] == "lost" and f["tid"] == "T05"
    assert rh.status(rid)["state"] == "queued"                                           # a dry run changes nothing
    env = rh.cli("reap", rid, "--apply")
    assert env["ok"] and env["data"]["applied"][0]["to"] == "lost"
    st = rh.status(rid)
    assert st["state"] == "lost" and st["terminal"] is True
    res = json.load(open(os.path.join(rh.rundir(rid), "result.json")))
    assert res["state"] == "lost" and res["lost_reason"] == "successor_vanished"
    env = rh.cli("reap", rid, "--apply", "--resubmit")
    assert env["ok"], env
    rec = [a for a in env["data"]["applied"] if a.get("resubmitted")][0]
    assert rec["launch"]["job_id"] not in (jid, succ["job_id"])
    st = rh.wait_state(rid, ("waiting_limit", "running", "idle"), 40)
    rh.wait_state(rid, "idle", 60)
    assert len(rh.starts()) == 2 and "--resume" in rh.starts()[1]["argv"]
    assert "T46" in [t[2] for t in rh.transitions(rid)]
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 30)


# ---- queue-entry limits of a submit wrapper (max_job_entries, 4.7.1) ---------------------------------------------------------------------

def test_i16_max_job_entries_caps_active_runs_at_half_and_refuses_a_launch_when_the_queue_is_full(rh):
    rh.fake_slurm("wrapper", max_job_entries=4, max_active_runs=10)
    a = goal_run(rh)
    b, c = rh.new_id(), rh.new_id()
    assert rh.cli("create", "--run-id", b, stdin=rh.spec(b, backend="sbatch"))["ok"]       # the second of two allowed (4 // 2)
    env = rh.cli("create", "--run-id", c, stdin=rh.spec(c, backend="sbatch"))
    assert not env["ok"] and env["_rc"] == 12 and env["error"]["code"] == "cap"
    # the queue itself holds three of our entries already: a launch is refused with cap, nothing is submitted
    script = os.path.join(rh.tmp, "x.sh")
    open(script, "w").write("#!/bin/bash\nsleep 300\n")
    for _i in range(4):
        assert sh(rh, "sbatch", "-J", "orbit_other%d" % _i, "-t", "60", script)[0] == 0
    before = len(rh.slurm_calls("sbatch"))
    env = rh.cli("launch", a)
    assert not env["ok"] and env["_rc"] == 12 and "queue entries" in env["error"]["message"]
    assert len(rh.slurm_calls("sbatch")) == before                           # no sbatch call was made for the refusal


def test_i16b_a_full_queue_stops_the_successor_and_counts_as_a_failed_attempt(rh):
    rh.fake_slurm("account", max_wall_s=900, max_job_entries=3)
    rid = goal_run(rh, duration_s=86400)
    launch(rh, rid)
    rh.wait_state(rid, "idle", 40)
    script = os.path.join(rh.tmp, "x.sh")
    open(script, "w").write("#!/bin/bash\nsleep 300\n")
    for i in range(3):
        sh(rh, "sbatch", "-J", "orbit_filler%d" % i, "-t", "60", script)
    with open(os.path.join(rh.rundir(rid), "successor.json"), "w") as fh:
        json.dump({"attempts": 2}, fh)
    st = rh.wait_terminal(rid, 90)
    assert st["state"] == "expired" and st["finish_reason"] == "walltime_no_successor"
    succ = json.load(open(os.path.join(rh.rundir(rid), "successor.json")))
    assert "queue-entry limit" in succ["last_error"] and any(a["kind"] == "successor_failed" for a in st["attention"])
