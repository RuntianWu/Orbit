"""The detached backend and its failure modes (docs/UNATTENDED.md 4.7.2, 4.7.3 F13, F15, F20, 4.8):
`launch` on a generic host, the systemd scope where logout would kill the supervisor, the memory-cap refusal, and a supervisor
that was killed (reap -> lost -> continue/--resubmit, one Claude per session)."""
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


def alive(pid):
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    out = subprocess.check_output(["ps", "-o", "stat=", "-p", str(pid)]).decode().strip()
    return bool(out) and not out.startswith("Z")


def test_launch_starts_a_detached_supervisor_and_returns_its_pid(rh):
    rid = rh.new_id()
    rh.create(rid, backend="detached", mode="interactive", prompt='@fake:[{"say":"up"}]')
    env = rh.cli("launch", rid)
    assert env["ok"] and env["data"]["backend"] == "detached" and env["data"]["segment"] == 1, env
    pid = env["data"]["pid"]
    assert pid and pid != os.getpid()
    rh.wait_state(rid, "idle", 30)
    assert rh.holder(rid)["pid"] == pid
    again = rh.cli("launch", rid)                                                 # a live supervisor: not again
    assert not again["ok"] and again["error"]["code"] == "already_active" and again["_rc"] == 4
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)


def test_create_launch_returns_the_same_launch_object(rh):
    rid = rh.new_id()
    rh.create(rid, launch=True, backend="detached", mode="interactive", prompt='@fake:[{"say":"up"}]')
    launch = rh.last_create["data"]["launch"]
    assert launch["backend"] == "detached" and launch["pid"] and launch["segment"] == 1
    again = rh.cli("create", "--launch", "--run-id", rid, stdin=rh.spec(rid, backend="detached"))        # a retry after a lost reply
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 20)


def test_f15_a_host_that_caps_memory_refuses_the_launch(rh):
    rid = rh.new_id()
    rh.create(rid, backend="detached", mode="interactive", prompt="x")
    env = rh.cli("launch", rid, env={"ORBIT_RUNNER_FAKE_ULIMIT_D": "1000000"})
    assert not env["ok"] and env["_rc"] == 6 and env["error"]["code"] == "env" and "ulimit" in env["error"]["message"]
    assert rh.status(rid)["state"] == "queued" and not rh.starts()


def test_launch_uses_a_systemd_scope_where_logout_would_kill_the_supervisor(rh, tmp_path):
    log = str(tmp_path / "scope.log")
    rh.shim("systemd-run", '#!/bin/sh\necho "$@" >> "%s"\nwhile [ "${1#--}" != "$1" ]; do shift; done\nexec "$@"\n' % log)
    rh.shim("loginctl", "#!/bin/sh\necho Linger=no\n")
    conf = str(tmp_path / "logind.conf")
    open(conf, "w").write("[Login]\nKillUserProcesses=yes\n")
    rh.env.update(ORBIT_RUNNER_LOGIND_CONF=conf, USER="someone")
    d = rh.cli("doctor")
    lg = [c for c in d["data"]["checks"] if c["id"] == "logind"][0]
    assert lg["status"] == "warn" and lg["detail"]["kill"] is True and lg["detail"]["linger"] is False
    rid = rh.new_id()
    rh.create(rid, backend="detached", mode="interactive", prompt='@fake:[{"say":"up"}]')
    env = rh.cli("launch", rid)
    assert env["ok"], env
    rh.wait_state(rid, "idle", 30)
    line = open(log).read().strip()
    assert line.startswith("--user --scope --unit=orbit-%s" % rid[2:]) and " start %s --detach" % rid in line
    rh.cli("stop", rid, "--wait", 20)


def test_launch_does_not_use_a_scope_when_the_user_may_linger_or_logind_does_not_kill(rh, tmp_path):
    log = str(tmp_path / "scope.log")
    rh.shim("systemd-run", '#!/bin/sh\necho "$@" >> "%s"\nexit 1\n' % log)
    rh.shim("loginctl", "#!/bin/sh\necho Linger=yes\n")
    conf = str(tmp_path / "logind.conf")
    open(conf, "w").write("[Login]\nKillUserProcesses=yes\n")
    rh.env.update(ORBIT_RUNNER_LOGIND_CONF=conf, USER="someone")
    rid = rh.new_id()
    rh.create(rid, backend="detached", mode="interactive", prompt='@fake:[{"say":"up"}]')
    assert rh.cli("launch", rid)["ok"]
    rh.wait_state(rid, "idle", 30)
    assert not os.path.exists(log)
    d = rh.cli("doctor")
    assert [c for c in d["data"]["checks"] if c["id"] == "logind"][0]["status"] == "ok"
    rh.cli("stop", rid, "--wait", 20)


@covers("T45", "T46")
def test_f13_a_killed_supervisor_is_lost_and_continue_resumes_the_session_with_one_claude(rh):
    rid = rh.new_id()
    rh.create(rid, launch=True, backend="detached", mode="interactive", prompt='@fake:[{"say":"up"}]')
    st = rh.wait_state(rid, "idle", 30)
    sid, cl = st["session_id"], rh.starts()[0]["pid"]
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(7)                                                                 # the lease (6 s on this clock) runs out
    dry = rh.cli("reap", rid)
    assert dry["ok"] and dry["data"]["findings"][0]["finding"] == "supervisor_gone" and dry["data"]["findings"][0]["to"] == "lost"
    assert rh.status(rid)["state"] == "idle"                                      # dry by default
    env = rh.cli("reap", rid, "--apply")
    assert env["ok"] and env["data"]["applied"][0]["to"] == "lost"
    assert rh.status(rid)["state"] == "lost"
    time.sleep(0.5)
    assert not alive(cl)                                                          # Claude saw EOF and went
    cont = rh.cli("continue", rid, "--launch")
    assert cont["ok"] and cont["data"]["launch"]["backend"] == "detached", cont
    st2 = rh.wait_state(rid, "idle", 40)
    assert st2["session_id"] == sid and len(rh.starts()) == 2 and "--resume" in rh.starts()[1]["argv"]
    assert "T46" in tids(rh, rid)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


@covers("T46")
def test_f20_a_cluster_wide_loss_is_repaired_by_one_reap_with_resubmit(rh):
    ids = []
    for _i in range(3):
        rid = rh.new_id()
        rh.create(rid, launch=True, backend="detached", mode="interactive", prompt='@fake:[{"say":"up"}]', duration_s=86400)
        ids.append(rid)
    for rid in ids:
        rh.wait_state(rid, "idle", 40)
    for rid in ids:
        rh.kill9(rh.holder(rid)["pid"])
    time.sleep(7)
    env = rh.cli("reap", "--all", "--apply", "--resubmit")
    assert env["ok"], env
    assert sorted(a["id"] for a in env["data"]["applied"] if a.get("to") == "lost") == sorted(ids)
    assert sorted(a["id"] for a in env["data"]["applied"] if a.get("resubmitted")) == sorted(ids)
    for rid in ids:
        rh.wait_for(lambda: rh.status(rid)["state"] == "idle" and rh.holder(rid)["epoch"] >= 2, 60, "recovery of %s" % rid, rid)
    for rid in ids:
        rh.cli("stop", rid, "--now", "--wait", 20)
