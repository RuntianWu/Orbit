"""RN-L: fuzz and soak (docs/UNATTENDED.md 12.1 RN-L01, RN-L02).

L01 runs six Slurm runs against the fake Slurm for about a minute while a loop kills supervisors and Claudes with -9,
fails nodes (requeue), freezes and thaws supervisors, sends messages and makes the fake Claude hit usage limits; a reaper
loop recovers what a kill left behind, as Orbit would after a reconnect. The invariant checker (states in the closed set,
every transition in the table, chain unbroken, event segments contiguous, notice numbers contiguous, a result.json before
every terminal state) runs on every run at each sample, and every run must end in a terminal state.
The seed is printed on failure; ORBIT_FUZZ_SEED=<n> replays the same choices.

L02 (the soak) is skipped unless ORBIT_SOAK=1: one supervisor for ORBIT_SOAK_SECONDS (default one hour, which is a day on a
1/24 clock), fed a message every few seconds; its memory and open files must stay flat."""
import json
import os
import random
import signal
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401

SEED = int(os.environ.get("ORBIT_FUZZ_SEED") or 20261125)
LIMIT_429 = {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached", "terminal_reason": "blocking_limit"}}
TERMINAL = ("completed", "failed", "stopped", "expired", "lost")


def pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def sample(rh, rids):
    """The invariant checker, on every run. A reader can meet the writer mid-line: look twice before calling it a tear."""
    for rid in rids:
        for attempt in (0, 1, 2):
            try:
                rh.check_invariants(rid)
                break
            except AssertionError as e:
                if attempt == 2 or "torn" not in str(e):
                    raise
                time.sleep(0.2)


def test_l01_fuzz_six_runs_with_kills_node_failures_freezes_sends_and_limits(rh):
    rnd = random.Random(SEED)
    rh.fake_slurm("account", max_wall_s=6000)                      # a 300 s allocation: longer than the fuzz
    work = [{"say": "working"}, {"tool": {"name": "Bash", "input": {"command": "step"}, "output": "ok", "seconds": 1}}]
    rh.scenario(turns=[
        [{"say": "start"}] + work,
        work,
        [{"say": "limit soon"}, {"rate_limit": {"status": "rejected", "resets_in": 2}}, LIMIT_429],
        [{"say": "back"}] + work,
        [{"say": "idle"}],
    ])
    rids = []
    for i in range(6):
        rid = rh.new_id()
        rh.create(rid, backend="sbatch", mode="goal" if i % 2 else "interactive", prompt="work on it", duration_s=1500,
                  policy={"deadline": {"grace_s": 60}, "limit_policy": {"release_after_s": 40},
                          "drive": {"goal": "keep going", "done_criteria": "never"}})
        assert rh.cli("launch", rid)["ok"]
        rids.append(rid)
    frozen = []
    t_end = time.time() + float(os.environ.get("ORBIT_FUZZ_SECONDS") or 45)
    last_reap, last_sample, ops = time.time(), time.time(), []
    try:
        while time.time() < t_end:
            time.sleep(rnd.uniform(0.3, 1.0))
            now = time.time()
            for item in list(frozen):
                if now >= item[0]:
                    frozen.remove(item)
                    try:
                        os.kill(item[1], signal.SIGCONT)
                    except OSError:
                        pass
            rid = rnd.choice(rids)
            st = rh.status(rid)
            if st and not st["terminal"]:
                h = rh.holder(rid) or {}
                op = rnd.choice(["send", "send", "kill_sup", "kill_claude", "nodefail", "freeze", "limit_send", "noop"])
                ops.append((rid[-4:], op))
                if op == "send":
                    rh.send(rid, "note %d" % rnd.randrange(1000), "--kind", "note", "--from", "you")
                elif op == "limit_send":
                    rh.send(rid, "again", "--kind", "user")
                elif op == "kill_sup" and h.get("pid"):
                    rh.kill9(h["pid"])
                elif op == "kill_claude":
                    cp = ((json.load(open(os.path.join(rh.rundir(rid), "state.json"))).get("claude") or {}).get("pid"))
                    if cp:
                        rh.kill9(cp)
                elif op == "nodefail" and st.get("job_id"):
                    rh.slurm_ctl("nodefail", st["job_id"])
                elif op == "freeze" and h.get("pid") and pid_alive(h["pid"]):
                    try:
                        os.kill(h["pid"], signal.SIGSTOP)
                        frozen.append((now + rnd.uniform(0.5, 2.5), h["pid"]))
                    except OSError:
                        pass
            if now - last_reap > 9:
                last_reap = now
                rh.cli("reap", "--all", "--apply", "--resubmit")
            if now - last_sample > 3:
                last_sample = now
                sample(rh, rids)
    finally:
        for item in frozen:
            try:
                os.kill(item[1], signal.SIGCONT)
            except OSError:
                pass
    # the end: stop everything; what a kill left behind is reaped; every run is terminal
    tail = "seed %d ops %s" % (SEED, ops[-30:])
    assert len([o for o in ops if o[1] in ("kill_sup", "kill_claude", "nodefail")]) >= 3, tail      # the fuzz did hurt something
    rh.cli("stop", "--all", "--now")
    end = time.time() + 120
    states = {}
    while time.time() < end:
        time.sleep(2.0)
        rh.cli("reap", "--all", "--apply")
        rh.cli("stop", "--all", "--now")
        states = dict((rid, (rh.status(rid) or {}).get("state")) for rid in rids)
        if all(s in TERMINAL for s in states.values()):
            break
    assert all(s in TERMINAL for s in states.values()), "%s\n%s" % (states, tail)
    sample(rh, rids)
    for rid in rids:                                                  # no run left a Claude behind
        cp = (json.load(open(os.path.join(rh.rundir(rid), "state.json"))).get("claude") or {}).get("pid")
        if cp:
            rh.wait_for(lambda: not pid_alive(cp) or subprocess.run(["ps", "-o", "stat=", "-p", str(cp)], stdout=subprocess.PIPE
                                                                   ).stdout.decode().strip().startswith("Z"), 20,
                        "Claude %s of %s to be gone (%s)" % (cp, rid, tail))


def rss_kb(pid):
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], stdout=subprocess.PIPE).stdout.decode().strip()
    return int(out) if out else 0


def open_fds(pid):
    d = "/proc/%d/fd" % pid
    if os.path.isdir(d):
        return len(os.listdir(d))
    out = subprocess.run(["lsof", "-p", str(pid)], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout.decode()
    return max(0, len(out.splitlines()) - 1)


@pytest.mark.slow
@pytest.mark.skipif(not os.environ.get("ORBIT_SOAK"), reason="the soak runs only with ORBIT_SOAK=1 (an hour by default)")
def test_l02_soak_supervisor_memory_and_open_files_stay_flat(rh):
    seconds = float(os.environ.get("ORBIT_SOAK_SECONDS") or 3600)
    rh.env["ORBIT_RUNNER_TIME_SCALE"] = str(1.0 / 24)                 # an hour is a day
    rid = rh.new_id()
    rh.scenario(turns=[[{"say": "ready"}], [{"say": "ok"}]])
    rh.create(rid, mode="interactive", prompt="go", duration_s=int(seconds * 24 * 1.2))
    rh.start(rid)
    rh.wait_state(rid, "idle", 60)
    pid = rh.holder(rid)["pid"]
    series = []
    t0 = time.time()
    n = 0
    while time.time() - t0 < seconds:
        time.sleep(5)
        n += 1
        rh.send(rid, "tick %d" % n, "--kind", "note", "--from", "you")
        if n % 6 == 0:
            series.append((rss_kb(pid), open_fds(pid)))
    assert len(series) >= 6, series
    q = max(1, len(series) // 4)
    first, last = series[:q], series[-q:]
    avg = lambda xs: sum(xs) / float(len(xs))
    assert avg([s[0] for s in last]) <= avg([s[0] for s in first]) * 1.5 + 10240, series
    assert max(s[1] for s in last) <= max(s[1] for s in first) + 5, series
    rh.cli("stop", rid, "--now", "--wait", 30)
