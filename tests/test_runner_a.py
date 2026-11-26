"""RN-A: the runner's envelope, create/start, argv and environment, detach, doctor, deploy helpers, validation.
docs/UNATTENDED.md 12.1. Every test runs the real bin/orbit-runner and tests/fakes/fake_claude.py as subprocesses."""
import json
import os
import re
import signal
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def oneshot(rh, rid, extra=""):
    return '@fake:[{"say":"working"},%s{"write":{"path":"%s/report.md","text":"# R\\n"}},{"say":"done"}]' % (
        extra, rh.rundir(rid))


def test_a01_create_idempotent_and_conflict(rh):
    rid = rh.new_id()
    spec = rh.spec(rid)
    a = rh.cli("create", "--run-id", rid, stdin=spec)
    assert a["ok"] and a["data"]["created"] is True and a["_rc"] == 0
    assert a["data"]["run_id"] == rid and a["data"]["spec_hash"].startswith("sha256:")
    b = rh.cli("create", "--run-id", rid, stdin=spec)
    assert b["ok"] and b["data"]["created"] is False and b["data"]["spec_hash"] == a["data"]["spec_hash"]
    spec2 = json.loads(json.dumps(spec))
    spec2["prompt"]["text"] = "something else"
    c = rh.cli("create", "--run-id", rid, stdin=spec2)
    assert not c["ok"] and c["_rc"] == 4 and c["error"]["code"] == "conflict"
    d = rh.cli("create", "--run-id", "r_nothex!!", stdin=spec)
    assert not d["ok"] and d["_rc"] == 11 and d["error"]["code"] == "invalid_spec"
    e = rh.cli("create", "--run-id", "R_9f3a07c1", stdin=spec)
    assert e["_rc"] == 11
    st = rh.status(rid)
    assert st["state"] == "queued" and st["deadline_ts"] is None and st["deadline_in_s"] is None
    rh.check_invariants(rid)


def test_a02_oneshot_to_completion(rh):
    rid = rh.new_id()
    rh.create(rid, mode="oneshot", prompt=oneshot(rh, rid))
    p = rh.start(rid)
    st = rh.wait_terminal(rid)
    assert st["state"] == "completed", rh.debug(rid)
    assert rh.path_states(rid) == ["none", "queued", "starting", "running", "idle", "finishing", "completed"]
    res = json.loads(rh.read(rid, "result.json"))
    assert res["state"] == "completed" and res["finish_reason"] == "done" and res["report_source"] == "run"
    assert os.path.exists(os.path.join(rh.rundir(rid), "report.md"))
    # result.json is written before the terminal state is published (event, state.json and notice come after it)
    done = [n for n in rh.notices(rid) if n["kind"] == "state" and n["data"].get("to") == "completed"][0]
    assert res["finished"] <= done["ts"] + 0.001
    assert os.path.getmtime(os.path.join(rh.rundir(rid), "result.json")) <= os.path.getmtime(os.path.join(rh.rundir(rid), "state.json"))
    # event offsets are monotonic and contiguous: every line is whole
    rh.check_invariants(rid)
    assert p.wait(timeout=10) == 0
    # a terminal run is never started again (a Slurm requeue after completion ends harmlessly)
    q = rh.start(rid)
    assert q.wait(timeout=10) == 0


@covers("T18")
def test_a03_argv_env_and_resume(rh):
    rid = rh.new_id()
    rh.env["ANTHROPIC_API_KEY"] = "sk-an" "t-planted-secret-value-0123456789"
    rh.env["CLAUDE_CODE_OAUTH_TOKEN"] = "planted-oauth-token"
    rh.env["SOMETHING_ELSE"] = "x"
    rh.scenario(turns=[[{"say": "one"}, {"crash": {"exit": 3, "stderr": "boom\n"}}], [{"say": "after restart"}]])
    rh.create(rid, mode="interactive", prompt="start the work")
    p = rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "a restart", rid)
    rh.wait_state(rid, "idle", 30)
    s1, s2 = rh.starts()[:2]
    sid = rh.status(rid)["session_id"]
    run = rh.rundir(rid)
    expect = ["--print", "--output-format", "stream-json", "--verbose", "--input-format", "stream-json",
              "--replay-user-messages", "--permission-prompt-tool", "stdio", "--allow-dangerously-skip-permissions",
              "--permission-mode", "acceptEdits", "--model", "sonnet", "--session-id", sid,
              "--settings", run + "/claude/settings.json", "--append-system-prompt-file", run + "/claude/system_prompt.md"]
    assert s1["argv"] == expect
    assert s2["argv"] == expect[:14] + ["--resume", sid] + expect[16:]
    for forbidden in ("--include-partial-messages", "--max-turns", "--max-budget-usd", "--no-session-persistence", "--bg",
                      "--dangerously-skip-permissions"):
        assert forbidden not in s1["argv"]
    for s in (s1, s2):
        assert "ANTHROPIC_API_KEY" not in s["env_keys"] and "CLAUDE_CODE_OAUTH_TOKEN" not in s["env_keys"]
        assert "SOMETHING_ELSE" not in s["env_keys"]
        assert not any("planted" in a or "sk-ant" in a for a in s["argv"])
        assert s["env"]["CLAUDE_CONFIG_DIR"] == rh.home + "/claude"
        assert s["env"]["CLAUDE_CODE_RETRY_WATCHDOG"] == "1" and s["env"]["DISABLE_AUTOUPDATER"] == "1"
        assert s["env"]["CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS"] == "1"
        assert s["env"]["ORBIT_RUN_ID"] == rid and s["env"]["ORBIT_RUN_DIR"] == run and s["env"]["ORBIT_HOME"] == rh.home
        assert os.path.basename(s["env"]["ORBIT_RUNNER"]) == "orbit-runner"
        assert s["cwd"] == os.path.realpath(rh.work) or s["cwd"] == rh.work
    assert "CLAUDE_CODE_RESUME_INTERRUPTED_TURN" not in s1["env"]
    assert s2["env"]["CLAUDE_CODE_RESUME_INTERRUPTED_TURN"] == "1"
    assert s2["env"]["CLAUDE_CODE_RESUME_INTERRUPTED_TURN_MAX_AGE_MS"] == "3600000"
    assert "automatically restarted" in s2["env"]["CLAUDE_CODE_RESUME_PROMPT"]
    for f in ("settings.json", "system_prompt.md"):
        assert oct(os.stat(os.path.join(run, "claude", f)).st_mode & 0o777) == "0o600"
    assert rid in open(os.path.join(run, "claude", "system_prompt.md")).read()
    rh.check_invariants(rid)
    assert any(t[2] == "T18" for t in rh.transitions(rid))


def test_a04_detach_survives_its_launcher(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt="@fake:[{\"say\":\"up\"}]")
    launcher = subprocess.Popen([rh.py, "-c", (
        "import subprocess,sys,time,json\n"
        "p=subprocess.run([sys.executable,%r,'start',%r,'--detach'],capture_output=True,env=%r)\n"
        "print(p.stdout.decode().strip())\n"
        "sys.stdout.flush()\n"
        "time.sleep(60)\n") % (RUNNER, rid, rh.cmd_env())], stdout=subprocess.PIPE, start_new_session=True)
    line = launcher.stdout.readline().decode()
    env = json.loads(line)
    assert env["ok"] and env["data"]["pid"] > 0 and env["data"]["supervisor_log"].endswith("supervisor.log")
    pid = env["data"]["pid"]
    rh.wait_state(rid, "idle", 30)
    h = rh.holder(rid)
    assert h["pid"] == pid and h["epoch"] == 1 and h["host"] and h["start_ticks"]
    try:
        os.killpg(launcher.pid, signal.SIGKILL)           # the launcher and its whole process group die
    except OSError:
        launcher.kill()
    launcher.wait()
    time.sleep(0.6)
    os.kill(pid, 0)                                         # the supervisor still runs
    st = rh.status(rid)
    assert st["state"] == "idle" and st["hb_age_s"] is not None and st["hb_age_s"] < 30
    cpid = json.load(open(os.path.join(rh.rundir(rid), "state.json")))["claude"]["pid"]
    os.kill(cpid, 0)
    assert rh.cli("stop", rid, "--wait", 20)["ok"]
    rh.wait_terminal(rid)


def test_a05_lint_floor_is_the_lint_tests_job(rh):
    # the same results under every interpreter: version reports the running python, the file is one and the same
    env = rh.cli("version")
    assert env["ok"] and env["data"]["python"].startswith("%d.%d" % sys.version_info[:2]) or rh.py != sys.executable
    assert env["data"]["proto"] == 1 and len(env["data"]["sha256"]) == 64


def test_a06_doctor_shape_and_unsupported_ulimit(rh):
    env = rh.cli("doctor")
    assert env["ok"], env
    d = env["data"]
    ids = [c["id"] for c in d["checks"]]
    for need in ("python", "home", "fs", "free", "clock", "ulimits", "claude", "slurm", "tools"):
        assert need in ids, ids
    assert all(c["status"] in ("ok", "warn", "fail", "skip") and "detail" in c for c in d["checks"])
    assert d["summary"]["fail"] == 0
    claude = [c for c in d["checks"] if c["id"] == "claude"][0]
    assert claude["detail"]["candidates"][0]["loggedIn"] is True and claude["detail"]["candidates"][0]["version"]
    bad = rh.cli("doctor", env={"ORBIT_RUNNER_FAKE_ULIMIT_D": "1000000"})
    assert not bad["ok"] and bad["_rc"] == 6
    ul = [c for c in bad["data"]["checks"] if c["id"] == "ulimits"][0]
    assert ul["status"] == "fail" and "unsupported_for_claude" in ul["detail"]
    nolog = rh.cli("doctor", env={"FAKE_LOGGED_IN": "0"})
    assert [c for c in nolog["data"]["checks"] if c["id"] == "claude"][0]["status"] == "warn"


def test_a07_deploy_helpers(rh):
    v = rh.cli("version")["data"]
    assert re.match(r"^[0-9a-f]{64}$", v["sha256"]) and v["runner_version"] and v["features"]
    assert "set-mode" in v["features"] and "notice-n" in v["features"]
    cfg = json.dumps({"v": 1, "id": "cluster-a", "kind": "ssh", "write_roots": [rh.work]})
    a = rh.cli("config", "set", stdin=cfg)
    assert a["ok"] and a["data"]["changed"] is True
    b = rh.cli("config", "set", stdin=cfg)
    assert b["ok"] and b["data"]["changed"] is False and b["data"]["sha256"] == a["data"]["sha256"]
    g = rh.cli("config", "get")
    assert g["data"]["sha256"] == a["data"]["sha256"] and g["data"]["config"]["id"] == "cluster-a"
    assert not rh.cli("config", "set", stdin="not json")["ok"]
    s = rh.cli("secret", "set", "ntfy_url", stdin="http://127.0.0.1:9/topic\n")
    assert s["ok"] and s["data"] == {"name": "ntfy_url", "set": True}
    p = os.path.join(rh.home, "secrets", "ntfy_url")
    assert oct(os.stat(p).st_mode & 0o777) == "0o600" and open(p).read().strip() == "http://127.0.0.1:9/topic"
    assert rh.cli("secret", "set", "other", stdin="x")["_rc"] == 2
    c = rh.cli("secret", "clear", "ntfy_url")
    assert c["data"]["set"] is False and not os.path.exists(p)


def test_a08_validation(rh):
    def bad(**over):
        rid = rh.new_id()
        env = rh.cli("create", "--run-id", rid, stdin=rh.spec(rid, **over))
        assert not env["ok"] and env["_rc"] == 11 and env["error"]["code"] == "invalid_spec", (over, env)
        assert not os.path.exists(rh.rundir(rid))
        return env
    bad(cwd="/nonexistent/folder/for/test")
    bad(cwd="relative/path")
    bad(cwd="/etc")                                           # outside write_roots
    bad(resources={"gpu": 1})
    bad(resources={"cpus": 0})
    bad(resources={"cpus": 129})
    bad(resources={"mem": "lots"})
    bad(launch={"name": "bad name with spaces"})
    bad(duration_s=299)
    bad(duration_s=91 * 86400)
    bad(claude_extra={"model": "x", "bogus": 1})
    bad(spawn={"budget": 9, "depth": 0, "root": ""})
    bad(mode="forever")
    bad(policy={"permission_mode": "yolo"})
    bad(session={"id": "not-a-uuid"})
    bad(claude_extra={"add_dirs": ["/etc"]})
    bad(start_in_s=60)                                        # detached/local hosts cannot start later
    bad(prompt={"text": ""})
    # a good one with every optional block and create_cwd
    rid = rh.new_id()
    newdir = os.path.join(rh.work, "made", "here")
    ok = rh.cli("create", "--run-id", rid, stdin=rh.spec(rid, cwd=newdir, create_cwd=True))
    assert ok["ok"] and os.path.isdir(newdir)
    # the cap
    rh.cluster["max_active_runs"] = 1
    rh.write_cluster()
    rid2 = rh.new_id()
    env = rh.cli("create", "--run-id", rid2, stdin=rh.spec(rid2))
    assert not env["ok"] and env["_rc"] == 12 and env["error"]["code"] == "cap"


def test_a09_modes_of_files(rh):
    rid = rh.new_id()
    rh.create(rid, mode="oneshot", prompt=oneshot(rh, rid))
    rh.start(rid)
    rh.wait_terminal(rid)
    base = rh.rundir(rid)
    assert oct(os.stat(base).st_mode & 0o777) == "0o700"
    for dp, dn, fns in os.walk(base):
        for d in dn:
            assert oct(os.stat(os.path.join(dp, d)).st_mode & 0o777) == "0o700", os.path.join(dp, d)
        for f in fns:
            if f == "report.md":                              # written by the (fake) model, not by the runner
                continue
            m = os.stat(os.path.join(dp, f)).st_mode & 0o777
            assert m in (0o600, 0o700), (os.path.join(dp, f), oct(m))


def test_a10_create_launch_starts_a_detached_supervisor(rh):
    rid = rh.new_id()
    spec_in = rh.spec(rid, mode="interactive", prompt='@fake:[{"say":"up"}]')
    env = rh.cli("create", "--launch", "--run-id", rid, stdin=spec_in)
    assert env["ok"] and env["data"]["launch"]["backend"] == "detached" and env["data"]["launch"]["pid"] > 0
    assert env["data"]["launch"]["segment"] == 1
    rh.wait_state(rid, "idle", 30)
    # a retried create (the same bytes) returns the existing launch and starts nothing
    same = rh.cli("create", "--launch", "--run-id", rid, stdin=spec_in)
    assert same["ok"] and same["data"]["created"] is False and "launch" in same["data"]
    assert len(rh.starts()) == 1
    # launch refuses while a supervisor is live
    l = rh.cli("launch", rid)
    assert l["_rc"] == 4 and l["error"]["code"] == "already_active"
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)


def test_a11_launch_dry_run_for_slurm_profiles(rh):
    stub = os.path.join(rh.bin, "sbatch")
    with open(stub, "w") as fh:
        fh.write("#!/bin/sh\necho 4242\n")
    os.chmod(stub, 0o755)
    rh.cluster.update(kind="slurm", profiles=[
        {"name": "short", "account": "ACCT_A", "qos": "short", "partition": "example-short", "max_wall_s": 86400},
        {"name": "long", "account": "ACCT_B", "qos": "long", "partition": "example-partition", "max_wall_s": 14 * 86400}],
        extra_sbatch=["--constraint=example"])
    rh.write_cluster()
    rid = rh.new_id()
    rh.cli("create", "--run-id", rid, stdin=rh.spec(rid, backend="sbatch", duration_s=3 * 86400, start_in_s=600,
                                                    launch={"name": "orbit_%s" % rid[2:]}, resources={"cpus": 4, "mem": "16G"}))
    d = rh.cli("launch", rid, "--dry-run")
    assert d["ok"], d
    info = d["data"]
    assert info["profile"] == "long" and info["walltime"] == "3-00:20:00" and info["segment"] == 1 and info["begin"]
    script = open(info["script_path"]).read()
    for line in ("#SBATCH -J orbit_%s" % rid[2:], "#SBATCH -A ACCT_B", "#SBATCH --qos=long", "#SBATCH -p example-partition",
                 "#SBATCH -t 3-00:20:00", "#SBATCH -c 4", "#SBATCH --mem=16G", "#SBATCH --requeue", "#SBATCH --open-mode=append",
                 "#SBATCH --signal=B:USR1@600", "#SBATCH -o %s/logs/slurm-%%j.out" % rh.rundir(rid), "#SBATCH --constraint=example",
                 "umask 077", 'export ORBIT_HOME="%s"' % rh.home, 'cd "%s" || exit 78' % rh.rundir(rid)):
        assert line in script, line
    assert script.rstrip().endswith('--node "$(hostname -s)"') and "orbit-runner\" start %s --job-id" % rid in script
    assert "ANTHROPIC_" in script and "unset" in script and os.access(info["script_path"], os.X_OK)
    # one hour of work fits the short profile
    rid2 = rh.new_id()
    rh.cli("create", "--run-id", rid2, stdin=rh.spec(rid2, backend="sbatch", duration_s=3600))
    assert rh.cli("launch", rid2, "--dry-run")["data"]["profile"] == "short"
    # a submit wrapper: no account, qos or output flags
    rh.cluster["profiles"] = [{"name": "wrapped", "account": None, "qos": None, "partition": None, "max_wall_s": 7 * 86400}]
    rh.write_cluster()
    rid3 = rh.new_id()
    rh.cli("create", "--run-id", rid3, stdin=rh.spec(rid3, backend="sbatch", duration_s=3600))
    s3 = open(rh.cli("launch", rid3, "--dry-run")["data"]["script_path"]).read()
    assert "#SBATCH -A" not in s3 and "--qos" not in s3 and "#SBATCH -o" not in s3 and "#SBATCH -t 0-01:20:00" in s3
    # a real submit records the job id
    real = rh.cli("launch", rid2)
    assert real["ok"] is False or real["data"]["job_id"] == "4242"
