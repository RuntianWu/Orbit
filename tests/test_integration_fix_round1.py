"""Integration round 1 of the server-runs fixes: the pieces the integrator wrote or changed so that the fixers' contracts meet.

* flock that the file system cannot do is a clear environment fault, not "busy" (finding 14, runner reliability)
* the runner's hidden-character rule equals the Orbit side's (finding 29 follow-up, FIX-fix-D request)
* `reap --resubmit` leaves a released run alone and `continue` takes it back (finding 34, FIX-fix-C request 2)
* "Don't ask again" without a pattern never becomes a bare `*` (finding 38, FIX-fix-W request 1)
* the generic /api/settings route validates server_runs_* keys (finding 61, FIX-fix-C request 4)
* the card's `truncated` flag withholds "Yes" in the web box (finding 10, FIX-fix-C request 7)
No model, no network, no ssh."""
import errno
import importlib.machinery
import importlib.util
import json
import os
import re
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "bin"))
from fakes.runner_harness import rh, RUNNER  # noqa: E402,F401
from test_runner_reap import planted, reap  # noqa: E402
from test_runs import Env, make_running  # noqa: E402
import runs as R  # noqa: E402
from runs import RunError  # noqa: E402

ROOT = os.path.dirname(HERE)


def load_runner():
    loader = importlib.machinery.SourceFileLoader("orbit_runner_integration1", RUNNER)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


# ---- flock (finding 14) -------------------------------------------------------------------------------------------------

def test_flock_held_errnos_mean_contention_and_the_others_mean_the_file_system_cannot_lock():
    r = load_runner()
    for code in (errno.EWOULDBLOCK, errno.EAGAIN, errno.EACCES):
        assert r.flock_is_held(OSError(code, "x")) is True
    for code in (errno.ENOSYS, errno.ENOLCK, errno.EOPNOTSUPP):
        with pytest.raises(r.Fail) as e:
            r.flock_is_held(OSError(code, "x"))
        assert e.value.code == "env" and "flock is not supported" in e.value.message


def test_a_file_system_without_flock_is_an_env_failure_not_a_busy_timeout(tmp_path, monkeypatch):
    r = load_runner()

    def nolock(fd, op):
        raise OSError(errno.ENOLCK, "No locks available")
    monkeypatch.setattr(r.fcntl, "flock", nolock)
    with pytest.raises(r.Fail) as e:
        r.FileLock(str(tmp_path / "cli.lock"), timeout=5).__enter__()
    assert e.value.code == "env" and e.value.retryable is not True


def test_contention_still_times_out_as_busy(tmp_path):
    r = load_runner()
    with r.FileLock(str(tmp_path / "a.lock"), timeout=1):
        with pytest.raises(r.Fail) as e:
            r.FileLock(str(tmp_path / "a.lock"), timeout=0.2).__enter__()
    assert e.value.code == "busy" and e.value.retryable


def test_doctor_probes_flock_from_a_second_process(rh):
    env = rh.cli("doctor")
    checks = {c["id"]: c for c in env["data"]["checks"]}
    assert checks["flock"]["status"] == "ok", checks["flock"]


def test_the_supervisor_exits_77_when_the_run_directory_cannot_lock(tmp_path, monkeypatch):
    r = load_runner()
    run_dir = tmp_path / "runs" / "r_00000001"
    run_dir.mkdir(parents=True)
    (run_dir / "spec.json").write_text("{}")
    sup = r.Supervisor.__new__(r.Supervisor)
    sup.run = r.Run(str(tmp_path), "r_00000001")
    sup.log_f = None
    sup.log = lambda *a, **k: None
    monkeypatch.setattr(r.fcntl, "flock", lambda fd, op: (_ for _ in ()).throw(OSError(errno.ENOSYS, "nope")))
    assert sup.go() == 77


# ---- the runner's hidden characters (FIX-fix-D) -----------------------------------------------------------------------------

def test_the_runner_drops_the_same_hidden_characters_as_the_orbit_side():
    import run_text
    r = load_runner()
    samples = ["a‮b​c﻿d", "tag\U000E0041\U000E007Fx", "line sep para", "bell\x07x", "tab\tnl\nok café 中文",
               "variation\U000E0100x"]
    for s in samples:
        assert r.sanitise_run_text(s) == run_text.sanitise_run_text(s, 64000, redact=run_text.redact), repr(s)
    assert " " not in r.sanitise_run_text("a b") and r.sanitise_run_text("a b") == "a\nb"
    assert r.sanitise_name("my‮app x") == "myapp x"


# ---- a released run is not resubmitted (FIX-fix-C request 2) -------------------------------------------------------------

def test_reap_resubmit_leaves_a_released_lost_run_alone(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = planted(rh, "lost", None, state_over={"released": True, "lost_reason": "job_vanished"})
    data = reap(rh, rid, "--apply", "--resubmit")
    skipped = [a for a in data["applied"] if a.get("skipped")]
    assert skipped and "released" in skipped[0]["skipped"]
    assert rh.status(rid)["state"] == "lost"
    assert not [a for a in data["applied"] if a.get("resubmitted")]


def test_a_lost_run_that_was_not_released_is_still_resubmitted(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = planted(rh, "lost", None, state_over={"lost_reason": "job_vanished"})
    data = reap(rh, rid, "--apply", "--resubmit")
    assert [a for a in data["applied"] if a.get("resubmitted")], data
    assert rh.status(rid)["state"] == "queued"


# ---- "Don't ask again" (FIX-fix-W request 1) --------------------------------------------------------------------------------

def parked_with(text, req="req_0123abcd", tool="Bash"):
    return {"req": req, "kind": "tool", "tool": tool, "input": text, "ts": 1800000000.0 - 30, "timeout_at": 1800000000.0 + 1170, "on_timeout": "deny"}


@pytest.fixture
def env():
    return Env()


def always_for(env, text, **kw):
    rid = make_running(env)
    env.world.put("cluster-a", rid, "waiting_approval", parked=[parked_with(text)])
    env.poll()
    env.runs.answer(rid, "req_0123abcd", True, always=True, op_id="o_00000000b1", **kw)
    return env.world.srv["cluster-a"]["answers"]["req_0123abcd"]["always"]


def test_always_with_no_pattern_is_the_parked_text_with_wildcards_made_literal(env):
    assert always_for(env, "git push origin main") == "git push origin main"
    assert always_for_second(env, "rm -rf /scratch/old/*") == "rm -rf /scratch/old/[*]"


def always_for_second(env, text):
    rid = make_running(env)
    env.world.put("cluster-a", rid, "waiting_approval", parked=[parked_with(text, req="req_0123abce")])
    env.poll()
    env.runs.answer(rid, "req_0123abce", True, always=True, op_id="o_00000000b2")
    return env.world.srv["cluster-a"]["answers"]["req_0123abce"]["always"]


def test_always_with_nothing_usable_is_refused_not_a_bare_star(env):
    rid = make_running(env)
    env.world.put("cluster-a", rid, "waiting_approval", parked=[parked_with("")])
    env.poll()
    with pytest.raises(RunError) as e:
        env.runs.answer(rid, "req_0123abcd", True, always=True, op_id="o_00000000b3")
    assert e.value.code == "bad_request" and e.value.field == "pattern"
    with pytest.raises(RunError):                                     # a request Orbit does not know
        env.runs.answer(rid, "req_0123ffff", True, always=True, op_id="o_00000000b4")
    with pytest.raises(RunError):                                     # a request the runner cut: Orbit cannot see all of it
        env.world.put("cluster-a", rid, "waiting_approval", parked=[parked_with("x" * 599 + "…", req="req_0123abc0")])
        env.poll()
        env.runs.answer(rid, "req_0123abc0", True, always=True, op_id="o_00000000b5")


def test_an_explicit_pattern_is_kept_as_typed(env):
    assert always_for(env, "git push origin main", pattern="git push*") == "git push*"


def test_the_sign_in_help_no_longer_says_orbit_types_nothing(env):
    steps = env.runs.login_help("cluster-a")["steps"]
    assert "types nothing" not in " ".join(steps) and "Press Enter" in steps[0]


# ---- /api/settings (FIX-fix-C request 4) ------------------------------------------------------------------------------------

def test_the_generic_settings_route_runs_server_runs_keys_through_settings_validate():
    src = open(os.path.join(ROOT, "bin", "orbit-ui")).read()
    i = src.index('if p == "/api/settings":')
    block = src[i:i + 1600]
    assert "settings_validate" in block and "server_runs_" in block and "400" in block


def test_settings_validate_refuses_what_the_route_must_not_store(env):
    with pytest.raises(RunError):
        env.runs.settings_validate({"server_runs_max_total": 10 ** 9})
    with pytest.raises(RunError):
        env.runs.settings_validate({"server_runs_enabled": "yes"})


# ---- the cut request in the web box (FIX-fix-C request 7) ---------------------------------------------------------------------

def test_a_cut_request_offers_only_no_in_the_web_box():
    app = open(os.path.join(ROOT, "web", "app.js")).read()
    i = app.index("function approvalBox(p){")
    box = app[i:i + 9000]
    assert "const cut=!!p.truncated" in box
    assert re.search(r"const opts=cut\?allOpts\.slice\(-1\):allOpts", box)
    six = open(os.path.join(ROOT, "web", "app6.js")).read()
    assert "truncated:!!it.truncated" in six and "it.truncated?''" in six


# ---- find that feeds a reader reaches the login (a gap the integrator found while re-checking finding 14 of fixgroups R2: n=2) --

def test_find_that_feeds_a_reader_may_not_start_in_a_folder_holding_a_login(tmp_path, monkeypatch):
    r = load_runner()
    home = os.path.realpath(str(tmp_path / "home"))
    os.makedirs(os.path.join(home, ".ssh"))
    open(os.path.join(home, ".ssh", "id_rsa"), "w").close()
    root = os.path.realpath(str(tmp_path / "w"))
    os.makedirs(os.path.join(root, "proj"))
    os.makedirs(os.path.join(root, "run"))
    monkeypatch.setenv("HOME", home)
    prof = {"write_roots": [root], "cwd": os.path.join(root, "proj"), "run_dir": os.path.join(root, "run"), "gpu_allowed": False,
            "extra_deny": [], "home": home, "brief": "x"}
    for cmd in ("find ~ -name 'id_*' -exec cat {} +", "find ~ -type f | xargs cat", "find %s -type f -execdir cat {} ;" % home):
        assert r.decide("Bash", {"command": cmd}, prof)[0] == "deny", cmd
    for cmd in ("find . -name '*.py' -exec wc -l {} +", "find . -type f | xargs wc -l", "find ~ -name '*.py'"):
        assert r.decide("Bash", {"command": cmd}, prof)[0] == "allow", cmd


# ---- reliability leftovers of the runner group (fixgroups R1 n=53, n=54, n=20) ------------------------------------------------

def test_create_retried_after_a_crash_between_spec_and_state_finishes_the_creation(rh):
    rid = rh.new_id()
    spec = rh.spec(rid, mode="interactive", prompt="x")                         # one spec, sent twice, as Orbit's retry does
    assert rh.cli("create", "--run-id", rid, stdin=spec)["ok"]
    rd = rh.rundir(rid)
    for name in ("state.json", "policy.json"):                                  # the crash window: spec.json written, nothing after
        os.unlink(os.path.join(rd, name))
    assert not rh.cli("status", rid)["ok"]
    env = rh.cli("create", "--run-id", rid, stdin=spec)
    assert env["ok"] and env["data"]["created"] is True, env
    assert rh.status(rid)["state"] == "queued"
    assert os.path.isfile(os.path.join(rd, "policy.json"))
    env = rh.cli("create", "--run-id", rid, stdin=spec)                         # a third call is the plain idempotent no-op
    assert env["ok"] and env["data"]["created"] is False
    assert rh.transitions(rid)[-1][2] == "T01"


def test_a_fenced_supervisor_does_not_append_claudes_output_to_the_event_log():
    r = load_runner()
    sup = r.Supervisor.__new__(r.Supervisor)
    sup.fenced = True
    sup.secret_values = []
    sup.pol = {}
    sup.st = {}

    class NoAppend(object):
        def append(self, *_a):
            raise AssertionError("a fenced supervisor appended to the log")
    sup.ev = NoAppend()
    sup.dispatch = lambda ev: (_ for _ in ()).throw(AssertionError("dispatched"))
    sup.handle_line(b'{"type":"assistant","message":{"content":[]}}')
    sup.fenced = False
    appended = []
    sup.ev = type("L", (object,), {"append": lambda self, b: appended.append(b)})()
    sup.dispatch = lambda ev: None
    sup.handle_line(b'{"type":"assistant","message":{"content":[]}}')
    assert len(appended) == 1


def test_the_self_fence_exit_does_not_end_a_slurm_job_as_failed():
    src = open(RUNNER).read()
    assert "code in (10, 75, 76) and os.environ.get(\"SLURM_JOB_ID\")" in src


# ---- a typed reply to a question (the web's question box sends allow + message, never structured answers) ------------------------

from test_runner_g import start_with, pending, perm_responses  # noqa: E402


def test_a_typed_reply_to_ask_user_question_reaches_claude_as_the_answer(rh):
    q = {"questions": [{"question": "Which reference?", "options": [{"label": "A"}, {"label": "B"}]}]}
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "AskUserQuestion", "input": q}}, {"say": "after"}]])
    rh.wait_state(rid, "waiting_approval", 30)
    req = pending(rh, rid)[0]["req"]
    assert rh.cli("answer", rid, req, "--allow", "--message", "use B, the newer one")["ok"]
    rh.wait_state(rid, "idle", 30)
    resp = perm_responses(rh)[0]["response"]["response"]
    assert resp["behavior"] == "allow"
    assert resp["updatedInput"]["answers"] == {"Which reference?": "use B, the newer one"}
    assert resp["updatedInput"]["questions"] == q["questions"]
    rh.cli("stop", rid, "--wait", 20)
