"""Fix round 2, group C (bin/runs.py, runs_history.py, runs_client.py): the recovery policy as a table, and what round 1 left open.

* S5: a run that ended `failed` with reason supervisor_bug / supervisor_died although it was live is recoverable (bounded, kill switch).
* S8: `sync_mirror` makes progress on a chunk larger than the limit, and never loops on `len:0 eof:false`.
* S-site1: a slurm profile with neither account nor wrapper is warned about (host_save view, doctor).
* Finding 30: the number of unacknowledged ops per run is capped.
* Test-pollution guard: while pytest runs, `runs.py` refuses to write outside the temp dirs.
* Finding 9 residual: a created launch with no automatic end is settled after the launch timeout.

Same harness as tests/test_runs.py (FakeWorld, injected clock; no ssh, no network, no model)."""
import copy
import os

import pytest

import runs as R
import runs_client as RC
import runs_history as H
from runs import RunError
from test_runs import Env, make_running, HOSTA
from test_runs_history import FakeServer, HOST, RID, S1, dump, rec_user
from test_runs_fixes_c import lose, reaps, applied_reaps


@pytest.fixture
def env():
    return Env()


def continues(env):
    return env.world.count("continue")


def die(env, rid, reason="supervisor_bug", state="failed"):
    """The server's copy ends the way an older runner ends a hard-killed supervisor, and Orbit polls once."""
    env.world.put("cluster-a", rid, state, exit_reason=reason, hb_age_s=None)
    env.poll()
    return env.runs._led["runs"][rid]


# =====================================================================================================================
# The recovery state machine, as a table (the comment block above Runs._recover_blocker is the text of this table)
# =====================================================================================================================
#  kind "lost": the server wrote `lost` -> a resubmit is `reap <id> --apply --resubmit`.
#  kind "died": an older runner wrote `failed/<supervisor reason>` for a live run (S5) -> the resubmit is a `continue` op.
#  expect "restart": Orbit restarts it; "look": nothing restarted; "needs_you": (died only) the card asks the person.
RECOVERY_TABLE = [
    # id,                 kind,   kill,  enabled, auto,  released, count, skip, cap,  expect
    ("clear",             "lost", False, True,    True,  False,    0,     "",   None, "restart"),
    ("kill switch",       "lost", True,  True,    True,  False,    0,     "",   None, "look"),
    ("runs switched off", "lost", False, False,   True,  False,    0,     "",   None, "look"),
    ("auto off",          "lost", False, True,    False, False,    0,     "",   None, "look"),
    ("released",          "lost", False, True,    True,  True,     0,     "",   None, "look"),
    ("three tries used",  "lost", False, True,    True,  False,    3,     "",   None, "look"),
    ("server said skip",  "lost", False, True,    True,  False,    0,     "no", None, "look"),
    ("total cap full",    "lost", False, True,    True,  False,    0,     "",   "total", "look"),
    ("host cap full",     "lost", False, True,    True,  False,    0,     "",   "host", "look"),
    ("clear",             "died", False, True,    True,  False,    0,     "",   None, "restart"),
    ("kill switch",       "died", True,  True,    True,  False,    0,     "",   None, "needs_you"),
    ("runs switched off", "died", False, False,   True,  False,    0,     "",   None, "needs_you"),
    ("auto off",          "died", False, True,    False, False,    0,     "",   None, "needs_you"),
    ("released",          "died", False, True,    True,  True,     0,     "",   None, "look"),
    ("three tries used",  "died", False, True,    True,  False,    3,     "",   None, "needs_you"),
    ("server said skip",  "died", False, True,    True,  False,    0,     "no", None, "needs_you"),
    ("total cap full",    "died", False, True,    True,  False,    0,     "",   "total", "look"),
    ("host cap full",     "died", False, True,    True,  False,    0,     "",   "host", "look"),
]


@pytest.mark.parametrize("name,kind,kill,enabled,auto,released,count,skip,cap,expect", RECOVERY_TABLE,
                         ids=["%s-%s" % (r[1], r[0].replace(" ", "_")) for r in RECOVERY_TABLE])
def test_the_recovery_state_machine_table(env, name, kind, kill, enabled, auto, released, count, skip, cap, expect):
    rid = make_running(env)
    rec = env.runs._led["runs"][rid]
    if cap:
        make_running(env) if cap == "host" else make_running(env, host="example-host")      # takes the only slot once this run is not live
        env.settings["server_runs_max_total" if cap == "total" else "server_runs_max_per_host"] = 1
    if kind == "lost":
        lose(env, rid)
    env.settings["server_runs_enabled"], env.settings["server_runs_auto_recover"] = enabled, auto
    rec["recover_count"], rec["recover_skip"], rec["released"] = count, skip, released
    if kill:
        env.runs._led["kill_switch"] = {"on": True, "at": env.clock.now(), "why": "test"}
    env.world.calls.clear()
    env.events.clear()
    env.world.reap_result = {"findings": [], "applied": [{"id": rid, "resubmitted": True, "launch": {}}]}
    if kind == "lost":
        env.clock.adv(700)
        env.poll()
        went = [r for r in applied_reaps(env) if r[0] == rid and r[2]]
        assert bool(went) == (expect == "restart")
        if expect == "restart":
            assert rec["recover_count"] == count + 1 and rec["state"] == "queued"
        return
    die(env, rid)
    assert bool(continues(env)) == (expect == "restart")
    card = env.runs.get(rid)
    if expect == "restart":
        assert rec["state"] == "queued" and rec["recover_count"] == count + 1
        assert rec["terminal"] is False and rec["dead_supervisor"] is False
        assert card["recovery"] == {"died": False, "restarted": count + 1, "needs_you": False, "text": "The server job died; Orbit restarted it."}
        assert any(t["text"] == "The server job died; Orbit restarted it" for t in rec["timeline"])
        assert not env.kinds("failed")                               # no alarm for something Orbit fixed
    elif expect == "needs_you":
        assert rec["state"] == "failed" and rec["recover_stuck"]
        assert card["recovery"]["needs_you"] is True and "could not restart it" in card["recovery"]["text"]
        assert "needs you" in card["display"]["tip"]
        assert env.runs._needs_you(rec) is True
        assert len(env.kinds("failed")) == 1                         # told once, however many passes follow
        env.clock.adv(700)
        env.poll()
        assert len(env.kinds("failed")) == 1 and continues(env) == 0
    else:
        assert rec["state"] == "failed" and continues(env) == 0


def test_the_restart_budget_is_three_then_it_needs_the_person(env):
    rid = make_running(env)
    rec = env.runs._led["runs"][rid]
    for n in range(3):
        env.clock.adv(700)
        die(env, rid)
        assert rec["state"] == "queued" and rec["recover_count"] == n + 1, n
        env.world.put("cluster-a", rid, "running")
        env.poll()
    env.clock.adv(700)
    die(env, rid)
    assert rec["state"] == "failed" and rec["recover_count"] == 3 and rec["recover_stuck"] == "count"
    assert env.runs.get(rid)["recovery"]["needs_you"] is True
    assert env.runs.list()["summary"]["needs_you"] == 1


def test_a_failure_that_is_not_a_dead_supervisor_is_left_failed(env):
    rid = make_running(env)
    rec = die(env, rid, reason="crash_loop")
    assert rec["state"] == "failed" and not rec["dead_supervisor"] and continues(env) == 0
    assert env.runs.get(rid)["recovery"] is None and len(env.kinds("failed")) == 1


def test_a_launch_that_failed_before_it_ran_is_not_a_dead_supervisor(env):
    env.world.create = lambda *a, **k: (_ for _ in ()).throw(RC.RunnerError("disk_full", "no room", exit=1))
    rid = env.start()["id"]
    rec = env.runs._led["runs"][rid]
    assert rec["state"] == "failed" and not rec.get("dead_supervisor")


def test_the_supervisor_died_reason_counts_too(env):
    rid = make_running(env)
    die(env, rid, reason="supervisor_died")
    assert env.runs._led["runs"][rid]["state"] == "queued" and continues(env) == 1


def test_the_restart_waits_in_the_journal_while_the_host_is_down_and_obeys_the_kill_switch_when_it_returns(env):
    rid = make_running(env)
    rec = die(env, rid)                                              # restarted at once
    assert continues(env) == 1
    # second life: the host goes away right after the supervisor dies; the op waits
    env.world.put("cluster-a", rid, "running")
    env.poll()
    env.clock.adv(700)
    env.world.put("cluster-a", rid, "failed", exit_reason="supervisor_bug", hb_age_s=None)
    env.world.raise_once["continue"] = RC.TransportError("connection dropped", "unreachable", True)
    env.poll()
    assert rec["state"] == "failed" and [o for o in rec["ops"] if o["kind"] == "continue" and not o.get("acked_at")]
    env.runs.stop_all("test")                                        # the kill switch comes on while the op waits
    env.world.put("cluster-a", rid, "failed", exit_reason="supervisor_bug", hb_age_s=None)
    env.world.calls.clear()
    env.clock.adv(700)
    env.poll()
    assert continues(env) == 0 and rec["state"] == "failed"
    pend = [o for o in rec["ops"] if o["kind"] == "continue" and o.get("error_code") == "paused"]
    assert pend, "the queued restart is refused, never sent, while the kill switch is on"


def test_a_failed_restart_attempt_counts_toward_the_bound_and_never_loops(env):
    rid = make_running(env)
    asked = []

    def refuse(host, run_id, duration=None, launch=True):
        asked.append(run_id)
        raise RC.RunnerError("bad_state", "cannot continue", exit=4)
    env.world.continue_ = refuse
    rec = die(env, rid)
    assert rec["state"] == "failed" and rec["recover_tries"] == 1 and rec["recover_count"] == 0
    for _ in range(R.MAX_RECOVER_TRIES + 3):
        env.clock.adv(700)
        env.poll()
    assert rec["recover_tries"] == R.MAX_RECOVER_TRIES and rec["recover_stuck"] == "count"
    assert len(asked) == R.MAX_RECOVER_TRIES


def test_a_dead_supervisor_keeps_its_host_on_the_slow_poll_until_restarted(env):
    rid = make_running(env)
    env.settings["server_runs_auto_recover"] = False
    rec = die(env, rid)
    rec["synced_final"] = True
    assert env.runs._interval("cluster-a", env.clock.now()) is None            # auto off: nothing to wait for
    env.settings["server_runs_auto_recover"] = True
    assert env.runs._interval("cluster-a", env.clock.now()) == 900.0


def test_switching_auto_recover_back_on_restarts_a_stuck_run(env):
    rid = make_running(env)
    env.settings["server_runs_auto_recover"] = False
    rec = die(env, rid)
    assert rec["recover_stuck"] == "off"
    env.settings["server_runs_auto_recover"] = True
    env.clock.adv(700)
    env.poll()
    assert rec["state"] == "queued" and rec["recover_stuck"] == "" and continues(env) == 1


# =====================================================================================================================
# S8: transcript progress
# =====================================================================================================================
class BigLineServer(FakeServer):
    """A runner that answers a limit smaller than the first line with the whole line and `long: true` (S8's fix on the server)."""

    def transcript(self, host, run_id, session, from_, limit=8388608, check_hash=""):
        self.calls.append({"session": session, "from": from_, "limit": limit, "check_hash": check_hash})
        data = self.files[session]
        nl = data.find(b"\n", from_)
        end = nl + 1 if nl >= 0 else len(data)
        chunk = data[from_:from_ + limit]
        cut = chunk.rfind(b"\n") + 1
        if cut == 0:
            chunk = data[from_:end]
            return {"ok": True, "from": from_, "len": len(chunk), "size": len(data), "eof": from_ + len(chunk) >= len(data), "long": True,
                    "prefix_ok": True}, chunk
        chunk = chunk[:cut]
        return {"ok": True, "from": from_, "len": len(chunk), "size": len(data), "eof": from_ + len(chunk) >= len(data), "prefix_ok": True}, chunk


def test_s8_a_chunk_larger_than_the_limit_is_taken_whole_and_the_sync_finishes(tmp_path):
    data = dump([rec_user(0, "x" * 5000), rec_user(1, "after")])
    srv = BigLineServer({S1: data})
    m = H.Mirror(tmp_path / "m.jsonl")
    res = H.sync_mirror(srv, HOST, RID, S1, m, 30, 10 ** 7)
    assert res["eof"] is True and (tmp_path / "m.jsonl").read_bytes() == data
    assert max(c["limit"] for c in srv.calls) <= 10 ** 7 and len(srv.calls) <= 3
    assert "stalled" not in res


class SilentServer(FakeServer):
    """The worst case: `len:0 eof:false` for ever, at any limit."""

    def transcript(self, host, run_id, session, from_, limit=8388608, check_hash=""):
        self.calls.append({"session": session, "from": from_, "limit": limit, "check_hash": check_hash})
        return {"ok": True, "from": from_, "len": 0, "size": len(self.files[session]), "eof": False, "prefix_ok": True}, b""


def test_s8_len_zero_eof_false_asks_for_a_bigger_limit_once_and_never_loops(tmp_path):
    srv = SilentServer({S1: b"x" * 50_000_000})                      # far bigger than any request: not a torn tail
    m = H.Mirror(tmp_path / "m.jsonl")
    res = H.sync_mirror(srv, HOST, RID, S1, m, 30, 1000)
    limits = [c["limit"] for c in srv.calls]
    assert limits == [1000, H.MIRROR_CHUNK_BYTES], limits           # the request, then ONE bigger one
    assert res["eof"] is False and res["added"] == 0 and res["stalled"] is True


def test_s8_the_first_window_asks_once_for_the_biggest_chunk(tmp_path):
    srv = SilentServer({S1: b"x" * 50_000_000})
    m = H.Mirror(tmp_path / "m.jsonl")
    assert H._windowed_start(srv, HOST, RID, S1, m, 50_000_000, 1000, 1000) == 0
    limits = [c["limit"] for c in srv.calls]
    assert limits == [262144, H.MIRROR_CHUNK_BYTES], limits


# =====================================================================================================================
# S-site1: a slurm profile with neither account nor wrapper
# =====================================================================================================================
def _bare_host(**slurm):
    h = copy.deepcopy(HOSTA)
    h["slurm"]["profiles"] = [{"name": "plain", "max_wall_s": 86400}]
    h["slurm"].update(slurm)
    return h


def test_site1_host_save_warns_when_a_slurm_profile_has_no_account_and_no_wrapper(env):
    view = env.runs.host_save(_bare_host())
    assert len(view["warnings"]) == 1 and "'plain'" in view["warnings"][0] and "account" in view["warnings"][0]
    assert "ACCT" not in view["warnings"][0]


def test_site1_no_warning_with_an_account_or_with_a_wrapper_command(env):
    assert env.runs.host_save(copy.deepcopy(HOSTA))["warnings"] == []
    assert env.runs.host_save(_bare_host(submit_cmd="/site/bin/submit-wrapper"))["warnings"] == []
    assert env.runs.host_save(_bare_host(submit_cmd="sbatch"))["warnings"] != []
    ssh = {"id": "plain-ssh", "label": "Plain", "kind": "ssh", "ssh": "example-ssh-b", "enabled": True, "orbit_home": "/shared/example/.orbit",
           "write_roots": [], "max_hours": 48}
    assert env.runs.host_save(ssh)["warnings"] == []


def test_site1_a_slurm_host_without_any_profile_is_warned_about_too(env):
    h = _bare_host()
    h["slurm"]["profiles"] = []
    assert env.runs.host_save(h)["warnings"]


def test_site1_the_doctor_carries_the_warning(env):
    env.runs.host_save(_bare_host())
    doc = env.runs.doctor("cluster-a", force=True)
    prof = [c for c in doc["checks"] if c["id"] == "profile"]
    assert len(prof) == 1 and prof[0]["status"] == "warn"
    assert env.runs.hosts()[0]["warnings"]
    env.runs.host_save(copy.deepcopy(HOSTA))
    assert [c for c in env.runs.doctor("cluster-a", force=True)["checks"] if c["id"] == "profile"] == []


# =====================================================================================================================
# Finding 30: unacknowledged ops do not pile up
# =====================================================================================================================
def _down(env, rid):
    env.world.st("cluster-a")["down"] = True
    rec = env.runs._led["runs"][rid]
    rec["host_state"] = "unreachable"
    return rec


def test_f30_a_second_identical_interrupt_is_refused_with_a_plain_message(env):
    rid = make_running(env)
    _down(env, rid)
    env.runs.interrupt(rid)
    with pytest.raises(RunError) as e:
        env.runs.interrupt(rid)
    assert e.value.code == "conflict" and "waiting for the server" in e.value.message and "cannot be reached" in e.value.message
    assert len([o for o in env.runs._led["runs"][rid]["ops"] if o["kind"] == "interrupt"]) == 1


def test_f30_the_same_stop_is_refused_but_a_harder_stop_is_not(env):
    rid = make_running(env)
    _down(env, rid)
    env.runs.stop(rid, how="graceful")
    with pytest.raises(RunError):
        env.runs.stop(rid, how="graceful")
    env.runs.stop(rid, how="now")                                    # a different, stronger stop still queues
    assert len([o for o in env.runs._led["runs"][rid]["ops"] if o["kind"] == "stop"]) == 2


def test_f30_notes_and_extends_stop_at_the_cap_but_a_stop_and_an_answer_still_go(env):
    rid = make_running(env)
    _down(env, rid)
    for i in range(R.Runs.MAX_UNACKED_OPS):
        if i % 2:
            env.runs.note(rid, "note %d" % i)
        else:
            env.runs.extend(rid, by_s=600 + 60 * i)
    pend = lambda: len([o for o in env.runs._led["runs"][rid]["ops"] if not o.get("acked_at")])
    assert pend() == R.Runs.MAX_UNACKED_OPS
    with pytest.raises(RunError) as e:
        env.runs.note(rid, "one more")
    assert e.value.code == "conflict" and str(R.Runs.MAX_UNACKED_OPS) in e.value.message
    with pytest.raises(RunError):
        env.runs.extend(rid, by_s=7777)
    env.runs.stop(rid)                                               # the one that matters still queues
    assert pend() == R.Runs.MAX_UNACKED_OPS + 1


def test_f30_an_answered_op_frees_the_room(env):
    rid = make_running(env)
    _down(env, rid)
    for i in range(R.Runs.MAX_UNACKED_OPS):
        env.runs.note(rid, "n%d" % i)
    with pytest.raises(RunError):
        env.runs.note(rid, "again")
    env.world.st("cluster-a")["down"] = False
    rec = env.runs._led["runs"][rid]
    rec["host_state"] = "ok"
    env.poll()
    env.runs.note(rid, "now it fits")


def test_f30_a_repeated_op_id_still_returns_the_stored_reply(env):
    rid = make_running(env)
    _down(env, rid)
    first = env.runs.interrupt(rid, op_id="o_0123456789")
    assert env.runs.interrupt(rid, op_id="o_0123456789")["op_id"] == first["op_id"]


# =====================================================================================================================
# Test-pollution guard
# =====================================================================================================================
OUTSIDE = os.path.join("/usr/local", "orbit-guard-probe", "config", "run_hosts.json")      # never created: the guard refuses first


def test_guard_refuses_a_write_outside_the_temp_dirs_while_pytest_runs():
    assert "PYTEST_CURRENT_TEST" in os.environ
    with pytest.raises(R.WriteRefusedInTest):
        R._atomic_write(OUTSIDE, b"{}")
    assert not os.path.exists(os.path.dirname(OUTSIDE))


def test_guard_allows_the_temp_dir_and_the_named_extra_roots(tmp_path, monkeypatch):
    R._atomic_write(str(tmp_path / "ok.json"), b"{}")
    assert (tmp_path / "ok.json").read_bytes() == b"{}"
    monkeypatch.setenv("ORBIT_TEST_WRITE_ROOTS", "/usr/local/elsewhere")
    R._guard_test_write("/usr/local/elsewhere/x")                    # allowed now
    with pytest.raises(R.WriteRefusedInTest):
        R._guard_test_write("/usr/local/elsewhere2/x")             # a sibling with the same prefix is not inside the root


def test_guard_is_off_outside_pytest(monkeypatch):
    monkeypatch.delenv("PYTEST_CURRENT_TEST")
    R._guard_test_write(OUTSIDE)


def test_guard_covers_host_profiles_the_ledger_and_the_mirror(env, monkeypatch):
    monkeypatch.setattr(R, "HOSTS_FILE", OUTSIDE)
    with pytest.raises(R.WriteRefusedInTest):
        env.runs.host_save(copy.deepcopy(HOSTA))
    monkeypatch.setattr(R, "RUNS_FILE", os.path.join("/usr/local", "orbit-guard-probe", "runs.json"))
    with pytest.raises(R.WriteRefusedInTest):
        R._atomic_write(R.RUNS_FILE, b"{}")
    with pytest.raises(R.WriteRefusedInTest):
        env.runs._take_ledger_lock()
    monkeypatch.setattr(R, "RUNS_MIRROR_DIR", os.path.join("/usr/local", "orbit-guard-probe", "mirror"))
    with pytest.raises(R.WriteRefusedInTest):
        env.runs._drop_mirror("r_9f3a07c1")


def test_guard_holds_in_a_child_process_that_imports_runs_with_the_real_data_root(tmp_path):
    import subprocess
    import sys
    bin_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bin")
    code = ("import sys; sys.path.insert(0, %r); import runs\n"
            "try:\n    runs._atomic_write(runs.HOSTS_FILE, b'{}')\nexcept runs.WriteRefusedInTest:\n    print('refused')\n" % bin_dir)
    env_ = dict(os.environ, ORBIT_HOME=os.path.join("/usr/local", "orbit-guard-probe-home"))
    out = subprocess.run([sys.executable, "-I", "-c", code], env=env_, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    assert out.stdout.decode().strip() == "refused", out.stderr.decode()[-300:]


# =====================================================================================================================
# Finding 9 residual: a created launch is settled after the timeout, never left as a ghost
# =====================================================================================================================
def _create_that_never_arrives(env):
    """`create` leaves the Mac, the reply is lost, and the server never got it (so the host has no such run)."""
    def create(host, run_id, spec, launch=True):
        raise RC.TransportError("connection dropped", "unreachable", True)
    env.world.create = create


def test_f9_after_the_timeout_a_run_the_server_does_not_have_is_failed_with_a_clear_reason_and_cleaned(env):
    _create_that_never_arrives(env)
    out = env.start()
    rid = out["id"]
    rec = env.runs._led["runs"][rid]
    assert rec["state"] == "launching" and rec["launch"]["sent_at"]
    env.clock.adv(R.LAUNCH_GIVE_UP_S + 100)                          # the host is reachable again; status says: no such run
    env.runs.tick()
    assert rec["state"] == "failed" and rec["terminal"] is True and rec["exit_reason"] == "launch_failed"
    assert "no record of this run" in rec["result"]["summary"] and "never started" in rec["result"]["summary"]
    assert rec["synced_final"] is True                               # nothing on the server to reconcile
    assert rec["launch"]["retry_at"] == 0 and not rec["launch"].get("unconfirmed_noted")
    assert env.runs._count_active() == 0
    assert env.runs._interval("cluster-a", env.clock.now()) is None  # the host is not polled for a ghost
    env.runs.trash(rid)                                              # and it can be binned


def test_f9_a_run_the_server_has_is_adopted_at_the_late_check(env):
    real = env.world.create

    def create(host, run_id, spec, launch=True):
        real(host, run_id, spec, launch)
        raise RC.TransportError("connection dropped", "unreachable", True)
    env.world.create = create
    rid = env.start()["id"]
    env.world.create = real
    env.clock.adv(R.LAUNCH_GIVE_UP_S + 100)
    env.runs.tick()
    rec = env.runs._led["runs"][rid]
    assert rec["state"] in ("queued", "starting", "running") and rec["server"]["launch_confirmed_at"]


def test_f9_a_host_that_stays_silent_for_hours_ends_as_failed_but_is_still_reconciled(env):
    real = env.world.create

    def create(host, run_id, spec, launch=True):
        real(host, run_id, spec, launch)
        raise RC.TransportError("connection dropped", "unreachable", True)
    env.world.create = create
    rid = env.start()["id"]
    rec = env.runs._led["runs"][rid]
    env.world.st("cluster-a")["down"] = True
    env.clock.adv(R.LAUNCH_GIVE_UP_S + 100)
    env.runs.tick()
    assert rec["state"] == "launching"                               # still inside the long bound
    env.clock.adv(R.LAUNCH_UNCONFIRMED_MAX_S)
    env.runs.tick()
    assert rec["state"] == "failed" and "could not reach the server to confirm" in rec["result"]["summary"]
    assert rec["synced_final"] is False and env.runs._interval("cluster-a", env.clock.now()) is not None
    env.world.st("cluster-a")["down"] = False                        # the host returns and lists the run: the record follows it
    env.poll()
    assert rec["state"] == "queued" and rec["terminal"] is False


def test_f9_a_launch_inside_the_timeout_is_not_settled_early(env):
    _create_that_never_arrives(env)
    rid = env.start()["id"]
    rec = env.runs._led["runs"][rid]
    env.clock.adv(R.LAUNCH_GIVE_UP_S - 100)
    env.runs.tick()
    assert rec["state"] == "launching"


def test_s8_the_client_accepts_a_chunk_larger_than_the_limit_it_asked_for():
    import json
    from test_runs_client import client, Reply, SESSION
    from test_runs_client import HOST as CHOST, RID as CRID
    body = b'{"type":"user","text":"' + b"x" * 5000 + b'"}\n'
    head = json.dumps({"ok": True, "from": 0, "len": len(body), "size": len(body) + 10, "eof": False, "long": True, "prefix_ok": True}).encode() + b"\n"
    ft, rc = client([Reply(0, head + body, "")])
    h, data = rc.transcript(CHOST, CRID, SESSION, 0, limit=1000)
    assert data == body and len(data) > 1000 and h["long"] is True
