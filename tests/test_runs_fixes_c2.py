"""Fix round 2, group C (bin/runs.py, runs_history.py, runs_client.py): the recovery policy as a table, and what round 1 left open.

* S5: a run that ended `failed` with reason supervisor_bug / supervisor_died although it was live is recoverable (bounded, kill switch).
* S8: `sync_mirror` makes progress on a chunk larger than the limit, and never loops on `len:0 eof:false`.
* S-site1: a slurm profile with neither account nor wrapper is warned about (host_save view, doctor).
* Finding 30: the number of unacknowledged ops per run is capped.
* Test-pollution guard: while pytest runs, `runs.py` refuses to write outside the temp dirs.
* Finding 9 residual: a created launch with no automatic end is settled after the launch timeout.

Same harness as tests/test_runs.py (FakeWorld, injected clock; no ssh, no network, no model)."""
import copy
import json
import os
import sys

import pytest

import runs as R
import runs_client as RC
import runs_history as H
from runs import RunError
from test_runs import Env, make_running, HOSTA, HOSTB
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


# =====================================================================================================================
# The doctor on a real Slurm host: a login-node memory cap, and a host that signs in with a saved token
# =====================================================================================================================
def _real_shape_doc(logged_in, auth="oauth_token"):
    """What the real runner reports: one entry per Claude it found, and a `fail` for the login node's memory cap."""
    return {"summary": {"status": "fail"}, "checks": [
        {"id": "python", "status": "ok", "detail": "3.9.25"},
        {"id": "free", "status": "ok", "detail": "10000 MB free"},
        {"id": "clock", "status": "ok", "detail": "0.0 s from the file server"},
        {"id": "ulimits", "status": "fail", "detail": "unsupported_for_claude: ulimit -d is finite and under 8 GB"},
        {"id": "claude", "status": "ok" if logged_in else "warn", "detail": {"candidates": [
            {"path": "/x/claude-1", "version": "2.1.331", "loggedIn": logged_in, "authMethod": auth if logged_in else "none", "loginExpiresAt": None},
            {"path": "/x/claude-2", "version": "2.1.330", "loggedIn": logged_in, "authMethod": auth if logged_in else "none", "loginExpiresAt": None}]}},
        {"id": "slurm", "status": "ok", "detail": {"found": ["sbatch"], "missing": [], "job_id": None}}]}


def test_doctor_keeps_the_servers_answer_when_one_of_its_checks_fails(env):
    """The runner exits non-zero when any check fails but its answer still lists them all; the doctor must use that answer."""
    from runs_client import RunnerError
    doc = _real_shape_doc(True)

    def failing(host, **kw):
        raise RunnerError("env", "1 doctor check(s) failed", exit=3, hint="ulimits", data=doc)
    env.runs.client.doctor = failing
    d = env.runs.doctor("cluster-a", force=True)
    st = {c["id"]: c for c in d["checks"]}
    assert "did not finish" not in json.dumps(d)
    assert st["login"]["status"] == "ok" and st["claude"]["text"] == "Claude Code 2.1.331"
    assert st["limits"]["status"] == "ok"                                                    # runs happen in a job, so the cap is not a problem


def test_doctor_without_any_answer_still_says_it_did_not_finish(env):
    from runs_client import RunnerError

    def failing(host, **kw):
        raise RunnerError("env", "boom")
    env.runs.client.doctor = failing
    d = env.runs.doctor("cluster-a", force=True)
    assert any("did not finish" in c["text"] for c in d["checks"])


def test_doctor_reads_sign_in_from_the_candidate_list(env):
    host = env.runs.host("cluster-a") if hasattr(env.runs, "host") else R.normalise_host(copy.deepcopy(HOSTA))
    for logged, expect in ((True, "ok"), (False, "fail")):
        checks = env.runs._map_doctor(R.normalise_host(host), {"runner_version": "1.0.0"}, _real_shape_doc(logged), None, None)
        assert {c["id"]: c for c in checks}["login"]["status"] == expect


def test_cluster_json_tells_the_server_how_the_host_signs_in(env):
    h = R.normalise_host(copy.deepcopy(HOSTA))
    assert R.cluster_json(h)["claude_auth"] == "login"
    h["claude_auth"] = "token"
    assert R.cluster_json(R.normalise_host(h))["claude_auth"] == "token"


def test_deep_doctor_keeps_the_network_answer_when_another_check_fails(env):
    from runs_client import RunnerError
    doc = _real_shape_doc(True)
    doc["checks"].append({"id": "egress", "status": "ok", "detail": "api.anthropic.com:443 reachable"})

    def failing(host, **kw):
        raise RunnerError("env", "1 doctor check(s) failed", exit=3, hint="ulimits", data=doc)
    env.runs.client.doctor = failing
    d = env.runs.doctor("cluster-a", deep=True, force=True)
    assert {c["id"]: c for c in d["checks"]}["egress"]["status"] == "ok"


# =====================================================================================================================
# The doctor: every runner check that failed keeps the host not ready and is shown
# =====================================================================================================================
def _doctor_over(env, doc, host="cluster-a", **kw):
    """The doctor over a runner reply that exited non-zero: `RunnerClient` raises and keeps the answer on the error."""
    from runs_client import RunnerError

    def failing(h, **_kw):
        raise RunnerError("env", "1 doctor check(s) failed", exit=6, data=copy.deepcopy(doc))
    env.runs.client.doctor = failing
    return env.runs.doctor(host, force=True, **kw)


def _with_check(doc, cid, status, detail):
    doc["checks"] = [c for c in doc["checks"] if c["id"] != cid] + [{"id": cid, "status": status, "detail": detail}]
    return doc


def _by_id(d):
    return {c["id"]: c for c in d["checks"]}


def test_doctor_a_slurm_hosts_login_node_memory_cap_alone_keeps_it_ready(env):
    d = _doctor_over(env, _real_shape_doc(True))
    assert d["ready"] is True and d["state"] == "ready"
    assert [c for c in d["checks"] if c["status"] == "fail"] == []


@pytest.mark.parametrize("cid,shown,detail", [
    ("home", "home", "/shared/example/.orbit is not writable"),
    ("flock", "flock", "a second process got the same flock: locks are not enforced on this file system"),
    ("free", "disk", "10 MB free"),
    ("clock", "clock", "500.0 s from the file server"),
    ("nfs", "nfs", "[Errno 5] /shared/example/.orbit/.nfs-probe-1"),
    ("logind", "persist", {"kill": True, "linger": False}),
    ("python", "python", "3.5.0"),
    ("a_later_check", "a_later_check", "ACCT_A /shared/example/secret"),
])
def test_doctor_every_other_failed_runner_check_keeps_the_host_not_ready(env, cid, shown, detail):
    kind = "example-host" if cid == "logind" else "cluster-a"
    d = _doctor_over(env, _with_check(_real_shape_doc(True), cid, "fail", detail), host=kind)
    assert d["ready"] is False and d["state"] == "not_set_up", d
    assert _by_id(d)[shown]["status"] == "fail"
    assert len([c for c in d["checks"] if c["id"] == shown]) == 1
    text = json.dumps(d)
    assert "/shared/example" not in text and "ACCT_A" not in text


@pytest.mark.parametrize("host_id,login_node", [("example-host", False), ("cluster-a", True)])
def test_doctor_the_memory_cap_counts_where_claude_runs_on_that_machine(host_id, login_node):
    hosts = [copy.deepcopy(HOSTA), copy.deepcopy(HOSTB)]
    hosts[0]["slurm"]["login_node_runs_claude"] = login_node
    env = Env(hosts=hosts)
    d = _doctor_over(env, _real_shape_doc(True), host=host_id)
    assert _by_id(d)["limits"]["status"] == "fail" and d["ready"] is False


# ---- the same with the REAL runner and the fake Claude -----------------------------------------------------------------------
def _real_world(tmp_path, over=None, kind="ssh"):
    """A Runs over the real RunnerClient + LocalTransport + bin/orbit-runner (server home in tmp), one host `example-host`."""
    from fakes.runner_harness import Harness, RUNNER
    h = Harness(tmp_path / "srv", sys.executable)
    prof = {"id": "example-host", "label": "Plain server", "kind": kind, "ssh": "example-ssh-b", "enabled": True, "orbit_home": "~/.orbit",
            "write_roots": [h.work], "max_hours": 48}
    prof.update(over or {})
    env = Env(hosts=[prof])
    env.runs.client = RC.RunnerClient(RC.LocalTransport({"example-host": h.home}, RUNNER, python=h.py, env=h.env), RUNNER)
    return env, h


def _shim(h, path, body):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        fh.write("#!/bin/sh\n" + body)
    os.chmod(path, 0o755)


@pytest.mark.skipif(not hasattr(os, "getuid") or os.getuid() == 0, reason="root writes into any folder")
def test_real_runner_a_home_that_cannot_be_written_fails_the_doctor(tmp_path):
    env, h = _real_world(tmp_path)
    os.chmod(h.home, 0o500)
    try:
        d = env.runs.doctor("example-host", force=True)
    finally:
        os.chmod(h.home, 0o700)
    st = _by_id(d)
    assert st["claude"]["status"] == "ok" and st["login"]["status"] == "ok"
    assert st["home"]["status"] == "fail" and st["flock"]["status"] == "fail"
    assert d["ready"] is False and d["state"] == "not_set_up"
    assert h.home not in json.dumps(d)


def _two_profile_world(tmp_path, first_name):
    profiles = [{"name": first_name, "account": "ACCT_SECRET", "partition": "bad-part", "max_wall_s": 900},
                {"name": "second", "account": "ACCT_B", "partition": "good-part", "max_wall_s": 900}]
    env, h = _real_world(tmp_path, kind="slurm", over={"slurm": {"profiles": profiles}})
    for n in ("squeue", "scontrol", "sacct", "scancel"):
        _shim(h, os.path.join(h.bin, n), "exit 0\n")
    _shim(h, os.path.join(h.bin, "sbatch"),
          'case "$*" in *bad-part*) echo "sbatch: error: Invalid account ACCT_SECRET" >&2; exit 1;; esac\n'
          'echo "sbatch: Job 1 to start" >&2\nexit 0\n')
    h.cluster.update({"kind": "slurm", "submit": {"cmd": "sbatch", "extra": [], "host": None}, "profiles": profiles})
    h.write_cluster()
    return env, h


def test_real_runner_one_failing_slurm_profile_is_not_hidden_by_a_later_good_one(tmp_path):
    env, _h = _two_profile_world(tmp_path, "first")
    d = env.runs.doctor("example-host", force=True)
    sl = _by_id(d)["slurm"]
    assert sl["status"] == "fail" and "'first'" in sl["text"] and "second" not in sl["text"], sl
    assert d["ready"] is False
    assert "ACCT_SECRET" not in json.dumps(d)


def test_real_runner_a_profile_named_after_its_account_is_not_named(tmp_path):
    env, _h = _two_profile_world(tmp_path, "ACCT_SECRET-long")
    d = env.runs.doctor("example-host", force=True)
    assert _by_id(d)["slurm"]["status"] == "fail"
    assert "ACCT_SECRET" not in json.dumps(d)


def test_submit_checks_aggregate_worst_status_first(env):
    host = R.normalise_host(copy.deepcopy(HOSTA))
    host["slurm"]["profiles"] = [{"name": n} for n in ("a", "b", "c")]
    for statuses, expect, named in ((("fail", "ok", "skip"), "fail", ["'a'"]), (("ok", "warn", "ok"), "warn", ["'b'"]),
                                    (("warn", "ok", "fail"), "fail", ["'c'"]), (("fail", "fail", "ok"), "fail", ["'a'", "'b'"]),
                                    (("ok", "ok", "skip"), "ok", [])):
        doc = _real_shape_doc(True)
        doc["checks"] += [{"id": "submit", "status": s, "detail": "%s: sbatch said" % n} for n, s in zip("abc", statuses)]
        sl = _by_id({"checks": env.runs._map_doctor(host, {"python": "3.9.25"}, doc, None, None)})["slurm"]
        assert sl["status"] == expect, (statuses, sl)
        assert all(n in sl["text"] for n in named), (statuses, sl)


# =====================================================================================================================
# A token host whose server has an old runner, or a cluster.json without claude_auth: sign-in cannot be judged yet
# =====================================================================================================================
TOKEN_CLAUDE = ('[ "$1" = "--version" ] && { echo "2.1.999 (Claude Code fake)"; exit 0; }\n'
                'if [ -n "$CLAUDE_CODE_OAUTH_TOKEN" ]; then echo \'{"loggedIn": true, "authMethod": "oauth_token"}\'; exit 0; fi\n'
                'echo \'{"loggedIn": false, "authMethod": "none"}\'; exit 1\n')


def _token_world(tmp_path, with_token=True):
    env, h = _real_world(tmp_path, over={"claude_auth": "token"})
    _shim(h, os.path.join(h.bin, "claude"), TOKEN_CLAUDE)
    if with_token:
        os.makedirs(os.path.join(h.home, "secrets"), exist_ok=True)
        with open(os.path.join(h.home, "secrets", "oauth_token"), "w") as fh:
            fh.write("fake-token\n")
        os.chmod(os.path.join(h.home, "secrets", "oauth_token"), 0o600)
    sent = []
    env.runs.client.create = lambda host, rid, spec, launch=True: sent.append(rid) or {"run_id": rid, "state": "starting"}
    return env, h, sent


def _start_there(env, h):
    return env.runs.start({"op_id": "o_00000000aa", "host": "example-host", "cwd": h.work, "task": "Say hello."}, {"kind": "you"})


def test_real_runner_a_token_host_with_an_unpushed_config_is_not_called_signed_out_and_the_launch_pushes_it(tmp_path):
    env, h, sent = _token_world(tmp_path)                    # the harness's cluster.json has no claude_auth
    d = env.runs.doctor("example-host", force=True)
    lg = _by_id(d)["login"]
    assert lg["status"] == "unknown" and lg["fix"] == "setup" and d["ready"] is False and d["state"] == "not_set_up", d
    out = _start_there(env, h)                               # a fresh cached doctor must not refuse the start
    rec = env.runs._led["runs"][out["id"]]
    assert sent == [out["id"]], rec["launch"]
    with open(os.path.join(h.home, "cluster.json")) as fh:
        assert json.load(fh)["claude_auth"] == "token"
    assert _by_id(env.runs.doctor("example-host"))["login"]["status"] == "ok"


def test_real_runner_a_token_host_without_a_token_still_fails_after_the_push(tmp_path):
    env, h, sent = _token_world(tmp_path, with_token=False)
    out = _start_there(env, h)
    rec = env.runs._led["runs"][out["id"]]
    assert rec["state"] == "failed" and sent == [] and "signed in" in rec["result"]["summary"]
    assert _by_id(env.runs.doctor("example-host"))["login"]["status"] == "fail"
    with pytest.raises(RunError) as e:
        env.runs.start({"op_id": "o_00000000ab", "host": "example-host", "cwd": h.work, "task": "Again."}, {"kind": "you"})
    assert e.value.code == "login_missing"


@pytest.mark.parametrize("how", ["saved_in_orbit", "edited_by_hand"])
def test_real_runner_switching_a_host_to_token_drops_the_answer_about_the_other_sign_in(tmp_path, how):
    """The doctor judged the login while the profile said `login`. After the switch to `token` that cached "signed out" is about
    the wrong sign-in: it must neither refuse the start nor fail the launch before `ensure` has pushed the change."""
    env, h = _real_world(tmp_path)
    _shim(h, os.path.join(h.bin, "claude"), TOKEN_CLAUDE)
    os.makedirs(os.path.join(h.home, "secrets"), exist_ok=True)
    with open(os.path.join(h.home, "secrets", "oauth_token"), "w") as fh:
        fh.write("fake-token\n")
    os.chmod(os.path.join(h.home, "secrets", "oauth_token"), 0o600)
    sent = []
    env.runs.client.create = lambda host, rid, spec, launch=True: sent.append(rid) or {"run_id": rid, "state": "starting"}
    assert _by_id(env.runs.doctor("example-host", force=True))["login"]["status"] == "fail"
    prof = {"id": "example-host", "label": "Plain server", "kind": "ssh", "ssh": "example-ssh-b", "enabled": True, "orbit_home": "~/.orbit",
            "write_roots": [h.work], "max_hours": 48, "claude_auth": "token"}
    if how == "saved_in_orbit":
        env.runs.host_save(prof)
    else:
        from test_runs import write_hosts
        write_hosts([prof])
        env.runs._hosts_cache = (None, [])
    out = _start_there(env, h)
    assert sent == [out["id"]], env.runs._led["runs"][out["id"]]["launch"]
    assert _by_id(env.runs.doctor("example-host"))["login"]["status"] == "ok"


def test_an_old_runners_candidate_list_on_a_token_host_is_unknown_not_signed_out(env):
    """An older runner says nothing about which sign-in it checked; it only ever checked the login."""
    host = R.normalise_host(dict(copy.deepcopy(HOSTA), claude_auth="token"))
    st = _by_id({"checks": env.runs._map_doctor(host, {"python": "3.9.25"}, _real_shape_doc(False), None, None)})
    assert st["login"]["status"] == "unknown" and st["login"]["fix"] == "setup"


# =====================================================================================================================
# The newest Claude (the one runs use) reports no version: an older copy must not turn that into `ok`
# =====================================================================================================================
def test_real_runner_a_newest_claude_without_a_version_stays_failed_when_signed_out(tmp_path):
    env, h = _real_world(tmp_path)
    folder = os.path.join(h.tmp, "cc")
    _shim(h, os.path.join(folder, "claude-new"),
          '[ "$1" = "--version" ] && exit 1\necho \'{"loggedIn": false, "authMethod": "none"}\'; exit 1\n')
    _shim(h, os.path.join(folder, "claude-old"),
          '[ "$1" = "--version" ] && { echo "2.1.100"; exit 0; }\necho \'{"loggedIn": false, "authMethod": "none"}\'; exit 1\n')
    os.utime(os.path.join(folder, "claude-old"), (1000000, 1000000))
    h.logged_in(False)
    h.env["PATH"] = "/usr/bin:/bin"
    env.runs.client.transport.env = h.env
    h.cluster["claude_search"] = [os.path.join(folder, "claude-*")]
    h.write_cluster()
    d = env.runs.doctor("example-host", force=True)
    st = _by_id(d)
    assert st["claude"]["status"] == "fail" and "2.1.100" not in st["claude"]["text"], d
    assert st["login"]["status"] == "fail" and d["ready"] is False and d["state"] == "not_set_up"


# =====================================================================================================================
# "Keep running on server": the model is read from what the engine really stores, not from its display label
# =====================================================================================================================
def _live_turn(mid, root, claude_text="Done.", **over):
    """A turn as claude_engine.run_turn stores it: your message carries the `claude` marker with the Orbit model id; the answer's
    `model` is a display label ("Claude Code · <model> · <provider>")."""
    import harness
    if mid.startswith("claude-qwen-cli"):
        label = "Claude Code · local Qwen"
    else:
        label = "Claude Code · " + harness.resolve(str(root), mid)["label"]
    mark = {"session": "0b0e6f0a-1111-4222-8333-944455556666", "cwd": "/shared/example/work/proj", "skills": [], "owner": "c1",
            "model": mid, "ctx_max": 200000}
    ans = {"role": "assistant", "content": claude_text, "model": label, "claude_uuid": "u-%s" % mid, "t": 2.0}
    ans.update(over)
    return [{"role": "user", "content": "go", "t": 1.0, "claude": mark}, ans]


def _imported(tmp_path, model):
    """A terminal session opened in Orbit: the real claude_engine.convert over a transcript, user messages marked without a model."""
    import claude_engine
    p = tmp_path / "t.jsonl"
    rows = [{"type": "user", "message": {"role": "user", "content": "hi"}, "cwd": "/shared/example/work/proj"},
            {"type": "assistant", "uuid": "a1", "message": {"id": "m1", "role": "assistant", "model": model,
                                                            "content": [{"type": "text", "text": "hello"}]}}]
    p.write_text("".join(json.dumps(r) + "\n" for r in rows))
    msgs = claude_engine.convert(str(p))[0]
    for m in msgs:
        if m.get("role") == "user":
            m["claude"] = {"session": "0b0e6f0a-1111-4222-8333-944455556666", "cwd": "/shared/example/work/proj", "skills": []}
    return msgs


def _keep(env, msgs, remote=False, model_id=None):
    env.chats.chats["k1"] = {"title": "Chat", "extra": {}, "messages": msgs}
    if model_id is not None:
        env.chats.model = lambda sid: model_id
    opts = {"hours": 1, "op_id": "o_00000000c1"}
    if remote:
        env.engine.remote["k1"] = {"session_id": "sess-1", "host_path": "~/.claude/projects/x/sess-1.jsonl", "host_ssh": "example-ssh-a",
                                   "cwd": "/shared/example/work/proj"}
    else:
        opts.update(host="cluster-a", cwd="/shared/example/work/proj", seed="handoff")
    out = env.runs.from_chat("k1", opts)
    return env.runs._led["runs"][out["id"]]["spec"]["model"]


@pytest.mark.parametrize("remote", [False, True])
@pytest.mark.parametrize("mid,expect", [("harness:claude/opus", "opus"), ("harness:claude/sonnet[1m]", "sonnet[1m]"),
                                        ("harness:anthropic/claude-opus-5", "claude-opus-5")])
def test_keep_running_accepts_a_chat_claude_answered(env, tmp_path, mid, expect, remote):
    assert _keep(env, _live_turn(mid, tmp_path), remote=remote) == expect


@pytest.mark.parametrize("mid", ["claude-qwen-cli:default", "harness:deepseek/deepseek-v4-pro"])
def test_keep_running_refuses_a_chat_another_model_answered_through_claude_code(env, tmp_path, mid):
    import harness
    if mid.startswith("harness:"):
        mid = "harness:deepseek/" + harness.providers(str(tmp_path))["deepseek"]["models"][0]["id"]
    msgs = _live_turn("harness:claude/opus", tmp_path) + _live_turn(mid, tmp_path)
    with pytest.raises(RunError) as e:
        _keep(env, msgs, model_id="harness:claude/opus")             # picking Claude afterwards does not change who answered
    assert e.value.code == "not_claude" and env.runs._led["runs"] == {}


def test_keep_running_reads_the_transcripts_model_of_an_imported_session(env, tmp_path):
    assert _keep(env, _imported(tmp_path, "claude-sonnet-4-5-20250929")) == "claude-sonnet-4-5-20250929"


def test_keep_running_refuses_an_imported_session_of_a_local_model(env, tmp_path):
    with pytest.raises(RunError) as e:
        _keep(env, _imported(tmp_path, "mlx-community/Qwen3-example"))
    assert e.value.code == "not_claude"


def test_keep_running_looks_past_claude_codes_own_synthetic_line(env, tmp_path):
    msgs = _live_turn("harness:claude/haiku", tmp_path)
    msgs.append({"role": "assistant", "content": "No response requested.", "model": "Claude Code", "claude_uuid": "s1"})
    assert _keep(env, msgs) == "haiku"


def test_keep_running_uses_the_host_default_when_nothing_says_which_model(env):
    msgs = [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "x", "model": "Claude Code", "claude_uuid": "s1"}]
    assert _keep(env, msgs) == ""


@pytest.mark.parametrize("label,model_id,expect", [
    ("Claude Opus 5", "anthropic:claude-opus-5", "claude-opus-5"),           # Orbit's own agent on the Anthropic API
    ("Claude Opus · CLI", "claude-cli:opus", "opus"),                        # the `claude` CLI backend
    ("Claude Opus 5", "", ""),
    ("Claude Opus 5", "meta:muse-spark-1.3", ""),                            # the picker moved on: the host's default
])
def test_keep_running_accepts_a_claude_answer_outside_claude_code(env, label, model_id, expect):
    msgs = [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "x", "model": label}]
    assert _keep(env, msgs, model_id=model_id) == expect


@pytest.mark.parametrize("label", ["Muse Spark 1.3", "Codex · gpt-example", "Antigravity · its default model · CLI"])
def test_keep_running_refuses_other_engines_even_when_claude_is_picked_now(env, tmp_path, label):
    msgs = _live_turn("harness:claude/opus", tmp_path) + [{"role": "user", "content": "more"}, {"role": "assistant", "content": "x", "model": label}]
    with pytest.raises(RunError) as e:
        _keep(env, msgs, model_id="harness:claude/opus")
    assert e.value.code == "not_claude"


def test_keep_running_gets_the_chats_model_from_orbits_chat_files(tmp_path, monkeypatch):
    from test_runs_hooks import UI
    monkeypatch.setattr(UI.q, "SESSIONS", str(tmp_path))
    UI.q.session_save("c9", [{"role": "user", "content": "hi"}], "t", {"model": "anthropic:claude-opus-5"})
    UI.q.session_save("c8", [], "t")
    assert UI._RunChats().model("c9") == "anthropic:claude-opus-5"
    assert UI._RunChats().model("c8") == "" and UI._RunChats().model("nope") == ""


# =====================================================================================================================
# A failed network test is run again by the next check, not carried on trust into every later one
# =====================================================================================================================
def _network(env):
    """A switch for "can the server reach Claude". As the real runner does, a failed probe exits non-zero and keeps its answer."""
    real = env.world.doctor
    net = {"up": True, "probe_answers": True}

    def doctor(host, node=False, probe_network=False, test_only=False):
        r = real(host, node, probe_network, test_only)
        if probe_network and not net["probe_answers"]:
            raise RC.TransportError("connection dropped", "unreachable", True)
        if probe_network and not net["up"]:
            r["checks"] = [c for c in r["checks"] if c["id"] != "egress"] + [
                {"id": "egress", "status": "fail", "detail": "cannot reach api.anthropic.com:443 (TimeoutError)"}]
            raise RC.RunnerError("env", "1 doctor check(s) failed", exit=6, data=r)
        return r
    env.world.doctor = doctor
    return net


def _probes(env):
    return len([c for c in env.world.calls if c[0] == "doctor" and c[2]])


def _deep_check_while_cut_off(env, host_id):
    env.settings["push_ntfy_url"] = "https://ntfy.example.org/t"
    env.world.secret_set({"id": host_id}, "ntfy_url", "x")
    net = _network(env)
    net["up"] = False
    d = env.runs.doctor(host_id, deep=True, force=True)
    eg = _by_id(d)["egress"]
    assert eg["status"] == "fail" and eg["fix"] == "deep", eg              # a button the web sheet can act on
    assert _by_id(d)["push"]["status"] == "ok" and d["ready"] is False and d["state"] == "not_set_up", d
    return net


def _view(env, host_id):
    return next(h for h in env.runs.hosts() if h["id"] == host_id)


@pytest.mark.parametrize("host_id", ["cluster-a", "example-host"])
@pytest.mark.parametrize("how", ["check_again", "setup", "restart"])
def test_a_network_failure_is_gone_once_a_later_check_reaches_claude(env, host_id, how):
    net = _deep_check_while_cut_off(env, host_id)
    net["up"] = True
    env.clock.adv(3600)
    alerts = env.world.count("notify_test")
    if how == "check_again":
        d = env.runs.doctor(host_id, force=True)
    elif how == "setup":
        d = env.runs.setup_host(host_id)["doctor"]
    else:
        env.restart()
        d = env.runs.doctor(host_id)
    assert _by_id(d)["egress"]["status"] == "ok" and d["ready"] is True and d["state"] == "ready", d
    assert _by_id(d)["push"]["status"] == "ok" and env.world.count("notify_test") == alerts      # no new test alert
    assert _view(env, host_id)["state"] == "ready"


@pytest.mark.parametrize("host_id", ["cluster-a", "example-host"])
def test_a_network_failure_stays_while_the_server_still_cannot_reach_claude(env, host_id):
    net = _deep_check_while_cut_off(env, host_id)
    d = env.runs.doctor(host_id, force=True)
    assert _by_id(d)["egress"]["status"] == "fail" and d["ready"] is False and d["state"] == "not_set_up", d
    net["probe_answers"] = False                                          # the test cannot be run: the last answer stands
    d = env.runs.doctor(host_id, force=True)
    assert _by_id(d)["egress"]["status"] == "fail" and _by_id(d)["egress"]["fix"] == "deep" and d["ready"] is False, d
    net["probe_answers"], net["up"] = True, True
    assert env.runs.doctor(host_id, force=True)["ready"] is True


def test_a_shallow_check_does_not_probe_the_network_without_an_earlier_failure(env):
    env.runs.doctor("cluster-a", force=True)
    assert _probes(env) == 0
    env.runs.doctor("cluster-a", deep=True, force=True)
    env.runs.doctor("cluster-a", force=True)
    assert _probes(env) == 1


# =====================================================================================================================
# A stored doctor answer made for the other sign-in does not set the host's state either
# =====================================================================================================================
def _signed_out_then_token(env, polled=False):
    if polled:
        env.runs._hostrec("cluster-a")["last_ok_at"] = env.clock.now()
    env.world.st("cluster-a")["logged_in"] = False
    assert env.runs.doctor("cluster-a", force=True)["state"] == "needs_login"
    prof = copy.deepcopy(HOSTA)
    prof["claude_auth"] = "token"
    return env.runs.host_save(prof)


@pytest.mark.parametrize("polled,expect", [(False, "not_set_up"), (True, "ready")])
def test_a_doctor_answer_for_the_other_sign_in_does_not_set_the_hosts_state(env, polled, expect):
    saved = _signed_out_then_token(env, polled)
    env.clock.adv(86400)
    listed = _view(env, "cluster-a")
    summary = next(h for h in env.runs.list()["hosts"] if h["id"] == "cluster-a")
    assert [saved["state"], listed["state"], summary["state"]] == [expect] * 3
    assert saved["doctor"] is None and listed["doctor"] is None            # its sign-in check is not shown or read either


def test_switching_the_sign_in_back_brings_the_stored_answer_back(env):
    _signed_out_then_token(env)
    back = env.runs.host_save(copy.deepcopy(HOSTA))
    assert back["state"] == "needs_login" and back["doctor"]["state"] == "needs_login"
