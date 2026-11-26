"""RN-X, the rest: start_in_s (X14), the push events one by one (X18), the push helper's limits (X20), the queued summary
(X21) (docs/UNATTENDED.md 4.2.3, 4.7.1, 4.11, 12.1)."""
import http.server
import json
import os
import re
import subprocess
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def tids(rh, rid):
    return [t[2] for t in rh.transitions(rid)]


def sh(rh, *argv):
    p = subprocess.run(list(argv), env=rh.cmd_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30, cwd=rh.tmp)
    return p.returncode, p.stdout.decode(), p.stderr.decode()


# ---- RN-X14 ------------------------------------------------------------------------------------------------------------------------------

def test_x14_start_in_s_renders_begin_for_sbatch_and_the_job_waits(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = rh.new_id()
    rh.create(rid, backend="sbatch", mode="interactive", prompt="x", duration_s=3600, start_in_s=600)
    t0 = time.time()
    env = rh.cli("launch", rid)
    assert env["ok"] and re.match(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d$", env["data"]["begin"]), env
    argv = rh.slurm_calls("sbatch")[-1].split()
    assert "--begin=%s" % env["data"]["begin"] in argv and "--parsable" in argv
    job = rh.job(env["data"]["job_id"])
    assert job["begin"] and 590 <= job["begin"] - t0 <= 615 and job["state"] == "PENDING" and job["reason"] in ("BeginTime", "None")
    time.sleep(0.5)
    st = rh.status(rid)
    assert st["state"] == "queued" and st["deadline_ts"] is None                         # the clock has not started
    assert st["queue_wait_left_s"] > 172800                                               # the wait allowance includes the delay
    assert rh.cli("stop", rid)["data"]["applied"] is True                                 # T03 cancels the waiting job
    rh.wait_job(env["data"]["job_id"], "CANCELLED", 10)
    assert rh.status(rid)["state"] == "stopped"


def test_x14b_a_short_delay_really_delays_the_start(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = rh.new_id()
    rh.create(rid, backend="sbatch", mode="interactive", prompt='@fake:[{"say":"up"}]', duration_s=3600, start_in_s=4)
    t0 = time.time()
    jid = rh.cli("launch", rid)["data"]["job_id"]
    rh.wait_state(rid, "idle", 40)
    assert rh.job(jid)["start_ts"] >= t0 + 3                                              # not before the begin time (second resolution)
    assert rh.job(jid)["start_ts"] < t0 + 20
    rh.cli("stop", rid, "--wait", 20)


def test_x14c_a_detached_run_cannot_start_later(rh):
    rid = rh.new_id()
    env = rh.cli("create", "--run-id", rid, stdin=rh.spec(rid, backend="detached", start_in_s=60))
    assert not env["ok"] and env["_rc"] == 11 and "start_in_s" in env["error"]["message"]
    env = rh.cli("create", "--run-id", rid, stdin=rh.spec(rid, backend="local", start_in_s=60))
    assert env["_rc"] == 11


def test_x14d_a_begin_the_wrapper_refuses_is_dropped_and_recorded(rh):
    rh.fake_slurm("wrapper")
    rh.slurm_ctl("refuse-flag", "--begin")
    rid = rh.new_id()
    rh.create(rid, backend="sbatch", mode="interactive", prompt='@fake:[{"say":"up"}]', duration_s=3600, start_in_s=600)
    env = rh.cli("launch", rid)
    assert env["ok"] and env["data"]["features_missing"] == ["--begin"] and "begin" not in env["data"], env
    assert rh.job(env["data"]["job_id"])["begin"] is None
    rh.wait_state(rid, "idle", 40)                                                       # with no --begin it simply starts
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-X21 ------------------------------------------------------------------------------------------------------------------------------

def test_x21_a_queued_run_before_its_first_claim_has_no_deadline_and_a_counting_down_wait(rh):
    rh.fake_slurm("account", max_wall_s=3000)
    rid = rh.new_id()
    rh.create(rid, backend="sbatch", mode="interactive", prompt="x", duration_s=3600, start_in_s=600,
              policy={"deadline": {"max_queue_wait_s": 1000}})
    rh.cli("launch", rid)
    a = rh.status(rid)
    time.sleep(1.2)
    b = rh.status(rid)
    for s in (a, b):
        assert s["state"] == "queued" and s["deadline_ts"] is None and s["deadline_in_s"] is None
    assert 1500 < b["queue_wait_left_s"] < a["queue_wait_left_s"] <= 1600.0              # 1000 s + the 600 s delay, minus the time
    rh.cli("stop", rid)


def test_x21b_between_segments_the_deadline_stays_set_and_the_queue_wait_is_not_shown(rh):
    rh.stub_slurm(job_end_in=3600)
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"up"}]', backend="sbatch", duration_s=86400 * 30)
    open(os.path.join(rh.rundir(rid), "launch.sbatch"), "w").write("#!/bin/bash\nexit 0\n")
    import signal
    p = rh.start(rid, "--job-id", "1900123", "--restart-count", "0", "--node", "n0001")
    rh.wait_state(rid, "idle", 30)
    os.kill(p.pid, signal.SIGUSR1)
    assert p.wait(timeout=40) == 10
    st = rh.status(rid)
    assert st["state"] == "queued" and st["substate"] == "segment_handoff"
    assert st["deadline_ts"] is not None and st["deadline_in_s"] > 0 and st["queue_wait_left_s"] is None
    rh.check_invariants(rid)


def test_x21c_the_queue_wait_passing_ends_the_run_never_started(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt="x", policy={"deadline": {"max_queue_wait_s": 1}})
    time.sleep(1.3)
    assert rh.status(rid)["queue_wait_left_s"] == 0
    rh.start(rid)
    st = rh.wait_terminal(rid, 20)
    assert st["state"] == "expired" and st["finish_reason"] == "never_started" and tids(rh, rid) == ["T01", "T06"]


# ---- RN-X20 ------------------------------------------------------------------------------------------------------------------------------

class Slow(object):
    """An endpoint that takes its time before it answers."""

    def __init__(self, delay):
        outer = self
        self.hits = []

        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                outer.hits.append(self.rfile.read(n).decode())
                time.sleep(delay)
                try:
                    self.send_response(200)
                    self.end_headers()
                except OSError:
                    pass

            def log_message(self, *a):
                pass
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H) if hasattr(http.server, "ThreadingHTTPServer") \
            else http.server.HTTPServer(("127.0.0.1", 0), H)
        self.url = "http://127.0.0.1:%d/very-secret-topic-name" % self.srv.server_address[1]
        self.t = threading.Thread(target=self.srv.serve_forever)
        self.t.daemon = True
        self.t.start()

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


def test_x20_notify_test_has_a_three_second_timeout_and_the_url_is_never_in_argv_or_logs(rh):
    slow = Slow(8)
    try:
        rh.cli("secret", "set", "ntfy_url", stdin=slow.url)
        p = subprocess.Popen([rh.py, RUNNER, "notify-test"], env=rh.cmd_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        t0 = time.time()
        time.sleep(1.0)
        ps = subprocess.run(["ps", "-axo", "args="], stdout=subprocess.PIPE).stdout.decode()
        assert "very-secret-topic-name" not in ps                                          # not in anybody's argv
        out, err = p.communicate(timeout=20)
        took = time.time() - t0
        env = json.loads(out.decode())
        assert env["ok"] and env["data"]["sent"] is False and env["data"]["http_status"] is None and env["data"]["error"]
        assert 2.5 < took < 6.5, took                                                      # 3 s, not 8
        assert "very-secret-topic-name" not in out.decode() + err.decode()
    finally:
        slow.close()


def test_x20b_a_run_whose_push_endpoint_is_down_runs_on_and_logs_no_url(rh):
    rid = rh.new_id()
    rh.cli("secret", "set", "ntfy_url", stdin="http://127.0.0.1:9/never-listening-topic")
    rh.scenario(turns=[[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "ls"}}}]])
    rh.create(rid, mode="interactive", prompt="go", notify={"ntfy": True, "private": False})
    rh.start(rid)
    rh.wait_state(rid, "waiting_approval", 30)
    time.sleep(1.5)
    assert rh.status(rid)["state"] == "waiting_approval"                                   # nothing waited for the push
    rh.cli("stop", rid, "--now", "--wait", 20)
    rh.wait_terminal(rid)
    for dp, _d, fs in os.walk(rh.rundir(rid)):
        for f in fs:
            assert "never-listening-topic" not in open(os.path.join(dp, f), errors="replace").read()


def test_x20c_ack_events_is_accepted_and_ignored(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"x"}]')
    rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    env = rh.cli("ack", rid, "--events", 999999, "--notices", 3)
    assert env["ok"] and env["data"]["acked"]["notices"] == 3
    acks = json.load(open(os.path.join(rh.rundir(rid), "acks.json")))
    assert "events" not in acks and acks["notices"] == 3
    assert rh.cli("ack", rid, "--notices", 1)["data"]["acked"]["notices"] == 3             # never regresses
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-X18: every push event of 4.11, from the real supervisor ----------------------------------------------------------------------

ALL_EVENTS = ["approval", "question", "needs_login", "completed", "failed", "expired", "stopped", "ending_soon", "limit", "attention"]


@pytest.fixture()
def sink():
    from test_runner_x import Sink
    s = Sink()
    yield s
    s.close()


def push_run(rh, sink, label, turns=None, mode="interactive", on=None, **over):
    rid = rh.new_id()
    rh.scenario(turns=turns or [[{"say": "x"}]])
    rh.create(rid, mode=mode, prompt="go", label=label, notify={"ntfy": True, "private": True, "on": on or ALL_EVENTS}, **over)
    rh.reset_fake()
    return rid


def bodies(sink, label):
    return [r["body"] for r in sink.reqs if r["title"] == label]


def test_x18_the_mapping_table_of_4_11(rh):
    import importlib.machinery
    import importlib.util
    loader = importlib.machinery.SourceFileLoader("orbit_runner_push_map", RUNNER)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    f = mod.push_events_for
    n = lambda kind, level="info", **data: {"kind": kind, "level": level, "data": data}
    assert f(n("approval", "action")) == ["approval"]
    assert f(n("question", "action")) == ["question"]
    assert f(n("login", "action")) == ["needs_login"]
    assert f(n("done", status="done")) == ["completed"] and f(n("done", status="stopped")) == []
    assert f(n("state", to="failed")) == ["failed"] and f(n("state", to="lost")) == ["failed"]
    assert f(n("state", to="expired")) == ["expired"] and f(n("state", to="stopped")) == ["stopped"]
    assert f(n("state", to="running")) == [] and f(n("state", to="queued")) == []
    assert f(n("attention", "warn", flag="ending_soon")) == ["ending_soon"]
    assert f(n("attention", "warn", flag="stalled")) == ["attention"] and f(n("attention", "action", flag="blocked")) == ["attention"]
    assert f(n("attention", "info", flag="no_report")) == []
    assert f(n("limit", "warn")) == ["limit"] and f(n("alert", "warn")) == ["attention"] and f(n("budget", "warn")) == ["attention"]
    assert sorted(set(sum([f(n(k, "action", status="done", to=t, flag="x")) for k in
                           ("approval", "question", "login", "done", "state", "attention", "limit", "alert", "budget")
                           for t in ("failed", "expired", "stopped")], []))) == sorted(set(ALL_EVENTS) - {"ending_soon"})
    assert mod.PUSH_BODY == {"approval": "needs you", "question": "needs you", "needs_login": "needs sign-in", "completed": "finished",
                             "failed": "failed", "expired": "time ran out", "stopped": "stopped", "ending_soon": "ending soon",
                             "limit": "limit reached", "attention": "needs a look"}


def test_x18_each_push_event_comes_from_a_real_notice(rh, sink):
    rh.cli("secret", "set", "ntfy_url", stdin=sink.url)
    expect = {}

    def run_one(label, body, turns, wait, mode="interactive", pre=None, **over):
        rid = push_run(rh, sink, label, turns, mode, **over)
        if pre:
            pre()
        rh.start(rid)
        wait(rid)
        rh.wait_for(lambda: body in bodies(sink, label), 20, "the %r push of %s" % (body, label), rid)
        expect[label] = body
        return rid

    done = lambda rid: rh.wait_terminal(rid, 80)
    # approval
    rid = run_one("p-approval", "needs you", [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "ls"}}}]],
                  lambda r: rh.wait_state(r, "waiting_approval", 30))
    rh.cli("stop", rid, "--now", "--wait", 20)
    rh.wait_terminal(rid)
    # question (a DONE needs_input)
    ask = {"exec": {"argv": ["{python}", "$ORBIT_RUNNER", "done", "--status", "needs_input", "--summary", "blocked",
                             "--question", "which one?"]}}
    rid = run_one("p-question", "needs you", [[{"say": "x"}, ask]], lambda r: rh.wait_state(r, "idle", 30))
    rh.cli("stop", rid, "--now", "--wait", 20)
    # needs_login
    rh.logged_in(False)
    rid = run_one("p-login", "needs sign-in", [[{"say": "x"}]], lambda r: rh.wait_state(r, "needs_login", 30))
    rh.cli("stop", rid, "--now", "--wait", 20)
    rh.wait_terminal(rid)
    rh.logged_in(True)
    # completed
    rid = push_run(rh, sink, "p-done", None, "goal")
    rh.scenario(turns=[[{"say": "x"}, rh.report_action(rid), rh.done_action("done", "all good")]])
    rh.start(rid)
    done(rid)
    rh.wait_for(lambda: "finished" in bodies(sink, "p-done"), 20, "the completed push", rid)
    # failed
    rid = push_run(rh, sink, "p-failed", None, "goal")
    rh.scenario(turns=[[{"say": "x"}, rh.report_action(rid), rh.done_action("failed", "could not")]])
    rh.start(rid)
    assert done(rid)["state"] == "failed"
    rh.wait_for(lambda: "failed" in bodies(sink, "p-failed"), 20, "the failed push", rid)
    # stopped
    rid = push_run(rh, sink, "p-stopped", [[{"say": "x"}]])
    rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--now", "--wait", 20)
    rh.wait_terminal(rid)
    rh.wait_for(lambda: "stopped" in bodies(sink, "p-stopped"), 20, "the stopped push", rid)
    # ending_soon and expired: 15 minutes (45 s here) with a warning 5 minutes (15 s) before the end and a short wrap-up
    rid = push_run(rh, sink, "p-expire", [[{"say": "x"}]], duration_s=900,
                   policy={"deadline": {"warn_at_s": [300], "grace_s": 60}})
    rh.start(rid)
    assert done(rid)["state"] == "expired"
    rh.wait_for(lambda: {"ending soon", "time ran out"} <= set(bodies(sink, "p-expire")), 20, "the ending_soon and expired pushes", rid)
    # limit
    rid = push_run(rh, sink, "p-limit", [[{"say": "x"}, {"rate_limit": {"status": "rejected", "resets_in": 3600}},
                                         {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached",
                                                        "terminal_reason": "blocking_limit"}}]], duration_s=86400 * 30)
    rh.start(rid)
    rh.wait_state(rid, "waiting_limit", 30)
    rh.wait_for(lambda: "limit reached" in bodies(sink, "p-limit"), 20, "the limit push", rid)
    rh.cli("stop", rid, "--now", "--wait", 20)
    rh.wait_terminal(rid)
    # attention (a warn-level flag: a one-shot run that wrote no report)
    rid = push_run(rh, sink, "p-attn", [[{"say": "x"}]], "oneshot")
    rh.start(rid)
    done(rid)
    rh.wait_for(lambda: "needs a look" in bodies(sink, "p-attn"), 20, "the attention push", rid)
    seen = set(r["body"] for r in sink.reqs)
    assert {"needs you", "needs sign-in", "finished", "failed", "stopped", "ending soon", "time ran out", "limit reached",
            "needs a look"} <= seen
    assert all(r["tags"] == "orbit" for r in sink.reqs)


def test_x18_events_outside_notify_on_are_not_pushed(rh, sink):
    """stopped, ending_soon and limit are named push events but are not in this list: nothing goes out."""
    rh.cli("secret", "set", "ntfy_url", stdin=sink.url)
    on = ["approval", "question", "needs_login", "completed", "failed", "expired"]
    limit = {"rate_limit": {"status": "rejected", "resets_in": 3600}}
    # turn 1 is the prompt; the ending_soon note (the warning is already due) is turn 2 and meets the limit
    hit = [{"say": "y"}, limit, {"api_error": {"slug": "rate_limit", "status": 429, "text": "usage limit reached",
                                                "terminal_reason": "blocking_limit"}}]
    rid = push_run(rh, sink, "p-quiet", [[{"say": "x"}], hit, [{"say": "back"}]], on=on, duration_s=86400 * 30,
                   policy={"deadline": {"warn_at_s": [10 ** 9]}})
    rh.start(rid)
    rh.wait_state(rid, "waiting_limit", 30)
    assert [n for n in rh.notices(rid) if n["kind"] == "limit"] and [n for n in rh.notices(rid) if n["data"].get("flag") == "ending_soon"]
    rh.cli("stop", rid, "--now", "--wait", 20)
    rh.wait_terminal(rid)
    time.sleep(1.0)
    assert bodies(sink, "p-quiet") == []
