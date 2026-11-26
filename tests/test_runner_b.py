"""RN-B: the inbox spool and delivery to Claude (docs/UNATTENDED.md 4.2.6, 4.6.5, 12.1)."""
import json
import os
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def up(rh, **over):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"ready"}]', **over)
    rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    return rid


def delivered(rh, rid):
    return [e for e in rh.run_events(rid, "message_delivered")]


def test_b01_fifty_sends_in_order_and_echoed(rh):
    rid = up(rh)
    for i in range(50):
        env = rh.send(rid, "message number %02d" % i, "--msg-id", "m-%04d-aaaaaaaa" % i)
        assert env["ok"] and env["data"]["seq"] == i + 1 and env["data"]["dup"] is False
    rh.wait_for(lambda: (rh.status(rid)["cursor"]["inbox_acked"] == 50), 40, "all acked", rid)
    texts = [f["text"] for f in rh.frames() if f["text"].startswith("message number")]
    assert texts == ["message number %02d" % i for i in range(50)]
    assert [e["seq"] for e in delivered(rh, rid)] == list(range(1, 51))
    st = rh.status(rid)
    assert st["cursor"]["inbox_written"] == 50 and st["state"] == "idle"
    # the person's own text is delivered verbatim, with the uuid of the spooled message
    fr = [f for f in rh.frames() if f["text"] == "message number 07"][0]
    assert fr["uuid"] == "m-0007-aaaaaaaa" and fr["priority"] == "later"
    rh.check_invariants(rid)


def test_b02_twenty_concurrent_sends_get_unique_contiguous_seqs(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive")
    procs = []
    for i in range(20):
        p = subprocess.Popen([rh.py, RUNNER, "send", rid, "--msg-id", "c-%04d-bbbbbbbb" % i], stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, env=rh.cmd_env())
        p.stdin.write(("concurrent %d" % i).encode())
        p.stdin.close()
        procs.append(p)
    seqs = []
    for p in procs:
        out = json.loads(p.stdout.read().decode())
        p.wait()
        assert out["ok"], out
        seqs.append(out["data"]["seq"])
    assert sorted(seqs) == list(range(1, 21))
    names = sorted(n for n in os.listdir(os.path.join(rh.rundir(rid), "inbox")) if n.endswith(".json"))
    assert names == ["%08d.json" % i for i in range(1, 21)]


def test_b03_same_msg_id_is_one_message(rh):
    rid = up(rh)
    a = rh.send(rid, "only once", "--msg-id", "dup-0001-cccccccc")
    b = rh.send(rid, "only once", "--msg-id", "dup-0001-cccccccc")
    assert a["data"]["dup"] is False and b["data"]["dup"] is True and a["data"]["seq"] == b["data"]["seq"]
    procs = []
    for i in range(8):
        p = subprocess.Popen([rh.py, RUNNER, "send", rid, "--msg-id", "dup-0002-cccccccc"], stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, env=rh.cmd_env())
        p.stdin.write(b"racing duplicate")
        p.stdin.close()
        procs.append(p)
    outs = [json.loads(p.stdout.read().decode())["data"] for p in procs]
    assert len(set(o["seq"] for o in outs)) == 1 and sum(1 for o in outs if not o["dup"]) == 1
    rh.wait_for(lambda: rh.status(rid)["cursor"]["inbox_acked"] >= outs[0]["seq"], 20, "acked", rid)
    assert len([f for f in rh.frames() if f["text"] in ("only once", "racing duplicate")]) == 2
    left = [n for n in os.listdir(os.path.join(rh.rundir(rid), "inbox")) if n.endswith(".json")]
    assert len(left) == 2


def test_b04_kill9_between_pipe_write_and_echo_delivers_once(rh):
    rid = rh.new_id()
    rh.scenario(turns=[[{"say": "busy"}, {"sleep": 3}], [{"say": "second turn"}]])
    rh.create(rid, mode="interactive", prompt="long first turn")
    rh.start(rid)
    rh.wait_state(rid, "running", 20)
    rh.send(rid, "do not lose me", "--msg-id", "k9-0001-dddddddd")
    rh.wait_for(lambda: any(f["uuid"] == "k9-0001-dddddddd" for f in rh.frames()), 10, "frame in the pipe", rid)
    pid = rh.holder(rid)["pid"]
    rh.kill9(pid)                                             # between the pipe write and the echo
    time.sleep(0.3)
    rh.start(rid)                                             # a successor takes over (the dead holder's pid is gone)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "second start", rid)
    rh.wait_for(lambda: rh.status(rid)["cursor"]["inbox_acked"] >= 1, 40, "message acked", rid)
    users = rh.transcript_users(rid)
    assert users.count("do not lose me") == 1, users
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)


def test_b05_transcript_check_stops_a_second_delivery(rh):
    rid = up(rh)
    st = rh.status(rid)
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(0.2)
    sid = st["session_id"]
    # the message was already written into Claude's transcript (the supervisor died before it saw the echo)
    for d in os.listdir(os.path.join(rh.home, "claude", "projects")):
        p = os.path.join(rh.home, "claude", "projects", d, sid + ".jsonl")
        if os.path.exists(p):
            with open(p, "a") as fh:
                fh.write(json.dumps({"type": "user", "uuid": "tr-0001-eeeeeeee", "sessionId": sid,
                                     "message": {"role": "user", "content": "already there"}}) + "\n")
    rh.send(rid, "already there", "--msg-id", "tr-0001-eeeeeeee")
    rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "second start", rid)
    rh.wait_for(lambda: rh.status(rid)["cursor"]["inbox_acked"] >= 1, 30, "message acked without a frame", rid)
    assert not [f for f in rh.frames() if f["uuid"] == "tr-0001-eeeeeeee"]


def test_b06_held_while_paused(rh):
    rid = up(rh)
    assert rh.cli("pause", rid, "--wait", 10)["ok"]
    rh.wait_state(rid, "paused", 10)
    rh.send(rid, "held message", "--msg-id", "hp-0001-ffffffff")
    time.sleep(1.2)
    assert not [f for f in rh.frames() if f["text"] == "held message"]
    assert rh.status(rid)["cursor"]["inbox_acked"] == 0
    assert rh.cli("resume", rid, "--wait", 10)["ok"]
    rh.wait_for(lambda: any(f["text"] == "held message" for f in rh.frames()), 15, "delivery after resume", rid)


def test_b07_held_while_needs_login_then_delivered(rh):
    rid = rh.new_id()
    rh.env.pop("FAKE_LOGGED_IN")                              # the fake reads $CLAUDE_CONFIG_DIR/fake_login instead
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"hi"}]')
    rh.start(rid)
    rh.wait_state(rid, "needs_login", 20)
    assert not rh.starts()                                     # Claude was never started, nothing was retried
    rh.send(rid, "waiting for the login", "--msg-id", "nl-0001-gggggggg")
    time.sleep(0.8)
    assert not rh.frames()
    os.makedirs(os.path.join(rh.home, "claude"), exist_ok=True)
    open(os.path.join(rh.home, "claude", "fake_login"), "w").write("1")
    rh.wait_for(lambda: any(f["text"] == "waiting for the login" for f in rh.frames()), 30, "delivery after sign-in", rid)
    assert rh.frames()[0]["text"].startswith("@fake")           # the first prompt went first


def test_b08_three_megabyte_message_while_claude_does_not_read(rh):
    rid = rh.new_id()
    rh.env["FAKE_STDIN_PAUSE"] = "3"                          # the fake does not read its stdin for 3 s
    rh.env["FAKE_INIT_EAGER"] = "1"                           # it says init at once, so the runner is ready while it is not reading
    rh.create(rid, mode="interactive", prompt="go")
    rh.start(rid)
    rh.wait_state(rid, "running", 20)
    big = "x" * (3 * 1024 * 1024)
    env = rh.send(rid, big, "--msg-id", "big-0001-hhhhhhhh")
    assert env["ok"]
    hb = os.path.join(rh.rundir(rid), "heartbeat")
    time.sleep(0.5)
    m1 = os.path.getmtime(hb)
    time.sleep(1.4)
    assert os.path.getmtime(hb) > m1                          # the supervisor keeps its heartbeat while the pipe is full
    rh.wait_for(lambda: rh.status(rid)["cursor"]["inbox_acked"] >= 1, 30, "big message acked", rid)
    assert [f for f in rh.frames() if f["uuid"] == "big-0001-hhhhhhhh"][0]["len"] == len(big)


def test_b09_priority_frames_and_sweep_without_the_bell(rh):
    rid = up(rh)
    rh.send(rid, "urgent one", "--msg-id", "pr-0001-iiiiiiii", "--priority", "now")
    rh.wait_for(lambda: any(f["uuid"] == "pr-0001-iiiiiiii" for f in rh.frames()), 15, "now frame", rid)
    assert [f for f in rh.frames() if f["uuid"] == "pr-0001-iiiiiiii"][0]["priority"] == "now"
    rh.wait_state(rid, "idle", 15)
    rh.send(rid, "next one", "--msg-id", "pr-0002-iiiiiiii", "--priority", "next")
    rh.wait_for(lambda: any(f["uuid"] == "pr-0002-iiiiiiii" for f in rh.frames()), 15, "next frame", rid)
    assert [f for f in rh.frames() if f["uuid"] == "pr-0002-iiiiiiii"][0]["priority"] == "next"
    # a spool file that never rang the doorbell is found by the sweep
    rh.wait_state(rid, "idle", 15)
    msg = {"seq": 99, "msg_id": "sw-0001-jjjjjjjj", "ts": time.time(), "from": "you", "kind": "user",
           "text": "found by the sweep", "priority": "later", "attachments": [], "meta": {}}
    inbox = os.path.join(rh.rundir(rid), "inbox")
    with open(os.path.join(inbox, "00000099.json"), "w") as fh:
        json.dump(msg, fh)
    rh.wait_for(lambda: any(f["uuid"] == "sw-0001-jjjjjjjj" for f in rh.frames()), 15, "sweep delivery", rid)


def test_b10_send_errors(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive")
    assert rh.send(rid, "", "--msg-id", "e-0001-kkkkkkkk")["_rc"] == 2
    assert rh.send(rid, "x", "--from", "someone")["_rc"] == 2
    assert rh.send(rid, "x", "--priority", "soon")["_rc"] == 2
    assert rh.send(rh.new_id(), "x")["_rc"] == 3
    ok = rh.send(rid, json.dumps({"text": "with meta", "meta": {"app_name": "Some App"}}), "--from", "app:c_0123abcd",
                 "--kind", "note")
    assert ok["ok"]
    m = json.load(open(os.path.join(rh.rundir(rid), "inbox", "%08d.json" % ok["data"]["seq"])))
    assert m["from"] == "app:c_0123abcd" and m["kind"] == "note" and m["meta"]["app_name"] == "Some App"
    rh.cli("stop", rid)
    ended = rh.send(rid, "too late")
    assert ended["_rc"] == 4 and ended["error"]["code"] == "run_ended"
