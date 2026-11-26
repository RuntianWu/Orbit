"""RN-C and RN-X11/X12: the event stream (`tail`), notices by number (`list --cursors -`), `transcript`, `ack`
(docs/UNATTENDED.md 4.2.5, 4.3.3, 4.3.4, 12.1)."""
import hashlib
import importlib.machinery
import importlib.util
import json
import os
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401


def load_runner():
    loader = importlib.machinery.SourceFileLoader("orbit_runner_mod", RUNNER)
    spec = importlib.util.spec_from_loader("orbit_runner_mod", loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def finished_run(rh, **env):
    rh.env.update(env)
    rid = rh.new_id()
    rh.scenario(turns=[[{"say": "one"}, {"tool": {"name": "Bash", "input": {"command": "ls"}, "output": "a b c"}}],
                       [{"say": "two"}]])
    rh.create(rid, mode="interactive", prompt="work")
    rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    rh.send(rid, "again")
    rh.wait_for(lambda: rh.status(rid)["turns"] >= 2, 30, "second turn", rid)
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    return rid


def split_tail(out):
    body, _, last = out.rstrip(b"\n").rpartition(b"\n")
    cur = json.loads(last.decode())
    assert cur["type"] == "orbit_cursor"
    return ((body + b"\n") if body else b""), cur


def tail_raw(rh, rid, *args):
    rc, out, err = rh.cli("tail", rid, *args, raw=True)
    assert rc == 0, (rc, out, err)
    return split_tail(out)


def segments(rh, rid):
    d = os.path.join(rh.rundir(rid), "events")
    return [(int(n.split(".")[0]), os.path.join(d, n)) for n in sorted(os.listdir(d))]


def all_bytes(rh, rid):
    return b"".join(open(p, "rb").read() for _s, p in segments(rh, rid))


def test_c01_tail_exact_bytes_and_cursor(rh):
    rid = finished_run(rh)
    whole = all_bytes(rh, rid)
    body, cur = tail_raw(rh, rid, "--from", 0)
    assert body == whole
    assert cur["from"] == 0 and cur["to"] == len(whole) and cur["oldest"] == 0 and cur["size"] == len(whole)
    assert cur["gap"] is False and cur["state"] == "stopped" and cur["rev"] and cur["now"] > 1e9
    mid = whole.index(b"\n", len(whole) // 2) + 1
    body2, cur2 = tail_raw(rh, rid, "--from", mid)
    assert body2 == whole[mid:] and cur2["from"] == mid
    body3, cur3 = tail_raw(rh, rid, "--from", len(whole))
    assert body3 == b"" and cur3["from"] == cur3["to"] == len(whole)
    body4, cur4 = tail_raw(rh, rid, "--from", 0, "--max-bytes", 500)
    assert body4.endswith(b"\n") and len(body4) <= 500 and cur4["to"] == len(body4)
    assert whole.startswith(body4)
    # every line of the stream is whole JSON (Claude's lines verbatim between the supervisor's own records)
    for line in body.splitlines():
        json.loads(line.decode())


def test_c02_rotation_keeps_lines_whole_and_offsets_continuous(rh):
    rid = finished_run(rh, ORBIT_RUNNER_SEGMENT_BYTES="1200")
    segs = segments(rh, rid)
    assert len(segs) >= 3
    end = 0
    for start, path in segs:
        assert start == end
        data = open(path, "rb").read()
        assert data.endswith(b"\n")
        end = start + len(data)
    body, cur = tail_raw(rh, rid, "--from", 0, "--max-bytes", 10 * 1024 * 1024)
    assert body == all_bytes(rh, rid) and cur["oldest"] == 0
    # a read that starts inside the second segment
    s2 = segs[1][0]
    body2, cur2 = tail_raw(rh, rid, "--from", s2)
    assert body2 == all_bytes(rh, rid)[s2:]
    rh.check_invariants(rid)


def test_c03_cursor_below_the_oldest_retained_segment(rh):
    rid = finished_run(rh, ORBIT_RUNNER_SEGMENT_BYTES="1200")
    segs = segments(rh, rid)
    os.unlink(segs[0][1])                                      # as if retention had removed it
    body, cur = tail_raw(rh, rid, "--from", 0, "--max-bytes", 10 * 1024 * 1024)
    assert cur["gap"] is True and cur["oldest"] == segs[1][0] and cur["from"] == segs[1][0]
    assert body == b"".join(open(p, "rb").read() for _s, p in segs[1:])


def test_c04_big_tool_result_is_clipped_in_events_whole_in_transcript(rh):
    rid = rh.new_id()
    rh.scenario(turns=[[{"big": 400000}, {"say": "after the big one"}]])
    rh.create(rid, mode="interactive", prompt="read the big file")
    rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    rh.wait_for(lambda: rh.status(rid)["turns"] >= 1, 20, "turn", rid)
    clips = rh.run_events(rid, "clip")
    assert clips and clips[0]["bytes"] > 400000 and clips[0]["of"] in ("user", "assistant") and len(clips[0]["head"]) <= 4096
    ev_size = sum(len(open(p, "rb").read()) for _s, p in segments(rh, rid))
    assert ev_size < 60000
    sid = rh.status(rid)["session_id"]
    tr = [os.path.join(dp, f) for dp, _d, fs in os.walk(os.path.join(rh.home, "claude")) for f in fs if f == sid + ".jsonl"][0]
    assert "x" * 400000 in open(tr).read()
    rh.cli("stop", rid, "--wait", 20)


def test_c05_a_torn_last_line_is_never_read_and_is_repaired(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"ready"}]')
    rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(0.3)
    last = segments(rh, rid)[-1][1]
    good = open(last, "rb").read()
    with open(last, "ab") as fh:
        fh.write(b'{"type":"assistant","message":{"role":"assis')
    body, cur = tail_raw(rh, rid, "--from", 0)
    assert body == good and cur["to"] == len(good)             # the reader never returns the partial line
    rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "successor", rid)
    rh.wait_state(rid, "idle", 30)
    data = all_bytes(rh, rid)
    assert data.startswith(good) and b'"role":"assis\n' not in data and b'"role":"assis{' not in data
    for line in data.splitlines():
        json.loads(line.decode())
    rh.cli("stop", rid, "--wait", 20)


def test_c06_long_poll_and_reconnect_from_the_cursor(rh):
    rid = rh.new_id()
    rh.create(rid, mode="interactive", prompt='@fake:[{"say":"ready"}]')
    rh.start(rid)
    rh.wait_state(rid, "idle", 30)
    body0, cur0 = tail_raw(rh, rid, "--from", 0)
    p = subprocess.Popen([rh.py, RUNNER, "tail", rid, "--from", str(cur0["to"]), "--wait", "10"], stdout=subprocess.PIPE,
                         env=rh.cmd_env())
    time.sleep(0.5)
    t0 = time.time()
    rh.send(rid, "wake the poll")
    out = p.communicate(timeout=20)[0]
    assert time.time() - t0 < 6                                # long-poll returned when new bytes appeared
    body1, cur1 = split_tail(out)
    assert body1 and cur1["from"] == cur0["to"] and cur1["to"] == cur0["to"] + len(body1)
    rh.wait_state(rid, "idle", 20)
    # reconnect from the committed position and de-duplicate by absolute offset: identical bytes in the end
    body2, cur2 = tail_raw(rh, rid, "--from", cur1["to"])
    assert cur2["from"] == cur1["to"]
    assert body0 + body1 + body2 == all_bytes(rh, rid)
    rh.cli("stop", rid, "--wait", 20)


def test_c07_ack_never_regresses_and_gates_the_active_list(rh):
    rid = finished_run(rh)
    lst = rh.cli("list", "--active", "--cursors", "-", stdin={})
    ids = [r["id"] for r in lst["data"]["runs"]]
    assert rid in ids                                          # terminal but its final summary was never acknowledged
    a = rh.cli("ack", rid, "--notices", 5, "--events", 12345, "--transcript", "sess:100")
    assert a["ok"]
    b = rh.cli("ack", rid, "--notices", 3, "--transcript", "sess:50")
    ack = json.load(open(os.path.join(rh.rundir(rid), "acks.json")))
    assert ack["notices"] == 5 and ack["transcript"]["sess"] == 100 and "events" not in ack
    assert rh.cli("ack", rid, "--final")["data"]["acked"]["final"] is True
    lst2 = rh.cli("list", "--active")
    assert rid not in [r["id"] for r in lst2["data"]["runs"]]
    assert rid in [r["id"] for r in rh.cli("list", "--all")["data"]["runs"]]
    # a run that is not terminal cannot be marked final
    rid2 = rh.new_id()
    rh.create(rid2, mode="interactive")
    bad = rh.cli("ack", rid2, "--final")
    assert bad["_rc"] == 4 and bad["error"]["code"] == "bad_state"
    # gc skips a terminal run whose final sync never completed, unless forced, and refuses a live one
    rid3 = finished_run(rh)
    g = rh.cli("gc", rid3)
    assert g["ok"] and g["data"]["skipped"] == [rid3] and g["data"]["removed"] == []
    assert os.path.exists(os.path.join(rh.rundir(rid3), "events"))
    assert rh.cli("gc", rid2)["_rc"] == 4
    g2 = rh.cli("gc", rid3, "--force")
    assert g2["data"]["removed"] == [rid3] and not os.path.exists(os.path.join(rh.rundir(rid3), "events"))
    for keep in ("result.json", "spec.json", "notices.jsonl"):
        assert os.path.exists(os.path.join(rh.rundir(rid3), keep))
    assert os.path.isdir(os.path.join(rh.home, "claude", "projects"))


def test_x11_list_cursors_pages_notices_by_number(rh):
    mod = load_runner()
    rid = rh.new_id()
    rh.create(rid, mode="interactive")
    run = mod.Run(rh.home, rid)
    base = mod.notice_last_n(run)
    for i in range(300):
        mod.append_notice(run, "attention", "info", "note %d" % i, {"i": i}, push=False)
    seen = []
    cur = 0
    calls = 0
    while True:
        env = rh.cli("list", "--active", "--cursors", "-", stdin={rid: {"notices": cur}})
        n = env["data"]["notices"][rid]
        calls += 1
        seen += [x["n"] for x in n["items"]]
        assert n["gap"] is False
        cur = n["next_n"]
        if not n["more"]:
            break
        assert calls < 10
    assert seen == list(range(1, base + 301)) and calls >= 2
    assert max(len(env["data"]["notices"][rid]["items"]), 0) <= 200
    # cursor in the middle: only newer ones, oldest first
    env = rh.cli("list", "--cursors", "-", stdin={rid: {"notices": base + 250}})
    assert [x["n"] for x in env["data"]["notices"][rid]["items"]] == list(range(base + 251, base + 301))
    # a run absent from the cursors is read from n = 0
    env = rh.cli("list", "--cursors", "-", stdin={})
    assert env["data"]["notices"][rid]["items"][0]["n"] == 1
    # the summary's notices_last_n is for "behind" displays only
    s = env["data"]["runs"][0]
    assert s["cursor"]["notices_last_n"] == base + 300
    assert env["data"]["host"]["runs_active"] >= 1 and "disk_free_mb" in env["data"]["host"]


def test_x11_rotation_and_gap(rh):
    mod = load_runner()
    mod.NOTICE_CAP = 4000
    rid = rh.new_id()
    rh.create(rid, mode="interactive")
    run = mod.Run(rh.home, rid)
    for i in range(120):
        mod.append_notice(run, "attention", "info", "note %03d %s" % (i, "y" * 40), {"i": i}, push=False)
    assert os.path.exists(os.path.join(rh.rundir(rid), "notices.jsonl.1"))
    items, next_n, more, gap = mod.read_notices(run, 0, 1000)
    ns = [x["n"] for x in items]
    assert ns == list(range(ns[0], ns[0] + len(ns))) and ns[-1] == mod.notice_last_n(run) and gap is True and ns[0] > 1
    items2, nn2, more2, gap2 = mod.read_notices(run, ns[0] - 1, 1000)
    assert gap2 is False and [x["n"] for x in items2] == ns
    # numbers never restart across the rotation
    mod.append_notice(run, "attention", "info", "after", {}, push=False)
    assert mod.notice_last_n(run) == ns[-1] + 1


def test_x12_transcript_header_bytes_and_prefix(rh):
    rid = finished_run(rh)
    sid = rh.status(rid)["session_id"]
    loc = rh.cli("transcript", rid, "--locate")
    f = loc["data"]["files"][0]
    assert f["session"] == sid and f["size"] > 0 and os.path.exists(f["path"])
    raw = open(f["path"], "rb").read()

    def call(*a):
        rc, out, err = rh.cli("transcript", rid, *a, raw=True)
        head, _, body = out.partition(b"\n")
        return json.loads(head.decode()), body
    h, body = call("--from", 0, "--limit", 100000)
    assert h["ok"] and h["from"] == 0 and h["len"] == len(body) and h["size"] == len(raw) and h["eof"] is True
    assert body == raw and h["prefix_ok"] is True
    cut = raw.index(b"\n") + 1
    h2, body2 = call("--from", 0, "--limit", cut + 10)               # cut at the last newline: no partial line
    assert body2 == raw[:cut] and h2["eof"] is False
    # prefix check with the hash of the mirror's last 4096 bytes
    digest = hashlib.sha1(raw[max(0, cut - 4096):cut]).hexdigest()
    h3, body3 = call("--from", cut, "--limit", 100000, "--check-hash", digest)
    assert h3["prefix_ok"] is True and body3 == raw[cut:]
    h4, _b = call("--from", cut, "--limit", 100000, "--check-hash", "0" * 40)
    assert h4["prefix_ok"] is False
    # a torn tail waits for the next call
    with open(f["path"], "ab") as fh:
        fh.write(b'{"partial":')
    h5, body5 = call("--from", len(raw), "--limit", 1000)
    assert h5["len"] == 0 and body5 == b""
    assert rh.cli("transcript", rid, "--session", "00000000-0000-0000-0000-000000000000")["_rc"] == 3
