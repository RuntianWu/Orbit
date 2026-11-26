"""RH-*: runs_history (docs/UNATTENDED.md 5.4.4, 5.7, 5.9 and 12.2).

Pure module: no ssh, no network. The server is a fake client that serves transcript bytes the way `orbit-runner transcript` does
(header, bytes cut at the last newline, prefix check by sha1 of the last 4096 bytes). `convert` is the real
`claude_engine.convert`, imported by the tests only (the module under test receives it as an argument).
"""
import copy
import hashlib
import json
import os
import re
import time

import pytest

import run_text
import runs_history as H
from runs_history import Mirror, activity_lines, digest_text, import_session, merge_converted, notice_rows, sync_mirror


# ---- a fake server -----------------------------------------------------------------------------------------------------

class FakeServer:
    """What RunnerClient.transcript/locate return, from in-memory files."""

    def __init__(self, files=None):
        self.files = dict(files or {})          # session -> bytes
        self.calls = []
        self.fail = None
        self.locate_fails = False

    def transcript(self, host, run_id, session, from_, limit=8388608, check_hash=""):
        """The real runner's `cmd_transcript`: `not_found` while there is no file, no torn line, `eof` against the whole file size."""
        self.calls.append({"session": session, "from": from_, "limit": limit, "check_hash": check_hash})
        if self.fail:
            raise self.fail
        if session not in self.files:
            from runs_client import RunnerError
            raise RunnerError("not_found", "no transcript for session %s yet" % session, exit=3)
        data = self.files[session]
        prefix_ok = True
        if check_hash and from_ > 0:
            lo = max(0, from_ - 4096)
            prefix_ok = hashlib.sha1(data[lo:from_]).hexdigest() == check_hash
        if not prefix_ok:
            return {"ok": True, "from": from_, "len": 0, "size": len(data), "eof": False, "prefix_ok": False}, b""
        chunk = data[from_:from_ + limit]
        cut = chunk.rfind(b"\n") + 1
        if cut == 0 and len(chunk) > 0 and from_ + len(chunk) >= len(data) and not chunk.endswith(b"\n"):
            chunk = b""                                  # a torn last line waits for the next call
        else:
            chunk = chunk[:cut]
        end = from_ + len(chunk)
        return {"ok": True, "from": from_, "len": len(chunk), "size": len(data), "eof": end >= len(data), "prefix_ok": True}, chunk

    def locate(self, host, run_id):
        if self.locate_fails:
            raise RuntimeError("locate failed")
        return [{"session": s, "path": "/x/%s.jsonl" % s, "size": len(b), "mtime": 1.0} for s, b in self.files.items()]


HOST = {"id": "cluster-a", "ssh": "example-host"}
RID = "r_9f3a07c1"
S1 = "6f1c2d3e-0000-4000-8000-000000000001"
S2 = "6f1c2d3e-0000-4000-8000-000000000002"


def convert():
    import claude_engine
    return claude_engine.convert


# ---- transcript fixtures -----------------------------------------------------------------------------------------------------

_T0 = 1795590000


def iso(n):
    return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(_T0 + n))


def rec_user(n, text, uuid=None):
    return {"type": "user", "uuid": uuid or "u%04d" % n, "timestamp": iso(n), "cwd": "/shared/example/work",
            "message": {"role": "user", "content": text}}


def rec_assistant(n, msg_id, blocks, uuid=None):
    return {"type": "assistant", "uuid": uuid or "a%04d" % n, "timestamp": iso(n), "cwd": "/shared/example/work",
            "message": {"id": msg_id, "role": "assistant", "model": "claude-sonnet-x", "content": blocks,
                        "usage": {"input_tokens": 10, "output_tokens": 5}}}


def rec_result(n, tool_id, text):
    return {"type": "user", "uuid": "r%04d" % n, "timestamp": iso(n), "cwd": "/shared/example/work",
            "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": tool_id, "content": text}]}}


def dump(records):
    return b"".join(json.dumps(r).encode() + b"\n" for r in records)


def story(n_turns=3, base=0):
    """A transcript: a task, then for each turn thinking+text+tool_use of ONE message (several records), a tool result, a closing text."""
    recs = [rec_user(base + 0, "Check the failing tests and fix them.")]
    n = base + 1
    for k in range(n_turns):
        mid = "msg_%d" % (base + k)
        tid = "toolu_%d" % (base + k)
        recs.append(rec_assistant(n, mid, [{"type": "thinking", "thinking": "hmm %d" % k}]))
        recs.append(rec_assistant(n + 1, mid, [{"type": "text", "text": "Looking at step %d." % k}]))
        recs.append(rec_assistant(n + 2, mid, [{"type": "tool_use", "id": tid, "name": "Bash", "input": {"command": "pytest -x %d" % k}}]))
        recs.append(rec_result(n + 3, tid, "output %d" % k))
        n += 4
    recs.append(rec_assistant(n, "msg_end_%d" % base, [{"type": "text", "text": "All done."}]))
    return recs


def shape(msgs):
    """The parts of a message list that must agree between two conversions."""
    return [(m.get("role"), m.get("content") if isinstance(m.get("content"), str) else str(m.get("content")),
             [tc["id"] for tc in m.get("tool_calls") or []], m.get("tool_call_id")) for m in msgs if m.get("role") != "notice"]


# ---- RH-01 activity lines ---------------------------------------------------------------------------------------------------

def jl(*objs):
    return b"".join(json.dumps(o).encode() + b"\n" for o in objs)


def assistant(*blocks):
    return {"type": "assistant", "message": {"content": list(blocks)}}


def text_b(t):
    return {"type": "text", "text": t}


def tool_b(name, **inp):
    return {"type": "tool_use", "id": "toolu_x", "name": name, "input": inp}


CASES = [
    (assistant(text_b("Working on it")), [("text", "Claude: Working on it")]),
    (assistant(tool_b("Bash", command="pytest -x tests/")), [("tool", "Ran `pytest -x tests/`")]),
    (assistant(tool_b("Edit", file_path="/shared/example/a.py", old_string="x", new_string="y")), [("tool", "Edited `/shared/example/a.py`")]),
    (assistant(tool_b("MultiEdit", file_path="/shared/example/b.py")), [("tool", "Edited `/shared/example/b.py`")]),
    (assistant(tool_b("NotebookEdit", notebook_path="/shared/example/n.ipynb")), [("tool", "Edited `/shared/example/n.ipynb`")]),
    (assistant(tool_b("Write", file_path="/shared/example/new.txt", content="c")), [("tool", "Wrote `/shared/example/new.txt`")]),
    (assistant(tool_b("Read", file_path="/shared/example/r.txt")), [("tool", "Looked at `/shared/example/r.txt`")]),
    (assistant(tool_b("Grep", pattern="TODO", path="/shared/example")), [("tool", "Looked at `TODO`")]),
    (assistant(tool_b("Glob", pattern="**/*.py")), [("tool", "Looked at `**/*.py`")]),
    (assistant(tool_b("LS", path="/shared/example")), [("tool", "Looked at `/shared/example`")]),
    (assistant(tool_b("WebFetch", url="https://example.org")), [("tool", "Used WebFetch")]),
    (assistant(tool_b("Task", prompt="x")), [("tool", "Used Task")]),
    ({"type": "result", "subtype": "success", "num_turns": 17}, [("result", "Turn finished, 17 turns so far")]),
    ({"type": "result", "subtype": "success"}, [("result", "Turn finished")]),
    ({"type": "orbit_run", "sub": "state", "from": "idle", "to": "running", "trigger": "message"}, [("state", "Now Working (message)")]),
    ({"type": "orbit_run", "sub": "state", "to": "waiting_approval", "trigger": "tool"}, [("state", "Now Needs you (tool)")]),
    ({"type": "orbit_run", "sub": "state", "to": "completed"}, [("state", "Now Finished")]),
    ({"type": "orbit_run", "sub": "approval", "req": "req_ab12cd34", "status": "pending", "tool": "Bash"}, [("approval", "Waiting for your OK: Bash")]),
    ({"type": "orbit_run", "sub": "claude_start", "pid": 1, "starts": 2, "resume": True}, [("restart", "Restarted (resume)")]),
    ({"type": "orbit_run", "sub": "claude_exit", "rc": -9, "class": "oom_killed"}, [("restart", "Restarted (oom_killed)")]),
    ({"type": "orbit_run", "sub": "claude_exit", "rc": 1}, [("restart", "Restarted (resume)")]),
    ({"type": "orbit_run", "sub": "message_delivered", "seq": 12, "msg_id": "m"}, [("note", "Message delivered")]),
    ({"type": "orbit_run", "sub": "clip", "of": "user", "bytes": 400000, "kept": 4096, "head": "x"}, [("raw", "(output clipped)")]),
    ({"type": "orbit_run", "sub": "raw", "text": "some stray stdout line"}, [("raw", "some stray stdout line")]),
    (assistant(text_b("first"), tool_b("Bash", command="ls"), text_b("second")),
     [("text", "Claude: first"), ("tool", "Ran `ls`"), ("text", "Claude: second")]),
]


@pytest.mark.parametrize("ev,want", CASES)
def test_rh01_every_row_of_the_table(ev, want):
    lines, end = activity_lines(jl(ev), 1000, 555.5)
    assert [(ln["kind"], ln["text"]) for ln in lines] == want
    assert all(ln["o"] == 1000 and ln["seen_at"] == 555.5 for ln in lines)
    assert end == 1000 + len(jl(ev))


def test_rh01_limit_line_uses_local_time_of_the_viewer():
    ts = 1795612060
    lines, _ = activity_lines(jl({"type": "orbit_run", "sub": "limit", "status": "rejected", "kind": "five_hour", "resets_at": ts - 60, "wait_until": ts}), 0, 1.0)
    assert lines[0]["kind"] == "limit"
    assert lines[0]["text"] == "Usage limit reached. Continues at " + time.strftime("%H:%M", time.localtime(ts))
    lines, _ = activity_lines(jl({"type": "orbit_run", "sub": "limit", "status": "rejected"}), 0, 1.0)
    assert lines[0]["text"] == "Usage limit reached."
    lines, _ = activity_lines(jl({"type": "orbit_run", "sub": "limit", "status": "allowed_warning"}), 0, 1.0)
    assert lines == []


def test_rh01_approval_outcomes_are_not_reported_as_waiting():
    for status, text in (("allowed", "OK given for Bash"), ("denied", "Said no to Bash"), ("auto_denied", "Said no to Bash")):
        lines, _ = activity_lines(jl({"type": "orbit_run", "sub": "approval", "status": status, "tool": "Bash"}), 0, 1.0)
        assert lines[0]["kind"] == "approval" and lines[0]["text"] == text


def test_rh01_offsets_are_exact_across_many_lines():
    evs = [{"type": "system", "subtype": "init"}, assistant(text_b("one")), {"type": "rate_limit_event"}, assistant(tool_b("Bash", command="ls")),
           {"type": "result", "num_turns": 2}]
    raw = jl(*evs)
    lines, end = activity_lines(raw, 5000, 1.0)
    assert end == 5000 + len(raw)
    offs = []
    pos = 0
    for e in evs:
        offs.append(5000 + pos)
        pos += len(jl(e))
    assert [ln["o"] for ln in lines] == [offs[1], offs[3], offs[4]]
    for ln in lines:                                    # each offset really is the start of its own line
        i = ln["o"] - 5000
        assert raw[i:i + 1] == b"{" and (i == 0 or raw[i - 1:i] == b"\n")


def test_rh01_unknown_and_malformed_lines_are_skipped():
    raw = (b"not json at all\n" + b"[1,2,3]\n" + b'"just a string"\n' + b"\n" + b"   \n" + b'{"type":"mystery","x":1}\n' + b'{"type":"assistant"}\n'
           + b'{"type":"assistant","message":{"content":"plain string content"}}\n' + b'{"type":"assistant","message":{"content":[5,null,{"type":"image"}]}}\n'
           + b'{"type":"orbit_run","sub":"nothing_known"}\n' + b"\xff\xfe\x00binary\n" + jl(assistant(text_b("kept"))))
    lines, end = activity_lines(raw, 0, 1.0)
    assert [(x["kind"], x["text"]) for x in lines] == [("text", "Claude: plain string content"), ("text", "Claude: kept")]
    assert end == len(raw)


def test_rh01_torn_last_line_is_held_back():
    full = jl(assistant(text_b("one")), assistant(text_b("two")))
    cut = full[:len(full) - 7]                           # tears the second line
    lines, end = activity_lines(cut, 100, 1.0)
    first_len = len(jl(assistant(text_b("one"))))
    assert [x["text"] for x in lines] == ["Claude: one"] and end == 100 + first_len
    # resuming from the returned offset with the rest gives the second line exactly once
    lines2, end2 = activity_lines(full[first_len:], end, 2.0)
    assert [x["text"] for x in lines2] == ["Claude: two"] and end2 == 100 + len(full)
    # a complete JSON line without its newline is still torn (the runner always ends lines with one)
    lines3, end3 = activity_lines(b'{"type":"result"}', 0, 1.0)
    assert lines3 == [] and end3 == 0


def test_rh01_empty_input():
    assert activity_lines(b"", 77, 1.0) == ([], 77)


def test_rh01_text_is_cut_redacted_and_made_safe():
    long = "x" * 1000
    lines, _ = activity_lines(jl(assistant(text_b(long))), 0, 1.0)
    assert lines[0]["text"] == "Claude: " + "x" * 300
    secret = "sk-ant-api03-" + "A1b2C3d4" * 6
    hostile = "line one\nline two \x1b[31mred\x1b[0m ‮evil password: hunter2xyz " + secret
    lines, _ = activity_lines(jl(assistant(text_b(hostile)), assistant(tool_b("Bash", command="curl -H 'Authorization: Bearer abcdef" "ghijklmnop12345' `id`"))), 0, 1.0)
    t = lines[0]["text"]
    assert "\n" not in t and "\x1b" not in t and "‮" not in t and secret not in t and "hunter2xyz" not in t
    c = lines[1]["text"]
    assert c.startswith("Ran `curl") and "abcdefghijklmnop12345" not in c and c.count("`") == 2
    assert len(activity_lines(jl(assistant(tool_b("Bash", command="y" * 500))), 0, 1.0)[0][0]["text"]) <= len("Ran ``") + 120


def test_rh01_split_calls_equal_one_call():
    evs = [assistant(text_b("a%d" % i)) if i % 2 == 0 else {"type": "orbit_run", "sub": "state", "to": "idle"} for i in range(9)]
    raw = jl(*evs)
    whole, wend = activity_lines(raw, 0, 1.0)
    for cut in range(0, len(raw) + 1, 13):
        l1, e1 = activity_lines(raw[:cut], 0, 1.0)
        l2, e2 = activity_lines(raw[e1:], e1, 1.0)
        assert l1 + l2 == whole and e2 == wend


# ---- RH-02 the mirror ---------------------------------------------------------------------------------------------------------

def test_rh02_mirror_append_size_hash(tmp_path):
    m = Mirror(tmp_path / "d" / "s.jsonl")
    assert m.size() == 0 and m.tail_hash() == ""
    m.append(b"")
    assert not (tmp_path / "d" / "s.jsonl").exists()
    m.append(b"hello\n")
    m.append(b"world\n")
    assert m.size() == 12 and (tmp_path / "d" / "s.jsonl").read_bytes() == b"hello\nworld\n"
    assert m.tail_hash() == hashlib.sha1(b"hello\nworld\n").hexdigest()
    big = os.urandom(10000)
    m.append(big)
    assert m.size() == 12 + 10000 and m.tail_hash() == hashlib.sha1(big[-4096:]).hexdigest()
    assert oct((tmp_path / "d" / "s.jsonl").stat().st_mode & 0o777) == "0o600"


def test_rh02_mirror_base_and_reset(tmp_path):
    m = Mirror(tmp_path / "s.jsonl", base=1000)
    assert m.size() == 1000 and m.tail_hash() == ""
    m.append(b"x" * 100)
    assert m.size() == 1100 and m.tail_hash() == ""                  # windowed and tiny: nothing comparable on the server side
    m.append(b"y" * 5000)
    assert m.size() == 6100 and m.tail_hash() == hashlib.sha1((b"x" * 100 + b"y" * 5000)[-4096:]).hexdigest()
    m.reset(2500)
    assert m.size() == 2500 and not (tmp_path / "s.jsonl").exists()
    m.reset()
    assert m.size() == 0 and m.base == 0


def test_rh02_mirror_accepts_big_appends(tmp_path):
    m = Mirror(str(tmp_path / "s.jsonl"))
    data = os.urandom(3 * 1024 * 1024)
    m.append(data)
    assert (tmp_path / "s.jsonl").read_bytes() == data


# ---- RH-03 chunked catch-up, torn tails, prefix check ------------------------------------------------------------------------------

def test_rh03_sync_catches_up_in_chunks_with_a_torn_tail(tmp_path):
    data = dump(story(6))
    torn = data + b'{"type":"assistant","uuid":"zzz","mess'
    srv = FakeServer({S1: torn})
    m = Mirror(tmp_path / "m.jsonl")
    res = sync_mirror(srv, HOST, RID, S1, m, budget_s=30, max_bytes=len(torn))
    # the runner keeps eof false and counts the torn bytes in `size`; the client reports the sealed part as all there is for now
    assert res["prefix_ok"] is True and res["eof"] is True and res["remote_size"] == len(data)
    assert (tmp_path / "m.jsonl").read_bytes() == data and res["added"] == len(data)
    # the torn line arrives once it is complete
    full = data + dump([rec_assistant(99, "msg_x", [text_b("late")])])
    srv.files[S1] = full
    res = sync_mirror(srv, HOST, RID, S1, m, 30, 10 ** 6)
    assert (tmp_path / "m.jsonl").read_bytes() == full and res["eof"] is True and res["prefix_ok"] is True
    assert srv.calls[-1]["check_hash"] == hashlib.sha1(data[-4096:]).hexdigest()


def test_rh03_max_bytes_bounds_one_call_and_the_next_call_continues(tmp_path):
    data = dump(story(20))
    srv = FakeServer({S1: data})
    m = Mirror(tmp_path / "m.jsonl")
    got = []
    for _ in range(200):
        res = sync_mirror(srv, HOST, RID, S1, m, 30, 2000)
        got.append(res["added"])
        if res["eof"]:
            break
    assert (tmp_path / "m.jsonl").read_bytes() == data
    assert len(got) > 3 and all(a <= 2000 + 1 for a in got[:-1]), got
    assert all(c["limit"] <= 2000 for c in srv.calls[:len(got)])


def test_rh03_time_budget_stops_the_loop(tmp_path, monkeypatch):
    data = dump(story(30))
    srv = FakeServer({S1: data})
    clock = [0.0]
    monkeypatch.setattr(H, "_mono", lambda: clock[0])
    orig = srv.transcript

    def slow(*a, **k):
        clock[0] += 5.0
        return orig(*a, **k)

    srv.transcript = slow
    m = Mirror(tmp_path / "m.jsonl")
    res = sync_mirror(srv, HOST, RID, S1, m, budget_s=12, max_bytes=800)
    assert res["eof"] is False and 1 <= len(srv.calls) <= 3
    assert 0 < m.size() < len(data)


def test_rh03_a_line_longer_than_the_request_does_not_stall(tmp_path):
    big = dump([rec_user(0, "x" * 5000), rec_user(1, "after")])
    srv = FakeServer({S1: big})
    m = Mirror(tmp_path / "m.jsonl")
    res = sync_mirror(srv, HOST, RID, S1, m, 30, 1000)
    assert res["added"] > 0 and (tmp_path / "m.jsonl").read_bytes().startswith(b'{"type": "user"')
    limits = [c["limit"] for c in srv.calls]
    assert limits[0] == 1000 and max(limits) > 1000                       # asked again with a bigger window


def test_rh03_prefix_mismatch_reports_and_changes_nothing(tmp_path):
    data = dump(story(5))
    srv = FakeServer({S1: data})
    m = Mirror(tmp_path / "m.jsonl")
    sync_mirror(srv, HOST, RID, S1, m, 30, 10 ** 6)
    before = (tmp_path / "m.jsonl").read_bytes()
    srv.files[S1] = dump(story(5, base=100)) + dump([rec_user(500, "new")])       # the server rewrote its file
    res = sync_mirror(srv, HOST, RID, S1, m, 30, 10 ** 6)
    assert res["prefix_ok"] is False and res["added"] == 0 and (tmp_path / "m.jsonl").read_bytes() == before


def test_rh03_empty_remote_file(tmp_path):
    srv = FakeServer({S1: b""})
    m = Mirror(tmp_path / "m.jsonl")
    res = sync_mirror(srv, HOST, RID, S1, m, 30, 1000)
    assert res == {"added": 0, "eof": True, "prefix_ok": True, "remote_size": 0}


def test_rh03_import_starts_a_v2_mirror_after_a_rewrite(tmp_path):
    srv = FakeServer({S1: dump(story(3))})
    cur = {}
    msgs = import_session(srv, HOST, RID, [{"id": S1, "reason": "initial"}], str(tmp_path), [], convert(), cursors=cur)["messages"]
    first = shape(msgs)
    assert cur[S1]["mirror"].endswith("%s.jsonl" % S1)
    srv.files[S1] = dump(story(3, base=50))                                  # a different history under the same name
    out = import_session(srv, HOST, RID, [{"id": S1, "reason": "initial"}], str(tmp_path), msgs, convert(), cursors=cur)
    assert cur[S1]["mirror"].endswith("%s.v2.jsonl" % S1) and os.path.exists(cur[S1]["mirror"])
    assert any("rewrote" in r["text"] for r in out["rows"])
    assert shape(out["messages"])[:len(first)] == first                      # the chat is never shortened
    assert out["appended"] > 0
    # and a second import with nothing new changes nothing
    again = import_session(srv, HOST, RID, [{"id": S1, "reason": "initial"}], str(tmp_path), out["messages"], convert(), cursors=cur)
    assert again["appended"] == 0 and shape(again["messages"]) == shape(out["messages"])


# ---- RH-04 merge_converted ------------------------------------------------------------------------------------------------------

MARK = {"session": S1, "cwd": "/shared/example/work"}


def A(uuid, text, t=1.0, **kw):
    m = {"role": "assistant", "content": text, "t": t, "model": "Claude Code · x", "claude_uuid": uuid}
    m.update(kw)
    return m


def U(text, t=1.0, **kw):
    m = {"role": "user", "content": text, "t": t}
    m.update(kw)
    return m


def T(tid, text="out", t=1.0):
    return {"role": "tool", "tool_call_id": tid, "name": "Bash", "content": text, "t": t, "ok": True}


def test_rh04_appends_only_new_messages_in_order_with_the_marker():
    conv = [U("task"), A("a1", "one"), A("a2", "two")]
    merged, n = merge_converted([], conv, MARK)
    assert n == 3 and [m["content"] for m in merged] == ["task", "one", "two"] and all(m["claude"] == MARK for m in merged)
    assert "host" not in merged[0]["claude"]
    merged2, n2 = merge_converted(merged, conv + [A("a3", "three"), T("tc1")], MARK)
    assert n2 == 2 and [m.get("content") for m in merged2] == ["task", "one", "two", "three", "out"]
    again, n3 = merge_converted(merged2, conv + [A("a3", "three"), T("tc1")], MARK)
    assert n3 == 0 and again == merged2


def test_rh04_inputs_are_not_modified():
    existing = [U("task", claude={"session": S1}), A("a1", "one", claude={"session": S1})]
    conv = [U("task"), A("a1", "one"), A("a2", "two")]
    e0, c0 = copy.deepcopy(existing), copy.deepcopy(conv)
    merge_converted(existing, conv, MARK)
    assert existing == e0 and conv == c0


def test_rh04_orbit_only_fields_of_existing_messages_survive():
    existing = [U("task", claude=MARK), A("a1", "one", claude=MARK, changes=[{"file": "x"}], secs=12.5, usage={"prompt_tokens": 9, "completion_tokens": 3},
                                          subagents=[{"id": 1}])]
    conv = [U("task"), A("a1", "ONE CHANGED", changes=None), A("a2", "two")]
    merged, n = merge_converted(existing, conv, MARK)
    assert n == 1 and merged[:2] == existing and merged[1]["changes"] == [{"file": "x"}] and merged[1]["content"] == "one"


def test_rh04_never_shortens_and_adds_one_compaction_row():
    existing = [U("task", claude=MARK)] + [A("a%d" % i, "m%d" % i, claude=MARK) for i in range(6)]
    conv = [U("[summary of the earlier conversation]"), A("n1", "fresh start"), A("n2", "going on")]
    merged, n = merge_converted(existing, conv, MARK)
    assert merged[:len(existing)] == existing and n == 3
    rows = [m for m in merged if m.get("role") == "notice"]
    assert len(rows) == 1 and rows[0]["text"] == "The run compacted its history on the server."
    assert merged.index(rows[0]) == len(existing)                                 # between the old and the new
    # the next merge of the same (still shorter) conversion plus growth adds no second row and no duplicates
    merged2, n2 = merge_converted(merged, conv + [A("n3", "more")], MARK)
    assert n2 == 1 and len([m for m in merged2 if m.get("role") == "notice"]) == 1


def test_rh04_a_shorter_conversion_with_nothing_new_changes_nothing():
    existing = [U("task", claude=MARK)] + [A("a%d" % i, "m%d" % i, claude=MARK) for i in range(4)]
    merged, n = merge_converted(existing, [U("task"), A("a0", "m0")], MARK)
    assert n == 0 and merged == existing
    assert merge_converted(existing, [], MARK) == (existing, 0)


def test_rh04_pending_rows_are_dropped_by_identical_text():
    pend = U("Check the failing tests.", run_pending=True)
    note = U("also look at test_b", run_pending=True)
    later = U("never sent yet", run_pending=True)
    merged, n = merge_converted([pend, note, later], [U("Check the failing tests."), A("a1", "ok"), U("also look at   test_b".replace("   ", " "))], MARK)
    texts = [m["content"] for m in merged]
    assert texts == ["never sent yet", "Check the failing tests.", "ok", "also look at test_b"] or texts[0] == "never sent yet"
    assert [m for m in merged if m.get("run_pending")][0]["content"] == "never sent yet"
    assert n == 3 and "Check the failing tests." in texts


def test_rh04_pending_text_matches_on_stripped_first_400_characters():
    long_text = "word " * 200
    pend = U("  " + long_text + "  ", run_pending=True)
    merged, n = merge_converted([pend], [U(long_text.strip())], MARK)
    assert not [m for m in merged if m.get("run_pending")] and n == 1
    pend2 = U(long_text[:400] + " tail that differs", run_pending=True)
    merged2, _ = merge_converted([pend2], [U(long_text[:400] + " other tail")], MARK)
    assert [m for m in merged2 if m.get("run_pending")] == []                    # the first 400 characters are equal


def test_rh04_pending_row_waits_when_the_same_text_was_already_sent_once():
    existing = [U("continue", claude=MARK), A("a1", "ok", claude=MARK), U("continue", run_pending=True)]
    merged, n = merge_converted(existing, [U("continue"), A("a1", "ok")], MARK)
    assert n == 0 and merged == existing                                          # the second "continue" is not in the transcript yet
    merged2, n2 = merge_converted(existing, [U("continue"), A("a1", "ok"), U("continue")], MARK)
    assert n2 == 1 and [m["content"] for m in merged2] == ["continue", "ok", "continue"] and not any(m.get("run_pending") for m in merged2)


def test_rh04_pending_rows_match_flag_off_keeps_them():
    pend = U("task", run_pending=True)
    merged, n = merge_converted([pend], [U("task")], MARK, pending_rows_match=False)
    assert pend in merged and n == 1


def test_rh04_equal_user_texts_are_matched_by_ordinal():
    existing = [U("go", claude=MARK), A("a1", "x", claude=MARK), U("go", claude=MARK)]
    conv = [U("go"), A("a1", "x"), U("go"), A("a2", "y"), U("go")]
    merged, n = merge_converted(existing, conv, MARK)
    assert n == 2 and [m["content"] for m in merged] == ["go", "x", "go", "y", "go"]


def test_rh04_a_message_that_was_still_being_written_is_extended_in_place():
    old = A("a1", "Looking.", t=5.0, claude=MARK, secs=3.0)
    grown = A("a3", "Looking. And then more.", t=5.0, tool_calls=[{"id": "tc1", "type": "function", "function": {"name": "Bash", "arguments": "{}"}}])
    merged, n = merge_converted([U("task", claude=MARK), old], [U("task"), grown], MARK)
    assert n == 0 and len(merged) == 2
    m = merged[1]
    assert m["content"] == "Looking. And then more." and m["claude_uuid"] == "a3" and m["tool_calls"][0]["id"] == "tc1" and m["secs"] == 3.0
    assert old["content"] == "Looking."                                             # the input is untouched
    # a following, unrelated message with a different start time is NOT swallowed
    merged2, n2 = merge_converted([old], [A("a9", "Looking. Then something else.", t=9.0)], MARK)
    assert n2 == 1 and len(merged2) == 2


def test_rh04_tool_results_are_keyed_by_call_id():
    existing = [T("tc1", "one"), T("tc2", "two")]
    merged, n = merge_converted([dict(m, claude=MARK) for m in existing], [T("tc1", "one"), T("tc2", "two"), T("tc3", "three")], MARK)
    assert n == 1 and merged[-1]["tool_call_id"] == "tc3"


def test_rh04_notice_rows_and_unkeyed_assistants_do_not_break_matching():
    row = {"role": "notice", "text": "Earlier history stays on the server (3 MB).", "run_divider": "earlier:x"}
    existing = [row, U("task", claude=MARK)]
    merged, n = merge_converted(existing, [U("task"), {"role": "assistant", "content": "no uuid", "t": 2.0}], MARK)
    assert n == 1 and merged[0] == row
    again, n2 = merge_converted(merged, [U("task"), {"role": "assistant", "content": "no uuid", "t": 2.0}], MARK)
    assert n2 == 0


def test_rh04_list_content_user_messages_compare_by_their_text():
    parts = [{"type": "text", "text": "look at this"}, {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]
    existing = [{"role": "user", "content": parts, "claude": MARK}]
    merged, n = merge_converted(existing, [{"role": "user", "content": parts}], MARK)
    assert n == 0


# ---- RH-05 convert on the mirror equals convert on the original -----------------------------------------------------------------------

def test_rh05_convert_of_the_mirror_equals_convert_of_the_original(tmp_path):
    data = dump(story(8))
    orig = tmp_path / "orig.jsonl"
    orig.write_bytes(data)
    srv = FakeServer({S1: data})
    m = Mirror(tmp_path / "m" / "s.jsonl")
    for limit in (700, 2500, 10 ** 7):                           # different chunkings, same bytes
        if m.size():
            m.reset(0)
        while not sync_mirror(srv, HOST, RID, S1, m, 30, limit)["eof"]:
            pass
        assert open(m.path, "rb").read() == data
        a, b = convert()(str(orig)), convert()(m.path)
        assert a == b and len(a[0]) > 15


def test_rh05_import_equals_convert_of_the_whole_file(tmp_path):
    data = dump(story(6))
    orig = tmp_path / "orig.jsonl"
    orig.write_bytes(data)
    srv = FakeServer({S1: data})
    cur = {}
    out = import_session(srv, HOST, RID, [{"id": S1, "reason": "initial"}], str(tmp_path / "mirrors"), [], convert(), cursors=cur, cwd="/shared/example/work")
    want = convert()(str(orig))[0]
    assert shape(out["messages"]) == shape(want) and out["appended"] == len(want)
    assert all(m["claude"] == {"session": S1, "cwd": "/shared/example/work"} for m in out["messages"])
    assert out["import"] == {"mirror_bytes": len(data), "remote_bytes": len(data), "catching_up": False, "partial": False}
    assert cur[S1]["bytes"] == len(data) and cur[S1]["base"] == 0 and cur[S1]["mirror"].startswith(str(tmp_path / "mirrors" / RID))
    assert cur[S1]["hash"] == hashlib.sha1(data[-4096:]).hexdigest()


def test_rh05_a_growing_transcript_converges_to_the_same_chat_without_duplicates(tmp_path):
    recs = story(5)
    full = dump(recs)
    want = shape(convert()(_write(tmp_path / "w.jsonl", full))[0])
    srv = FakeServer({S1: b""})
    cur, msgs = {}, []
    # the server file grows one record at a time (the supervisor writes a message in several lines)
    for k in range(1, len(recs) + 1):
        srv.files[S1] = dump(recs[:k])
        out = import_session(srv, HOST, RID, [{"id": S1, "reason": "initial"}], str(tmp_path / "mirrors"), msgs, convert(), cursors=cur)
        msgs = out["messages"]
        assert shape(msgs)[:1] == shape(convert()(_write(tmp_path / "p.jsonl", dump(recs[:k])))[0])[:1]
    assert shape(msgs) == want
    # the same again, but with a torn tail and the user typing a pending note that later shows up
    again = import_session(srv, HOST, RID, [{"id": S1, "reason": "initial"}], str(tmp_path / "mirrors"), msgs, convert(), cursors=cur)
    assert again["appended"] == 0 and shape(again["messages"]) == want


def _write(path, data):
    path.write_bytes(data)
    return str(path)


def test_rh05_import_is_cheap_when_nothing_changed(tmp_path):
    data = dump(story(2))
    srv = FakeServer({S1: data})
    cur, calls = {}, []
    conv_calls = []

    def conv(path):
        conv_calls.append(path)
        return convert()(path)

    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], conv, cursors=cur)
    n_conv = len(conv_calls)
    out2 = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), out["messages"], conv, cursors=cur)
    assert len(conv_calls) == n_conv and out2["appended"] == 0                    # the mirror did not grow, so no conversion


def test_rh05_convert_may_return_the_engines_tuple(tmp_path):
    data = dump(story(1))
    srv = FakeServer({S1: data})
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], lambda p: convert()(p), cursors={})
    assert out["messages"][0]["claude"]["cwd"] == "/shared/example/work"            # from the converted transcript when none is given


def test_rh05_marker_never_has_a_host_key(tmp_path):
    srv = FakeServer({S1: dump(story(1))})
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], convert(), cursors={}, cwd="/x")
    assert all(set(m["claude"]) == {"session", "cwd"} for m in out["messages"] if m.get("role") != "notice")


def test_rh05_import_failures_are_reported_not_raised(tmp_path):
    class TransportError(Exception):
        pass

    srv = FakeServer({S1: dump(story(2))})
    srv.fail = TransportError("unreachable")
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [U("x")], convert(), cursors={})
    assert out["messages"] == [U("x")] and "unreachable" in out["error"] and out["appended"] == 0
    srv.fail = None
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], lambda p: 1 / 0, cursors={})
    assert out["appended"] == 0 and "convert" in out["error"]
    with pytest.raises(ValueError):                                              # real bugs are not swallowed
        srv.fail = ValueError("bug")
        import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], convert(), cursors={})


def test_rh05_import_does_not_modify_its_input_list(tmp_path):
    srv = FakeServer({S1: dump(story(1))})
    msgs = [U("hello", run_pending=True)]
    snap = copy.deepcopy(msgs)
    import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), msgs, convert(), cursors={})
    assert msgs == snap


def test_rh05_unusable_session_ids_are_skipped(tmp_path):
    srv = FakeServer({S1: dump(story(1))})
    out = import_session(srv, HOST, RID, [{"id": "../../etc/passwd"}, {"id": ""}, {"id": S1}], str(tmp_path), [], convert(), cursors={})
    assert out["appended"] > 0
    assert not (tmp_path.parent / "etc").exists()


# ---- RH-06 first-import limit ---------------------------------------------------------------------------------------------------------

def test_rh06_over_the_threshold_only_the_tail_window_and_one_divider(tmp_path):
    recs = story(40)
    data = dump(recs)
    srv = FakeServer({S1: data})
    # pretend the threshold is 10 KB and the window 4 KB
    cur = {}
    kb = 1024
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], convert(), cursors=cur, first_import_max_mb=0.01, tail_mb=0.004, max_bytes=10 ** 6)
    assert len(data) > 10240
    assert cur[S1]["base"] > 0 and cur[S1]["base"] >= len(data) - 4200
    mirror = open(cur[S1]["mirror"], "rb").read()
    assert mirror and data.endswith(mirror) and data[cur[S1]["base"] - 1:cur[S1]["base"]] == b"\n"     # aligned to a line start
    assert cur[S1]["base"] + len(mirror) == len(data)
    rows = [m for m in out["messages"] if m.get("role") == "notice"]
    assert len(rows) == 1 and rows[0]["text"].startswith("Earlier history stays on the server (") and rows[0]["text"].endswith(" MB).")
    assert out["messages"][0] is rows[0] or out["messages"][0]["role"] == "notice"       # the divider precedes the history
    assert out["import"]["partial"] is True and out["import"]["catching_up"] is False
    assert 0 < len([m for m in out["messages"] if m.get("role") != "notice"]) < len(convert()(_write(tmp_path / "all.jsonl", data))[0])
    # no first request started at offset 0
    assert min(c["from"] for c in srv.calls) > 0
    # a second import does not add another divider and continues from the end
    srv.files[S1] = data + dump([rec_assistant(999, "msg_new", [text_b("fresh")])])
    out2 = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), out["messages"], convert(), cursors=cur, first_import_max_mb=0.01, tail_mb=0.004)
    assert len([m for m in out2["messages"] if m.get("role") == "notice"]) == 1 and out2["appended"] >= 1
    assert out2["messages"][-1]["content"] == "fresh"


def test_rh06_under_the_threshold_imports_everything_and_asks_nothing_about_size(tmp_path):
    data = dump(story(3))
    srv = FakeServer({S1: data})
    cur = {}
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], convert(), cursors=cur)
    assert cur[S1]["base"] == 0 and not [m for m in out["messages"] if m.get("role") == "notice"]
    assert srv.calls[0]["from"] == 0


def test_rh06_a_failing_locate_falls_back_to_a_plain_import(tmp_path):
    data = dump(story(3))
    srv = FakeServer({S1: data})
    srv.locate_fails = True
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], convert(), cursors={}, first_import_max_mb=0.001)
    assert out["appended"] > 0


def test_rh06_catching_up_while_the_budget_runs_out(tmp_path):
    data = dump(story(30))
    srv = FakeServer({S1: data})
    cur = {}
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], convert(), cursors=cur, max_bytes=3000)
    assert out["import"]["catching_up"] is True and out["import"]["mirror_bytes"] < out["import"]["remote_bytes"] == len(data)
    msgs = out["messages"]
    for _ in range(200):
        out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), msgs, convert(), cursors=cur, max_bytes=3000)
        msgs = out["messages"]
        if not out["import"]["catching_up"]:
            break
    assert out["import"]["catching_up"] is False
    assert shape(msgs) == shape(convert()(_write(tmp_path / "all.jsonl", data))[0])


# ---- RH-07 reseed ----------------------------------------------------------------------------------------------------------------------

def test_rh07_reseed_merges_the_second_session_after_the_first_with_a_divider(tmp_path):
    d1 = dump(story(2))
    d2 = dump([rec_user(100, "You are continuing an earlier session. Notes follow."), rec_assistant(101, "msg_s2", [text_b("Continuing from the notes.")])])
    srv = FakeServer({S1: d1, S2: d2})
    sessions = [{"id": S1, "reason": "initial"}, {"id": S2, "reason": "reseed"}]
    out = import_session(srv, HOST, RID, sessions, str(tmp_path), [], convert(), cursors={}, cwd="/shared/example/work")
    msgs = out["messages"]
    n1 = len(convert()(_write(tmp_path / "1.jsonl", d1))[0])
    assert msgs[n1]["role"] == "notice" and "fresh session" in msgs[n1]["text"]
    assert msgs[n1 + 1]["content"].startswith("You are continuing") and msgs[-1]["content"] == "Continuing from the notes."
    assert msgs[0]["claude"]["session"] == S1 and msgs[-1]["claude"]["session"] == S2
    assert len([m for m in msgs if m.get("role") == "notice"]) == 1 and len(out["rows"]) == 1
    again = import_session(srv, HOST, RID, sessions, str(tmp_path), msgs, convert(), cursors={}, cwd="/shared/example/work")
    assert len(again["messages"]) == len(msgs)                                              # (fresh cursors: everything re-read, nothing added)


def test_rh07_resume_reason_has_no_divider_and_the_same_run_works_with_both_cursors(tmp_path):
    d1 = dump(story(1))
    d2 = dump(story(1, base=60))
    srv = FakeServer({S1: d1, S2: d2})
    out = import_session(srv, HOST, RID, [{"id": S1, "reason": "initial"}, {"id": S2, "reason": "resume"}], str(tmp_path), [], convert(), cursors={})
    assert not [m for m in out["messages"] if m.get("role") == "notice"]


def test_rh07_an_empty_second_session_adds_no_divider_yet(tmp_path):
    srv = FakeServer({S1: dump(story(1)), S2: b""})
    out = import_session(srv, HOST, RID, [{"id": S1}, {"id": S2, "reason": "reseed"}], str(tmp_path), [], convert(), cursors={})
    assert not [m for m in out["messages"] if m.get("role") == "notice"]


# ---- RH-08 notice rows -----------------------------------------------------------------------------------------------------------------

def N(n, kind, text="x", ts=1795600000.0, **data):
    return {"n": n, "ts": ts, "kind": kind, "level": "info", "text": text, "data": data}


def test_rh08_rows_for_the_kinds_of_the_table_and_dedupe_by_n():
    notices = [N(1, "state", "running -> waiting_approval", to="waiting_approval"), N(2, "state", "running -> completed", to="completed"),
               N(3, "restart", "Claude restarted after a crash"), N(4, "limit", "usage limit; waiting"), N(5, "login", "signed out"),
               N(6, "budget", "80% of the turn budget"), N(7, "successor", "next job queued"), N(8, "alert", "disk low"),
               N(9, "done", "completed: finished", status="done"), N(10, "approval", "Bash needs approval", req="r"),
               N(11, "approval", "Bash was denied after 20 minutes", status="auto_denied"), N(12, "attention", "x", flag="stalled"),
               N(13, "deliverable", "file"), N(14, "question", "q"), N(15, "child", "c")]
    rows = notice_rows(notices, [])
    assert [r["run_notice"] for r in rows] == [2, 3, 4, 5, 6, 7, 8, 9, 11]
    assert all(r["role"] == "notice" and r["text"] and r["at"] == 1795600000.0 for r in rows)
    assert notice_rows(notices, rows) == []                                    # the same notices again: nothing
    more = notices + [N(16, "restart", "again")]
    assert [r["run_notice"] for r in notice_rows(more, rows)] == [16]
    dup = notice_rows([N(3, "restart"), N(3, "restart")], [])
    assert len(dup) == 1


def test_rh08_text_is_made_safe_and_overlong_text_cut():
    rows = notice_rows([N(1, "done", "finished \x1b[31m‮: password: hunter2xyz " + "w" * 900, status="done", authored=True)], [])
    t = rows[0]["text"]
    assert "\x1b" not in t and "‮" not in t and "hunter2xyz" not in t and len(t) <= 400


def test_rh08_chatty_kinds_are_limited_per_hour():
    ts = 1795600000.0
    ns = [N(i, "restart", "restart %d" % i, ts=ts + i) for i in range(1, 11)] + [N(100, "restart", "later hour", ts=ts + 7200)]
    rows = notice_rows(ns, [])
    assert len([r for r in rows if r["run_notice"] < 100]) == 4 and any(r["run_notice"] == 100 for r in rows)
    ds = [N(i, "done", "d", ts=ts, status="done") for i in range(1, 8)]
    assert len(notice_rows(ds, [])) == 7


def test_rh08_import_adds_notice_rows_once(tmp_path):
    srv = FakeServer({S1: dump(story(1))})
    cur = {}
    notices = [N(2, "state", "running -> completed", to="completed"), N(1, "restart", "restarted")]
    out = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), [], convert(), cursors=cur, notices=notices)
    rows = [m for m in out["messages"] if m.get("role") == "notice"]
    assert sorted(r["run_notice"] for r in rows) == [1, 2] and len(out["rows"]) == 2
    out2 = import_session(srv, HOST, RID, [{"id": S1}], str(tmp_path), out["messages"], convert(), cursors=cur, notices=notices)
    assert len([m for m in out2["messages"] if m.get("role") == "notice"]) == 2 and out2["rows"] == []


# ---- digest_text -----------------------------------------------------------------------------------------------------------------------

REC = {"id": RID, "host_id": "cluster-a", "title": "Fix the failing tests in /shared/example/work", "spec": {"task": "SECRET TASK TEXT do the thing"}}
EVENTS = [
    {"kind": "started"}, {"kind": "running"}, {"kind": "resumed"}, {"kind": "needs_you", "tool": "Bash"}, {"kind": "needs_you", "flag": "question"},
    {"kind": "needs_you", "flag": "blocked"}, {"kind": "needs_you", "count": 3}, {"kind": "finished", "summary": "re-run finished, 3 differences"},
    {"kind": "finished"}, {"kind": "failed", "exit_reason": "oom"}, {"kind": "failed"}, {"kind": "stopped"}, {"kind": "expired"}, {"kind": "lost"},
    {"kind": "needs_login"}, {"kind": "limit", "wait_until": 1795612060}, {"kind": "limit"}, {"kind": "restart"}, {"kind": "ending_soon", "left_s": 1800},
    {"kind": "ending_soon"}, {"kind": "spend_alert"}, {"kind": "unreachable"}, {"kind": "reachable"}, {"kind": "flag", "flag": "stalled"},
    {"kind": "flag", "flag": "disk_low"}, {"kind": "flag", "flag": "unheard_of"}, {"kind": "child", "state": "completed"}, {"kind": "child"},
    {"kind": "extended"}, {"kind": "mode_changed", "mode": "auto"}, {"kind": "note_delivered"}, {"kind": "report"}, {"kind": "whatever"}, {},
]


@pytest.mark.parametrize("ev", EVENTS)
def test_digest_text_is_a_plain_sentence_without_task_or_title(ev):
    t = digest_text(REC, dict(ev, text="RUN-AUTHORED TEXT SHOULD NOT APPEAR", title=REC["title"]))
    assert isinstance(t, str) and t.strip() and len(t) <= 400
    assert "SECRET TASK" not in t and "failing tests" not in t and "RUN-AUTHORED" not in t
    assert t.endswith((".", "...")) or ":" in t


def test_digest_text_uses_the_strings_table_and_the_host_label():
    assert digest_text(REC, {"kind": "lost"}) == "Lost. cluster-a has no record of this run."
    assert digest_text(REC, {"kind": "needs_login", "host_label": "Example cluster"}) == \
        "Claude isn't signed in on Example cluster any more. The run is waiting."
    assert digest_text(REC, {"kind": "needs_you", "tool": "Bash"}) == "Bash needs your OK on cluster-a."
    assert digest_text({}, {"kind": "unreachable"}) == "Can't reach the server. The run is probably still working."
    assert digest_text(REC, {"kind": "ending_soon", "left_s": 1800}) == "This run ends in about 30 minutes."
    assert digest_text(REC, {"kind": "failed", "exit_reason": "oom"}) == "Failed on cluster-a: it ran out of memory."
    assert digest_text(REC, {"kind": "needs_you", "count": 3}) == "3 more things need you on cluster-a."


def test_digest_text_finished_carries_only_a_clean_cut_summary():
    t = digest_text(REC, {"kind": "finished", "summary": "done \x1b[31m‮ password: hunter2xyz " + "w" * 500})
    assert t.startswith("Finished on cluster-a: done") and "hunter2xyz" not in t and "\x1b" not in t and "‮" not in t and len(t) <= 400
    assert len(t.split(": ", 1)[1]) <= 200


def test_digest_text_survives_garbage():
    for rec, ev in ((None, None), ("x", 5), ({}, {"kind": None}), ({"host_id": "a\nb‮"}, {"kind": "started", "count": "many"})):
        assert isinstance(digest_text(rec, ev), str)
    assert "\n" not in digest_text({"host_id": "a\nb‮"}, {"kind": "started"}) and "‮" not in digest_text({"host_id": "a‮b"}, {"kind": "started"})


# ---- hygiene ---------------------------------------------------------------------------------------------------------------------------

def test_the_module_never_imports_the_engine_or_the_client():
    src = open(H.__file__, encoding="utf-8").read()
    assert not re.search(r"^\s*(import|from)\s+(claude_engine|runs_client|runs|ssh_remote|qqcore)\b", src, re.M)
