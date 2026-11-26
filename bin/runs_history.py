"""History of a server run as a normal chat: activity lines, the transcript mirror, merging and import. Pure.

docs/UNATTENDED.md sections 5.4.4 (signatures), 5.7 (history as a normal chat) and 5.9 (activity lines).
The engine's `convert` is passed in as an argument and never imported (section 5.1).

How the pieces fit (5.7):

* `Mirror` is one session's local copy of Claude's transcript, a byte range of the server's file (`base` is the server offset
  of the first byte on disk, non-zero after a "tail window" first import).
* `sync_mirror` pulls the missing bytes through `client.transcript(...)` and checks the prefix hash, so a rewritten server file
  is noticed (`prefix_ok: false`).
* `import_session` mirrors every session of a run, converts the mirror with the injected `convert`, and merges the result into
  the chat's messages with `merge_converted` (keyed by Claude's own uuids, so a repeated import adds nothing).
* `activity_lines` turns the supervisor's raw event stream into the short lines of the Live tab (5.9).

Everything a run wrote goes through `run_text` (hidden characters removed, secrets redacted) before it reaches a chat row.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
from typing import Callable, Dict, List, Optional, Tuple

import run_text

# Activity line kinds (5.9).
ACTIVITY_KINDS = ("text", "tool", "result", "state", "approval", "limit", "restart", "note", "raw")
# Chat row roles this module adds (5.7): notices of kind state/restart/limit/login/budget/successor/alert/done become "notice" rows.
NOTICE_KINDS = ("state", "restart", "limit", "login", "budget", "successor", "alert", "done")
# First-import limits (5.7 step 1): a server file over this is imported as its last TAIL_MB only, plus one divider row.
FIRST_IMPORT_MAX_MB = 25
TAIL_MB = 8
MIRROR_CHUNK_BYTES = 8388608
TAIL_HASH_BYTES = 4096

_MB = 1048576
_TERMINAL_STATES = ("completed", "failed", "stopped", "expired", "lost")
# Server state -> the label of the display table (5.8), used by "Now <label>" lines.
_STATE_LABEL = {"queued": "Waiting for a slot", "starting": "Starting", "running": "Working", "idle": "Standing by",
                "waiting_approval": "Needs you", "waiting_limit": "Waiting for usage to reset", "needs_login": "Needs sign-in",
                "paused": "Paused", "finishing": "Finishing up", "completed": "Finished", "failed": "Failed",
                "stopped": "Stopped", "expired": "Time ran out", "lost": "Lost"}

_mono = time.monotonic          # indirection so tests can drive the time budget
_wall = time.time


# ---- activity lines (5.9) ----------------------------------------------------------------------------------------

def _clean(s, limit: int) -> str:
    """One line of text a run wrote: hidden characters out, secrets redacted, line breaks folded to spaces, cut at `limit`."""
    t = run_text.sanitise_run_text(s if isinstance(s, str) else ("" if s is None else str(s)), 20000, redact=run_text.redact)
    t = re.sub(r"\s*\n\s*", " ", t).strip()
    return t[:limit]


def _tick(s, limit: int) -> str:
    """Backticked inline code: a backtick inside becomes an apostrophe so the span cannot be closed early."""
    return "`" + _clean(s, limit).replace("`", "'") + "`"


def _hhmm(ts) -> str:
    try:
        return time.strftime("%H:%M", time.localtime(float(ts)))
    except (TypeError, ValueError, OverflowError, OSError):
        return ""


def _tool_line(block: dict) -> str:
    name = str(block.get("name") or "")
    inp = block.get("input") if isinstance(block.get("input"), dict) else {}

    def first(*keys):
        for k in keys:
            v = inp.get(k)
            if isinstance(v, str) and v:
                return v
        return ""

    if name == "Bash":
        cmd = first("command")
        return "Ran " + _tick(cmd, 120) if cmd else "Used Bash"
    if name in ("Edit", "MultiEdit", "NotebookEdit", "Write"):
        path = first("file_path", "notebook_path", "path")
        verb = "Wrote " if name == "Write" else "Edited "
        return verb + _tick(path, 200) if path else "Used " + _clean(name, 60)
    if name in ("Read", "LS"):
        what = first("file_path", "path", "pattern")
        return "Looked at " + _tick(what, 200) if what else "Used " + name
    if name in ("Grep", "Glob"):
        what = first("pattern", "path", "file_path")
        return "Looked at " + _tick(what, 200) if what else "Used " + name
    return "Used " + (_clean(name, 60) or "a tool")


def _orbit_run_lines(d: dict) -> List[Tuple[str, str]]:
    sub = d.get("sub")
    if sub == "state":
        label = _STATE_LABEL.get(str(d.get("to")), _clean(d.get("to"), 40) or "unknown")
        trig = _clean(d.get("trigger"), 40)
        return [("state", "Now %s (%s)" % (label, trig) if trig else "Now %s" % label)]
    if sub == "approval":
        tool = _clean(d.get("tool"), 60) or "a tool"
        status = d.get("status") or "pending"
        if status == "pending":
            return [("approval", "Waiting for your OK: " + tool)]
        if status == "allowed":
            return [("approval", "OK given for " + tool)]
        return [("approval", "Said no to " + tool)]
    if sub == "limit":
        if str(d.get("status") or "").startswith("allowed"):
            return []
        at = _hhmm(d.get("wait_until") or d.get("resets_at"))
        return [("limit", "Usage limit reached." + (" Continues at %s" % at if at else ""))]
    if sub == "claude_start":
        return [("restart", "Restarted (resume)" if d.get("resume") else "Started")]
    if sub == "claude_exit":
        return [("restart", "Restarted (%s)" % (_clean(d.get("class"), 40) or "resume"))]
    if sub == "message_delivered":
        return [("note", "Message delivered")]
    if sub == "clip":
        return [("raw", "(output clipped)")]
    if sub == "raw":
        return [("raw", _clean(d.get("text"), 200))]
    return []


def activity_lines(raw: bytes, start_offset: int, seen_at: float) -> tuple[list[dict], int]:
    """5.9. `raw` is verbatim event lines starting at absolute offset `start_offset`. Returns
    ([{"o": absolute byte offset of the line, "seen_at", "kind", "text"}], end_offset). Unknown or malformed lines are
    skipped; a torn last line is held back (end_offset stops before it); lines are never split."""
    out: List[dict] = []
    raw = raw or b""
    pos = 0
    n = len(raw)
    while pos < n:
        nl = raw.find(b"\n", pos)
        if nl < 0:
            break                                    # a torn last line waits for the next call
        line = raw[pos:nl]
        o = start_offset + pos
        pos = nl + 1
        if not line.strip():
            continue
        try:
            d = json.loads(line.decode("utf-8", "replace"))
        except ValueError:
            continue
        if not isinstance(d, dict):
            continue
        rows: List[Tuple[str, str]] = []
        tp = d.get("type")
        if tp == "assistant":
            msg = d.get("message") if isinstance(d.get("message"), dict) else {}
            content = msg.get("content")
            if isinstance(content, str):
                content = [{"type": "text", "text": content}]
            for b in content if isinstance(content, list) else []:
                if not isinstance(b, dict):
                    continue
                if b.get("type") == "text":
                    t = _clean(b.get("text"), 300)
                    if t:
                        rows.append(("text", "Claude: " + t))
                elif b.get("type") == "tool_use":
                    rows.append(("tool", _tool_line(b)))
        elif tp == "result":
            turns = d.get("num_turns")
            rows.append(("result", "Turn finished" + (", %d turns so far" % turns if isinstance(turns, int) and not isinstance(turns, bool) else "")))
        elif tp == "orbit_run":
            rows = _orbit_run_lines(d)
        for kind, text in rows:
            out.append({"o": o, "seen_at": seen_at, "kind": kind, "text": text})
    return out, start_offset + pos


# ---- merging (5.7 step 3) ------------------------------------------------------------------------------------------

def _text_of(m: dict) -> str:
    c = m.get("content")
    if isinstance(c, str):
        return c.strip()
    if isinstance(c, list):
        return "".join(p.get("text", "") for p in c if isinstance(p, dict) and p.get("type") == "text").strip()
    return ""


def _tkey(role: str, text: str) -> str:
    return role + ":" + hashlib.sha1(text.encode("utf-8", "replace")).hexdigest()


def _is_pending(m: dict) -> bool:
    return bool(m.get("run_pending"))


def _tool_ids(m: dict) -> List[str]:
    return [str(tc.get("id")) for tc in (m.get("tool_calls") or []) if isinstance(tc, dict)]


def _key(m: dict) -> Optional[tuple]:
    """A stable identity: Claude's uuid of an assistant message, the tool call id of a tool result."""
    role = m.get("role")
    if role == "assistant" and m.get("claude_uuid"):
        return ("a", str(m["claude_uuid"]))
    if role == "tool" and m.get("tool_call_id"):
        return ("t", str(m["tool_call_id"]))
    return None


def _okey(m: dict) -> Optional[str]:
    """The key of a message with no stable identity: its role and the sha1 of its text (matched together with an ordinal)."""
    role = m.get("role")
    if role == "user":
        return _tkey("user", _text_of(m))
    if role == "tool" and not m.get("tool_call_id"):
        return _tkey("tool", str(m.get("name") or "") + str(m.get("content") or ""))
    if role == "assistant" and not m.get("claude_uuid"):
        return _tkey("assistant", str(m.get("content") or "") + "|" + ",".join(_tool_ids(m)))
    return None


def _sourced(m: dict) -> bool:
    """Came from a transcript (not Orbit's own pending row or notice row)."""
    if _is_pending(m) or m.get("role") == "notice":
        return False
    return bool(m.get("claude_uuid")) or "claude" in m


def _same_start(old: dict, new: dict) -> bool:
    a, b = old.get("t"), new.get("t")
    return isinstance(a, (int, float)) and isinstance(b, (int, float)) and abs(a - b) < 1e-3


def _grown_from(old: dict, new: dict) -> bool:
    """`new` is `old` with more records appended (one API message spans several transcript lines, so a conversion made while it
    was still being written carries an earlier uuid and less content). Same first-record time, content and tool calls extend."""
    if not _same_start(old, new):
        return False
    oc, nc = old.get("content") or "", new.get("content") or ""
    if not isinstance(oc, str) or not isinstance(nc, str) or not nc.startswith(oc):
        return False
    oi, ni = _tool_ids(old), _tool_ids(new)
    if ni[:len(oi)] != oi:
        return False
    orc, nrc = old.get("reasoning_content") or "", new.get("reasoning_content") or ""
    return isinstance(orc, str) and isinstance(nrc, str) and nrc.startswith(orc)


_OWNED_BY_CONVERT = ("content", "reasoning_content", "tool_calls", "claude_uuid")
_GOAL_SUFFIX = "\n\nDone when:"


def _compaction_row(marker: dict) -> dict:
    return {"role": "notice", "text": "The run compacted its history on the server.",
            "run_divider": "compact:%s" % (marker or {}).get("session", ""), "at": _wall()}


def merge_converted(existing: list[dict], converted: list[dict], marker: dict, pending_rows_match: bool = True) -> tuple[list[dict], int]:
    """5.7 step 3. Key messages by `claude_uuid` (user messages without one by (role, sha1 of stripped text, ordinal)); keep
    existing messages as they are (Orbit-only fields never overwritten); append the new ones in order with `claude: marker`;
    never shorten (a shorter conversion adds one notice row "The run compacted its history on the server."); drop pending
    rows (`run_pending`) whose stripped text (first 400 characters) equals a converted user message. -> (merged, appended).

    One refinement of "kept as they are": an assistant message that was converted while Claude was still writing it is
    extended in place (content, reasoning, tool calls, uuid) when a later conversion shows the same message grown; every other
    field of it is left alone. Inputs are not modified."""
    existing = list(existing or [])
    converted = [c for c in (converted or []) if isinstance(c, dict)]
    if not converted:
        return existing, 0

    ex_keys: Dict[tuple, int] = {}
    ex_ord: Dict[str, int] = {}
    sourced: List[int] = []
    msess = (marker or {}).get("session")
    for i, m in enumerate(existing):
        if not isinstance(m, dict) or not _sourced(m):
            continue
        sourced.append(i)
        k = _key(m)
        if k is not None:
            ex_keys[k] = i
        elif not msess or (m.get("claude") or {}).get("session") == msess:
            o = _okey(m)                             # the ordinal of a repeated text counts within ONE session, as `conv_ord` does
            if o is not None:
                ex_ord[o] = ex_ord.get(o, 0) + 1
    last_assist = max((i for i in sourced if existing[i].get("role") == "assistant" and existing[i].get("claude_uuid")), default=None)

    new_items: List[dict] = []
    grown: Dict[int, dict] = {}
    conv_keys = set()
    conv_ord: Dict[str, int] = {}
    matched = set()
    for c in converted:
        k = _key(c)
        if k is not None:
            conv_keys.add(k)
            if k in ex_keys:
                matched.add(ex_keys[k])
                continue
            if (k[0] == "a" and last_assist is not None and last_assist not in matched and last_assist not in grown
                    and _grown_from(existing[last_assist], c)):
                grown[last_assist] = c
                continue
            new_items.append(c)
            continue
        o = _okey(c)
        if o is None:
            new_items.append(c)
            continue
        conv_ord[o] = conv_ord.get(o, 0) + 1
        if conv_ord[o] <= ex_ord.get(o, 0):
            continue                                 # already in the chat (same text, same ordinal)
        new_items.append(c)

    # a pending row is dropped only when an unmatched converted user message carries the same text
    drop = set()
    if pending_rows_match:
        spare: Dict[str, int] = {}
        goal_texts: List[str] = []
        for c in new_items:
            if c.get("role") == "user":
                k2 = _tkey("user", _text_of(c)[:400])
                spare[k2] = spare.get(k2, 0) + 1
                goal_texts.append(_text_of(c))
        for i, m in enumerate(existing):
            if isinstance(m, dict) and _is_pending(m):
                ptext = _text_of(m)
                k2 = _tkey("user", ptext[:400])
                if spare.get(k2, 0) > 0:
                    spare[k2] -= 1
                    drop.add(i)
                elif ptext:
                    # goal mode: the runner sends the task followed by "Done when: <goal>" (4.6 first_prompt), so the converted text is
                    # the pending text plus that suffix and nothing else
                    hit = next((j for j, t in enumerate(goal_texts) if t.startswith(ptext) and t[len(ptext):].startswith(_GOAL_SUFFIX)), None)
                    if hit is not None:
                        goal_texts[hit] = "\0"
                        drop.add(i)

    merged: List[dict] = []
    for i, m in enumerate(existing):
        if i in drop:
            continue
        if i in grown:
            m = dict(m)
            for f in _OWNED_BY_CONVERT:
                if f in grown[i]:
                    m[f] = grown[i][f]
            if "usage" not in m and "usage" in grown[i]:
                m["usage"] = grown[i]["usage"]
        merged.append(m)

    # compaction: the conversion is shorter than what the chat holds and its newest message is gone from it
    sess = (marker or {}).get("session")
    same = [i for i in sourced if not sess or (existing[i].get("claude") or {}).get("session") == sess]   # other sessions do not count
    if same and new_items and len(converted) < len(same):
        last_src = existing[same[-1]]
        lk = _key(last_src)
        present = True if lk is None else (lk in conv_keys or same[-1] in grown)
        if not present:
            merged.append(_compaction_row(marker))
    appended = 0
    for c in new_items:
        m = dict(c)
        m["claude"] = dict(marker or {})
        merged.append(m)
        appended += 1
    return merged, appended


# ---- the mirror -------------------------------------------------------------------------------------------------

class Mirror:
    """One session's local mirror file of Claude's transcript on the server."""

    def __init__(self, path, base=0):
        self.path = str(path)
        self.base = int(base or 0)

    def _disk(self) -> int:
        try:
            return os.path.getsize(self.path)
        except OSError:
            return 0

    def size(self) -> int:
        """Server offset reached = base + bytes on disk."""
        return self.base + self._disk()

    def tail_hash(self) -> str:
        """sha1 (hex) of the last 4096 bytes of the mirror. Empty when there is nothing to compare: an empty mirror, or a
        windowed one (base > 0) holding fewer than 4096 bytes, whose server-side counterpart would reach before the window."""
        n = self._disk()
        if n == 0 or (self.base > 0 and n < TAIL_HASH_BYTES):
            return ""
        try:
            with open(self.path, "rb") as fh:
                fh.seek(max(0, n - TAIL_HASH_BYTES))
                return hashlib.sha1(fh.read(TAIL_HASH_BYTES)).hexdigest()
        except OSError:
            return ""

    def append(self, data: bytes) -> None:
        """Write then fsync."""
        if not data:
            return
        d = os.path.dirname(self.path)
        if d:
            os.makedirs(d, mode=0o700, exist_ok=True)
        fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(fd, data) if len(data) < 1 << 20 else _write_all(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)

    def reset(self, base=0) -> None:
        try:
            os.unlink(self.path)
        except OSError:
            pass
        self.base = int(base or 0)


def _write_all(fd: int, data: bytes) -> None:
    mv = memoryview(data)
    while mv:
        n = os.write(fd, mv)
        mv = mv[n:]


def sync_mirror(client, host, run_id, session, mirror: Mirror, budget_s, max_bytes) -> dict:
    """5.7 step 1: call `client.transcript(...)` from `mirror.size()` with `check_hash=mirror.tail_hash()` until eof or the
    budget. -> {"added": bytes, "eof": bool, "prefix_ok": bool, "remote_size": n}. `prefix_ok` false means the file was
    rewritten: the caller starts `<session>.v2.jsonl`.

    `max_bytes` bounds what one call fetches (a request never asks for more than is left of it). Progress is guaranteed and
    the loop cannot spin (S8):

    * a chunk LARGER than the limit asked for is taken whole (the runner sends the whole first line, up to 64 MB, with
      `long: true`, when one line does not fit `--limit`);
    * an empty answer that is not the end of the file (an older runner, or a line longer than even that) asks ONCE for the
      biggest request (MIRROR_CHUNK_BYTES); if that is empty too the call gives up for now (`stalled: true` in the result) and
      the next poll starts again from the same offset."""
    t0 = _mono()
    added = 0
    eof = False
    remote = None
    limit_cap = MIRROR_CHUNK_BYTES
    want = None
    asked_bigger = False
    stalled = False
    while True:
        left = max_bytes - added
        if left <= 0:
            break
        limit = min(limit_cap, want or left)
        header, data = client.transcript(host, run_id, session, mirror.size(), limit=limit, check_hash=mirror.tail_hash())
        if header.get("prefix_ok") is False:
            return {"added": added, "eof": False, "prefix_ok": False, "remote_size": header.get("size", remote)}
        remote = header.get("size", remote)
        if data:
            mirror.append(data)
            added += len(data)
            want = None
        eof = bool(header.get("eof"))
        if eof:
            break
        if not data:
            rest = (remote - mirror.size()) if isinstance(remote, int) and not isinstance(remote, bool) else None
            if rest is not None and 0 < rest <= limit:
                # The whole rest of the file was asked for and holds no complete line: a torn last line (Claude was killed mid-write,
                # or is writing it now). The runner keeps `eof` false and counts those bytes in `size`; the sealed part is all there is.
                eof = True
                remote = mirror.size()
                break
            if added > 0:
                break                                # budget used up for this call; the next one continues
            if asked_bigger or limit >= limit_cap:
                stalled = True                       # one line longer than the biggest request, or a server that answers nothing: no loop
                break
            asked_bigger = True
            want = limit_cap                         # nothing fit yet: one line is bigger than the request, ask once for the biggest
            continue
        if _mono() - t0 >= budget_s:
            break
    out = {"added": added, "eof": eof, "prefix_ok": True, "remote_size": remote if remote is not None else mirror.size()}
    if stalled:
        out["stalled"] = True
    return out


# ---- notice rows (5.7 step 4) -------------------------------------------------------------------------------------

_RATE_KINDS = ("restart", "limit", "alert", "budget")
_RATE_PER_HOUR = 4


def _notice_wanted(n: dict) -> bool:
    kind = n.get("kind")
    data = n.get("data") if isinstance(n.get("data"), dict) else {}
    if kind == "state":
        return data.get("to") in _TERMINAL_STATES
    if kind == "approval":
        return data.get("status") in ("auto_denied", "timeout", "timed_out")
    return kind in NOTICE_KINDS


def notice_rows(notices, messages) -> list[dict]:
    """Chat rows for the supervisor's notices (5.7 step 4): terminal state changes, restarts, limits, login, budgets, successors,
    alerts, the final `done`, and approval timeouts. Rows are `{"role": "notice", "text", "run_notice": n, "at"}`, deduped by `n`
    against `messages` and among themselves, in arrival order, and at most a few per hour for the chatty kinds. Notice text is the
    supervisor's own sentence; it is sanitised and redacted anyway (a `done` summary is run-authored)."""
    have = set()
    per_hour: Dict[Tuple[str, int], int] = {}
    for m in messages or []:
        if isinstance(m, dict) and m.get("role") == "notice":
            if m.get("run_notice") is not None:
                have.add(m["run_notice"])
                try:
                    k = m.get("run_kind")
                    if k in _RATE_KINDS:
                        b = (k, int(float(m.get("at") or 0) // 3600))
                        per_hour[b] = per_hour.get(b, 0) + 1
                except (TypeError, ValueError):
                    pass
    rows = []
    for n in notices or []:
        if not isinstance(n, dict) or n.get("n") is None or n["n"] in have or not _notice_wanted(n):
            continue
        text = _clean(n.get("text"), 400)
        if not text:
            continue
        kind = n.get("kind")
        at = n.get("ts") or 0
        if kind in _RATE_KINDS:
            try:
                b = (kind, int(float(at) // 3600))
            except (TypeError, ValueError):
                b = (kind, 0)
            if per_hour.get(b, 0) >= _RATE_PER_HOUR:
                have.add(n["n"])
                continue
            per_hour[b] = per_hour.get(b, 0) + 1
        have.add(n["n"])
        rows.append({"role": "notice", "text": text, "run_notice": n["n"], "run_kind": kind, "at": at})
    return rows


# ---- import (5.7) -------------------------------------------------------------------------------------------------

def _divider(messages: list, key: str, text: str) -> Optional[dict]:
    for m in messages:
        if isinstance(m, dict) and m.get("run_divider") == key:
            return None
    return {"role": "notice", "text": text, "run_divider": key, "at": _wall()}


def _v_path(path: str, n: int) -> str:
    stem = re.sub(r"\.v\d+\.jsonl$", "", path)
    stem = stem[:-6] if stem.endswith(".jsonl") else stem
    return "%s.v%d.jsonl" % (stem, n)


def _version_of(path: str) -> int:
    m = re.search(r"\.v(\d+)\.jsonl$", path or "")
    return int(m.group(1)) if m else 1


def _windowed_start(client, host, run_id, session, mirror: Mirror, remote_size: int, tail_bytes: int, max_bytes: int) -> int:
    """First import of a huge transcript: fetch the last `tail_bytes`, aligned to the next line start, into an empty `mirror`.
    Returns the number of bytes fetched (0 when nothing could be aligned)."""
    start = max(0, remote_size - tail_bytes) - 1
    if start < 0:
        return 0
    limit = min(MIRROR_CHUNK_BYTES, max(262144, max_bytes))
    while True:
        header, data = client.transcript(host, run_id, session, start, limit=limit, check_hash="")
        if header.get("prefix_ok") is False:
            return 0
        if not data and header.get("eof"):
            return 0
        nl = data.find(b"\n")
        if nl >= 0:
            mirror.reset(start + nl + 1)
            mirror.append(data[nl + 1:])
            return len(data) - nl - 1
        if limit >= MIRROR_CHUNK_BYTES:
            return 0                                # no line start inside the biggest window: import normally
        limit = MIRROR_CHUNK_BYTES                  # ask once for the biggest window (S8), never step through sizes


def run_key_of(run_id) -> str:
    """The folder name of a run's mirrors under RUNS_MIRROR_DIR (the run id with anything but [A-Za-z0-9._-] replaced)."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", str(run_id))


def import_session(client, host, run_id, sessions: list, mirror_dir: str, messages: list, convert, *, cursors: dict,
                   budget_s: float = 6, max_bytes: int = 2097152, first_import_max_mb: int = 25, tail_mb: int = 8,
                   cwd: str = "", notices=None) -> dict:
    """5.7. sessions = [{"id", "reason": "initial|resume|reseed"}] in order; `convert` = EngineHooks.convert (passed in, never
    imported); cursors = rec.cursors.transcripts (updated in place). Returns
    {"messages": merged, "appended": n, "import": {"mirror_bytes", "remote_bytes", "catching_up", "partial"}, "rows": [notice rows added]}.

    `mirror_dir` is RUNS_MIRROR_DIR: the files live at `<mirror_dir>/<run_id>/<session>.jsonl`. `cwd` becomes the marker's `cwd`
    (the marker is `{"session", "cwd"}` and never has a `host` key). `notices` (the run's notices, any order) become notice rows
    through `notice_rows`. `convert` may return the messages or the engine's `(messages, title, cwd)`. A transport or runner
    failure ends the import early; the result then carries `"error"` and everything fetched so far is still merged.
    The input `messages` list is not modified."""
    msgs: List[dict] = list(messages or [])
    rows: List[dict] = []
    appended = 0
    err = ""
    deadline = _mono() + budget_s
    left_bytes = max(0, int(max_bytes))
    locate_cache: Optional[List[dict]] = None
    mirror_total = 0
    remote_total = 0
    partial = False
    prev_session_seen = False
    run_key = run_key_of(run_id)

    for s in sessions or []:
        sid = s.get("id") if isinstance(s, dict) else str(s)
        reason = s.get("reason") if isinstance(s, dict) else ""
        if not sid or not re.match(r"^[A-Za-z0-9._-]{1,80}$", str(sid)):
            continue
        cur = cursors.setdefault(sid, {"bytes": 0, "base": 0, "mirror": "", "hash": ""})
        path = cur.get("mirror") or os.path.join(mirror_dir, run_key, "%s.jsonl" % sid)
        mirror = Mirror(path, base=cur.get("base") or 0)
        if mirror._disk() == 0 and mirror.base:
            mirror.base = 0                          # the mirror file is gone: start again from the beginning
        divider_pending = None
        if not err:
            try:
                # first import of a very large transcript: only the tail window
                if mirror.size() == 0 and first_import_max_mb:
                    if locate_cache is None:
                        try:
                            locate_cache = client.locate(host, run_id)
                        except Exception:            # the window is an optimisation; a failing locate falls back to a plain import
                            locate_cache = []
                    info = next((f for f in locate_cache if isinstance(f, dict) and f.get("session") == sid), None)
                    size = int(info.get("size") or 0) if info else 0
                    if size > first_import_max_mb * _MB:
                        got = _windowed_start(client, host, run_id, sid, mirror, size, int(tail_mb * _MB), left_bytes or 262144)
                        if got:
                            left_bytes = max(0, left_bytes - got)
                            skipped = mirror.base / float(_MB)
                            divider_pending = ("earlier:%s" % sid, "Earlier history stays on the server (%d MB)." % max(1, int(round(skipped))))
                res = {"added": 0, "eof": False, "prefix_ok": True, "remote_size": mirror.size()}
                if left_bytes > 0 and _mono() < deadline:
                    res = sync_mirror(client, host, run_id, sid, mirror, max(0.0, deadline - _mono()), left_bytes)
                    left_bytes = max(0, left_bytes - res["added"])
                if not res["prefix_ok"]:
                    n = _version_of(mirror.path) + 1
                    newpath = _v_path(mirror.path, n)
                    mirror = Mirror(newpath, base=0)
                    mirror.reset(0)
                    cur["mirror"] = newpath
                    cur["converted"] = -1
                    d = _divider(msgs, "rewritten:%s:%d" % (sid, n), "The server rewrote this run's history; Orbit is reading it again from the start.")
                    if d:
                        msgs.append(d)
                        rows.append(d)
                    if left_bytes > 0 and _mono() < deadline:
                        res = sync_mirror(client, host, run_id, sid, mirror, max(0.0, deadline - _mono()), left_bytes)
                        left_bytes = max(0, left_bytes - res["added"])
                cur["remote"] = int(res.get("remote_size") or mirror.size())
            except Exception as e:                   # TransportError / RunnerError: keep what we have and report it
                if type(e).__name__ not in ("TransportError", "RunnerError"):
                    raise
                if type(e).__name__ == "RunnerError" and getattr(e, "code", "") == "not_found":
                    cur["remote"] = mirror.size()    # Claude never wrote a transcript (stopped before its first turn): nothing to mirror
                else:
                    err = "%s: %s" % (type(e).__name__, e)
        cur["mirror"] = mirror.path
        cur["base"] = mirror.base
        cur["bytes"] = mirror.size()
        cur["hash"] = mirror.tail_hash()
        mirror_total += mirror.size()
        remote_total += max(int(cur.get("remote") or 0), mirror.size())
        if mirror.base:
            partial = True

        if mirror.size() > 0 and os.path.exists(mirror.path) and cur.get("converted") != mirror.size():
            try:
                conv = convert(mirror.path)
            except Exception as e:
                err = err or "convert: %s" % e
                conv = None
            if conv is not None:
                c_cwd = cwd
                if isinstance(conv, tuple):
                    if len(conv) > 2 and conv[2]:
                        c_cwd = c_cwd or conv[2]
                    conv = conv[0]
                if reason == "reseed" and prev_session_seen:
                    d = _divider(msgs, "reseed:%s" % sid, "The run continued in a fresh session because its earlier context filled up.")
                    if d:
                        msgs.append(d)
                        rows.append(d)
                if divider_pending:
                    d = _divider(msgs, *divider_pending)
                    if d:
                        # the divider belongs before the history that follows it
                        msgs.append(d)
                        rows.append(d)
                before = set(id(m) for m in msgs)
                msgs, n_new = merge_converted(msgs, conv or [], {"session": sid, "cwd": c_cwd})
                appended += n_new
                rows.extend(r for r in msgs if id(r) not in before and r.get("role") == "notice")
                cur["converted"] = mirror.size()
        if mirror.size() > 0:
            prev_session_seen = True

    if notices:
        nr = notice_rows(notices, msgs)
        msgs.extend(nr)
        rows.extend(nr)
    out = {"messages": msgs, "appended": appended,
           "import": {"mirror_bytes": mirror_total, "remote_bytes": remote_total, "catching_up": mirror_total < remote_total, "partial": partial},
           "rows": rows}
    if err:
        out["error"] = err
    return out


# ---- digest and notification sentences ------------------------------------------------------------------------------

_FAIL_WHY = {"oom": "it ran out of memory", "disk_full": "the disk filled up", "crash_loop": "Claude kept crashing",
             "launch_failed": "it could not start", "context_exhausted": "its context ran out",
             "unsupported_node": "the server cannot run Claude", "supervisor_bug": "Orbit's helper on the server hit a bug",
             "self_reported_failure": "the run reported that it could not finish", "never_started": "it never started"}
_FLAG_TEXT = {"stalled": "The run seems stuck.", "no_report": "The run finished without writing a report.",
              "disk_low": "The disk is nearly full on {host}.", "login_expires_soon": "Claude's sign-in on {host} expires soon.",
              "successor_failed": "The run could not queue its next job on {host}.", "limit_high": "Usage is running high.",
              "api_trouble": "Claude's service is having trouble.", "budget_80": "The run has used 80% of its budget.",
              "context_high": "The run's context is filling up.", "clock_skew": "The clocks of this Mac and {host} differ a lot.",
              "blocked": "The run is blocked and needs you.", "question": "The run has a question for you.",
              "ending_soon": "This run is about to run out of time.", "spend_alert": "Spending passed your alert."}


def _host_name(rec, event) -> str:
    rec = rec if isinstance(rec, dict) else {}
    event = event if isinstance(event, dict) else {}
    h = event.get("host_label") or event.get("host") or rec.get("host_label") or rec.get("host")
    if isinstance(h, dict):
        h = h.get("label") or h.get("id")
    h = h or rec.get("host_id")
    return _clean(h, 60) or "the server"


def digest_text(rec, event) -> str:
    """Plain sentences for the digest and notifications (the strings table of 8.6); never contains task or report text.
    The only run-authored words that can appear are the supervisor's own summary of a finished run (cut at 200 characters,
    sanitised and redacted)."""
    event = event if isinstance(event, dict) else {}
    rec = rec if isinstance(rec, dict) else {}
    kind = str(event.get("kind") or "")
    host = _host_name(rec, event)
    try:
        count = int(event.get("count") or 1)
    except (TypeError, ValueError):
        count = 1
    if kind == "started":
        s = "Started on %s." % host
    elif kind == "running":
        s = "Working on %s." % host
    elif kind == "resumed":
        s = "Working again on %s." % host
    elif kind == "needs_you":
        flag = str(event.get("flag") or "")
        tool = _clean(event.get("tool"), 60)
        if count > 1:
            s = "%d more things need you on %s." % (count, host)
        elif flag in ("question", "blocked"):
            s = _FLAG_TEXT[flag]
        elif tool:
            s = "%s needs your OK on %s." % (tool, host)
        else:
            s = "The run needs you on %s." % host
    elif kind == "finished":
        summ = _clean(event.get("summary"), 200)
        s = "Finished on %s." % host if not summ else "Finished on %s: %s" % (host, summ)
    elif kind == "failed":
        why = _FAIL_WHY.get(str(event.get("exit_reason") or ""))
        s = "Failed on %s: %s." % (host, why) if why else "Failed on %s." % host
    elif kind == "stopped":
        s = "Stopped on %s." % host
    elif kind == "expired":
        s = "Time ran out before the run finished on %s." % host
    elif kind == "lost":
        s = "Lost. %s has no record of this run." % host
    elif kind == "needs_login":
        s = "Claude isn't signed in on %s any more. The run is waiting." % host
    elif kind == "limit":
        at = _hhmm(event.get("wait_until") or event.get("resets_at"))
        s = "Waiting for usage to reset%s." % (" until %s" % at if at else "")
    elif kind == "restart":
        s = "The run restarted on %s." % host
    elif kind == "ending_soon":
        left = event.get("left_s")
        s = ("This run ends in about %d minutes." % max(1, int(round(float(left) / 60.0)))) if isinstance(left, (int, float)) and not isinstance(left, bool) \
            else "This run ends soon."
    elif kind == "spend_alert":
        s = "Spending passed your alert (estimated at list price)."
    elif kind == "unreachable":
        s = "Can't reach %s. The run is probably still working." % host
    elif kind == "reachable":
        s = "Reconnected to %s." % host
    elif kind == "flag":
        s = _FLAG_TEXT.get(str(event.get("flag") or ""), "The run needs a look.").replace("{host}", host)
    elif kind == "child":
        s = "A sub-run %s." % ("finished" if event.get("state") in _TERMINAL_STATES else "started")
    elif kind == "extended":
        s = "Time extended."
    elif kind == "mode_changed":
        mode = _clean(event.get("mode"), 30)
        s = "Permission mode changed%s." % (" to %s" % mode if mode else "")
    elif kind == "note_delivered":
        s = "Your message reached the run."
    elif kind == "report":
        s = "The run wrote a report."
    else:
        s = "Update from %s." % host
    return _clean(s, 400)
