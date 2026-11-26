"""The adapter the MCP door calls: the Backend interface of docs/UNATTENDED.md 7.7 implemented on top of `runs.Runs` and
`run_policy`. Every method returns plain dicts and lists; every text a model wrote is under a key named `*_authored`
(`report_authored`, `progress_authored`, `last_line_authored`), the only thing the bridge passes through `run_text.quote_block`.

`client` is the app id (`c_` + 8 hex). Wiring (W3): `_ScienceBackend` delegates the names of RUN_BACKEND_METHODS to a
`RunBackend`; `Runs.add_listener(RunBackend.on_event)`; `run_pointer` is the bridge method `on_event` calls.

Only the public `Runs` API of 5.4.3 is used (hosts, start, get, list, tail, report, files, note, stop, interrupt, extend,
stop_all, sync_run, sync_host, settings); tests drive it with a fake of that surface.
"""
from __future__ import annotations

import hashlib
import logging
import re
import secrets
import time
from typing import Callable, Dict, List, Optional, Tuple

import run_policy
import run_text
import runs

log = logging.getLogger(__name__)

# The methods `_ScienceBackend` delegates (7.7). The spec text says "thirteen"; its list has fourteen names, all of them here.
RUN_BACKEND_METHODS = ("run_hosts", "run_start", "run_list", "run_get", "run_read", "run_events", "run_send", "run_stop", "run_extend",
                       "run_stop_all", "run_sync", "run_counts", "run_paused", "run_login")

# Runs listener event kinds (5.6.4) -> per-app event kinds (7.5). `finished` also yields `report` when the final sync completes.
EVENT_MAP = {"started": "started", "running": "running", "needs_you": "needs_you", "needs_login": "needs_you", "resumed": "resumed",
             "finished": "done", "failed": "failed", "lost": "failed", "stopped": "stopped", "expired": "expired",
             "unreachable": "unreachable", "reachable": "reachable", "flag": "flag", "child": "child", "extended": "extended",
             "note_delivered": "note_delivered", "report": "report"}

# What the per-app event says: Orbit-authored sentences, never the event's own text (which a run may have influenced).
EVENT_TEXT = {
    "started": "The run started on the host.", "running": "The run is working.", "resumed": "The run carries on.",
    "needs_you": "A tool permission prompt is waiting for the person.", "done": "The run finished.", "report": "The final report is ready.",
    "failed": "The run failed.", "stopped": "The run was stopped.", "expired": "The run ran out of time.",
    "unreachable": "Orbit cannot reach the host; the run may still be going.", "reachable": "Orbit can reach the host again.",
    "flag": "The runner flagged something unusual; the person has been told.", "child": "The run started a sub-run.",
    "extended": "The run's time was extended.", "note_delivered": "A note reached the run.",
}
# kinds that put one pointer line into the app's thread (when the run was started with one)
POINTER_PHRASE = {"done": "finished: done", "failed": "finished: failed", "stopped": "stopped", "expired": "ran out of time",
                  "needs_you": "needs the person"}
AUDIT_FOR_KIND = {"started": "started", "done": "finished", "failed": "finished", "stopped": "finished", "expired": "finished", "flag": "flag", "child": "spawn_child"}
TERMINAL = tuple(runs.TERMINAL_STATES) if hasattr(runs, "TERMINAL_STATES") else ("completed", "failed", "stopped", "expired", "lost")


class BackendError(Exception):
    """A start or control call failed; `message` is a plain sentence, `code` the runs error code when there was one."""

    def __init__(self, message: str, code: str = ""):
        super().__init__(message)
        self.message = message
        self.code = code


run_id_for = run_policy.run_id_for        # `"r_" + sha256("<client>:<key>").hexdigest()[:8]` (section 1, row 30; 7.7)
op_id_for = run_policy.op_id_for          # `"o_" + sha256(...)[:10]`; namespaces "" (start), "send" and "extend" (7.7)


def _tool_word(x) -> str:
    return re.sub(r"[^A-Za-z0-9_.:-]", "", str(x or ""))[:40]


class RunBackend:
    """Implements the Backend interface (7.7) on `runs.Runs` and `run_policy.Policy`."""

    def __init__(self, runs_obj: "runs.Runs", policy: "run_policy.Policy", *, run_pointer: Optional[Callable] = None, now: Callable = time.time):
        self.runs = runs_obj
        self.policy = policy
        self.run_pointer = run_pointer
        self.now = now

    # ---- reading the ledger through the frozen interface ---------------------------------------------------------------------
    def _cards(self) -> List[dict]:
        try:
            return list((self.runs.list(filter="all") or {}).get("runs") or [])
        except Exception as e:
            # an empty list is the safe answer for a read, but it must not hide that the ledger could not be read
            log.warning("run ledger could not be read: %s: %s", type(e).__name__, e)
            return []

    def _card(self, run_id: str) -> Optional[dict]:
        for c in self._cards():
            if c.get("id") == run_id:
                return c
        return None

    def _view(self, run_id: str) -> Optional[dict]:
        try:
            return self.runs.get(run_id)
        except Exception:
            return None

    def _owned(self, client: str, run_id: str) -> bool:
        return bool(client) and isinstance(run_id, str) and self.policy.owner(run_id) == client

    def _state_of(self, card: dict) -> str:
        disp = card.get("display") or {}
        return run_policy.agent_state(card, overlay_offline=disp.get("key") == "offline")

    @staticmethod
    def _hosts_by_id(hosts: list) -> dict:
        return {h.get("id"): h for h in hosts}

    def _login_of(self, h: dict) -> dict:
        d = h.get("doctor") or {}
        at = float(d.get("checked_at") or 0)
        status = next((c.get("status") for c in d.get("checks") or [] if c.get("id") == "login"), None)
        if h.get("state") == "needs_login" or d.get("state") == "needs_login" or status == "fail":
            return {"logged_in": False, "checked_at": at}
        if status == "ok":
            return {"logged_in": True, "checked_at": at}
        return {"logged_in": None, "checked_at": at}

    # ---- the interface -----------------------------------------------------------------------------------------------------
    def run_hosts(self, client) -> dict:
        """{"hosts": [{"id","label","kind","shared_account","login": {"logged_in": bool|None, "checked_at": float},
        "write_roots","max_hours","modes_allowed","bypass_ok","gpu","grant_ok","rules_text","active","limit"}], "mac_availability": str}
        All hosts are returned (the bridge narrows them to the app's `run_hosts`); `client` may be None (the registry for validation).
        Extra keys: per host `enabled`, `confirm_every_run`, `state`; at the top `global_limit`."""
        settings = {}
        try:
            settings = self.runs.settings() or {}
        except Exception:
            pass
        out = []
        for h in self.runs.hosts() or []:
            lim = h.get("limits") or {}
            out.append({
                "id": h["id"], "label": h.get("label") or h["id"], "kind": h.get("kind") or "", "shared_account": bool(h.get("shared_account")),
                "login": self._login_of(h), "write_roots": list(h.get("write_roots") or []),
                "max_hours": int(lim.get("max_hours") or run_policy.HARD["hours"]), "modes_allowed": list(h.get("modes_allowed") or run_text.MODES),
                "bypass_ok": bool(h.get("bypass_ok")), "gpu": h.get("gpu") or "never", "grant_ok": h.get("grant_ok") is not False,
                "rules_text": h.get("rules_text") or "", "active": int(h.get("active") or 0), "limit": int(h.get("limit") or lim.get("max_active") or 2),
                "enabled": h.get("state") != "disabled", "confirm_every_run": bool(h.get("confirm_every_run")), "state": h.get("state") or ""})
        return {"hosts": out, "mac_availability": settings.get("server_runs_mac_availability") or "sometimes_off",
                "global_limit": int(settings.get("server_runs_max_total") or run_policy.HARD["global_concurrent"])}

    def run_start(self, client, spec, approval) -> dict:
        """-> {"id","state","local_sid"}. spec: the normalised start (host, folder, task, hours, mode, cost, model, name, origin,
        follow_up_of, parent_run, allow_children, gpu, thread, notify, key). approval: {"by": "person"|"grant", "grant": id|None,
        "via": str, "chosen": {"permission_mode","hours","max_cost_usd","allow_children","gpu","prompts"}}. Maps to a StartSpec
        exactly as 7.7 says and calls `Runs.start`."""
        chosen = approval.get("chosen") or {}
        key = spec["key"]
        run_id, op_id = run_id_for(client, key), op_id_for(client, key)
        perm = chosen.get("permission_mode") or spec.get("mode") or "acceptEdits"
        hours = int(chosen.get("hours") or spec["hours"])
        cost = chosen.get("max_cost_usd") or spec.get("cost")
        kids = int(chosen.get("allow_children") if chosen.get("allow_children") is not None else spec.get("allow_children") or 0)
        gpu = bool(chosen.get("gpu"))
        prompts = chosen.get("prompts") or {"kind": "never_ask", "minutes": 0}
        notify = spec.get("notify") or "always"
        settings = {}
        try:
            settings = self.runs.settings() or {}
        except Exception:
            pass
        on = notify != "never"
        start = {
            "op_id": op_id, "title": spec.get("name") or "", "tags": [], "host": spec["host"], "cwd": spec["folder"], "create_cwd": False,
            "task": spec["task"], "goal_line": "", "mode": "finish", "duration_s": hours * 3600, "start_in_s": 0,
            "permission": perm, "bypass_confirmed": perm == "bypassPermissions", "prompts": {"kind": prompts.get("kind", "never_ask"), "minutes": int(prompts.get("minutes") or 0)},
            "plan_first": False, "model": spec.get("model") or "", "effort": "",
            "limits": {"max_turns": 200, "max_cost_usd": cost, "spend_alert_usd": 0, "never_allow": [], "spawn_budget": kids, "on_usage_limit": "wait"},
            "alerts": {"mac": on, "phone": on, "server": bool(on and settings.get("server_runs_alert_server"))},
            "resources": {"preset": "normal", "cpus": None, "mem_gb": None, "gpu": 1 if gpu else 0, "gpu_confirmed": gpu},
            "schedule": {"every_s": None, "prompt": "", "max_fires": None, "catch_up": "skip"},
            "extra_instructions": "", "add_dirs": [], "resume": {"session_id": "", "import_from": "", "from_chat": ""},
            "follow_up_of": spec.get("follow_up_of") or "", "parent_run": spec.get("parent_run") or "", "template": "", "run_id": run_id}
        meta = self.policy.run_meta(run_id) or {}
        origin = {"kind": "app", "app": spec.get("app") or meta.get("app") or "", "client": client,
                  "chat_sid": "", "thread": spec.get("thread") or "", "reply": "thread" if spec.get("thread") else "none", "client_key": key,
                  "approved_by": "you" if approval.get("by") == "person" else "grant", "approved_at": self.now(), "grant": approval.get("grant") or "",
                  "via": approval.get("via") or "", "job": spec.get("job") or "", "label": spec.get("origin") or "", "notify": notify}
        old = self._view(run_id)                                         # `Runs.start` answers an existing run id with that run, whatever this call asked for
        if old is not None and old.get("task") is not None and str(old["task"]).strip() != str(spec.get("task") or "").strip():
            raise BackendError("a run with this id already exists for different work; use a new idempotency_key", "conflict")
        try:
            r = self.runs.start(start, origin)
        except Exception as e:
            raise BackendError(getattr(e, "message", None) or str(e) or type(e).__name__, getattr(e, "code", ""))
        rid = r.get("id") or run_id
        self.policy.set_run_meta(rid, client=client, started_at=self.now(), local_sid=r.get("local_sid") or "", state="starting")
        return {"id": rid, "state": r.get("state") or "launching", "local_sid": r.get("local_sid") or ""}

    def run_list(self, client, state="active", origin=None, unseen=False, limit=15) -> list:
        """[RunLine] = {"id","name","state","host","left_s","last_line_authored","unseen"}"""
        mine = set(self.policy.runs_of(client))
        rows = []
        for c in self._cards():
            if c.get("id") not in mine:
                continue
            meta = self.policy.run_meta(c["id"]) or {}
            if origin is not None and meta.get("origin") != origin:
                continue
            ledger = c.get("state") or ""
            terminal = ledger in TERMINAL
            seen = self.policy.is_seen(c["id"])
            if unseen and not (terminal and not seen):
                continue
            if state == "active" and terminal or state == "finished" and not terminal:
                continue
            rows.append({"id": c["id"], "name": meta.get("name") or c.get("title") or "", "state": self._state_of(c),
                         "host": (c.get("host") or {}).get("id") or meta.get("host") or "", "left_s": c.get("left_s"),
                         "last_line_authored": c.get("last_text") or "", "unseen": bool(terminal and not seen), "created": meta.get("created") or 0})
        rows.sort(key=lambda r: -r["created"])
        for r in rows:
            r.pop("created")
        return rows[:max(1, int(limit))]

    def run_get(self, client, run_id) -> Optional[dict]:
        """RunView, or None for a missing id AND for another app's id (no existence oracle)."""
        if not self._owned(client, run_id):
            return None
        v = self._view(run_id)
        if not v:
            return None
        v = dict(v)
        v["agent_state"] = self._state_of(v)
        return v

    def run_read(self, client, run_id, what="progress", cursor="", max_chars=8000) -> dict:
        """-> {"state","facts": {...supervisor facts...},"authored": str,"files": [..],"next": str,"stale_s": float,"report_more": {"chars","cursor"}|None}.
        `report_more` is only for what="report": the report is cut at max_chars from the offset `cursor`, and this says how much is left and where to go on."""
        v = self.run_get(client, run_id)
        if v is None:
            raise BackendError("no such run", "not_found")
        meta = self.policy.run_meta(run_id) or {}
        st = v["agent_state"]
        started, ended = v.get("started_at") or 0, v.get("finished_at") or 0
        facts = {"name": meta.get("name") or v.get("title") or "", "host": (v.get("host") or {}).get("id") or "", "state": st, "ledger_state": v.get("state"),
                 "mode": v.get("permission") or "", "left_s": v.get("left_s"), "cost_usd": v.get("cost_usd"), "turns": v.get("turns"),
                 "started_at": started, "finished_at": ended, "wall_s": (ended - started) if started and ended else None,
                 "needs_you": [_tool_word(n.get("tool")) for n in v.get("needs_you") or [] if isinstance(n, dict)],
                 "terminal": (v.get("state") or "") in TERMINAL}
        authored, files, nxt, more = "", [], "", None
        try:
            if what == "report":
                rep = self.runs.report(run_id) or {}
                authored = rep.get("report_md") or rep.get("last_text") or rep.get("summary") or ""
                try:                                          # for a report the cursor is a character offset into the whole text
                    roff = max(0, int(cursor)) if str(cursor or "").strip() else 0
                except ValueError:
                    roff = 0
                end = roff + max(500, int(max_chars))
                if end < len(authored):
                    more = {"chars": len(authored) - end, "cursor": str(end)}
                authored = authored[roff:end]
                files = [a.get("path") if isinstance(a, dict) else str(a) for a in rep.get("artifacts") or []]
                facts["report_source"] = rep.get("report_source") or ""
                facts["report_ready"] = bool(authored) and facts["terminal"]
            else:
                off = None
                try:
                    off = int(cursor) if str(cursor or "").strip() else None
                except ValueError:
                    off = None
                t = self.runs.tail(run_id, from_off=off, max_lines=60 if what == "progress" else 200) or {}
                lines = [ln for ln in t.get("lines") or []]
                if what == "transcript":
                    lines = [ln for ln in lines if ln.get("kind") == "text"]
                authored = "\n".join(str(ln.get("text") or "") for ln in lines[-40:])
                nxt = str(t.get("next") or "")
                if what == "progress":
                    files = [str(p) for p in (self.runs.files(run_id) or [])][-30:]
        except Exception:
            authored = authored or ""
        seen_at = v.get("last_seen_at") or 0
        stale = max(0.0, self.now() - seen_at) if seen_at and not facts["terminal"] else 0.0
        return {"state": st, "facts": facts, "authored": authored if what == "report" else authored[:max(500, int(max_chars))], "files": files[:60], "next": nxt, "stale_s": stale,
                "report_more": more}

    def run_events(self, client, since) -> tuple:
        """-> (events: list, cursor: str)"""
        return self.policy.events.since(client, since)

    def run_send(self, client, run_id, text, key, app_name: str = "") -> dict:
        """-> {"ok": True, "seq": n}; calls `Runs.note(run_id, text, op_id=..., from_="app:<client id>", kind="note", app_name=...)`."""
        if not self._owned(client, run_id):
            raise BackendError("no such run", "not_found")
        meta = self.policy.run_meta(run_id) or {}
        op = op_id_for(client, key, "send") if key else "o_" + secrets.token_hex(5)
        try:
            r = self.runs.note(run_id, text, op_id=op, from_="app:" + client, kind="note", app_name=app_name or meta.get("app") or "an app")
        except Exception as e:
            raise BackendError(getattr(e, "message", None) or str(e), getattr(e, "code", ""))
        return {"ok": True, "seq": int((r or {}).get("seq") or 0)}

    def run_stop(self, client, run_id, action, reason) -> dict:
        """-> {"state": str}; action "stop" or "interrupt"; always allowed, needs no yes."""
        if not self._owned(client, run_id):
            raise BackendError("no such run", "not_found")
        try:
            if action == "interrupt":              # a stable op id (per run, per 30 s): a repeat gets the stored reply and `Runs` journals nothing new
                self.runs.interrupt(run_id, op_id=op_id_for(client, "%s:%d" % (run_id, int(self.now() // 30)), "interrupt"), by="app:" + client)
            else:                                  # one stop per run: stopping twice is harmless
                self.runs.stop(run_id, how="finish", op_id=op_id_for(client, run_id, "stop"), by="app:" + client)
        except Exception as e:
            raise BackendError(getattr(e, "message", None) or str(e), getattr(e, "code", ""))
        c = self._card(run_id)
        return {"state": self._state_of(c) if c else "stopped"}

    def run_extend(self, client, run_id, hours, key) -> dict:
        """-> {"ends_at": float}"""
        if not self._owned(client, run_id):
            raise BackendError("no such run", "not_found")
        c = self._card(run_id) or {}
        try:
            self.runs.extend(run_id, by_s=int(hours) * 3600, op_id=op_id_for(client, key, "extend"), by="app:" + client)
        except Exception as e:
            raise BackendError(getattr(e, "message", None) or str(e), getattr(e, "code", ""))
        base = c.get("ends_at") or (self.now() + (c.get("left_s") or 0))
        return {"ends_at": float(base) + int(hours) * 3600}

    def run_stop_all(self, reason) -> dict:
        """-> {"stopped": n}; calls `Runs.stop_all` (the single kill switch)."""
        r = self.runs.stop_all(why=reason or "")
        return {"stopped": int((r or {}).get("stopped") or 0)}

    def run_sync(self, run_id=None, budget_s=6) -> dict:
        """-> {"stale_s": float}"""
        try:
            if run_id:
                self.runs.sync_run(run_id, budget_s=budget_s)
            else:
                hosts = sorted({(c.get("host") or {}).get("id") for c in self._cards() if c.get("state") not in TERMINAL} - {None, ""})
                for h in hosts:
                    self.runs.sync_host(h, budget_s=budget_s)
        except Exception:
            pass
        stale = 0.0
        for c in self._cards():
            if c.get("state") in TERMINAL or (run_id and c.get("id") != run_id):
                continue
            seen = c.get("last_seen_at") or 0
            if seen:
                stale = max(stale, self.now() - seen)
        return {"stale_s": stale}

    def run_counts(self, client=None, host=None) -> dict:
        """-> {"app": n, "host": n, "global": n}: all three use the non-terminal definition of 5.2.3; "app" also adds the app's open
        approval cards."""
        mine = set(self.policy.runs_of(client)) if client else set()
        app = host_n = glob = 0
        for c in self._cards():
            if c.get("state") in TERMINAL:
                continue
            glob += 1
            if host and (c.get("host") or {}).get("id") == host:
                host_n += 1
            if c.get("id") in mine:
                app += 1
        if client:
            app += self.policy.open_cards(client)
        return {"app": app, "host": host_n, "global": glob}

    def run_paused(self) -> bool:
        """The kill switch."""
        ks = getattr(self.runs, "kill_switch", None)
        if callable(ks):
            ks = ks()
        if isinstance(ks, dict):
            return bool(ks.get("on"))
        if ks is not None:
            return bool(ks)
        return bool(((self.runs.list(filter="active") or {}).get("kill_switch") or {}).get("on"))

    def run_login(self, host_id) -> dict:
        """-> {"logged_in": bool|None, "checked_at": float}"""
        for h in self.runs.hosts() or []:
            if h.get("id") == host_id:
                return self._login_of(h)
        return {"logged_in": None, "checked_at": 0.0}

    def on_event(self, event: dict) -> None:
        """Registered with `Runs.add_listener`: maps Runs event kinds (EVENT_MAP) to per-app events, appends them to the owning app's
        list, writes the matching audit line (`finished`, `flag`, `spawn_child`) and calls `run_pointer(client_id, thread, text)`."""
        if not isinstance(event, dict):
            return
        run = event.get("run")
        meta = self.policy.run_meta(run) if isinstance(run, str) else None
        if not meta or not meta.get("client"):
            return                                                       # a run the person started themselves: no app hears about it
        kind = EVENT_MAP.get(event.get("kind"))
        if kind is None:
            return
        client = meta["client"]
        text = EVENT_TEXT.get(kind, "")
        if event.get("kind") == "needs_login":
            text = "Claude is signed out on the host; the person has to sign in there."
        elif kind == "needs_you":
            v = self._view(run) or {}
            tools = [_tool_word(n.get("tool")) for n in v.get("needs_you") or [] if isinstance(n, dict) and n.get("tool")]
            if tools:
                text = "A tool permission prompt is waiting for the person (%s)." % tools[0]
        led = event.get("state") or ""
        st = run_policy.agent_state({"state": led}) if led else ""
        if kind in ("done", "failed", "stopped", "expired"):
            st = kind
        self.policy.events.add(client, run, kind, st, text)
        if kind in ("done", "failed", "stopped", "expired"):
            self.policy.set_run_meta(run, state=kind, ended_at=self.now())
        ev = AUDIT_FOR_KIND.get(kind)
        if ev:
            self.policy.audit.append(ev, client=client, app=meta.get("app"), run=run, job=meta.get("job"), host=meta.get("host"), via="supervisor",
                                     detail={"kind": kind, "state": st})
        phrase = POINTER_PHRASE.get(kind)
        if phrase and meta.get("thread") and self.run_pointer:
            try:
                self.run_pointer(client, meta["thread"], "[Orbit run %s %s. Read it with orbit_run_read.]" % (run, phrase))
            except Exception:
                pass
