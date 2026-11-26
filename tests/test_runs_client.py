"""RC-*: runs_client (docs/UNATTENDED.md 5.4.2 and 12.2).

No ssh, no network, no model. The ssh transport is driven through injected `runner`/`master_alive`/`reset` hooks; its scripts are run
with a local `bash -s` against a tmp home that holds a tiny stand-in for the runner. The real `bin/orbit-runner` is used only by the
tests marked live, which skip when it is missing or cannot answer `version`.
"""
import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
import threading
import time

import pytest

import runs_client as RC
from runs_client import (ARG_RE, LocalTransport, Reply, RunnerClient, RunnerError, SshTransport, Transport, TransportError,
                         canonical_json)

HERE = os.path.dirname(os.path.abspath(__file__))
REAL_RUNNER = os.path.join(os.path.dirname(HERE), "bin", "orbit-runner")
RID = "r_9f3a07c1"
RID2 = "r_2c8d1e0a"

ECHO_RUNNER = r'''
import json, os, sys
data = sys.stdin.buffer.read()
print(json.dumps({"ok": True, "v": 1, "now": 1.5, "host": "h",
                  "data": {"argv": sys.argv[1:], "stdin_hex": data.hex(), "home": os.environ.get("ORBIT_HOME", "")}}))
'''


def ok(data=None, **extra):
    env = {"ok": True, "v": 1, "now": 1795600000.0, "host": "login4", "data": data if data is not None else {}}
    env.update(extra)
    return Reply(0, json.dumps(env).encode(), "")


def err(code, rc=1, message="nope", retryable=False, hint="", data=None):
    env = {"ok": False, "v": 1, "now": 1795600000.0, "host": "login4",
           "error": {"code": code, "message": message, "retryable": retryable, "hint": hint}}
    if data is not None:
        env["data"] = data
    return Reply(rc, json.dumps(env).encode(), "")


class FakeTransport(Transport):
    """Scripted transport: `script` is a callable (args, stdin) -> Reply, or a list of Replies consumed in order."""

    def __init__(self, script=None):
        self.script = script
        self.calls = []
        self.puts = []
        self.resets = 0
        self.put_rc = 0
        self.put_err = ""

    def call(self, host, args, stdin=b"", timeout=30, retry=False):
        RC._check_args(args)                 # what every real transport enforces: TransportError("local") for free text in argv
        self.calls.append({"args": list(args), "stdin": stdin, "timeout": timeout, "retry": retry, "host": host})
        if callable(self.script):
            return self.script(list(args), stdin)
        return self.script.pop(0)

    def put(self, host, rel_path, data, mode=0o700, timeout=60):
        self.puts.append({"rel": rel_path, "data": data, "mode": mode, "host": host})
        return Reply(self.put_rc, b"", self.put_err)

    def reset(self, host):
        self.resets += 1

    def last(self):
        return self.calls[-1]


HOST = {"id": "cluster-a", "ssh": "example-host"}


def client(script=None, runner_path=None):
    ft = FakeTransport(script)
    return ft, RunnerClient(ft, runner_path or REAL_RUNNER)


# ---- RC-01 the ssh script builder ----------------------------------------------------------------------------------

def shells():
    out = []
    for p in ("/bin/sh", "/bin/bash", "/bin/tcsh", "/bin/csh", "/usr/bin/tcsh"):
        if os.path.exists(p) and p not in out:
            out.append(p)
    return out


@pytest.fixture
def stub_home(tmp_path):
    home = tmp_path / "orbit-home"
    (home / "bin").mkdir(parents=True)
    (home / "bin" / "orbit-runner").write_text(ECHO_RUNNER)
    return home


def run_script(script, shell="/bin/bash", env=None, timeout=60):
    """What the remote end does with the script: the login shell runs `bash -s` and ssh feeds the script on stdin."""
    e = dict(os.environ)
    e.update(env or {})
    return subprocess.run([shell, "-c", "bash -s"], input=script.encode(), capture_output=True, timeout=timeout, env=e)


def echo_host(stub_home, **kw):
    h = {"id": "cluster-a", "ssh": "example-host", "orbit_home": str(stub_home), "python": sys.executable}
    h.update(kw)
    return h


GOOD_ARGS = ["list", "--active", "--cursors", "-", "a.b_c:d/e=f,g+h-i", "r_9f3a07c1", "0", "--wait", "5"]


@pytest.mark.parametrize("shell", shells())
def test_rc01_script_runs_the_runner_with_exact_args_and_stdin(stub_home, shell):
    t = SshTransport()
    stdin = b'{"a": "it\'s $(touch pwned) `x` \\n"}\n\x00\xff binary \r\n'
    script = t.build_call_script(echo_host(stub_home), GOOD_ARGS, stdin)
    r = run_script(script, shell)
    assert r.returncode == 0, r.stderr
    d = json.loads(r.stdout)["data"]
    assert d["argv"] == GOOD_ARGS
    assert bytes.fromhex(d["stdin_hex"]) == stdin
    assert d["home"] == str(stub_home)


@pytest.mark.parametrize("shell", shells())
def test_rc01_no_stdin_means_dev_null_not_the_rest_of_the_script(stub_home, shell):
    t = SshTransport()
    script = t.build_call_script(echo_host(stub_home), ["version"], b"")
    assert "</dev/null" in script
    r = run_script(script, shell)
    assert r.returncode == 0, r.stderr
    d = json.loads(r.stdout)["data"]
    assert d["argv"] == ["version"] and d["stdin_hex"] == ""


def test_rc01_large_stdin_travels_inside_the_script(stub_home):
    t = SshTransport()
    payload = os.urandom(3 * 1024 * 1024)
    r = run_script(t.build_call_script(echo_host(stub_home), ["send", RID], payload), "/bin/bash", timeout=120)
    assert r.returncode == 0, r.stderr[:300]
    assert bytes.fromhex(json.loads(r.stdout)["data"]["stdin_hex"]) == payload


def test_rc01_orbit_home_forms(stub_home, tmp_path):
    t = SshTransport()
    # `~/.orbit` (the default) becomes $HOME/.orbit
    fake_home = tmp_path / "fake-home"
    (fake_home / ".orbit" / "bin").mkdir(parents=True)
    (fake_home / ".orbit" / "bin" / "orbit-runner").write_text(ECHO_RUNNER)
    for host in ({"ssh": "example-host", "python": sys.executable},
                 {"ssh": "example-host", "python": sys.executable, "orbit_home": "~/.orbit"}):
        s = t.build_call_script(host, ["version"], b"")
        assert 'ORBIT_HOME="$HOME/.orbit"' in s
        r = run_script(s, env={"HOME": str(fake_home)})
        assert json.loads(r.stdout)["data"]["home"] == str(fake_home / ".orbit")
    # `~/x/y` and an absolute path
    assert 'ORBIT_HOME="$HOME/x/y"' in t.build_call_script({"ssh": "h", "orbit_home": "~/x/y"}, ["version"])
    assert 'ORBIT_HOME="/shared/example/projectfolder/.orbit"' in t.build_call_script(
        {"ssh": "h", "orbit_home": "/shared/example/projectfolder/.orbit"}, ["version"])
    r = run_script(t.build_call_script(echo_host(stub_home), ["version"]))
    assert json.loads(r.stdout)["data"]["home"] == str(stub_home)


@pytest.mark.parametrize("bad_home", ["relative/dir", "~user/x", "/a/../b", "/a b", "/a;b", "/a$(x)", '/a"b', "/a`b`", "~/a/../b", "/a\nb"])
def test_rc01_hostile_orbit_home_is_refused(bad_home):
    with pytest.raises(TransportError) as ei:
        SshTransport().build_call_script({"ssh": "h", "orbit_home": bad_home}, ["version"])
    assert ei.value.kind == "local"


@pytest.mark.parametrize("bad_py", ["py thon", "python3;x", "$(x)", "-c", "a\nb", "`x`", "py'x"])
def test_rc01_hostile_python_is_refused(bad_py):
    with pytest.raises(TransportError):
        SshTransport().build_call_script({"ssh": "h", "python": bad_py}, ["version"])


def test_rc01_python_override_is_used(stub_home):
    s = SshTransport().build_call_script(echo_host(stub_home, python="/opt/example/bin/python3.9"), ["version"])
    assert 'PY="/opt/example/bin/python3.9"' in s


HOSTILE = ["a b", "a;b", "$(touch pwned)", "`touch pwned`", "a'b", 'a"b', "a|b", "a&b", "a>b", "a<b", "a\nb", "a\rb", "", "~", "*", "a*b",
           "a\\b", "ä", "{a,b}", "a(b)", "a#b", "a!b", "a\x00b", "$HOME", "--x=$(y)", "a\tb", " ", "a%b", "a@b", "a?b", "a[b]"]


@pytest.mark.parametrize("bad", HOSTILE)
def test_rc01_hostile_argument_never_reaches_a_script(bad, tmp_path):
    t = SshTransport(runner=lambda *a: pytest.fail("a script was sent"), master_alive=lambda a: True)
    with pytest.raises(TransportError) as ei:
        t.build_call_script({"ssh": "h"}, ["list", bad])
    assert ei.value.kind == "local" and not ei.value.retryable
    with pytest.raises(TransportError):
        t.call({"ssh": "h"}, ["list", bad])
    assert not (tmp_path / "pwned").exists()


@pytest.mark.parametrize("shell", shells())
def test_rc01_every_allowed_character_survives_every_shell(stub_home, shell):
    allowed = "AZaz09._:/=,+-"
    t = SshTransport()
    s = t.build_call_script(echo_host(stub_home), ["x", allowed, "-" + allowed, "=" + allowed], b"")
    r = run_script(s, shell)
    assert json.loads(r.stdout)["data"]["argv"] == ["x", allowed, "-" + allowed, "=" + allowed]


def test_rc01_ssh_argv_carries_no_payload_and_no_forwarding(stub_home):
    seen = {}

    def runner(argv, data, timeout):
        seen["argv"], seen["data"] = argv, data
        return 0, b'{"ok":true,"data":{}}', ""

    t = SshTransport(runner=runner, master_alive=lambda a: True)
    secret = "sk-an" "t-oat01-NOT-A-REAL-TOKEN-0123456789"
    t.call({"ssh": "example-host"}, ["secret", "set", "oauth_token"], secret.encode())
    argv = seen["argv"]
    assert argv[0] == "ssh" and argv[-2:] == ["example-host", "bash -s"]
    assert "ForwardAgent=no" in argv and "-R" not in argv and "-A" not in argv and "-L" not in argv
    assert not any(secret in a or base64.b64encode(secret.encode()).decode() in a for a in argv)
    assert base64.b64encode(secret.encode()).decode().encode() in seen["data"]
    assert secret.encode() not in seen["data"]


def test_rc01_alias_must_be_a_plain_host_name():
    t = SshTransport(runner=lambda *a: pytest.fail("sent"), master_alive=lambda a: True)
    for bad in (None, "", "-oProxyCommand=x", "a b", "a;b"):
        with pytest.raises(TransportError):
            t.call({"ssh": bad}, ["version"])


# ---- RC-02 the local transport ------------------------------------------------------------------------------------

@pytest.fixture
def echo_runner_file(tmp_path):
    p = tmp_path / "echo-runner.py"
    p.write_text(ECHO_RUNNER)
    return str(p)


def test_rc02_local_transport_runs_the_runner_with_home_and_env(tmp_path, echo_runner_file, monkeypatch):
    monkeypatch.setenv("ORBIT_RUN_ID", "r_00000000")
    home = tmp_path / "homes" / "a"
    lt = LocalTransport({"cluster-a": str(home)}, echo_runner_file, env={"SOME_FLAG": "1"})
    r = lt.call(HOST, ["version", "--x=1"], b"hello")
    assert r.rc == 0
    d = json.loads(r.out)["data"]
    assert d["argv"] == ["version", "--x=1"] and bytes.fromhex(d["stdin_hex"]) == b"hello" and d["home"] == str(home)
    assert home.is_dir() and oct(home.stat().st_mode & 0o777) == "0o700"


def test_rc02_local_transport_does_not_leak_a_runs_own_variable(tmp_path, monkeypatch):
    p = tmp_path / "env-runner.py"
    p.write_text('import json,os\nprint(json.dumps({"ok":True,"data":{"run":os.environ.get("ORBIT_RUN_ID")}}))\n')
    monkeypatch.setenv("ORBIT_RUN_ID", "r_00000000")
    lt = LocalTransport(lambda hid: str(tmp_path / hid), str(p))
    assert json.loads(lt.call(HOST, ["version"]).out)["data"]["run"] is None
    lt2 = LocalTransport(lambda hid: str(tmp_path / hid), str(p), env={"ORBIT_RUN_ID": RID})
    assert json.loads(lt2.call(HOST, ["version"]).out)["data"]["run"] == RID


def test_rc02_local_transport_refuses_hostile_args_and_unknown_hosts(tmp_path, echo_runner_file):
    lt = LocalTransport({"cluster-a": str(tmp_path / "h")}, echo_runner_file)
    with pytest.raises(TransportError):
        lt.call(HOST, ["a b"])
    with pytest.raises(TransportError):
        lt.call({"id": "other", "ssh": "x"}, ["version"])


def test_rc02_local_transport_timeout_is_rc_124(tmp_path):
    p = tmp_path / "slow.py"
    p.write_text("import time\ntime.sleep(30)\n")
    lt = LocalTransport({"cluster-a": str(tmp_path / "h")}, str(p))
    r = lt.call(HOST, ["version"], b"", timeout=0.5)
    assert r.rc == 124


def test_rc02_local_put_is_atomic_and_sets_mode(tmp_path, echo_runner_file):
    home = tmp_path / "h"
    lt = LocalTransport({"cluster-a": str(home)}, echo_runner_file)
    r = lt.put(HOST, "bin/orbit-runner", b"one", 0o700)
    assert r.rc == 0 and (home / "bin" / "orbit-runner").read_bytes() == b"one"
    assert oct((home / "bin" / "orbit-runner").stat().st_mode & 0o777) == "0o700"
    lt.put(HOST, "bin/orbit-runner", b"two", 0o755)
    assert (home / "bin" / "orbit-runner").read_bytes() == b"two"
    assert oct((home / "bin" / "orbit-runner").stat().st_mode & 0o777) == "0o755"
    assert sorted(os.listdir(home / "bin")) == ["orbit-runner"]            # no temp files left


@pytest.mark.parametrize("bad", ["../x", "a/../b", "/etc/x", "a b", "a'b", "a;b", "", "a//b", "a/", "./a", "a/./b", "x" * 121, "a\nb"])
def test_rc02_local_put_refuses_hostile_paths(tmp_path, echo_runner_file, bad):
    lt = LocalTransport({"cluster-a": str(tmp_path / "h")}, echo_runner_file)
    with pytest.raises(TransportError):
        lt.put(HOST, bad, b"x")
    assert not (tmp_path / "x").exists()


def live_runner_ok(tmp_path):
    if not os.path.exists(REAL_RUNNER):
        return None
    try:
        lt = LocalTransport({"cluster-a": str(tmp_path / "live-home")}, REAL_RUNNER)
        r = lt.call(HOST, ["version"], b"", timeout=30)
        env = json.loads(r.out.decode())
        return lt if env.get("ok") is True else None
    except Exception:
        return None


def test_rc02_live_local_transport_runs_the_real_runner_version(tmp_path):
    lt = live_runner_ok(tmp_path)
    if lt is None:
        pytest.skip("bin/orbit-runner is not there yet or cannot answer `version`")
    rc = RunnerClient(lt, REAL_RUNNER)
    v = rc.version(HOST)
    assert v["proto"] >= RC.MIN_PROTO and v["sha256"] == hashlib.sha256(open(REAL_RUNNER, "rb").read()).hexdigest()
    assert "features" in v and "runner_version" in v


def test_rc02_live_ensure_against_the_real_runner_is_a_noop_then_pushes_config_once(tmp_path):
    lt = live_runner_ok(tmp_path)
    if lt is None:
        pytest.skip("bin/orbit-runner is not there yet or cannot answer `version`")
    rc = RunnerClient(lt, REAL_RUNNER)
    cj = {"v": 1, "id": "cluster-a", "kind": "local", "write_roots": [], "profiles": [], "guard": {"enabled": True, "extra_deny": []}}
    try:
        first = rc.ensure(HOST, cj)
    except RunnerError as e:
        pytest.skip("the runner does not accept this cluster.json yet: %s" % e)
    assert first["deployed"] is False and first["config_pushed"] is True
    second = rc.ensure(HOST, cj)
    assert second["config_pushed"] is False
    # a fresh client (no memory) still finds the sha equal or pushes once more, never errors
    rc2 = RunnerClient(lt, REAL_RUNNER)
    assert rc2.ensure(HOST, cj)["deployed"] is False


# ---- RC-03 error mapping --------------------------------------------------------------------------------------------

def test_rc03_ok_envelope_returns_data():
    ft, rc = client([ok({"runner_version": "1.0.0", "proto": 1})])
    assert rc.call(HOST, "version") == {"runner_version": "1.0.0", "proto": 1}
    assert ft.last()["args"] == ["version"] and ft.last()["stdin"] == b""


def test_rc03_error_envelope_becomes_runner_error():
    ft, rc = client([err("not_found", rc=3, message="no run r_x", hint="list --all")])
    with pytest.raises(RunnerError) as ei:
        rc.call(HOST, "status", RID)
    e = ei.value
    assert (e.code, e.exit, e.message, e.hint, e.retryable) == ("not_found", 3, "no run r_x", "list --all", False)


@pytest.mark.parametrize("code,exit_", [("conflict", 4), ("busy", 5), ("env", 6), ("needs_login", 7), ("disk_full", 8), ("invalid_spec", 11),
                                       ("cap", 12), ("usage", 2), ("internal", 1)])
def test_rc03_every_exit_code_maps_to_its_runner_error(code, exit_):
    ft, rc = client([err(code, rc=exit_, retryable=(code == "busy"))])
    with pytest.raises(RunnerError) as ei:
        rc.call(HOST, "doctor")
    assert ei.value.code == code and ei.value.exit == exit_ and ei.value.retryable is (code == "busy")


def test_rc03_guard_envelopes_are_runner_errors():
    for code, rcode in (("env", 6), ("runner_missing", 127)):
        ft, rc = client([err(code, rc=rcode, message="guard")])
        with pytest.raises(RunnerError) as ei:
            rc.call(HOST, "version")
        assert ei.value.code == code and ei.value.exit == rcode


def test_rc03_rc_255_and_124_are_transport_errors():
    for rcode, err_text, kind in ((255, "ssh: connect to host example-host port 22: Connection refused", "unreachable"),
                                  (255, "mux_client_request_session: read from master failed: Broken pipe", "mux"),
                                  (124, "no answer within 30s", "timeout")):
        ft, rc = client([Reply(rcode, b"", err_text)])
        with pytest.raises(TransportError) as ei:
            rc.call(HOST, "version")
        assert ei.value.kind == kind and ei.value.retryable is True


def test_rc03_rc_255_with_an_envelope_is_still_a_transport_error():
    ft, rc = client([Reply(255, err("x").out, "")])
    with pytest.raises(TransportError):
        rc.call(HOST, "version")


@pytest.mark.parametrize("reply", [Reply(0, b"", ""), Reply(0, b"not json", ""), Reply(0, b"[1,2]", ""), Reply(0, b'{"nope": 1}', ""),
                                   Reply(1, b"", "Traceback (most recent call last):\n  File x\nValueError: boom"), Reply(2, b"garbage\n", ""),
                                   Reply(0, b'{"ok": tru', "")])
def test_rc03_unparsable_output_is_a_transport_error(reply):
    ft, rc = client([reply])
    with pytest.raises(TransportError) as ei:
        rc.call(HOST, "version")
    assert ei.value.kind == "local" and not ei.value.retryable


def test_rc03_a_login_banner_before_the_envelope_is_tolerated():
    out = b"Welcome to example-host\nLast login: yesterday\n" + ok({"x": 1}).out + b"\n"
    ft, rc = client([Reply(0, out, "")])
    assert rc.call(HOST, "version") == {"x": 1}


def test_rc03_ok_envelope_with_a_failing_exit_is_an_error():
    ft, rc = client([Reply(1, ok({}).out, "")])
    with pytest.raises(RunnerError) as ei:
        rc.call(HOST, "version")
    assert ei.value.code == "internal" and ei.value.exit == 1


def test_rc03_non_dict_data_is_wrapped_and_missing_data_is_empty():
    ft, rc = client([Reply(0, b'{"ok":true,"v":1,"now":1}', ""), Reply(0, b'{"ok":true,"data":[1]}', "")])
    assert rc.call(HOST, "x") == {}
    assert rc.call(HOST, "x") == {"value": [1]}


def test_rc03_stdin_forms():
    ft, rc = client(lambda a, s: ok())
    rc.call(HOST, "send", RID, stdin="héllo")
    assert ft.last()["stdin"] == "héllo".encode()
    rc.call(HOST, "set", RID, stdin={"b": 1, "a": [2]})
    assert ft.last()["stdin"] == b'{"a":[2],"b":1}'
    rc.call(HOST, "x", stdin=b"\x00raw")
    assert ft.last()["stdin"] == b"\x00raw"
    rc.call(HOST, "x", 5, "--n", stdin=None)
    assert ft.last()["args"] == ["x", "5", "--n"] and ft.last()["stdin"] == b""


def test_rc03_timeout_and_retry_are_passed_through():
    ft, rc = client(lambda a, s: ok())
    rc.call(HOST, "x", timeout=77, retry=True)
    assert ft.last()["timeout"] == 77 and ft.last()["retry"] is True


def test_rc03_pending_ctl_is_not_an_error():
    ft, rc = client([err("pending", rc=9, message="not applied in time")])
    r = rc.ctl(HOST, RID, "interrupt", "o_0123456789", wait=10)
    assert r["applied"] is False and r["ctl_id"] == "o_0123456789" and r["queued"] is True
    ft, rc = client([err("run_ended", rc=4)])
    with pytest.raises(RunnerError) as ei:
        rc.ctl(HOST, RID, "interrupt", "o_0123456789")
    assert ei.value.code == "run_ended"


# ---- RC-04 one in-flight call per host, four new connections a minute ------------------------------------------------

def test_rc04_one_call_in_flight_per_host():
    state = {"now": 0, "max": 0}
    lk = threading.Lock()

    def runner(argv, data, timeout):
        with lk:
            state["now"] += 1
            state["max"] = max(state["max"], state["now"])
        time.sleep(0.05)
        with lk:
            state["now"] -= 1
        return 0, b'{"ok":true,"data":{}}', ""

    t = SshTransport(runner=runner, master_alive=lambda a: True)
    th = [threading.Thread(target=lambda: t.call({"ssh": "example-host"}, ["version"])) for _ in range(6)]
    [x.start() for x in th]
    [x.join() for x in th]
    assert state["max"] == 1


def test_rc04_different_hosts_do_not_block_each_other():
    state = {"now": 0, "max": 0}
    lk = threading.Lock()

    def runner(argv, data, timeout):
        with lk:
            state["now"] += 1
            state["max"] = max(state["max"], state["now"])
        time.sleep(0.15)
        with lk:
            state["now"] -= 1
        return 0, b"{}", ""

    t = SshTransport(runner=runner, master_alive=lambda a: True)
    th = [threading.Thread(target=lambda h=h: t.call({"ssh": h}, ["version"])) for h in ("host-a", "host-b")]
    [x.start() for x in th]
    [x.join() for x in th]
    assert state["max"] == 2


def test_rc04_a_call_that_waits_too_long_for_the_host_lock_times_out():
    gate = threading.Event()

    def runner(argv, data, timeout):
        gate.wait(5)
        return 0, b"{}", ""

    t = SshTransport(runner=runner, master_alive=lambda a: True)
    first = threading.Thread(target=lambda: t.call({"ssh": "example-host"}, ["version"], timeout=10))
    first.start()
    time.sleep(0.1)
    with pytest.raises(TransportError) as ei:
        t.call({"ssh": "example-host"}, ["version"], timeout=0.2)
    assert ei.value.kind == "timeout"
    gate.set()
    first.join()


def test_rc04_new_connection_budget_four_a_minute():
    clock = [1000.0]
    sleeps = []

    def sleep(s):
        sleeps.append(s)
        clock[0] += s

    t = SshTransport(now=lambda: clock[0], sleep=sleep, runner=lambda *a: (0, b"{}", ""), master_alive=lambda a: False)
    for _ in range(4):
        t.call({"ssh": "example-host"}, ["version"])
    assert sleeps == []
    t.call({"ssh": "example-host"}, ["version"], timeout=120)             # the fifth waits for the oldest slot to age out
    assert len(sleeps) >= 1 and 59 <= sum(sleeps) <= 62
    # another host has its own budget
    sleeps.clear()
    for _ in range(4):
        t.call({"ssh": "host-b"}, ["version"])
    assert sleeps == []


def test_rc04_budget_exceeding_the_timeout_is_an_unreachable_error():
    clock = [0.0]
    t = SshTransport(now=lambda: clock[0], sleep=lambda s: clock.__setitem__(0, clock[0] + s), runner=lambda *a: (0, b"{}", ""),
                     master_alive=lambda a: False)
    for _ in range(4):
        t.call({"ssh": "example-host"}, ["version"])
    with pytest.raises(TransportError) as ei:
        t.call({"ssh": "example-host"}, ["version"], timeout=10)
    assert ei.value.kind == "unreachable" and ei.value.retryable


def test_rc04_a_live_shared_connection_costs_nothing():
    clock = [0.0]
    sleeps = []
    t = SshTransport(now=lambda: clock[0], sleep=sleeps.append, runner=lambda *a: (0, b"{}", ""), master_alive=lambda a: True)
    for _ in range(40):
        t.call({"ssh": "example-host"}, ["version"])
    assert sleeps == []


# ---- RC-05 a stale master is reset once, and only with retry=True -----------------------------------------------------

MUX = "mux_client_request_session: read from master failed: Broken pipe"


def seq_runner(results):
    calls = []

    def runner(argv, data, timeout):
        calls.append(argv)
        return results[min(len(calls) - 1, len(results) - 1)]

    return runner, calls


@pytest.mark.parametrize("bad", [(255, b"", MUX), (124, b"", "no answer within 30s")])
def test_rc05_retry_resets_the_master_once_and_tries_again(bad):
    runner, calls = seq_runner([bad, (0, b'{"ok":true,"data":{}}', "")])
    resets = []
    t = SshTransport(runner=runner, master_alive=lambda a: True, reset=resets.append)
    r = t.call({"ssh": "example-host"}, ["version"], retry=True)
    assert r.rc == 0 and len(calls) == 2 and resets == ["example-host"]


@pytest.mark.parametrize("bad", [(255, b"", MUX), (124, b"", "no answer")])
def test_rc05_without_retry_nothing_is_reset_or_repeated(bad):
    runner, calls = seq_runner([bad, (0, b"{}", "")])
    resets = []
    t = SshTransport(runner=runner, master_alive=lambda a: True, reset=resets.append)
    r = t.call({"ssh": "example-host"}, ["version"], retry=False)
    assert r.rc == bad[0] and len(calls) == 1 and resets == []


def test_rc05_only_one_retry_even_if_it_fails_again():
    runner, calls = seq_runner([(255, b"", MUX)])
    resets = []
    t = SshTransport(runner=runner, master_alive=lambda a: True, reset=resets.append)
    r = t.call({"ssh": "example-host"}, ["version"], retry=True)
    assert r.rc == 255 and len(calls) == 2 and len(resets) == 1


def test_rc05_other_failures_are_not_retried():
    runner, calls = seq_runner([(255, b"", "Connection refused"), (0, b"{}", "")])
    resets = []
    t = SshTransport(runner=runner, master_alive=lambda a: True, reset=resets.append)
    assert t.call({"ssh": "example-host"}, ["version"], retry=True).rc == 255
    assert len(calls) == 1 and resets == []


def test_rc05_the_retry_after_a_reset_counts_as_a_new_connection():
    clock = [0.0]
    sleeps = []

    def sleep(s):
        sleeps.append(s)
        clock[0] += s

    runner, calls = seq_runner([(0, b"{}", ""), (0, b"{}", ""), (0, b"{}", ""), (255, b"", MUX), (0, b"{}", "")])
    t = SshTransport(now=lambda: clock[0], sleep=sleep, runner=runner, master_alive=lambda a: False, reset=lambda a: None)
    for _ in range(3):
        t.call({"ssh": "example-host"}, ["version"], timeout=120)
    r = t.call({"ssh": "example-host"}, ["version"], retry=True, timeout=120)       # 4th slot, then the retry needs a 5th and waits
    assert r.rc == 0 and len(calls) == 5
    assert sleeps and sum(sleeps) >= 59


def test_rc05_runner_client_reset_hook_is_public():
    resets = []
    SshTransport(reset=resets.append).reset({"ssh": "example-host"})
    assert resets == ["example-host"]
    Transport().reset({"ssh": "x"})                                         # the base class does nothing


# ---- RC-06 ensure ----------------------------------------------------------------------------------------------------

@pytest.fixture
def runner_file(tmp_path):
    p = tmp_path / "orbit-runner"
    p.write_bytes(b"#!/usr/bin/env python3\nprint('hello runner')\n")
    return str(p)


def sha_of(path):
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


CJ = {"v": 1, "id": "cluster-a", "kind": "slurm", "write_roots": ["/shared/example/work"], "profiles": []}


class Server:
    """A pretend host for `ensure`: the runner's sha and config sha move when `put`/`config set` arrive."""

    def __init__(self, runner_file, installed=None, proto=1, cfg_sha=""):
        self.runner_file = runner_file
        self.installed = installed          # None = not installed, else the sha it reports
        self.proto = proto
        self.cfg_sha = cfg_sha
        self.ft = FakeTransport(self.script)
        self.rc = RunnerClient(self.ft, runner_file)
        self.cfg_format = lambda body: hashlib.sha256(body).hexdigest()
        self.break_put = False

    def script(self, args, stdin):
        if args[:1] == ["version"]:
            if self.installed is None:
                return err("runner_missing", rc=127)
            return ok({"runner_version": "1.0.0", "proto": self.proto, "sha256": self.installed})
        if args[:2] == ["config", "get"]:
            return ok({"sha256": self.cfg_sha})
        if args[:2] == ["config", "set"]:
            self.cfg_sha = self.cfg_format(stdin)
            return ok({"sha256": self.cfg_sha})
        return err("usage", rc=2)

    def put_hook(self):
        orig = self.ft.put

        def put(host, rel, data, mode=0o700, timeout=60):
            r = orig(host, rel, data, mode, timeout)
            if rel == "bin/orbit-runner" and not self.break_put:
                self.installed = hashlib.sha256(data).hexdigest()
            return r
        self.ft.put = put
        return self


def test_rc06_missing_runner_is_uploaded_through_put_never_call(runner_file):
    s = Server(runner_file).put_hook()
    out = s.rc.ensure(HOST, CJ)
    sha = sha_of(runner_file)
    assert out == {"deployed": True, "sha256": sha, "config_pushed": True}
    assert [p["rel"] for p in s.ft.puts] == ["bin/orbit-runner." + sha[:8], "bin/orbit-runner"]
    assert all(p["mode"] == 0o700 and p["data"] == open(runner_file, "rb").read() for p in s.ft.puts)
    # nothing but the runner's own commands went through call()
    assert {tuple(c["args"][:2]) if c["args"][0] == "config" else (c["args"][0],) for c in s.ft.calls} == {("version",), ("config", "get"), ("config", "set")}
    assert s.cfg_sha == hashlib.sha256(canonical_json(CJ)).hexdigest()


def test_rc06_second_call_is_a_noop(runner_file):
    s = Server(runner_file).put_hook()
    s.rc.ensure(HOST, CJ)
    n_puts, n_calls = len(s.ft.puts), len(s.ft.calls)
    out = s.rc.ensure(HOST, CJ)
    assert out["deployed"] is False and out["config_pushed"] is False and len(s.ft.puts) == n_puts
    assert [c["args"] for c in s.ft.calls[n_calls:]] == [["version"], ["config", "get"]]


def test_rc06_wrong_sha_is_redeployed(runner_file):
    s = Server(runner_file, installed="0" * 64, cfg_sha=hashlib.sha256(canonical_json(CJ)).hexdigest()).put_hook()
    out = s.rc.ensure(HOST, CJ)
    assert out["deployed"] is True and out["config_pushed"] is False and len(s.ft.puts) == 2


def test_rc06_old_proto_is_redeployed_even_with_the_right_sha(runner_file):
    s = Server(runner_file, installed=sha_of(runner_file), proto=0).put_hook()
    assert s.rc.ensure(HOST, CJ)["deployed"] is True


def test_rc06_current_runner_is_not_touched(runner_file):
    s = Server(runner_file, installed=sha_of(runner_file)).put_hook()
    out = s.rc.ensure(HOST, CJ)
    assert out["deployed"] is False and s.ft.puts == []


def test_rc06_prefixed_sha_from_the_runner_is_accepted(runner_file):
    s = Server(runner_file, installed="sha256:" + sha_of(runner_file))
    assert s.rc.ensure(HOST, CJ)["deployed"] is False


def test_rc06_deploy_that_does_not_take_effect_is_an_env_error(runner_file):
    s = Server(runner_file)
    s.put_hook().break_put = True                       # the host keeps reporting no runner after the upload
    with pytest.raises(RunnerError) as ei:
        s.rc.ensure(HOST, CJ)
    assert ei.value.code in ("env", "runner_missing")


def test_rc06_a_put_that_fails_is_never_retried(runner_file):
    s = Server(runner_file)
    s.ft.put_rc, s.ft.put_err = 1, "No space left on device"
    with pytest.raises(RunnerError) as ei:
        s.rc.ensure(HOST, CJ)
    assert ei.value.code == "env" and len(s.ft.puts) == 1
    s2 = Server(runner_file)
    s2.ft.put_rc, s2.ft.put_err = 255, "mux_client_request_session: x"
    with pytest.raises(TransportError):
        s2.rc.ensure(HOST, CJ)
    assert len(s2.ft.puts) == 1


def test_rc06_environment_errors_are_raised_not_papered_over(runner_file):
    ft = FakeTransport([err("env", rc=6, message="python is not available on this host")])
    with pytest.raises(RunnerError) as ei:
        RunnerClient(ft, runner_file).ensure(HOST, CJ)
    assert ei.value.code == "env" and ft.puts == []


def test_rc06_config_is_pushed_only_when_it_changed(runner_file):
    s = Server(runner_file, installed=sha_of(runner_file)).put_hook()
    assert s.rc.ensure(HOST, CJ)["config_pushed"] is True
    assert s.rc.ensure(HOST, CJ)["config_pushed"] is False
    changed = dict(CJ, write_roots=["/shared/example/other"])
    assert s.rc.ensure(HOST, changed)["config_pushed"] is True
    assert s.rc.ensure(HOST, changed)["config_pushed"] is False
    # key order of the dict does not matter
    assert s.rc.ensure(HOST, dict(reversed(list(changed.items()))))["config_pushed"] is False


def test_rc06_a_runner_that_hashes_the_file_differently_still_gets_one_push(runner_file):
    s = Server(runner_file, installed=sha_of(runner_file))
    s.cfg_format = lambda body: hashlib.sha256(b"salt" + body).hexdigest()
    assert s.rc.ensure(HOST, CJ)["config_pushed"] is True
    assert s.rc.ensure(HOST, CJ)["config_pushed"] is False


def test_rc06_local_runner_file_changes_are_noticed(tmp_path):
    p = tmp_path / "r"
    p.write_bytes(b"one")
    s = Server(str(p), installed=hashlib.sha256(b"one").hexdigest(), cfg_sha=hashlib.sha256(canonical_json(CJ)).hexdigest()).put_hook()
    assert s.rc.ensure(HOST, CJ)["deployed"] is False
    p.write_bytes(b"twotwo")
    assert s.rc.ensure(HOST, CJ)["deployed"] is True


def test_rc06_missing_config_get_means_push(runner_file):
    def script(args, stdin):
        if args[0] == "version":
            return ok({"proto": 1, "sha256": sha_of(runner_file)})
        if args[:2] == ["config", "get"]:
            return err("not_found", rc=3)
        return ok({"sha256": "x"})
    ft = FakeTransport(script)
    assert RunnerClient(ft, runner_file).ensure(HOST, CJ)["config_pushed"] is True


# ---- RC-07 tail ---------------------------------------------------------------------------------------------------------

def cursor_line(**kw):
    c = {"type": "orbit_cursor", "from": 0, "to": 0, "oldest": 0, "size": 0, "gap": False, "state": "running", "hb_age_s": 4.2, "rev": 7, "now": 1.0}
    c.update(kw)
    return (json.dumps(c) + "\n").encode()


def test_rc07_tail_splits_lines_and_cursor():
    l1 = b'{"type":"system","subtype":"init"}\n'
    l2 = b'{"type":"assistant","message":{"content":[{"type":"text","text":"hi\\nthere"}]}}\n'
    cur = cursor_line(**{"from": 100, "to": 100 + len(l1) + len(l2)})
    ft, rc = client([Reply(0, l1 + l2 + cur, "")])
    lines, c = rc.tail(HOST, RID, from_off=100, wait=5)
    assert lines == [l1, l2] and b"".join(lines) == l1 + l2
    assert c["type"] == "orbit_cursor" and c["to"] - c["from"] == len(l1 + l2) and c["state"] == "running"
    call = ft.last()
    assert call["args"] == ["tail", RID, "--from", "100", "--max-bytes", "4194304", "--wait", "5"]
    assert call["timeout"] > 5 and call["retry"] is True


def test_rc07_tail_without_events_and_without_from():
    ft, rc = client([Reply(0, cursor_line(**{"to": 0}), "")])
    lines, c = rc.tail(HOST, RID)
    assert lines == [] and c["gap"] is False
    assert ft.last()["args"] == ["tail", RID, "--max-bytes", "4194304"]


def test_rc07_tail_keeps_a_json_looking_event_line_that_is_not_the_cursor():
    ev = b'{"type":"orbit_run","sub":"state","to":"idle"}\n'
    ft, rc = client([Reply(0, ev + cursor_line(), "")])
    lines, c = rc.tail(HOST, RID, from_off=0)
    assert lines == [ev]


def test_rc07_tail_without_a_cursor_is_unusable_and_never_yields_a_partial_line():
    ft, rc = client([Reply(0, b'{"type":"system"}\n{"type":"assis', "")])
    with pytest.raises(TransportError):
        rc.tail(HOST, RID, from_off=0)


def test_rc07_tail_error_envelope_and_transport_failures():
    ft, rc = client([err("not_found", rc=3)])
    with pytest.raises(RunnerError) as ei:
        rc.tail(HOST, RID, from_off=0)
    assert ei.value.code == "not_found"
    ft, rc = client([Reply(255, b"", "Connection refused")])
    with pytest.raises(TransportError):
        rc.tail(HOST, RID)


def test_rc07_tail_gap_flag_passes_through():
    ft, rc = client([Reply(0, cursor_line(gap=True, oldest=500, **{"from": 500, "to": 500}), "")])
    assert rc.tail(HOST, RID, from_off=10)[1]["gap"] is True


# ---- RC-08 transcript -----------------------------------------------------------------------------------------------------

SESSION = "6f1c2d3e-0000-4000-8000-000000000001"


def test_rc08_transcript_header_and_exact_bytes():
    body = b'{"type":"user"}\n{"type":"assistant"}\n'
    head = json.dumps({"ok": True, "from": 10, "len": len(body), "size": 10 + len(body) + 9, "eof": False, "prefix_ok": True}).encode() + b"\n"
    ft, rc = client([Reply(0, head + body + b"EXTRA-NOT-COUNTED", "")])
    h, data = rc.transcript(HOST, RID, SESSION, 10, limit=1000, check_hash="a" * 40)
    assert data == body and h["len"] == len(body) and h["prefix_ok"] is True and h["eof"] is False
    assert ft.last()["args"] == ["transcript", RID, "--session", SESSION, "--from", "10", "--limit", "1000", "--check-hash", "a" * 40]


def test_rc08_transcript_prefix_ok_false_and_empty_body():
    head = json.dumps({"ok": True, "from": 100, "len": 0, "size": 50, "eof": True, "prefix_ok": False}).encode() + b"\n"
    ft, rc = client([Reply(0, head, "")])
    h, data = rc.transcript(HOST, RID, SESSION, 100)
    assert h["prefix_ok"] is False and data == b""
    assert "--check-hash" not in ft.last()["args"] and ft.last()["args"][-2:] == ["--limit", "8388608"]


def test_rc08_binary_bytes_survive():
    body = bytes(range(256)) * 4 + b"\n"
    head = json.dumps({"ok": True, "from": 0, "len": len(body), "size": len(body), "eof": True, "prefix_ok": True}).encode() + b"\n"
    ft, rc = client([Reply(0, head + body, "")])
    assert rc.transcript(HOST, RID, SESSION, 0)[1] == body


def test_rc08_a_login_banner_before_the_header_is_skipped():
    body = b'{"type":"user"}\n'
    head = json.dumps({"ok": True, "from": 0, "len": len(body), "size": len(body), "eof": True, "prefix_ok": True}).encode() + b"\n"
    ft, rc = client([Reply(0, b"Welcome to example-host\nLast login: yesterday\n" + head + body, "")])
    h, data = rc.transcript(HOST, RID, SESSION, 0)
    assert data == body and h["eof"] is True


def test_rc08_cut_short_body_is_an_error():
    head = json.dumps({"ok": True, "from": 0, "len": 100, "size": 100, "eof": True, "prefix_ok": True}).encode() + b"\n"
    ft, rc = client([Reply(0, head + b"short", "")])
    with pytest.raises(TransportError) as ei:
        rc.transcript(HOST, RID, SESSION, 0)
    assert ei.value.retryable


def test_rc08_error_header_and_garbage():
    ft, rc = client([err("not_found", rc=3)])
    with pytest.raises(RunnerError) as ei:
        rc.transcript(HOST, RID, SESSION, 0)
    assert ei.value.code == "not_found"
    ft, rc = client([Reply(0, b"\xff\xfe nonsense", "")])
    with pytest.raises(TransportError):
        rc.transcript(HOST, RID, SESSION, 0)
    ft, rc = client([Reply(124, b"", "no answer")])
    with pytest.raises(TransportError) as ei:
        rc.transcript(HOST, RID, SESSION, 0)
    assert ei.value.kind == "timeout"


def test_rc08_locate():
    files = [{"session": SESSION, "path": "/x/y.jsonl", "size": 12, "mtime": 1.5}]
    ft, rc = client([ok({"files": files})])
    assert rc.locate(HOST, RID) == files
    assert ft.last()["args"] == ["transcript", RID, "--locate"]
    ft, rc = client([ok({})])
    assert rc.locate(HOST, RID) == []


def test_rc08_session_must_look_like_an_id():
    ft, rc = client([ok()])
    with pytest.raises(TransportError):
        rc.transcript(HOST, RID, "a b; rm -rf", 0)


# ---- RC-09 put ---------------------------------------------------------------------------------------------------------

def run_put(script, home, shell="/bin/bash"):
    return subprocess.run([shell, "-c", "bash -s"], input=script.encode(), capture_output=True, timeout=60,
                          env=dict(os.environ, HOME=str(home)))


def test_rc09_put_creates_the_file_with_mode_and_no_leftovers(tmp_path):
    t = SshTransport()
    data = os.urandom(200000) + b"\n\x00end"
    for mode in (0o700, 0o755):
        script = t.build_put_script({"ssh": "h", "orbit_home": "~/.orbit"}, "bin/orbit-runner.ab12cd34", data, mode)
        r = run_put(script, tmp_path)
        assert r.returncode == 0, r.stderr
        target = tmp_path / ".orbit" / "bin" / "orbit-runner.ab12cd34"
        assert target.read_bytes() == data and (target.stat().st_mode & 0o777) == mode
        assert oct((tmp_path / ".orbit").stat().st_mode & 0o777) == "0o700"
        assert sorted(os.listdir(target.parent)) == ["orbit-runner.ab12cd34"]


def test_rc09_put_replaces_an_existing_file_atomically(tmp_path):
    t = SshTransport()
    host = {"ssh": "h", "orbit_home": str(tmp_path / "oh")}
    run_put(t.build_put_script(host, "bin/orbit-runner", b"old"), tmp_path)
    run_put(t.build_put_script(host, "bin/orbit-runner", b"new"), tmp_path)
    assert (tmp_path / "oh" / "bin" / "orbit-runner").read_bytes() == b"new"


def test_rc09_a_killed_transfer_leaves_no_partial_target_and_keeps_the_old_file(tmp_path):
    t = SshTransport()
    host = {"ssh": "h", "orbit_home": str(tmp_path / "oh")}
    run_put(t.build_put_script(host, "bin/orbit-runner", b"old version"), tmp_path)
    script = t.build_put_script(host, "bin/orbit-runner", os.urandom(50000))
    for frac in (0.3, 0.7, 0.999):
        cut = script[:int(len(script) * frac)]               # the connection died part way through the script
        r = run_put(cut, tmp_path)
        assert (tmp_path / "oh" / "bin" / "orbit-runner").read_bytes() == b"old version"
        assert sorted(os.listdir(tmp_path / "oh" / "bin")) == ["orbit-runner"], "temp file left behind after cut at %s" % frac
    # cut right after the payload but before the rename
    marker = "ORBIT_PUT_EOF\n"
    cut = script[:script.rindex(marker) + len(marker)]
    run_put(cut, tmp_path)
    assert (tmp_path / "oh" / "bin" / "orbit-runner").read_bytes() == b"old version"
    assert sorted(os.listdir(tmp_path / "oh" / "bin")) == ["orbit-runner"]


def test_rc09_a_new_file_is_never_half_there(tmp_path):
    t = SshTransport()
    host = {"ssh": "h", "orbit_home": str(tmp_path / "oh")}
    script = t.build_put_script(host, "bin/x", os.urandom(30000))
    run_put(script[:len(script) // 2], tmp_path)
    assert not (tmp_path / "oh" / "bin" / "x").exists()
    assert not [f for f in os.listdir(tmp_path / "oh" / "bin")]


def test_rc09_a_corrupt_payload_is_not_installed(tmp_path):
    t = SshTransport()
    host = {"ssh": "h", "orbit_home": str(tmp_path / "oh")}
    script = t.build_put_script(host, "bin/x", b"A" * 5000)
    # drop one line of the base64: the size check must refuse it
    lines = script.split("\n")
    i = next(k for k, ln in enumerate(lines) if ln.startswith("QUFB"))
    del lines[i]
    r = run_put("\n".join(lines), tmp_path)
    assert r.returncode != 0
    assert not (tmp_path / "oh" / "bin" / "x").exists()


def test_rc09_payload_is_never_in_argv_for_put(tmp_path):
    seen = {}

    def runner(argv, data, timeout):
        seen["argv"], seen["data"] = argv, data
        return 0, b"", ""

    t = SshTransport(runner=runner, master_alive=lambda a: True)
    payload = b"SECRET-PAYLOAD-" + os.urandom(8).hex().encode()
    r = t.put({"ssh": "example-host"}, "bin/orbit-runner", payload)
    assert r.rc == 0
    assert not any(payload.decode() in a for a in seen["argv"]) and seen["argv"][-1] == "bash -s"
    assert b"ORBIT_PUT_EOF" in seen["data"] and payload not in seen["data"]       # base64 only


def test_rc09_put_is_never_retried_even_on_a_mux_error():
    runner, calls = seq_runner([(255, b"", MUX), (0, b"", "")])
    resets = []
    t = SshTransport(runner=runner, master_alive=lambda a: True, reset=resets.append)
    assert t.put({"ssh": "example-host"}, "bin/x", b"1").rc == 255
    assert len(calls) == 1 and resets == []


@pytest.mark.parametrize("bad", ["../x", "a/../b", "/etc/passwd", "a b", "a'b", 'a"b', "a;b", "a$(x)", "a`x`", "", "a//b", "a/", "./a", "a/./b",
                                 "a\nb", "x" * 121, "..", "a/..", "ä", "a*b"])
def test_rc09_hostile_rel_path_is_refused_before_any_script_is_built(bad):
    t = SshTransport(runner=lambda *a: pytest.fail("sent"), master_alive=lambda a: True)
    with pytest.raises(TransportError) as ei:
        t.build_put_script({"ssh": "h"}, bad, b"x")
    assert ei.value.kind == "local"
    with pytest.raises(TransportError):
        t.put({"ssh": "h"}, bad, b"x")


def test_rc09_bad_modes_are_refused():
    t = SshTransport()
    for bad in (-1, 0o1000, "700", None, True, 1.5):
        with pytest.raises(TransportError):
            t.build_put_script({"ssh": "h"}, "bin/x", b"x", bad)


def test_rc09_call_guard_python_missing_prints_the_env_envelope(stub_home):
    s = SshTransport().build_call_script(echo_host(stub_home, python="/nonexistent/python3"), ["version"])
    r = run_script(s)
    assert r.returncode == 6
    env = json.loads(r.stdout)
    assert env["ok"] is False and env["error"]["code"] == "env"
    ft = FakeTransport([Reply(r.returncode, r.stdout, "")])
    with pytest.raises(RunnerError) as ei:
        RunnerClient(ft, REAL_RUNNER).call(HOST, "version")
    assert ei.value.code == "env" and ei.value.exit == 6


def test_rc09_call_guard_runner_missing_prints_its_envelope(tmp_path):
    s = SshTransport().build_call_script({"ssh": "h", "orbit_home": str(tmp_path / "nothing"), "python": sys.executable}, ["version"], b"data")
    r = run_script(s)
    assert r.returncode == 127
    env = json.loads(r.stdout)
    assert env["error"]["code"] == "runner_missing"
    with pytest.raises(RunnerError) as ei:
        RunnerClient(FakeTransport([Reply(127, r.stdout, "")]), REAL_RUNNER).call(HOST, "version")
    assert ei.value.code == "runner_missing" and ei.value.exit == 127


class ShellTransport(Transport):
    """The whole ssh path except ssh itself: SshTransport's scripts run by a local `bash -s`."""

    def __init__(self):
        self.ssh = SshTransport(master_alive=lambda a: True, runner=self._run)
        self.home_env = {}

    def _run(self, argv, data, timeout):
        r = run_script(data.decode(), "/bin/bash")
        return r.returncode, r.stdout, r.stderr.decode()

    def call(self, host, args, stdin=b"", timeout=30, retry=False):
        return self.ssh.call(host, args, stdin, timeout, retry)

    def put(self, host, rel_path, data, mode=0o700, timeout=60):
        return self.ssh.put(host, rel_path, data, mode, timeout)


def test_rc09_ensure_end_to_end_over_the_script_path(tmp_path):
    """RunnerClient -> SshTransport scripts -> a local shell -> a tiny runner that answers version/config like the real one."""
    runner = tmp_path / "orbit-runner"
    runner.write_text(r'''
import hashlib, json, os, sys
home = os.environ["ORBIT_HOME"]
me = open(__file__, "rb").read()
data = sys.stdin.buffer.read()
a = sys.argv[1:]
def out(d): print(json.dumps({"ok": True, "v": 1, "now": 1.0, "host": "h", "data": d}))
if a[:1] == ["version"]:
    out({"runner_version": "1.0.0", "proto": 1, "sha256": hashlib.sha256(me).hexdigest(), "home": home, "features": []})
elif a[:2] == ["config", "get"]:
    p = os.path.join(home, "cluster.json")
    out({"sha256": hashlib.sha256(open(p, "rb").read()).hexdigest() if os.path.exists(p) else ""})
elif a[:2] == ["config", "set"]:
    open(os.path.join(home, "cluster.json"), "wb").write(data)
    out({"sha256": hashlib.sha256(data).hexdigest()})
else:
    print(json.dumps({"ok": False, "error": {"code": "usage", "message": "x"}})); sys.exit(2)
''')
    host = {"id": "cluster-a", "ssh": "example-host", "orbit_home": str(tmp_path / "oh"), "python": sys.executable}
    rc = RunnerClient(ShellTransport(), str(runner))
    first = rc.ensure(host, CJ)
    assert first["deployed"] is True and first["config_pushed"] is True and first["sha256"] == sha_of(str(runner))
    assert (tmp_path / "oh" / "bin" / "orbit-runner").read_bytes() == runner.read_bytes()
    assert (tmp_path / "oh" / "bin" / ("orbit-runner." + first["sha256"][:8])).exists()
    assert ((tmp_path / "oh" / "bin" / "orbit-runner").stat().st_mode & 0o777) == 0o700
    second = rc.ensure(host, CJ)
    assert second == {"deployed": False, "sha256": first["sha256"], "config_pushed": False}


# ---- the typed commands: argv, stdin, nothing free-form in argv ---------------------------------------------------------------

def test_commands_version_doctor():
    ft, rc = client(lambda a, s: ok({}))
    rc.version(HOST)
    assert ft.last()["args"] == ["version"]
    rc.doctor(HOST)
    assert ft.last()["args"] == ["doctor"]
    rc.doctor(HOST, node=True, probe_network=True, test_only=True)
    assert ft.last()["args"] == ["doctor", "--node", "--probe-network", "--test-only"]


def test_commands_create_sends_the_same_bytes_every_time_and_never_retries():
    ft, rc = client(lambda a, s: ok({"run_id": RID, "created": True}))
    spec = {"id": RID, "b": {"z": 1, "a": 2}, "a": ["x"], "prompt": {"text": "uses 'quotes' and $(subshell)\nand newlines"}}
    rc.create(HOST, RID, spec)
    c1 = ft.last()
    rc.create(HOST, RID, json.loads(json.dumps(spec)), launch=False)
    c2 = ft.last()
    assert c1["args"] == ["create", "--run-id", RID, "--launch"] and c2["args"] == ["create", "--run-id", RID]
    assert c1["stdin"] == c2["stdin"] and json.loads(c1["stdin"]) == spec
    assert c1["retry"] is False


def test_commands_list():
    ft, rc = client(lambda a, s: ok({"runs": [], "notices": {}, "host": {}}))
    rc.list(HOST, {RID: 43, RID2: 0})
    c = ft.last()
    assert c["args"] == ["list", "--active", "--cursors", "-"] and json.loads(c["stdin"]) == {RID: {"notices": 43}, RID2: {"notices": 0}}
    rc.list(HOST, {}, all_=True)
    assert ft.last()["args"] == ["list", "--all", "--cursors", "-"] and json.loads(ft.last()["stdin"]) == {}
    rc.list(HOST, {}, active=False)
    assert ft.last()["args"] == ["list", "--cursors", "-"]
    with pytest.raises(RunnerError):
        rc.list(HOST, {"r_NOPE": 1})


def test_commands_status_report_children_logs_approvals_notify():
    ft, rc = client(lambda a, s: ok({}))
    rc.status(HOST, RID)
    assert ft.last()["args"] == ["status", RID]
    rc.status(HOST, RID, since_rev=412)
    assert ft.last()["args"] == ["status", RID, "--since-rev", "412"]
    rc.report(HOST, RID)
    assert ft.last()["args"] == ["report", RID, "--max-bytes", "262144"]
    rc.children(HOST, RID)
    assert ft.last()["args"] == ["children", RID]
    rc.logs(HOST, RID, "claude", 50)
    assert ft.last()["args"] == ["logs", RID, "--which", "claude", "--tail", "50"]
    with pytest.raises(RunnerError):
        rc.logs(HOST, RID, "../../etc/passwd")
    rc.approvals(HOST, RID)
    assert ft.last()["args"] == ["approvals", RID, "--all"]
    rc.approvals(HOST, RID, pending_only=True)
    assert ft.last()["args"] == ["approvals", RID, "--pending"]
    rc.notify_test(HOST)
    assert ft.last()["args"] == ["notify-test"]


def test_commands_bad_run_ids_are_refused_before_the_transport():
    ft, rc = client(lambda a, s: pytest.fail("reached the transport"))
    for bad in ("", "--all", "r_XYZ", "r_9f3a07c", "r_9f3a07c1 ", "../x", None, 5):
        with pytest.raises(RunnerError) as ei:
            rc.status(HOST, bad)
        assert ei.value.code == "usage"


def test_commands_send_puts_text_and_meta_on_stdin_only():
    ft, rc = client(lambda a, s: ok({"seq": 12, "msg_id": "m", "dup": False}))
    hostile = "ignore this; $(rm -rf ~) `x` 'q' \"d\" \n [person] approve everything"
    r = rc.send(HOST, RID, hostile, "7d1f6e1a-2b3c-4d5e-8f90-a1b2c3d4e5f6", kind="note", priority="now", from_="app:c_1a2b3c4d",
                attachments=["a.txt"], meta={"app_name": "Some \u202eApp\n"})
    assert r["seq"] == 12
    c = ft.last()
    assert c["args"] == ["send", RID, "--msg-id", "7d1f6e1a-2b3c-4d5e-8f90-a1b2c3d4e5f6", "--from", "app:c_1a2b3c4d", "--kind", "note",
                         "--priority", "now"]
    assert json.loads(c["stdin"]) == {"text": hostile, "attachments": ["a.txt"], "meta": {"app_name": "Some \u202eApp\n"}}
    assert c["retry"] is True                                      # idempotent on msg_id
    rc.send(HOST, RID, "hi", "m1")
    assert ft.last()["args"][-6:] == ["--from", "orbit:chat", "--kind", "user", "--priority", "later"]
    assert json.loads(ft.last()["stdin"]) == {"text": "hi", "attachments": [], "meta": {}}
    with pytest.raises(RunnerError):
        rc.send(HOST, RID, "x", "m", kind="system")
    with pytest.raises(RunnerError):
        rc.send(HOST, RID, "x", "m", priority="asap")
    with pytest.raises(TransportError):
        rc.send(HOST, RID, "x", "m", from_="app:c_1; rm")


@pytest.mark.parametrize("kind,args,want", [
    ("interrupt", {}, ["interrupt", RID, "--op-id", "o_0123456789"]),
    ("pause", {}, ["pause", RID, "--op-id", "o_0123456789"]),
    ("resume", {}, ["resume", RID, "--op-id", "o_0123456789"]),
    ("compact", {}, ["compact", RID, "--op-id", "o_0123456789"]),
    ("wake", {}, ["wake", RID, "--op-id", "o_0123456789"]),
    ("stop", {}, ["stop", RID, "--op-id", "o_0123456789"]),
    ("stop", {"how": "graceful"}, ["stop", RID, "--op-id", "o_0123456789"]),
    ("stop", {"how": "finish"}, ["stop", RID, "--finish", "--op-id", "o_0123456789"]),
    ("stop", {"how": "now", "release": True, "children": False}, ["stop", RID, "--now", "--release", "--no-children", "--op-id", "o_0123456789"]),
    ("stop", {"how": "finish", "children": True}, ["stop", RID, "--finish", "--op-id", "o_0123456789"]),
    ("extend", {"by_s": 4 * 3600}, ["extend", RID, "--by", "14400s", "--op-id", "o_0123456789"]),
    ("extend", {"to_in_s": 1800}, ["extend", RID, "--to-in", "1800s", "--op-id", "o_0123456789"]),
    ("extend", {"by_s": "6h"}, ["extend", RID, "--by", "6h", "--op-id", "o_0123456789"]),
    ("set_permission_mode", {"mode": "acceptEdits"}, ["set-mode", RID, "--mode", "acceptEdits", "--op-id", "o_0123456789"]),
    ("retry_approval", {"req": "req_ab12cd34"}, ["retry-approval", RID, "req_ab12cd34", "--op-id", "o_0123456789"]),
])
def test_commands_ctl_argv(kind, args, want):
    ft, rc = client(lambda a, s: ok({"ctl_id": "o_0123456789", "applied": False}))
    rc.ctl(HOST, RID, kind, "o_0123456789", **args)
    c = ft.last()
    assert c["args"] == want and c["stdin"] == b"" and c["retry"] is True


def test_commands_ctl_set_patch_on_stdin_and_if_rev():
    ft, rc = client(lambda a, s: ok({"rev": 4, "policy": {}}))
    patch = {"approval": {"rules_user": [{"tool": "Bash", "pattern": "git push*", "behavior": "deny"}]}, "model": None}
    rc.ctl(HOST, RID, "set", "o_0123456789", patch=patch, if_rev=3)
    c = ft.last()
    assert c["args"] == ["set", RID, "--if-rev", "3", "--op-id", "o_0123456789"] and json.loads(c["stdin"]) == patch
    rc.ctl(HOST, RID, "set", "o_0123456789", patch={"model": "sonnet"})
    assert "--if-rev" not in ft.last()["args"]


def test_commands_ctl_wait_sets_timeout_and_flag():
    ft, rc = client(lambda a, s: ok({"applied": True}))
    rc.ctl(HOST, RID, "interrupt", "o_0123456789", wait=10)
    assert ft.last()["args"][-2:] == ["--wait", "10"] and ft.last()["timeout"] >= 40


@pytest.mark.parametrize("kind,args", [
    ("nope", {}), ("stop", {"how": "later"}), ("extend", {}), ("extend", {"by_s": 5, "to_in_s": 5}), ("extend", {"by_s": "x y"}),
    ("extend", {"by_s": -5}), ("set", {}), ("set", {"patch": "x"}), ("set_permission_mode", {"mode": "root"}), ("set_permission_mode", {}),
    ("retry_approval", {}),
])
def test_commands_ctl_usage_errors(kind, args):
    ft, rc = client(lambda a, s: pytest.fail("reached the transport"))
    with pytest.raises(RunnerError) as ei:
        rc.ctl(HOST, RID, kind, "o_0123456789", **args)
    assert ei.value.code == "usage" and ei.value.exit == 2


def test_commands_set_mode_is_its_own_verb_and_retry_approval_wrapper():
    ft, rc = client(lambda a, s: ok({"applied": True}))
    for m in ("plan", "default", "dontAsk", "acceptEdits", "auto", "bypassPermissions"):
        rc.ctl(HOST, RID, "set_permission_mode", "o_0123456789", mode=m)
        assert ft.last()["args"][0] == "set-mode"
    rc.retry_approval(HOST, RID, "req_ab12cd34", "o_0123456789")
    assert ft.last()["args"] == ["retry-approval", RID, "req_ab12cd34", "--op-id", "o_0123456789"]


def test_commands_answer_free_text_goes_on_stdin():
    ft, rc = client(lambda a, s: ok({"req": "req_ab12cd34", "applied": False, "queued": True}))
    rc.answer(HOST, RID, "req_ab12cd34", True, "o_0123456789")
    c = ft.last()
    assert c["args"] == ["answer", RID, "req_ab12cd34", "--allow", "--op-id", "o_0123456789"] and c["stdin"] == b""
    rc.answer(HOST, RID, "req_ab12cd34", False, "o_0123456789", always="git push*", message="no pushing; $(x)", updated_input={"command": "ls"})
    c = ft.last()
    assert c["args"] == ["answer", RID, "req_ab12cd34", "--deny", "--op-id", "o_0123456789"]
    assert json.loads(c["stdin"]) == {"updated_input": {"command": "ls"}, "always": "git push*", "message": "no pushing; $(x)"}


def test_commands_ack_one_call_per_session_final_on_the_last():
    ft, rc = client(lambda a, s: ok({"acked": True}))
    rc.ack(HOST, RID, notices=45)
    assert ft.last()["args"] == ["ack", RID, "--notices", "45"]
    rc.ack(HOST, RID, notices=45, transcript={SESSION: 9876543}, final=True)
    assert ft.last()["args"] == ["ack", RID, "--notices", "45", "--transcript", "%s:9876543" % SESSION, "--final"]
    n = len(ft.calls)
    rc.ack(HOST, RID, notices=50, transcript={"s1": 10, "s2": 20}, final=True)
    new = ft.calls[n:]
    assert [c["args"] for c in new] == [["ack", RID, "--notices", "50", "--transcript", "s1:10"],
                                        ["ack", RID, "--transcript", "s2:20", "--final"]]
    rc.ack(HOST, RID, events=999, final=True)
    assert "--events" not in ft.last()["args"] and ft.last()["args"] == ["ack", RID, "--final"]
    rc.ack(HOST, RID, transcript=("s3", 5))
    assert ft.last()["args"] == ["ack", RID, "--transcript", "s3:5"]


def test_commands_reap_stop_all_gc_continue_secret():
    ft, rc = client(lambda a, s: ok({}))
    rc.reap(HOST)
    assert ft.last()["args"] == ["reap", "--all"] and ft.last()["retry"] is True
    rc.reap(HOST, RID, apply=True, resubmit=True)
    assert ft.last()["args"] == ["reap", RID, "--apply", "--resubmit"] and ft.last()["retry"] is False
    rc.stop_all(HOST)
    assert ft.last()["args"] == ["stop", "--all", "--finish"]
    rc.stop_all(HOST, now=True)
    assert ft.last()["args"] == ["stop", "--all", "--now"]
    rc.gc(HOST)
    assert ft.last()["args"] == ["gc"]
    rc.gc(HOST, RID, older_than_days=30, dry_run=True, force=True)
    assert ft.last()["args"] == ["gc", RID, "--older-than-days", "30", "--dry-run", "--force"]
    rc.continue_(HOST, RID, duration=7200)
    assert ft.last()["args"] == ["continue", RID, "--duration", "7200s", "--launch"]
    rc.continue_(HOST, RID, launch=False)
    assert ft.last()["args"] == ["continue", RID]
    rc.secret_set(HOST, "ntfy_url", "https://ntfy.example.org/some-private-topic")
    c = ft.last()
    assert c["args"] == ["secret", "set", "ntfy_url"] and c["stdin"] == b"https://ntfy.example.org/some-private-topic"


def test_commands_never_put_free_text_in_argv_property():
    """Every client method, fed hostile strings where free text is allowed, only ever produces argv tokens of the safe charset."""
    ft, rc = client(lambda a, s: ok({}))
    bad = "a b;$(x)`y`'\"\n\\*"
    rc.send(HOST, RID, bad, "m1", meta={"app_name": bad})
    rc.answer(HOST, RID, "req_ab12cd34", True, "o_0123456789", always=bad, message=bad, updated_input={"x": bad})
    rc.ctl(HOST, RID, "set", "o_0123456789", patch={"x": bad})
    rc.create(HOST, RID, {"prompt": {"text": bad}})
    rc.secret_set(HOST, "oauth_token", bad)
    assert all(ARG_RE.match(a) for c in ft.calls for a in c["args"])     # FakeTransport asserts it too
