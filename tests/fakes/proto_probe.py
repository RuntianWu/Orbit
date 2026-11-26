#!/usr/bin/env python3
"""Probes the OS primitives the orbit-runner design leans on. Run with any python3 >= 3.6.
Prints PASS/FAIL per primitive. No network, no model."""
import ast, errno, fcntl, json, os, signal, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
FAKE = os.path.join(HERE, "fake_claude.py")
res = []

def check(name, ok, note=""):
    res.append((name, ok, note)); print(("PASS " if ok else "FAIL ") + name + (("  # " + note) if note else ""))

tmp = tempfile.mkdtemp(prefix="orbit-probe-")

# 1. link() as an atomic compare-and-set (the epoch claim) and EEXIST for the loser
a = os.path.join(tmp, "a"); b = os.path.join(tmp, "b"); tgt = os.path.join(tmp, "epoch-0002")
open(a, "w").write("A"); open(b, "w").write("B")
os.link(a, tgt)
try: os.link(b, tgt); lost = False
except OSError as e: lost = e.errno == errno.EEXIST
check("link-cas", lost and open(tgt).read() == "A", "second claimant gets EEXIST, first content intact")

# 2. flock exclusivity between two descriptors
lk = os.path.join(tmp, "lock")
f1 = open(lk, "w"); fcntl.flock(f1, fcntl.LOCK_EX | fcntl.LOCK_NB)
f2 = open(lk, "w")
try: fcntl.flock(f2, fcntl.LOCK_EX | fcntl.LOCK_NB); got = True
except OSError: got = False
check("flock-excl", not got)

# 3. a supervisor that owns claude's stdin pipe: claude lives while the pipe is open, exits when the supervisor dies (EOF)
sup_src = r'''
import os, subprocess, sys, time, json
p = subprocess.Popen([sys.executable, %r, "--print", "--session-id", "s1"], stdin=subprocess.PIPE, stdout=open(%r, "wb"),
                     stderr=subprocess.DEVNULL, start_new_session=True, cwd=%r)
open(%r, "w").write(str(p.pid))
time.sleep(60)
''' % (FAKE, os.path.join(tmp, "claude.out"), tmp, os.path.join(tmp, "claude.pid"))
env = dict(os.environ, FAKE_CLAUDE_STATE=os.path.join(tmp, "fst"), CLAUDE_CONFIG_DIR=os.path.join(tmp, "cfg"))
sup = subprocess.Popen([sys.executable, "-c", sup_src], env=env)
for _ in range(100):
    if os.path.exists(os.path.join(tmp, "claude.pid")) and open(os.path.join(tmp, "claude.pid")).read(): break
    time.sleep(0.05)
cpid = int(open(os.path.join(tmp, "claude.pid")).read())
time.sleep(0.3)
alive1 = True
try: os.kill(cpid, 0)
except OSError: alive1 = False
sup.kill(); sup.wait()
time.sleep(0.6)
alive2 = True
try: os.kill(cpid, 0)
except OSError: alive2 = False
# the child was reaped by init (its parent died), so kill(0) fails once it exited
check("pipe-owner-eof", alive1 and not alive2, "claude alive while supervisor lives; exits by itself on stdin EOF when it dies")

# 4. double fork + setsid: survives the death of the launching process group (what `start --detach` does)
launcher_src = r'''
import os, sys, time
pid = os.fork()
if pid:
    os._exit(0)
os.setsid()
pid = os.fork()
if pid:
    os._exit(0)
open(%r, "w").write(str(os.getpid()))
time.sleep(5)
''' % os.path.join(tmp, "daemon.pid")
subprocess.Popen([sys.executable, "-c", launcher_src], start_new_session=True).wait()
time.sleep(0.3)
dpid = int(open(os.path.join(tmp, "daemon.pid")).read())
try: os.kill(dpid, 0); d_alive = True
except OSError: d_alive = False
check("double-fork-detach", d_alive, "daemon outlives its launcher")
try: os.kill(dpid, signal.SIGKILL)
except OSError: pass

# 5. syntax floor: the fake (and the runner) must parse as Python 3.6 (needs python >= 3.8 to check)
if sys.version_info >= (3, 8):
    try: ast.parse(open(FAKE).read(), feature_version=(3, 6)); ok = True
    except SyntaxError as e: ok = False
    check("py36-syntax", ok)
else:
    check("py36-syntax", True, "skipped (python < 3.8)")

# 6. fsync-then-reopen visibility on the same host (cross-host NFS visibility must be measured by `orbit-runner doctor --nfs-probe`)
p = os.path.join(tmp, "events.jsonl")
w = open(p, "ab"); w.write(b'{"x":1}\n'); w.flush(); os.fsync(w.fileno())
check("append-visible", os.path.getsize(p) == 8)
print("python", sys.version.split()[0])
sys.exit(0 if all(ok for _, ok, _ in res) else 1)
