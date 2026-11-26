#!/usr/bin/env python3
"""fake_slurm: a small stand-in for Slurm, for testing orbit-runner without a cluster (docs/UNATTENDED.md, Appendix B).
Python 3.6+, standard library only.

One script plays every role:

  fake_slurm.py sbatch|squeue|scontrol|scancel|sacct ARGS...   the five client programs (the harness installs one
                                                               shim per name that execs this file)
  fake_slurm.py slurmd [--parent PID]                          the daemon: starts pending jobs, delivers the signals,
                                                               enforces the time limit, reaps the jobs
  fake_slurm.py ctl COMMAND ...                                test controls (below)

State lives in $FAKE_SLURM_DIR: `jobs/<id>.json` (one record per job), `config.json`, `calls.txt` (one line per client
call: the name and its arguments), `slurmd.log`.

The daemon parses `#SBATCH` lines and command-line overrides (-J -A -p -t -c --mem --qos --requeue --no-requeue --open-mode
--signal --dependency=afterany: --begin= --parsable --test-only -o -e), holds a job until its dependencies have ended and
its --begin time has passed, runs the script (`/bin/bash script`, so `exec` in it replaces the batch shell) with SLURM_JOB_ID,
SLURM_RESTART_COUNT (after a requeue), SLURM_JOB_NAME in its own session and with the environment of the submitting process,
sends the --signal signal `lead` seconds before the limit, then SIGCONT+SIGTERM at the limit and SIGKILL after KillWait.
Time limits, the signal lead and KillWait are multiplied by the scale (config `scale`, else $FAKE_SLURM_SCALE, else 1),
the same factor as ORBIT_RUNNER_TIME_SCALE, so `-t 0-00:15:00` at 0.05 is a 45 s allocation. Everything left in the job's
process group when the batch process ends is killed, as the real epilog does.

Controls (`fake_slurm.py ctl ...`; the harness wraps them):
  nodefail ID [--no-requeue] [--hold]   SIGKILL the group; requeue it (restart count + 1, PENDING; --hold keeps it pending)
                                        or end it NODE_FAIL when it was submitted without --requeue / --no-requeue is given
  requeue ID [--hold] [--no-requeue]    preemption or `scontrol requeue`: SIGCONT+SIGTERM to the group (the job stays RUNNING until
                                        the batch process ends or KillWait passes), then the job goes back to PENDING with
                                        the restart count + 1 (--hold keeps it pending); --no-requeue ends it PREEMPTED
  cancel-by UID ID                      cancel as another user (sacct says CANCELLED by UID); `scancel` is cancel-by our uid
  oom ID                                SIGKILL the group, end OUT_OF_MEMORY
  finish ID STATE [RC]                  SIGKILL the group, end in STATE (COMPLETED, FAILED, TIMEOUT, NODE_FAIL, BOOT_FAIL,
                                        PREEMPTED, CANCELLED, ...)
  suspend ID / resume ID                SIGSTOP / SIGCONT the group; squeue shows SUSPENDED
  hold ID / release ID                  keep a pending job from starting / let it go
  purge ID                              the accounting forgets the job (sacct and scontrol print nothing)
  refuse sbatch [--in-job] [MESSAGE] / accept sbatch   (--in-job: only a submission made from inside a job fails)
  refuse-flag FLAG / accept-flag FLAG   sbatch fails when FLAG (for example --begin) is on the command line or in the script
  squeue-finished on|off                `squeue -j ID` lists finished jobs (as some Slurm versions do for a while)
  scale X, killwait SECONDS, requeue-delay SECONDS
  jobs                                  print every job record as JSON
"""
import fcntl
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import time

START_ID = 1900100
LIVE = ("PENDING", "RUNNING", "SUSPENDED")
SHORT = {"PD": "PENDING", "R": "RUNNING", "S": "SUSPENDED", "CD": "COMPLETED", "CA": "CANCELLED", "F": "FAILED",
         "TO": "TIMEOUT", "NF": "NODE_FAIL", "OOM": "OUT_OF_MEMORY", "CG": "COMPLETING"}
SIGNALS = {"USR1": signal.SIGUSR1, "USR2": signal.SIGUSR2, "TERM": signal.SIGTERM, "INT": signal.SIGINT,
           "HUP": signal.SIGHUP, "KILL": signal.SIGKILL, "CONT": signal.SIGCONT}


# ---- state files --------------------------------------------------------------------------------------------------

def state_dir():
    d = os.environ.get("FAKE_SLURM_DIR")
    if not d:
        sys.stderr.write("fake_slurm: FAKE_SLURM_DIR is not set\n")
        sys.exit(2)
    os.makedirs(os.path.join(d, "jobs"), exist_ok=True)
    return d


class Lock(object):
    def __init__(self, d):
        self.path = os.path.join(d, "lock")

    def __enter__(self):
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        fcntl.flock(self.fd, fcntl.LOCK_EX)
        return self

    def __exit__(self, *a):
        fcntl.flock(self.fd, fcntl.LOCK_UN)
        os.close(self.fd)


def read_json(path, default=None):
    try:
        with open(path) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def write_json(path, obj):
    tmp = "%s.tmp-%d" % (path, os.getpid())
    with open(tmp, "w") as fh:
        json.dump(obj, fh)
    os.replace(tmp, path)


def config(d):
    c = read_json(os.path.join(d, "config.json"), {}) or {}
    c.setdefault("scale", float(os.environ.get("FAKE_SLURM_SCALE") or 1.0))
    return c


def save_config(d, c):
    write_json(os.path.join(d, "config.json"), c)


def job_path(d, jid):
    return os.path.join(d, "jobs", "%s.json" % jid)


def all_jobs(d):
    out = {}
    try:
        names = os.listdir(os.path.join(d, "jobs"))
    except OSError:
        return out
    for n in names:
        if n.endswith(".json"):
            j = read_json(os.path.join(d, "jobs", n))
            if j:
                out[j["id"]] = j
    return out


def save_job(d, job):
    write_json(job_path(d, job["id"]), job)


def log_call(d, name, args):
    try:
        with open(os.path.join(d, "calls.txt"), "a") as fh:
            fh.write(name + " " + " ".join(args) + "\n")
    except OSError:
        pass


def log(d, msg):
    try:
        with open(os.path.join(d, "slurmd.log"), "a") as fh:
            fh.write("%s %s\n" % (time.strftime("%H:%M:%S"), msg))
    except OSError:
        pass


# ---- parsing ----------------------------------------------------------------------------------------------------------

VALUE_OPTS = {"-J": "name", "--job-name": "name", "-A": "account", "--account": "account", "-p": "partition",
              "--partition": "partition", "-t": "time", "--time": "time", "-c": "cpus", "--cpus-per-task": "cpus",
              "--mem": "mem", "--qos": "qos", "--open-mode": "open_mode", "--signal": "signal",
              "--dependency": "dependency", "-d": "dependency", "--begin": "begin", "-b": "begin", "-o": "out",
              "--output": "out", "-e": "err", "--error": "err", "-D": "chdir", "--chdir": "chdir", "--export": "export",
              "-n": "ntasks", "--ntasks": "ntasks", "-N": "nodes", "--nodes": "nodes", "--gres": "gres", "-G": "gpus",
              "--gpus": "gpus", "--gpus-per-node": "gpus", "--mail-type": "ignore", "--mail-user": "ignore",
              "-w": "ignore", "--nodelist": "ignore", "-x": "ignore", "--exclude": "ignore", "-C": "ignore",
              "--constraint": "ignore", "--comment": "ignore", "--mem-per-cpu": "ignore", "-a": "ignore",
              "--array": "ignore", "--reservation": "ignore", "--tmp": "ignore", "-q": "ignore"}
FLAG_OPTS = {"--requeue": ("requeue", True), "--no-requeue": ("requeue", False), "--parsable": ("parsable", True),
             "--test-only": ("test_only", True), "--wait": ("ignore", True), "-W": ("ignore", True),
             "-Q": ("ignore", True), "--quiet": ("ignore", True), "-v": ("ignore", True), "--verbose": ("ignore", True),
             "--exclusive": ("ignore", True), "-H": ("hold", True), "--hold": ("hold", True)}


class BadOption(Exception):
    pass


def parse_options(tokens, into, used):
    """Options of one sbatch command line (or one #SBATCH line) into the dict `into`; returns the positional arguments."""
    pos = []
    i = 0
    while i < len(tokens):
        t = tokens[i]
        i += 1
        if t == "--":
            pos += tokens[i:]
            break
        if t.startswith("--"):
            name, eq, val = t.partition("=")
            if name in FLAG_OPTS:
                k, v = FLAG_OPTS[name]
                into[k] = v
                used.append(name)
                continue
            if name in VALUE_OPTS:
                if not eq:
                    if i >= len(tokens):
                        raise BadOption("option '%s' requires an argument" % name)
                    val = tokens[i]
                    i += 1
                into[VALUE_OPTS[name]] = val
                used.append(name)
                continue
            raise BadOption("unrecognized option '%s'" % name)
        if t.startswith("-") and len(t) > 1:
            name = t[:2]
            if name in FLAG_OPTS and len(t) == 2:
                k, v = FLAG_OPTS[name]
                into[k] = v
                used.append(name)
                continue
            if name in VALUE_OPTS:
                val = t[2:]
                if not val:
                    if i >= len(tokens):
                        raise BadOption("option requires an argument -- '%s'" % name[1])
                    val = tokens[i]
                    i += 1
                elif val.startswith("="):
                    val = val[1:]
                into[VALUE_OPTS[name]] = val
                used.append(name)
                continue
            raise BadOption("invalid option -- '%s'" % name[1:])
        pos.append(t)
        pos += tokens[i:]
        break
    return pos


def parse_time(s):
    """Slurm's time formats -> seconds: M, M:S, H:M:S, D-H, D-H:M, D-H:M:S."""
    s = str(s).strip()
    days = 0
    if "-" in s:
        d, s = s.split("-", 1)
        days = int(d)
        parts = [int(x) for x in s.split(":")]
        while len(parts) < 3:
            parts.append(0)
        h, m, sec = parts[:3]
    else:
        parts = [int(x) for x in s.split(":")]
        if len(parts) == 1:
            h, m, sec = 0, parts[0], 0
        elif len(parts) == 2:
            h, m, sec = 0, parts[0], parts[1]
        else:
            h, m, sec = parts[:3]
    return float(days * 86400 + h * 3600 + m * 60 + sec)


def fmt_time(sec):
    sec = int(sec)
    d, r = divmod(sec, 86400)
    h, r = divmod(r, 3600)
    m, s = divmod(r, 60)
    return ("%d-%02d:%02d:%02d" % (d, h, m, s)) if d else ("%02d:%02d:%02d" % (h, m, s))


def parse_begin(s):
    s = str(s).strip()
    if s == "now":
        return time.time()
    m = re.match(r"^now\s*\+\s*([0-9]+)\s*(seconds?|minutes?|hours?|days?)?$", s)
    if m:
        unit = (m.group(2) or "seconds")[0]
        return time.time() + int(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d"):
        try:
            return time.mktime(time.strptime(s, fmt))
        except ValueError:
            continue
    raise BadOption("invalid begin time specification: %s" % s)


def parse_signal(s):
    m = re.match(r"^(B:)?([A-Za-z0-9]+)(?:@([0-9]+))?$", str(s).strip())
    if not m:
        raise BadOption("invalid signal specification: %s" % s)
    name = m.group(2).upper().replace("SIG", "")
    if name.isdigit():
        sig = int(name)
    elif name in SIGNALS:
        sig = int(SIGNALS[name])
    else:
        raise BadOption("invalid signal specification: %s" % s)
    return {"sig": sig, "lead_s": float(m.group(3) or 60), "batch": bool(m.group(1))}


def script_directives(path):
    opts, used = {}, []
    try:
        with open(path) as fh:
            for line in fh:
                st = line.strip()
                if not st:
                    continue
                if st.startswith("#SBATCH"):
                    toks = shlex.split(st[len("#SBATCH"):].strip(), comments=True)
                    parse_options(toks, opts, used)
                    continue
                if st.startswith("#"):
                    continue
                break
    except OSError:
        pass
    return opts, used


def out_name(pattern, jid, name):
    return pattern.replace("%j", jid).replace("%x", name or "").replace("%%", "%")


# ---- client programs ---------------------------------------------------------------------------------------------------

def cmd_sbatch(d, args):
    cfg = config(d)
    if cfg.get("refuse") and (not cfg.get("refuse_in_job") or os.environ.get("SLURM_JOB_ID")):
        sys.stderr.write("sbatch: error: Batch job submission failed: %s\n" % cfg["refuse"])
        return 1
    cl, used_cl = {}, []
    try:
        pos = parse_options(args, cl, used_cl)
    except BadOption as e:
        sys.stderr.write("sbatch: %s\n" % e)
        return 1
    if not pos:
        sys.stderr.write("sbatch: error: This does not look like a batch script.\n")
        return 1
    script = os.path.abspath(pos[0])
    if not os.path.isfile(script):
        sys.stderr.write("sbatch: error: Unable to open file %s\n" % pos[0])
        return 1
    sc, used_sc = script_directives(script)
    for f in cfg.get("refuse_flags") or []:
        if f in used_cl or f in used_sc:
            sys.stderr.write("sbatch: unrecognized option '%s'\n" % f)
            return 1
    opts = dict(sc)
    opts.update(cl)
    try:
        time_s = parse_time(opts["time"]) * 1.0 if opts.get("time") else 3600.0
        if opts.get("time") and re.match(r"^[0-9]+$", str(opts["time"])):
            time_s = float(opts["time"]) * 60.0
        begin = parse_begin(opts["begin"]) if opts.get("begin") else None
        sig = parse_signal(opts["signal"]) if opts.get("signal") else None
    except (BadOption, ValueError) as e:
        sys.stderr.write("sbatch: error: %s\n" % e)
        return 1
    deps = []
    if opts.get("dependency"):
        for m in re.finditer(r"(?:after|afterany|afterok|afternotok)((?::[0-9]+)+)", opts["dependency"]):
            deps += [x for x in m.group(1).split(":") if x]
    with Lock(d):
        nxt_path = os.path.join(d, "next_id")
        nxt = int(read_json(nxt_path, START_ID) or START_ID)
        jid = str(nxt)
        if opts.get("test_only"):
            sys.stderr.write("sbatch: Job %s to start at %s using %s processors on nodes fakenode01 in partition %s\n" % (
                jid, time.strftime("%Y-%m-%dT%H:%M:%S"), opts.get("cpus") or 1, opts.get("partition") or "default"))
            return 0
        write_json(nxt_path, nxt + 1)
        uid = os.getuid()
        job = {"id": jid, "name": opts.get("name") or os.path.basename(script), "account": opts.get("account"),
               "partition": opts.get("partition"), "qos": opts.get("qos"), "time_s": time_s,
               "cpus": opts.get("cpus"), "mem": opts.get("mem"), "requeue": opts.get("requeue", True),
               "open_mode": opts.get("open_mode") or "truncate", "signal": sig, "deps": deps, "begin": begin,
               "script": script, "cwd": os.getcwd(), "out": opts.get("out"), "err": opts.get("err"),
               "env": dict(os.environ), "uid": uid, "submit_ts": time.time(), "state": "PENDING",
               "reason": "Dependency" if deps else "None", "restart_count": 0, "start_ts": None, "end_ts": None,
               "exit": "0:0", "pid": None, "hold": bool(opts.get("hold")), "argv": list(args), "cancel": None,
               "nodefail": None, "force": None, "usr1_sent": False, "term_ts": None, "purged": False,
               "node": None, "gres": opts.get("gres") or opts.get("gpus"), "runs": 0}
        save_job(d, job)
    if opts.get("parsable"):
        print(jid)
    else:
        print("Submitted batch job %s" % jid)
    return 0


def squeue_rows(d, args):
    cfg = config(d)
    jobs = all_jobs(d)
    ids, names, states, fmt, header = None, None, None, "%.18i %.9P %.8j %.8u %.2t %.10M %.6D %R", True
    i = 0
    while i < len(args):
        a = args[i]
        i += 1
        if a in ("-h", "--noheader"):
            header = False
        elif a in ("-j", "--jobs") or a.startswith("--jobs="):
            ids = (a.split("=", 1)[1] if "=" in a else args[i]).split(",")
            if "=" not in a:
                i += 1
        elif a in ("-n", "--name") or a.startswith("--name="):
            names = (a.split("=", 1)[1] if "=" in a else args[i]).split(",")
            if "=" not in a:
                i += 1
        elif a in ("-t", "--states") or a.startswith("--states="):
            v = (a.split("=", 1)[1] if "=" in a else args[i])
            if "=" not in a:
                i += 1
            states = [SHORT.get(x.upper(), x.upper()) for x in v.split(",")]
        elif a in ("-o", "--format") or a.startswith("--format=") or a.startswith("-o"):
            if a in ("-o", "--format"):
                fmt = args[i]
                i += 1
            elif a.startswith("--format="):
                fmt = a.split("=", 1)[1]
            else:
                fmt = a[2:]
        elif a in ("-u", "--user", "-A", "-p"):
            i += 1
    if ids is not None:
        missing = [x for x in ids if x not in jobs or jobs[x].get("purged")]
        listed = []
        for x in ids:
            j = jobs.get(x)
            if not j or j.get("purged"):
                continue
            if j["state"] in LIVE or cfg.get("squeue_finished") or (states and j["state"] in states):
                listed.append(j)
        if missing and not listed:
            return None, "slurm_load_jobs error: Invalid job id specified"
        rows = listed
    else:
        rows = [j for j in jobs.values() if j["state"] in LIVE]
    if names is not None:
        rows = [j for j in rows if j["name"] in names]
    if states is not None:
        rows = [j for j in rows if j["state"] in states]
    rows.sort(key=lambda j: int(j["id"]))
    scale = float(cfg.get("scale") or 1.0)
    now = time.time()

    def field(j, spec):
        code = spec[-1]
        left = ""
        if j["state"] == "RUNNING" and j.get("start_ts"):
            left = fmt_time(max(0.0, (j["start_ts"] + j["time_s"] * scale - now) / scale))
        return {"i": j["id"], "j": j["name"], "T": j["state"], "t": {"PENDING": "PD", "RUNNING": "R", "SUSPENDED": "S"}.get(
            j["state"], "CD"), "L": left or "UNLIMITED", "u": "user", "P": j.get("partition") or "", "a": j.get("account") or "",
            "N": j.get("node") or "", "M": fmt_time(max(0.0, now - (j.get("start_ts") or now))), "r": j.get("reason") or "",
            "R": j.get("reason") or j.get("node") or "",
            "l": fmt_time(j["time_s"]), "D": "1", "S": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(j["start_ts"])) if j.get(
            "start_ts") else "N/A", "q": j.get("qos") or "",
            "b": ("gres/" + str(j.get("gres")) if str(j.get("gres")).startswith("gpu") else "gres/gpu:%s" % (j.get("gres") or j.get("gpus")))
            if (j.get("gres") or j.get("gpus")) else "N/A",
            "V": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(j.get("submit_ts") or now)), "Z": j.get("cwd") or ""}.get(code, "")

    specs = re.findall(r"%[.0-9]*[A-Za-z]", fmt)
    lines = []
    if header:
        lines.append(fmt)
    for j in rows:
        out = fmt
        for sp in specs:
            out = out.replace(sp, field(j, sp), 1)
        lines.append(out)
    return lines, ""


def cmd_squeue(d, args):
    lines, err = squeue_rows(d, args)
    if lines is None:
        sys.stderr.write(err + "\n")
        return 1
    for line in lines:
        print(line)
    return 0


def end_est(job, scale):
    if job.get("end_ts"):
        return job["end_ts"]
    if job.get("start_ts"):
        return job["start_ts"] + job["time_s"] * scale
    return None


def cmd_scontrol(d, args):
    cfg = config(d)
    scale = float(cfg.get("scale") or 1.0)
    toks = [a for a in args if a not in ("-o", "--oneliner")]
    oneline = len(toks) != len(args)
    if len(toks) >= 3 and toks[0] == "show" and toks[1] == "job":
        jid = toks[2]
        j = all_jobs(d).get(jid)
        if not j or j.get("purged"):
            sys.stderr.write("slurm_load_jobs error: Invalid job id specified\n")
            return 1
        e = end_est(j, scale)
        est = lambda t: time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(t)) if t else "Unknown"
        rt = fmt_time(max(0.0, ((j.get("end_ts") or time.time()) - j["start_ts"]) / scale)) if j.get("start_ts") else "00:00:00"
        fields = ["JobId=%s" % j["id"], "JobName=%s" % j["name"], "UserId=user(%d)" % j["uid"], "Priority=1",
                  "JobState=%s" % j["state"], "Reason=%s" % (j.get("reason") or "None"), "Dependency=%s" % (
                      "afterany:" + ":".join(j["deps"]) if j.get("deps") else "(null)"),
                  "Requeue=%d" % (1 if j.get("requeue") else 0), "Restarts=%d" % j.get("restart_count", 0),
                  "RunTime=%s" % rt, "TimeLimit=%s" % fmt_time(j["time_s"]), "SubmitTime=%s" % est(j["submit_ts"]),
                  "StartTime=%s" % est(j.get("start_ts")), "EndTime=%s" % est(e if j["state"] != "PENDING" else None),
                  "Partition=%s" % (j.get("partition") or "default"), "Account=%s" % (j.get("account") or "(null)"),
                  "NodeList=%s" % (j.get("node") or "(null)"), "NumCPUs=%s" % (j.get("cpus") or 1),
                  "Command=%s" % j["script"], "WorkDir=%s" % j["cwd"]]
        print((" " if oneline else "\n   ").join(fields))
        return 0
    sys.stderr.write("scontrol: error: unsupported in the fake: %s\n" % " ".join(args))
    return 1


def cmd_scancel(d, args):
    ids = [a for a in args if re.match(r"^[0-9]+$", a)]
    if not ids:
        sys.stderr.write("scancel: error: No job identification provided\n")
        return 1
    rc = 0
    with Lock(d):
        for jid in ids:
            j = all_jobs(d).get(jid)
            if not j or j["state"] not in LIVE:
                sys.stderr.write("scancel: error: Kill job error on job id %s: Invalid job id specified\n" % jid)
                rc = 1
                continue
            j["cancel"] = {"uid": os.getuid(), "ts": time.time()}
            save_job(d, j)
    return rc


def cmd_sacct(d, args):
    cfg = config(d)
    scale = float(cfg.get("scale") or 1.0)
    ids, cols, noheader, parsable = None, ["JobID", "State", "ExitCode", "Elapsed", "End"], False, False
    i = 0
    while i < len(args):
        a = args[i]
        i += 1
        if a in ("-j", "--jobs"):
            ids = args[i].split(",")
            i += 1
        elif a.startswith("--jobs="):
            ids = a.split("=", 1)[1].split(",")
        elif a in ("-o", "--format"):
            cols = args[i].split(",")
            i += 1
        elif a.startswith("--format="):
            cols = a.split("=", 1)[1].split(",")
        elif a in ("-n", "--noheader"):
            noheader = True
        elif a in ("-P", "--parsable2"):
            parsable = True
    jobs = all_jobs(d)
    sel = [jobs[x] for x in (ids or sorted(jobs, key=int)) if x in jobs and not jobs[x].get("purged")]
    rows = []
    for j in sel:
        st = j["state"]
        if st == "CANCELLED" and j.get("cancel"):
            st = "CANCELLED by %d" % j["cancel"]["uid"]
        end = j.get("end_ts")
        el = ((end or time.time()) - j["start_ts"]) / scale if j.get("start_ts") else 0
        vals = {"JobID": j["id"], "State": st, "ExitCode": j.get("exit") or "0:0", "Elapsed": fmt_time(max(0, el)),
                "End": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(end)) if end else "Unknown",
                "Start": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(j["start_ts"])) if j.get("start_ts") else "Unknown",
                "JobName": j["name"], "Account": j.get("account") or "", "Partition": j.get("partition") or "",
                "NodeList": j.get("node") or "None assigned", "Timelimit": fmt_time(j["time_s"]),
                "AllocCPUS": str(j.get("cpus") or 1), "ReqMem": str(j.get("mem") or ""), "Submit": time.strftime(
                    "%Y-%m-%dT%H:%M:%S", time.localtime(j["submit_ts"]))}
        rows.append("|".join(vals.get(c, "") for c in cols))
    if not noheader:
        print("|".join(cols))
    for r in rows:
        print(r)
    return 0


# ---- controls ----------------------------------------------------------------------------------------------------------

def cmd_ctl(d, args):
    if not args:
        sys.stderr.write("ctl: a command is needed\n")
        return 2
    c, rest = args[0], args[1:]
    with Lock(d):
        cfg = config(d)
        jobs = all_jobs(d)

        def job(i):
            j = jobs.get(i)
            if not j:
                sys.stderr.write("ctl: no job %s\n" % i)
                sys.exit(3)
            return j
        if c == "refuse":
            words = rest[1:]
            cfg["refuse_in_job"] = "--in-job" in words
            cfg["refuse"] = " ".join(w for w in words if w != "--in-job") or "refused by the fake"
        elif c == "accept":
            cfg["refuse"] = None
        elif c == "refuse-flag":
            cfg["refuse_flags"] = sorted(set(cfg.get("refuse_flags") or []) | {rest[0]})
        elif c == "accept-flag":
            cfg["refuse_flags"] = [f for f in cfg.get("refuse_flags") or [] if f != rest[0]]
        elif c == "squeue-finished":
            cfg["squeue_finished"] = rest[0] == "on"
        elif c in ("scale", "killwait", "requeue-delay"):
            cfg[c.replace("-", "_")] = float(rest[0])
        elif c == "nodefail":
            j = job(rest[-1])
            j["nodefail"] = {"requeue": "--no-requeue" not in rest, "hold": "--hold" in rest}
            save_job(d, j)
        elif c == "requeue":
            j = job([a for a in rest if not a.startswith("--")][0])
            j["requeue_req"] = {"requeue": "--no-requeue" not in rest, "hold": "--hold" in rest, "ts": time.time()}
            save_job(d, j)
        elif c == "cancel-by":
            j = job(rest[1])
            j["cancel"] = {"uid": int(rest[0]), "ts": time.time()}
            save_job(d, j)
        elif c == "oom":
            j = job(rest[0])
            j["force"] = {"state": "OUT_OF_MEMORY", "exit": "0:125"}
            save_job(d, j)
        elif c == "finish":
            j = job(rest[0])
            j["force"] = {"state": rest[1].upper(), "exit": "%s:0" % (rest[2] if len(rest) > 2 else 0)}
            save_job(d, j)
        elif c in ("suspend", "resume"):
            j = job(rest[0])
            j["susp"] = c
            save_job(d, j)
        elif c in ("hold", "release"):
            j = job(rest[0])
            j["hold"] = c == "hold"
            save_job(d, j)
        elif c == "purge":
            j = job(rest[0])
            j["purged"] = True
            save_job(d, j)
        elif c == "jobs":
            print(json.dumps(jobs, indent=1, default=str))
            return 0
        else:
            sys.stderr.write("ctl: unknown command %s\n" % c)
            return 2
        save_config(d, cfg)
    return 0


# ---- the daemon ----------------------------------------------------------------------------------------------------------

def killgroup(pgid, sig):
    try:
        os.killpg(pgid, sig)
    except (OSError, ProcessLookupError):
        pass


class Slurmd(object):
    def __init__(self, d, parent=None):
        self.d = d
        self.parent = parent
        self.procs = {}
        self.stop = False

    def run(self):
        def term(_s, _f):
            self.stop = True
        signal.signal(signal.SIGTERM, term)
        signal.signal(signal.SIGINT, term)
        log(self.d, "slurmd up (pid %d)" % os.getpid())
        while not self.stop:
            if self.parent and os.getppid() != self.parent:
                break
            try:
                with Lock(self.d):
                    self.tick()
            except Exception as e:  # keep the daemon alive; the log says what happened
                log(self.d, "tick failed: %r" % (e,))
            time.sleep(0.05)
        self.shutdown()

    def shutdown(self):
        for jid, p in list(self.procs.items()):
            killgroup(p.pid, signal.SIGCONT)
            killgroup(p.pid, signal.SIGKILL)
            try:
                p.wait(timeout=2)
            except Exception:
                pass
        log(self.d, "slurmd down")

    def tick(self):
        cfg = config(self.d)
        scale = float(cfg.get("scale") or 1.0)
        killwait = float(cfg.get("killwait") or max(0.3, 30.0 * scale))
        now = time.time()
        jobs = all_jobs(self.d)
        for jid in sorted(jobs, key=int):
            j = jobs[jid]
            before = json.dumps(j, sort_keys=True, default=str)
            if j["state"] == "PENDING":
                self.pending(j, jobs, now, cfg)
            elif j["state"] in ("RUNNING", "SUSPENDED"):
                self.running(j, now, scale, killwait, cfg)
            if json.dumps(j, sort_keys=True, default=str) != before:
                save_job(self.d, j)

    def deps_done(self, j, jobs):
        for dep in j.get("deps") or []:
            dj = jobs.get(dep)
            if dj and dj["state"] in LIVE:
                return False
        return True

    def pending(self, j, jobs, now, cfg):
        if j.get("cancel"):
            self.finish(j, "CANCELLED", "0:15", now)
            return
        if j.get("force"):
            self.finish(j, j["force"]["state"], j["force"]["exit"], now)
            return
        if j.get("hold"):
            j["reason"] = "JobHeldUser"
            return
        if not self.deps_done(j, jobs):
            j["reason"] = "Dependency"
            return
        if j.get("begin") and now < j["begin"]:
            j["reason"] = "BeginTime"
            return
        if j.get("requeued_at") and now < j["requeued_at"] + float(cfg.get("requeue_delay") or 0.3):
            return
        self.start(j, now)

    def start(self, j, now):
        env = dict(j.get("env") or {})
        env.update({"SLURM_JOB_ID": j["id"], "SLURM_JOBID": j["id"], "SLURM_JOB_NAME": j["name"],
                    "SLURM_SUBMIT_DIR": j["cwd"], "SLURM_NODELIST": "fakenode01", "SLURM_JOB_NODELIST": "fakenode01"})
        if j.get("restart_count"):
            env["SLURM_RESTART_COUNT"] = str(j["restart_count"])
        else:
            env.pop("SLURM_RESTART_COUNT", None)
        outp = out_name(j.get("out") or "slurm-%j.out", j["id"], j["name"])
        if not os.path.isabs(outp):
            outp = os.path.join(j["cwd"], outp)
        mode = "ab" if (j.get("open_mode") == "append" or j.get("runs")) else "wb"
        try:
            os.makedirs(os.path.dirname(outp), exist_ok=True)
            out = open(outp, mode)
        except OSError:
            out = open(os.devnull, "wb")
        try:
            p = subprocess.Popen(["/bin/bash", j["script"]], env=env, cwd=j["cwd"], stdin=subprocess.DEVNULL, stdout=out,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        except OSError as e:
            out.close()
            self.finish(j, "FAILED", "1:0", now)
            log(self.d, "job %s did not start: %s" % (j["id"], e))
            return
        out.close()
        self.procs[j["id"]] = p
        j.update(state="RUNNING", reason="None", start_ts=now, end_ts=None, pid=p.pid, node="fakenode01",
                 usr1_sent=False, term_ts=None, runs=int(j.get("runs") or 0) + 1)
        log(self.d, "job %s started (pid %d, restart %d)" % (j["id"], p.pid, j.get("restart_count", 0)))

    def running(self, j, now, scale, killwait, cfg):
        p = self.procs.get(j["id"])
        pid = j.get("pid")
        if j.get("susp"):
            sig = signal.SIGSTOP if j["susp"] == "suspend" else signal.SIGCONT
            killgroup(pid, sig)
            j["state"] = "SUSPENDED" if j["susp"] == "suspend" else "RUNNING"
            j["susp"] = None
        rc = p.poll() if p is not None else 0
        if rc is None:
            self.signals(j, now, scale, killwait)
            return
        # the batch process has ended: the epilog kills what is left of the job
        killgroup(pid, signal.SIGKILL)
        self.procs.pop(j["id"], None)
        rq = j.get("requeue_req")
        if rq:
            j["requeue_req"] = None
            if rq.get("requeue") and j.get("requeue"):
                j.update(state="PENDING", reason="JobHeldAdmin" if rq.get("hold") else "None",
                         restart_count=int(j.get("restart_count", 0)) + 1, start_ts=None, end_ts=None, pid=None,
                         requeued_at=now, hold=bool(rq.get("hold")), term_ts=None)
                log(self.d, "job %s requeued after a signal" % j["id"])
                return
            self.finish(j, "PREEMPTED", "0:15", now)
            return
        nf = j.get("nodefail")
        if nf:
            j["nodefail"] = None
            if nf.get("requeue") and j.get("requeue"):
                j.update(state="PENDING", reason="NodeDown", restart_count=int(j.get("restart_count", 0)) + 1,
                         start_ts=None, end_ts=None, pid=None, requeued_at=now, hold=bool(nf.get("hold")))
                log(self.d, "job %s requeued after a node failure" % j["id"])
                return
            self.finish(j, "NODE_FAIL", "1:0", now)
            return
        if j.get("force"):
            self.finish(j, j["force"]["state"], j["force"]["exit"], now)
        elif j.get("cancel"):
            self.finish(j, "CANCELLED", "0:15", now)
        elif j.get("term_ts") is not None and j.get("timed_out"):
            self.finish(j, "TIMEOUT", "0:15", now)
        elif rc == 0:
            self.finish(j, "COMPLETED", "0:0", now)
        else:
            self.finish(j, "FAILED", ("%d:0" % rc) if rc > 0 else ("0:%d" % -rc), now)

    def signals(self, j, now, scale, killwait):
        pid = j["pid"]
        start = j["start_ts"]
        limit = j["time_s"] * scale
        nf, force = j.get("nodefail"), j.get("force")
        if nf or force:
            killgroup(pid, signal.SIGCONT)
            killgroup(pid, signal.SIGKILL)
            return
        cancel = j.get("cancel")
        if (cancel or j.get("requeue_req")) and j.get("term_ts") is None:
            j["term_ts"] = now
            killgroup(pid, signal.SIGCONT)
            killgroup(pid, signal.SIGTERM)
            return
        sig = j.get("signal")
        if sig and not j.get("usr1_sent") and j["state"] == "RUNNING" and now >= start + limit - sig["lead_s"] * scale:
            j["usr1_sent"] = True
            try:
                if sig.get("batch"):
                    os.kill(pid, sig["sig"])
                else:
                    killgroup(pid, sig["sig"])
            except OSError:
                pass
        if j["state"] == "RUNNING" and now >= start + limit and j.get("term_ts") is None:
            j["term_ts"] = now
            j["timed_out"] = True
            killgroup(pid, signal.SIGCONT)
            killgroup(pid, signal.SIGTERM)
            return
        if j.get("term_ts") is not None and now >= j["term_ts"] + killwait:
            killgroup(pid, signal.SIGKILL)

    def finish(self, j, state, exit_code, now):
        j.update(state=state, exit=exit_code, end_ts=now, pid=None, reason="None")
        log(self.d, "job %s ended %s (%s)" % (j["id"], state, exit_code))


# ---- entry ----------------------------------------------------------------------------------------------------------------

def main(argv):
    name = os.path.basename(argv[0])
    args = argv[1:]
    if name in ("sbatch", "squeue", "scontrol", "scancel", "sacct", "ctl", "slurmd"):
        cmd = name
    elif args:
        cmd, args = args[0], args[1:]
    else:
        sys.stderr.write(__doc__)
        return 2
    d = state_dir()
    if cmd == "slurmd":
        parent = None
        if args[:1] == ["--parent"]:
            parent = int(args[1])
        Slurmd(d, parent).run()
        return 0
    fn = {"sbatch": cmd_sbatch, "squeue": cmd_squeue, "scontrol": cmd_scontrol, "scancel": cmd_scancel,
          "sacct": cmd_sacct, "ctl": cmd_ctl}.get(cmd)
    if fn is None:
        sys.stderr.write("fake_slurm: unknown command %s\n" % cmd)
        return 2
    if cmd != "ctl":
        log_call(d, cmd, args)
    return fn(d, args)


if __name__ == "__main__":
    sys.exit(main(sys.argv))
