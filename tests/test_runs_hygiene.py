"""HY-01..HY-05: what server runs ships is clean, old-Python safe and stays out of the public mirror (docs/UNATTENDED.md 0.1, 0.2,
10.13, 12.6).

Nothing here reads `config/` of this tree: the private host profiles are never opened by a test (a check that needs them builds its
own profile in a tmp dir). The scan uses the repository's own scanner (`scripts/leak_scan.py`), which discovers the owner's identity
at run time and also applies `scripts/leak-patterns.json`.
"""
import ast
import glob
import json
import os
import re
import subprocess
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.join(ROOT, "bin"))

ORBIT_MODULES = ("run_text", "runs_client", "runs_history", "runs", "run_policy", "run_backend")
SKILL_DIR = os.path.join(ROOT, "docs", "claude-science-skill", "orbit-helpers")
OLD_PYTHONS = [p for p in ("/usr/bin/python3",) if os.path.exists(p)]


def _rel(*parts):
    return os.path.join(ROOT, *parts)


def shipped_files():
    """The files of this build that are mirrored (or that carry the tree's own examples)."""
    out = [_rel("bin", "orbit-runner"), _rel("web", "app6.js"), _rel("docs", "UNATTENDED.md")]
    out += [_rel("bin", m + ".py") for m in ORBIT_MODULES]
    out += sorted(glob.glob(_rel("tests", "fakes", "*")))
    out += sorted(glob.glob(_rel("tests", "fixtures", "runs", "*")))
    for pat in ("test_runner_*.py", "test_runs*.py", "test_run_*.py", "test_web_runs.py", "test_bridge_runs.py"):
        out += sorted(glob.glob(_rel("tests", pat)))
    for dirpath, _dirs, names in os.walk(SKILL_DIR):
        out += [os.path.join(dirpath, n) for n in sorted(names) if n.endswith((".md", ".txt", ".json"))]
    seen, res = set(), []
    for f in out:
        if os.path.isfile(f) and "__pycache__" not in f and f not in seen and not f.endswith(".pyc"):
            seen.add(f)
            res.append(f)
    return res


def _scan(files):
    if not os.path.isfile(os.path.join(ROOT, "scripts", "leak_scan.py")):
        pytest.skip("the leak scanner is a maintainer tool and is not part of this checkout")
    import leak_scan
    return leak_scan.scan_paths(files)


# ---- HY-01 -------------------------------------------------------------------------------------------------------------------------

def test_hy01_shipped_files_contain_no_leak_pattern_and_no_discovered_personal_data():
    files = shipped_files()
    assert len(files) > 40, "the shipped file list shrank to %d files" % len(files)
    rep = _scan(files)
    bad = [f for f in rep.findings if f.kind != "secret"]
    assert not bad, "personal data in shipped files: %s" % sorted({"%s (%s)" % (os.path.basename(f.path), f.kind) for f in bad})
    # a planted fake token is a deliberate fixture of the tests, never of the code, the web page or the docs
    secrets = [f for f in rep.findings if f.kind == "secret" and not os.path.basename(f.path).startswith("test_")
               and "fixtures" not in f.path and "fakes" not in f.path]
    assert not secrets, "a secret-shaped string outside the tests: %s" % sorted({os.path.basename(f.path) for f in secrets})
    # the literals and regexes of the pattern file, applied here as well so the check does not depend on the scanner's own wiring
    path = _rel("scripts", "leak-patterns.json")
    if os.path.isfile(path):
        pats = json.load(open(path, encoding="utf-8"))
        lits = [x.lower() for x in pats.get("literals") or [] if x]
        rxs = [re.compile(x["pattern"], re.I if x.get("ignorecase") else 0) for x in pats.get("regex") or [] if isinstance(x, dict) and x.get("pattern")]
        for f in files:
            try:
                text = open(f, encoding="utf-8").read()
            except (OSError, UnicodeDecodeError):
                continue
            low = text.lower()
            assert not any(x in low for x in lits), "a leak literal is in " + os.path.relpath(f, ROOT)
            assert not any(rx.search(text) for rx in rxs), "a leak pattern matches in " + os.path.relpath(f, ROOT)


def test_hy01b_golden_envelopes_are_placeholder_clean():
    files = sorted(glob.glob(_rel("tests", "fixtures", "runs", "*.json")))
    assert len(files) >= 20
    for f in files:
        text = open(f).read()
        for bad in (os.path.expanduser("~"), "/Us" "ers/", "/private/var", "pytest-of", sys.executable):
            assert bad not in text, "%s carries %r" % (os.path.basename(f), bad)
        data = json.loads(text)
        assert set(data) == {"command", "shape", "example"} and data["command"] == os.path.basename(f)[:-5]


# ---- HY-02 -------------------------------------------------------------------------------------------------------------------------

def test_hy02_the_spec_scans_clean_and_stays_placeholder_clean():
    rep = _scan([_rel("docs", "UNATTENDED.md")])
    assert not rep.findings, [(f.kind, getattr(f, "line", None)) for f in rep.findings]
    text = open(_rel("docs", "UNATTENDED.md"), encoding="utf-8").read()
    for ph in ("example-host", "cluster-a", "ACCT_A", "/shared/example", "someone@example.org"):
        assert ph in text
    for bad in (r"/Us" r"ers/[a-z]", r"hpcalt", r"cassini", r"yuxing"):
        assert not re.search(bad, text, re.I), bad


# ---- HY-03 -------------------------------------------------------------------------------------------------------------------------

def _py_files():
    out = [_rel("bin", "orbit-runner")]
    out += [_rel("bin", m + ".py") for m in ORBIT_MODULES]
    out += sorted(glob.glob(_rel("tests", "fakes", "*.py")))
    for pat in ("test_runner_*.py", "test_runs*.py", "test_run_*.py", "test_web_runs.py", "test_bridge_runs.py"):
        out += sorted(glob.glob(_rel("tests", pat)))
    return [f for f in out if os.path.isfile(f)]


@pytest.mark.skipif(not OLD_PYTHONS, reason="no Python 3.9 on this machine")
@pytest.mark.parametrize("exe", OLD_PYTHONS or ["none"])
def test_hy03_every_new_file_parses_and_every_orbit_module_imports_under_the_oldest_python(exe):
    parse = "import ast,sys\nfor p in sys.argv[1:]:\n    ast.parse(open(p, encoding='utf-8').read(), p)\n"
    files = _py_files()
    assert len(files) > 30
    r = subprocess.run([exe, "-c", parse] + files, capture_output=True, text=True, timeout=300, stdin=subprocess.DEVNULL)
    assert r.returncode == 0, "%s cannot read a new file:\n%s" % (exe, r.stderr[-600:])
    # `dict | None` in a signature parses on 3.9 and fails when the function is defined: only an import finds it
    code = "import sys\nsys.path.insert(0, %r)\nimport importlib\nfor m in %r:\n    importlib.import_module(m)\nprint('ok')\n" % (_rel("bin"), ORBIT_MODULES)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    r = subprocess.run([exe, "-c", code], capture_output=True, text=True, timeout=120, stdin=subprocess.DEVNULL, env=env, cwd=os.path.dirname(ROOT) or "/")
    assert r.returncode == 0 and r.stdout.strip() == "ok", "an Orbit module does not import under %s:\n%s" % (exe, r.stderr[-900:])


def test_hy03b_orbit_modules_start_with_the_future_import_and_use_no_pep604_unions():
    for m in ORBIT_MODULES:
        src = open(_rel("bin", m + ".py"), encoding="utf-8").read()
        tree = ast.parse(src)
        first = tree.body[1] if (tree.body and isinstance(tree.body[0], ast.Expr)) else tree.body[0]
        assert isinstance(first, ast.ImportFrom) and first.module == "__future__" and first.names[0].name == "annotations", m
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                anns = [a.annotation for a in node.args.args + node.args.kwonlyargs if a.annotation is not None]
                if node.returns is not None:
                    anns.append(node.returns)
                for ann in anns:
                    assert not (isinstance(ann, ast.BinOp) and isinstance(ann.op, ast.BitOr)), "%s: PEP 604 union in %s" % (m, node.name)


# ---- HY-04 -------------------------------------------------------------------------------------------------------------------------

def test_hy04_the_runner_and_the_fakes_parse_as_python_3_6():
    for f in [_rel("bin", "orbit-runner"), _rel("tests", "fakes", "fake_claude.py"), _rel("tests", "fakes", "fake_slurm.py"),
              _rel("tests", "fakes", "proto_probe.py")]:
        if not os.path.isfile(f):
            continue
        src = open(f, encoding="utf-8").read()
        ast.parse(src, f, feature_version=(3, 6))
        for banned in ("from __future__ import annotations", "capture_output=", ":=", "removeprefix", "fromisoformat", "zoneinfo",
                       "asyncio.run"):
            assert banned not in src, "%s uses %s (0.2)" % (os.path.basename(f), banned)


# ---- HY-05 -------------------------------------------------------------------------------------------------------------------------

def test_hy05_the_public_mirror_walk_lists_no_config_file():
    """scripts/stage-public.py has no dry mode (it writes its own stage), so its walk is replayed from its source: which top
    folders it walks and what it excludes, applied to this tree. `config/` (the private host profiles, the ledger, the policy and
    audit files) must never be among them."""
    path = _rel("scripts", "stage-public.py")
    if not os.path.isfile(path):
        pytest.skip("no stage-public.py in this copy")
    src = open(path, encoding="utf-8").read()
    tops = ast.literal_eval(re.search(r"for top in (\[[^\]]*\])", src).group(1))
    excl = ast.literal_eval(re.search(r"^EXCLUDE = (\[.*?\n\])", src, re.S | re.M).group(1))
    assert "config" not in tops and not any(t.startswith("config") for t in tops), tops
    listed = []
    for top in tops:
        for r, ds, fs in os.walk(_rel(top)):
            ds[:] = [d for d in ds if d not in ("__pycache__", "node_modules", ".git", "build", "dist")]
            for fn in fs:
                rel = os.path.relpath(os.path.join(r, fn), ROOT)
                if any(rel == e or (e.endswith("/") and rel.startswith(e)) for e in excl):
                    continue
                listed.append(rel)
    assert listed and not [p for p in listed if p.startswith("config" + os.sep) or os.path.basename(p) in ("run_hosts.json", "runs.json", "run_policy.json", "run_audit.jsonl", "run_events.json")]
    # and the private files are not copied by the one-file mirror either: it only takes paths the caller names
    mirror = _rel("scripts", "mirror-public")
    if os.path.isfile(mirror):
        text = open(mirror, encoding="utf-8").read()
        assert "config/" not in text.replace("# ", "") or "refus" in text.lower()
