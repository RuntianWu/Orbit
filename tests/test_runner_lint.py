"""RN-LINT: the runner and the fakes run on servers with old interpreters (docs/UNATTENDED.md 0.2).

Python 3.6 syntax and standard library only: `ast.parse(src, feature_version=(3, 6))` plus a deny-list of the names
and spellings that parse but fail on 3.6 (or that the spec bans outright). No Python 3.6 is needed on this machine."""
import ast
import os
import re
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
RUNNER = os.path.join(ROOT, "bin", "orbit-runner")
FAKES = [os.path.join(HERE, "fakes", n) for n in ("fake_claude.py", "fake_slurm.py") if os.path.exists(os.path.join(HERE, "fakes", n))]

BANNED_ATTRS = {"removeprefix", "removesuffix", "fromisoformat", "time_ns", "nullcontext", "isascii", "waitstatus_to_exitcode",
                "get_running_loop", "create_task", "fromisocalendar", "monotonic_ns", "perf_counter_ns", "process_time_ns",
                "getpid_ns"}
# more spellings that parse under 3.6 grammar and fail at run time (3.7 to 3.12): math.prod/isqrt/dist, functools.cached_property,
# Path.is_relative_to/with_stem, re.Pattern, ast.unparse, queue.SimpleQueue, int.bit_count, argparse.BooleanOptionalAction ...
BANNED_ATTRS |= {"prod", "isqrt", "dist", "comb", "perm", "cached_property", "is_relative_to", "with_stem", "Pattern", "Match", "unparse",
                 "SimpleQueue", "bit_count", "BooleanOptionalAction", "parse_intermixed_args", "ExceptionGroup", "add_note",
                 "singledispatchmethod", "fmean", "geometric_mean", "pidfd_open", "TaskGroup", "pthread_kill_", "fspath_"}
# `from shlex import join` and the like: the name itself is what is new
BANNED_FROM_NAMES = BANNED_ATTRS | {"join_shlex_"}
BANNED_IMPORTS = {"dataclasses", "zoneinfo", "contextvars", "graphlib", "tomllib", "importlib.metadata", "importlib.resources"}
RUN_BANNED_KW = {"capture_output", "text"}
# keyword arguments that only newer interpreters know, on any call
BANNED_KW_ANY = {"capture_output", "missing_ok", "dirs_exist_ok", "process_group", "exit_on_error"}


def problems(src, name="<src>"):
    out = []
    try:
        tree = ast.parse(src, name, feature_version=(3, 6))
    except SyntaxError as e:
        return ["%s: does not parse as Python 3.6: %s (line %s)" % (name, e.msg, e.lineno)]
    for node in ast.walk(tree):
        line = getattr(node, "lineno", 0)
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__" and any(a.name == "annotations" for a in node.names):
                out.append("%s:%d from __future__ import annotations" % (name, line))
            if node.module in BANNED_IMPORTS:
                out.append("%s:%d import of %s" % (name, line, node.module))
            for a in node.names:
                if a.name in BANNED_FROM_NAMES or (node.module == "shlex" and a.name == "join"):
                    out.append("%s:%d from %s import %s is newer than Python 3.6" % (name, line, node.module, a.name))
        elif isinstance(node, ast.Import):
            for a in node.names:
                if a.name.split(".")[0] in BANNED_IMPORTS or a.name in BANNED_IMPORTS:
                    out.append("%s:%d import of %s" % (name, line, a.name))
        elif isinstance(node, ast.Attribute):
            if node.attr in BANNED_ATTRS:
                out.append("%s:%d .%s is newer than Python 3.6" % (name, line, node.attr))
            if node.attr == "run" and isinstance(node.value, ast.Name) and node.value.id == "asyncio":
                out.append("%s:%d asyncio.run" % (name, line))
        elif isinstance(node, ast.Call):
            f = node.func
            if isinstance(f, ast.Attribute) and f.attr == "run" and isinstance(f.value, ast.Name) and f.value.id == "subprocess":
                for kw in node.keywords:
                    if kw.arg in RUN_BANNED_KW:
                        out.append("%s:%d subprocess.run(%s=...)" % (name, line, kw.arg))
            for kw in node.keywords:
                if kw.arg in BANNED_KW_ANY and not (isinstance(f, ast.Attribute) and f.attr == "run" and isinstance(f.value, ast.Name)
                                                    and f.value.id == "subprocess" and kw.arg in RUN_BANNED_KW):
                    out.append("%s:%d keyword %s= needs a newer Python" % (name, line, kw.arg))
            # Popen/check_output/call(text=True) is 3.7 as well; only the subprocess family takes `text`
            if isinstance(f, ast.Attribute) and isinstance(f.value, ast.Name) and f.value.id == "subprocess" and f.attr in (
                    "Popen", "check_output", "check_call", "call"):
                for kw in node.keywords:
                    if kw.arg == "text":
                        out.append("%s:%d subprocess.%s(text=...)" % (name, line, f.attr))
            if isinstance(f, ast.Attribute) and f.attr == "add_subparsers":
                for kw in node.keywords:
                    if kw.arg == "required":
                        out.append("%s:%d add_subparsers(required=...) is 3.7" % (name, line))
        elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            for side in (node.left, node.right):
                if isinstance(side, ast.Dict) or (isinstance(side, ast.Call) and isinstance(side.func, ast.Name) and side.func.id == "dict"):
                    out.append("%s:%d dict | dict" % (name, line))
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            if getattr(node.args, "posonlyargs", None):
                out.append("%s:%d positional-only parameters" % (name, line))
        if type(node).__name__ in ("NamedExpr", "Match", "TryStar"):
            out.append("%s:%d %s" % (name, line, type(node).__name__))
        if isinstance(node, ast.Try):
            def bare_continues(n):
                # a `continue` of a loop that sits inside the finally block itself is fine; one that belongs to a loop around it is not
                if isinstance(n, ast.Continue):
                    yield n
                elif not isinstance(n, (ast.For, ast.AsyncFor, ast.While, ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
                    for ch in ast.iter_child_nodes(n):
                        for c in bare_continues(ch):
                            yield c
            for stmt in node.finalbody:
                for sub in bare_continues(stmt):
                    out.append("%s:%d continue inside finally is a syntax error before 3.8" % (name, sub.lineno))
        if isinstance(node, (ast.Return, ast.Yield)) and isinstance(node.value, ast.Tuple) and any(
                isinstance(e, ast.Starred) for e in node.value.elts):
            out.append("%s:%d unparenthesized starred return/yield is 3.8" % (name, line))
    # f-string debugging specifier f"{x=}" (it parses on 3.6 as plain text, so look at the f-string source itself)
    try:
        for n in ast.walk(ast.parse(src)):
            if isinstance(n, ast.JoinedStr):
                seg = ast.get_source_segment(src, n) or ""
                if re.search(r"(?<!\{)\{\s*[A-Za-z_][\w.\[\]'\"()]*\s*=\s*(?:![rsa])?(?::[^{}]*)?\}", seg):
                    out.append("%s:%d f-string with {x=}" % (name, n.lineno))
    except SyntaxError:
        pass
    # 3.12 f-string grammar: the string's own quote or a backslash inside a replacement field parses on 3.12 and not before
    if sys.version_info >= (3, 12):
        try:
            for n in ast.walk(ast.parse(src)):
                if isinstance(n, ast.JoinedStr):
                    seg = ast.get_source_segment(src, n) or ""
                    body = seg.lstrip("rRbBuUfF")
                    quote = body[:3] if body[:3] in ('\"\"\"', "'''") else body[:1]
                    for part in n.values:
                        if isinstance(part, ast.FormattedValue):
                            vseg = ast.get_source_segment(src, part.value) or ""
                            if "\\" in vseg or (quote and quote in vseg):
                                out.append("%s:%d f-string field with a backslash or its own quote (3.12 grammar)" % (name, n.lineno))
                                break
        except SyntaxError:
            pass
    return out


def open_problems(src, name="<src>"):
    """Finding 75: every text-mode open() names its encoding (3.6 under a C locale reads and writes ASCII otherwise)."""
    out = []
    for node in ast.walk(ast.parse(src, name)):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "open":
            mode = None
            if len(node.args) >= 2 and isinstance(node.args[1], ast.Constant):
                mode = node.args[1].value
            for kw in node.keywords:
                if kw.arg == "mode" and isinstance(kw.value, ast.Constant):
                    mode = kw.value.value
            if mode is None and (len(node.args) >= 2 or any(k.arg == "mode" for k in node.keywords)):
                continue                                            # a computed mode: not judged here
            if "b" in (mode or ""):
                continue
            if not any(k.arg == "encoding" for k in node.keywords):
                out.append("%s:%d open() in text mode without encoding=" % (name, node.lineno))
    return out


def test_the_runner_parses_as_python_36_and_uses_nothing_newer():
    src = open(RUNNER, encoding="utf-8").read()
    assert problems(src, "orbit-runner") == []


def test_the_fakes_parse_as_python_36():
    assert FAKES
    for p in FAKES:
        assert problems(open(p, encoding="utf-8").read(), os.path.basename(p)) == []


def test_the_runner_is_one_executable_stdlib_file():
    assert os.access(RUNNER, os.X_OK)
    first = open(RUNNER, encoding="utf-8").readline()
    assert first.startswith("#!") and "python3" in first
    tree = ast.parse(open(RUNNER, encoding="utf-8").read())
    std = set(getattr(sys, "stdlib_module_names", ())) or None
    mods = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            mods |= {a.name.split(".")[0] for a in n.names}
        elif isinstance(n, ast.ImportFrom) and n.level == 0 and n.module:
            mods.add(n.module.split(".")[0])
    if std:
        assert mods <= std, mods - std
    for banned in ("yaml", "requests", "numpy", "qqcore", "runs", "runs_client"):
        assert banned not in mods


def test_the_lint_itself_catches_the_banned_spellings():
    bad = {
        "from __future__ import annotations\n": "annotations",
        "import dataclasses\n": "dataclasses",
        "from zoneinfo import ZoneInfo\n": "zoneinfo",
        "import subprocess\nsubprocess.run(['x'], capture_output=True)\n": "capture_output",
        "import subprocess\nsubprocess.run(['x'], text=True)\n": "text",
        "if (n := 3): pass\n": "parse",
        "x = f'{y=}'\n": "f-string",
        "def f(a, /, b): pass\n": "parse",
        "a = {} | {}\n": "dict | dict",
        "s = 'x'.removeprefix('y')\n": "removeprefix",
        "import datetime\ndatetime.datetime.fromisoformat('x')\n": "fromisoformat",
        "import asyncio\nasyncio.run(main())\n": "asyncio.run",
        "match x:\n    case 1: pass\n": "parse",
        "from time import time_ns\n": "from import time_ns",
        "from contextlib import nullcontext\n": "from import nullcontext",
        "from shlex import join\n": "from shlex import join",
        "import math\nmath.prod([1])\n": "math.prod",
        "import functools\nx = functools.cached_property(len)\n": "cached_property",
        "import subprocess\nsubprocess.Popen(['x'], text=True)\n": "Popen text",
        "import subprocess\nsubprocess.check_output(['x'], capture_output=True)\n": "check_output capture_output",
        "import os\nos.unlink('x', missing_ok=True)\n": "missing_ok",
        "import argparse\np = argparse.ArgumentParser()\np.add_subparsers(required=True)\n": "add_subparsers required",
        "def f():\n    for i in x:\n        try:\n            pass\n        finally:\n            continue\n": "continue in finally",
        "def f(a):\n    return 1, *a\n": "starred return",
    }
    if sys.version_info >= (3, 12):
        bad['x = f"{d["a"]}"\n'] = "f-string with its own quote"
        bad["x = f'{chr(10)} {\"\\n\".join(y)}'\n"] = "f-string with a backslash in a field"
    for src, what in bad.items():
        assert problems(src), "the lint missed: %s" % what
    assert problems("import os\nx = {'a': 1}\nprint(f'{x!r} and {os.sep}')\n") == []
