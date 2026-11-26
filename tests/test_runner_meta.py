"""RN-D99: the transition table of docs/UNATTENDED.md 4.5 is complete in code, every row has a test, and no run any
test started ever wrote a transition outside the table."""
import glob
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fakes import runner_harness as H  # noqa: E402
from fakes.runner_harness import rh  # noqa: E402,F401

HERE = os.path.dirname(os.path.abspath(__file__))

SPEC_IDS = ["T%02d" % n for n in range(1, 53)]


def covered_in_sources():
    ids = set()
    for p in glob.glob(os.path.join(HERE, "test_runner_*.py")):
        for m in re.finditer(r"@covers\(([^)]*)\)", open(p).read()):
            ids |= set(re.findall(r"T\d\d", m.group(1)))
    return ids


def test_d99_the_table_has_every_row_of_the_spec(rh):
    env = rh.cli("transitions")
    table = env["data"]["transitions"]
    assert sorted(table) == SPEC_IDS
    states = set(env["data"]["states"]) | {"none"}
    assert len(env["data"]["states"]) == 14
    for tid, row in table.items():
        assert set(row["from"]) <= states and set(row["to"]) <= states and row["actor"], tid


def test_d99_every_row_has_a_test(rh):
    missing = set(SPEC_IDS) - covered_in_sources()
    assert not missing, "transitions without a @covers test: %s" % sorted(missing)
    stale = covered_in_sources() - set(SPEC_IDS)
    assert not stale


def test_d99_nothing_outside_the_table_was_observed(rh):
    table = rh.table()
    assert H.OBSERVED <= table, sorted(H.OBSERVED - table)
