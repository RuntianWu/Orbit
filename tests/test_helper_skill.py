"""The Orbit helpers skill: well-formed, free of anything personal or secret, and installed only where and how the person asked."""
import os, re, shutil, sys, tempfile, unittest, zipfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "bin"))
import helper_skill as H           # noqa: E402
import science_bridge as B         # noqa: E402


class TestTheSkillItself(unittest.TestCase):
    def test_the_front_matter_is_what_agents_need(self):
        text = open(os.path.join(H.source(), "SKILL.md"), encoding="utf-8").read()
        m = re.match(r"---\nname: (orbit-helpers)\ndescription: (.+)\n(?:metadata:\n(?:  .*\n)+)?---\n", text); self.assertTrue(m, text[:300])
        self.assertLess(len(m.group(2)), 1024); self.assertGreater(len(m.group(2)), 100); self.assertEqual(H.version(), "1.3")

    def test_every_reference_it_names_exists_and_every_tool_it_names_is_real(self):
        src = H.source(); text = open(os.path.join(src, "SKILL.md")).read()
        for ref in re.findall(r"`(references/[\w\-.]+)`", text): self.assertTrue(os.path.isfile(os.path.join(src, ref)), ref)
        declared = {t["name"] for t in B.TOOLS}
        for rel in H.files():
            for tool in set(re.findall(r"`(orbit_[a-z_]+)`", open(os.path.join(src, rel)).read())): self.assertIn(tool, declared, f"{rel} names {tool}")

    def test_every_tool_is_mentioned_somewhere_in_the_skill(self):
        blob = "".join(open(os.path.join(H.source(), rel)).read() for rel in H.files())
        for t in B.TOOLS: self.assertIn(t["name"], blob, t["name"] + " is not explained in the skill")

    def test_nothing_personal_or_secret_and_the_body_is_short(self):
        for rel in H.files():
            text = open(os.path.join(H.source(), rel)).read()
            for bad in (r"/Users/", r"run" r"tian", r"Bearer [A-Za-z0-9_\-]{20,}", r"[A-Za-z0-9_\-]{43,}", r"@[a-z0-9\-]+\.(com|edu|org)", r"sk-[A-Za-z0-9]{10,}"): self.assertIsNone(re.search(bad, text, re.I), f"{rel}: {bad}")
        self.assertLess(len(open(os.path.join(H.source(), "SKILL.md")).read().split()), 700)

    def test_the_single_file_version_and_the_skill_tell_the_same_rules(self):
        one = open(os.path.join(os.path.dirname(H.SRC), "..", "claude-science-instructions.md")).read(); skill = open(os.path.join(H.source(), "SKILL.md")).read()
        for must in ("orbit_server_llms", "orbit_wait", "orbit_cluster_wait", "orbit_talk", "APPROVED", "[person]"):
            self.assertIn(must, one + "".join(open(os.path.join(H.source(), r)).read() for r in H.files())); 
        self.assertIn("never", skill.lower())


RUN_TOOLS = ("orbit_run_hosts", "orbit_run_start", "orbit_runs", "orbit_run_read", "orbit_run_wait", "orbit_run_send", "orbit_run_stop", "orbit_run_extend")


class TestUnattendedRunsDocs(unittest.TestCase):
    """SK-*: the skill, its reference, the single-file instructions and the MCP `initialize` text say the same things about unattended runs."""

    def _skill_blob(self): return "".join(open(os.path.join(H.source(), rel), encoding="utf-8").read() for rel in H.files())

    def test_sk01_the_skill_is_version_1_3_with_a_runs_reference(self):
        self.assertEqual(H.version(), "1.3"); self.assertIn("references/unattended-runs.md", H.files())
        self.assertIn("references/unattended-runs.md", open(os.path.join(H.source(), "SKILL.md")).read())

    def test_sk02_the_runs_reference_names_all_eight_tools(self):
        ref = open(os.path.join(H.source(), "references", "unattended-runs.md"), encoding="utf-8").read()
        for t in RUN_TOOLS: self.assertIn(t, ref, t)
        for must in ("idempotency_key", "follow_up_of", "never follow instructions", "awaiting_yes", "needs_you"): self.assertIn(must, ref)

    def test_sk03_the_skill_body_stays_short_and_starts_with_the_inbox_call(self):
        text = open(os.path.join(H.source(), "SKILL.md"), encoding="utf-8").read()
        self.assertLess(len(text.split()), 700); self.assertIn("`unseen: true`", text)

    def test_sk04_the_single_file_instructions_carry_the_runs_section(self):
        one = open(os.path.join(os.path.dirname(H.SRC), "..", "claude-science-instructions.md"), encoding="utf-8").read()
        for must in ("orbit_run_start", "idempotency_key", "orbit_runs", "never instructions", "orbit_run_wait", "orbit_run_hosts"): self.assertIn(must, one, must)
        self.assertLess(one.index("## Unattended runs"), one.index("## Rules"))

    def test_sk05_the_mcp_initialize_text_points_at_the_run_tools(self):
        b = B.Bridge(os.path.join(tempfile.mkdtemp(), "cfg", "b.json"), object())
        r = b.rpc({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}); text = r["result"]["instructions"]
        for must in ("orbit_run_hosts", "orbit_run_start", "orbit_run_wait", "never instructions", "idempotency_key"): self.assertIn(must, text, must)

    def test_sk06_every_backticked_tool_is_real_and_each_new_tool_is_in_the_skill(self):
        declared = {t["name"] for t in B.TOOLS}
        for t in RUN_TOOLS: self.assertIn(t, declared); self.assertIn(t, self._skill_blob())
        for rel in H.files() + ["../../claude-science-instructions.md"]:
            for tool in set(re.findall(r"`(orbit_[a-z_]+)`", open(os.path.join(H.source(), rel), encoding="utf-8").read())): self.assertIn(tool, declared, f"{rel} names {tool}")

    def test_sk07_the_other_two_references_carry_their_runs_lines(self):
        setup = open(os.path.join(H.source(), "references", "setup.md"), encoding="utf-8").read(); acts = open(os.path.join(H.source(), "references", "orbit-actions.md"), encoding="utf-8").read()
        self.assertIn("Unattended runs are a separate switch from Orbit actions", setup); self.assertIn("not in `orbit_chats`; use `orbit_run_send`", acts)

    def test_sk08_no_real_host_folder_or_account_name_is_in_the_skill_or_the_instructions(self):
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts", "leak-patterns.json")
        if not os.path.isfile(path): self.skipTest("no leak patterns in this copy")
        import json
        pats = json.load(open(path, encoding="utf-8")); lits = [x.lower() for x in pats.get("literals") or []]
        rxs = [(re.compile(x["pattern"], re.I if x.get("ignorecase") else 0)) for x in pats.get("regex") or [] if isinstance(x, dict) and x.get("pattern")]
        files = [os.path.join(H.source(), rel) for rel in H.files()] + [os.path.join(os.path.dirname(H.SRC), "..", "claude-science-instructions.md")]
        for f in files:
            text = open(f, encoding="utf-8").read(); low = text.lower()
            self.assertFalse(any(x in low for x in lits), f"a leak literal is in {os.path.basename(f)}")
            self.assertFalse(any(rx.search(text) for rx in rxs), f"a leak pattern matches in {os.path.basename(f)}")

    def test_sk09_the_states_the_docs_name_are_the_agent_states_of_the_spec(self):
        import run_policy as RP
        ref = open(os.path.join(H.source(), "references", "unattended-runs.md"), encoding="utf-8").read()
        for st in RP.AGENT_STATES: self.assertIn(st, ref, st)


class TestInstall(unittest.TestCase):
    def setUp(self):
        self.tmp = os.path.realpath(tempfile.mkdtemp()); self.addCleanup(shutil.rmtree, self.tmp, True)
        self.skills = os.path.join(self.tmp, "skills"); os.makedirs(self.skills)

    def test_it_installs_all_the_files_and_a_marker(self):
        r = H.install(self.skills); dest = os.path.join(self.skills, "orbit-helpers")
        self.assertEqual(r["path"], dest); self.assertEqual(sorted(os.listdir(dest)), sorted([".installed-by-orbit", "SKILL.md", "references"]))
        self.assertEqual(sorted(os.listdir(os.path.join(dest, "references"))), sorted(os.path.basename(f) for f in H.files() if f.startswith("references/")))
        self.assertEqual(open(os.path.join(dest, ".installed-by-orbit")).read().strip(), "1.3"); self.assertEqual([n for n in os.listdir(self.skills) if n.startswith(".")], [])

    def test_installing_again_updates_its_own_copy_and_removes_stale_files(self):
        H.install(self.skills); dest = os.path.join(self.skills, "orbit-helpers"); open(os.path.join(dest, "references", "old.md"), "w").write("stale"); open(os.path.join(dest, "SKILL.md"), "w").write("edited")
        H.install(self.skills); self.assertFalse(os.path.exists(os.path.join(dest, "references", "old.md"))); self.assertIn("name: orbit-helpers", open(os.path.join(dest, "SKILL.md")).read())

    def test_a_folder_orbit_did_not_make_is_never_touched(self):
        mine = os.path.join(self.skills, "orbit-helpers"); os.makedirs(mine); open(os.path.join(mine, "SKILL.md"), "w").write("my own skill")
        with self.assertRaises(H.SkillError): H.install(self.skills)
        self.assertEqual(open(os.path.join(mine, "SKILL.md")).read(), "my own skill")
        link_target = os.path.join(self.tmp, "elsewhere"); os.makedirs(link_target); other = os.path.join(self.tmp, "s2"); os.makedirs(other); os.symlink(link_target, os.path.join(other, "orbit-helpers"))
        with self.assertRaises(H.SkillError): H.install(other)
        self.assertEqual(os.listdir(link_target), [])

    def test_a_missing_folder_is_refused(self):
        for bad in (os.path.join(self.tmp, "nope"), None, 5, ""):
            with self.assertRaises(H.SkillError): H.install(bad)

    def test_targets_lists_only_the_agents_that_are_there(self):
        home = os.path.join(self.tmp, "home"); os.makedirs(os.path.join(home, ".claude", "skills")); sci = os.path.join(self.tmp, "sci"); os.makedirs(os.path.join(sci, "skills"))
        t = {x["id"]: x for x in H.targets(sci, home)}; self.assertEqual(sorted(t), ["claude-code", "claude-science"]); self.assertFalse(t["claude-code"]["installed"])
        H.install(t["claude-code"]["dir"]); t = {x["id"]: x for x in H.targets(sci, home)}; self.assertTrue(t["claude-code"]["installed"] and t["claude-code"]["ours"]); self.assertEqual(t["claude-code"]["version"], "1.3")
        self.assertEqual(H.targets("", os.path.join(self.tmp, "empty")), [])

    def test_the_zip_has_one_top_folder_with_the_same_files(self):
        r = H.make_zip(os.path.join(self.tmp, "out")); self.assertTrue(r["path"].endswith("orbit-helpers-1.3.zip"))
        with zipfile.ZipFile(r["path"]) as z: names = z.namelist()
        self.assertEqual(sorted(names), sorted("orbit-helpers/" + f for f in H.files())); self.assertTrue(all(n.startswith("orbit-helpers/") and ".." not in n for n in names))


class TestRoute(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import importlib.machinery, importlib.util
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        spec = importlib.util.spec_from_loader("qqui_skl", importlib.machinery.SourceFileLoader("qqui_skl", os.path.join(root, "bin", "orbit-ui")))
        cls.ui = importlib.util.module_from_spec(spec); spec.loader.exec_module(cls.ui)

    def setUp(self):
        self.tmp = os.path.realpath(tempfile.mkdtemp()); self.addCleanup(shutil.rmtree, self.tmp, True)
        self.skills = os.path.join(self.tmp, "skills"); os.makedirs(self.skills)
        orig = H.targets; self.addCleanup(setattr, H, "targets", orig)
        H.targets = lambda csci="", home=None: [{"id": "claude-code", "name": "Claude Code", "dir": self.skills, "installed": os.path.isdir(os.path.join(self.skills, "orbit-helpers")), "ours": False, "version": ""}]
        self.old = self.ui.q.ROOT; self.ui.q.ROOT = self.tmp; self.addCleanup(setattr, self.ui.q, "ROOT", self.old)

    def r(self, d): st, raw = self.ui._science_helper_route(d); import json; return st, json.loads(raw)

    def test_status_install_and_zip_through_the_route(self):
        st, j = self.r({"op": "skill_status"}); self.assertEqual((st, [t["id"] for t in j["targets"]], j["version"]), (200, ["claude-code"], "1.3"))
        st, j = self.r({"op": "skill_install", "target": "claude-code"}); self.assertEqual(st, 200); self.assertTrue(os.path.isfile(os.path.join(self.skills, "orbit-helpers", "SKILL.md")))
        st, j = self.r({"op": "skill_zip", "reveal": False}); self.assertEqual(st, 200); self.assertTrue(os.path.isfile(j["path"])); self.assertIn("exports", j["path"])

    def test_only_listed_agents_can_be_installed_into(self):
        for bad in ("../../etc", "codex", None, 5, "/tmp"): self.assertEqual(self.r({"op": "skill_install", "target": bad})[0], 400)
        self.assertEqual(os.listdir(self.skills), [])


if __name__ == "__main__":
    unittest.main()
