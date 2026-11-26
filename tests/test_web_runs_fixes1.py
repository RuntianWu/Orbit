"""Fixes for the verified Server runs web defects, group W (web/app6.js, web/app.js).

Pure helpers above the (function(){ line of app6.js run under Node; behaviour that lives inside the page script is
checked on its source, and the one app.js helper is lifted out of the file and run under Node."""
import json, os, re, shutil, subprocess, unittest

HERE = os.path.dirname(os.path.abspath(__file__))
WEB = os.path.join(os.path.dirname(HERE), "web")


def read(name):
    with open(os.path.join(WEB, name), encoding="utf-8") as f:
        return f.read()


APP6 = read("app6.js")
APP = read("app.js")
PURE = APP6.split("\n(function(){")[0]
NODE = shutil.which("node")


def node_eval(expr, code=None):
    src = (PURE if code is None else code) + "\nconsole.log(JSON.stringify((function(){return " + expr + "})()));"
    r = subprocess.run([NODE, "-e", src], capture_output=True, text=True, timeout=30, env=dict(os.environ, TZ="UTC"))
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


def fn_src(text, name):
    """The text of a top-level `function name(...) {...}` that closes with a brace in column 0."""
    m = re.search(r"^function %s\(.*?\n\}\n" % re.escape(name), text, re.S | re.M)
    assert m, name
    return m.group(0)


@unittest.skipUnless(NODE, "needs node")
class ApprovalPattern(unittest.TestCase):
    """38: 'Don't ask again' on a run approval never defaults to the pattern '*'."""

    def test_exact_command_is_the_suggestion(self):
        r = node_eval("runAskPattern('Bash','{\"command\": \"pytest -q tests\"}')")
        self.assertEqual(r["pattern"], "pytest -q tests")
        self.assertEqual(r["args"], {"command": "pytest -q tests"})

    def test_glob_characters_are_escaped(self):
        # the runner matches with fnmatch: a command with a star must not become a wider rule
        self.assertEqual(node_eval("runAskPattern('Bash','{\"command\": \"rm -rf *\"}').pattern"), "rm -rf [*]")
        self.assertEqual(node_eval("runAskPattern('Bash','{\"command\": \"ls a?[b]\"}').pattern"), "ls a[?][[]b]")

    def test_the_match_text_follows_the_runner(self):
        self.assertEqual(node_eval("runAskPattern('Write','{\"content\": \"x\", \"file_path\": \"/p/a.txt\"}').pattern"), "/p/a.txt")
        self.assertEqual(node_eval("runAskPattern('WebFetch','{\"url\": \"https://example.org/x\"}').pattern"), "https://example.org/x")

    def test_unknown_shape_gets_no_suggestion_never_a_star(self):
        for pv in ('{"command": "a very long comm', 'plain words', '', None, '{"other": 1}', '[1,2]'):
            self.assertEqual(node_eval("runAskPattern('Bash',%s).pattern" % json.dumps(pv)), "", pv)
        self.assertEqual(node_eval("runAskPattern('Bash',{command:'ls'}).pattern"), "ls")      # an object preview works too

    def test_ask_node_passes_a_pattern_and_marks_the_box_as_a_run_prompt(self):
        body = re.search(r"function askNode\(c,it\)\{.*?\n return box\}", APP6, re.S).group(0)
        self.assertIn("suggested_pattern", body)
        self.assertRegex(body, r"\brun:\s*true\b")

    def test_the_input_does_not_prefill_a_star_for_a_run(self):
        body = re.search(r"const alwaysRow=\(\)=>\{.*?box\.appendChild\(row\);inp\.focus\(\);inp\.select\(\)\};", APP, re.S).group(0)
        self.assertNotIn("inp.value=pat||'*'", body)
        self.assertIn("p.run", body)
        # a bare star or an empty pattern in a run is stopped or confirmed before anything is sent
        self.assertRegex(body, r"(?s)if\(p\.run\)\{.*?pv==='\*'&&!confirm\(")
        self.assertRegex(body, r"if\(!pv\)\{toast\(")

    def test_label_shows_the_pattern_shortened(self):
        self.assertIn("patLabel", APP)


@unittest.skipUnless(NODE, "needs node")
class LiveTail(unittest.TestCase):
    """39, 40: the Live tab draws every new row, also once the buffer is full and when a line has several rows."""

    def test_full_buffer_still_yields_the_new_rows(self):
        out = node_eval("(function(){var b=[];for(var i=0;i<2000;i++)b.push({o:i,text:'r'+i});"
                        "var fresh=liveAppend(b,[{o:2000,text:'N1'},{o:2001,text:'N2'}]);"
                        "return [b.length,fresh.map(function(x){return x.text}),b[b.length-1].text,b[0].o]})()")
        self.assertEqual(out, [2000, ["N1", "N2"], "N2", 2])

    def test_every_row_of_one_line_is_kept(self):
        rows = [{"o": 10, "kind": "text", "text": "Claude: look"}, {"o": 10, "kind": "tool", "text": "Looked at /p/a.py"},
                {"o": 10, "kind": "tool", "text": "Ran `pytest -q`"}, {"o": 55, "kind": "result", "text": "Turn finished"}]
        out = node_eval("(function(){var b=[];var f=liveAppend(b,%s);return [b.length,f.length]})()" % json.dumps(rows))
        self.assertEqual(out, [4, 4])
        out = node_eval("(function(){var b=[];appendTail(b,%s);return b.map(function(x){return x.text})})()" % json.dumps(rows))
        self.assertEqual(out, [r["text"] for r in rows])

    def test_a_repeated_fetch_adds_nothing(self):
        rows = [{"o": 10, "kind": "text", "text": "a"}, {"o": 10, "kind": "tool", "text": "b"}, {"o": 40, "kind": "tool", "text": "c"}]
        out = node_eval("(function(){var b=[];liveAppend(b,%s);var f=liveAppend(b,%s);return [b.length,f.length]})()" % (json.dumps(rows), json.dumps(rows)))
        self.assertEqual(out, [3, 0])

    def test_a_repeat_of_the_last_line_with_a_new_row_adds_only_the_new_row(self):
        a = [{"o": 10, "kind": "text", "text": "a"}]
        b = [{"o": 10, "kind": "text", "text": "a"}, {"o": 10, "kind": "tool", "text": "b"}]
        out = node_eval("(function(){var buf=[];liveAppend(buf,%s);var f=liveAppend(buf,%s);return f.map(function(x){return x.text})})()" % (json.dumps(a), json.dumps(b)))
        self.assertEqual(out, ["b"])

    def test_identical_rows_in_one_line_are_not_collapsed(self):
        rows = [{"o": 3, "kind": "tool", "text": "Ran `ls`"}, {"o": 3, "kind": "tool", "text": "Ran `ls`"}]
        self.assertEqual(node_eval("(function(){var b=[];liveAppend(b,%s);return b.length})()" % json.dumps(rows)), 2)

    def test_old_rows_are_still_dropped(self):
        out = node_eval("(function(){var b=[{o:5,kind:'t',text:'x'}];var f=liveAppend(b,[{o:1,text:'old'},{o:4,text:'old2'}]);return [b.length,f.length]})()")
        self.assertEqual(out, [1, 0])

    def test_the_box_is_trimmed_to_its_cap(self):
        out = node_eval("(function(){var kids=[];for(var i=0;i<2005;i++)kids.push({i:i});"
                        "var box={children:kids,get firstChild(){return kids[0]},removeChild:function(){kids.shift()}};"
                        "trimLiveBox(box,2000);return [kids.length,kids[0].i]})()")
        self.assertEqual(out, [2000, 5])

    def test_live_tick_uses_the_fresh_rows(self):
        body = re.search(r"async function liveTick\(\)\{.*?\n RD\.liveT=setTimeout\(liveTick,2000\)\}", APP6, re.S).group(0)
        self.assertIn("liveAppend(", body)
        self.assertNotIn("RD.buf.slice(before)", body)
        self.assertIn("trimLiveBox(", body)


@unittest.skipUnless(NODE, "needs node")
class SignIn(unittest.TestCase):
    """41: the sign-in command is typed with an ssh prefix, because the terminal opens on this Mac."""

    def test_command_gets_an_ssh_prefix(self):
        self.assertEqual(node_eval("runLoginCommand({host:'example-cluster',command:'python3 ~/.orbit/bin/orbit-runner login'})"),
                         "ssh -t example-cluster 'python3 ~/.orbit/bin/orbit-runner login'")

    def test_single_quotes_are_escaped(self):
        cmd = "srun --pty -t 30 bash -lc 'python3 ~/.orbit/bin/orbit-runner login'"
        out = node_eval("runLoginCommand({host:'example-cluster',command:%s})" % json.dumps(cmd))
        self.assertEqual(out, "ssh -t example-cluster 'srun --pty -t 30 bash -lc '\\''python3 ~/.orbit/bin/orbit-runner login'\\'''")

    def test_a_bad_host_gives_no_command(self):
        for h in ("", None, "-oProxyCommand=x", "a b", "x;y", "$(id)"):
            self.assertEqual(node_eval("runLoginCommand({host:%s,command:'x'})" % json.dumps(h)), "", h)
        self.assertEqual(node_eval("runLoginCommand({host:'h'})"), "")
        self.assertEqual(node_eval("runLoginCommand(null)"), "")

    def test_help_sheet_uses_the_prefixed_command(self):
        body = re.search(r"async function runsLoginHelp\(hostId\)\{.*?\{sub:label\}\)\}", APP6, re.S).group(0)
        self.assertIn("runLoginCommand(", body)
        self.assertNotIn("terminalDo(t.command", body)
        self.assertNotIn("'A terminal opened on '+label+'. Run `'", body)


@unittest.skipUnless(NODE, "needs node")
class SlashText(unittest.TestCase):
    """42: only the known commands consume the box; a path or any other text is sent, an unknown command is not lost."""

    def kind(self, t):
        return node_eval("runSlashKind(%s)" % json.dumps(t))

    def test_known_commands(self):
        for t in ("/stop", "/stop now", "/extend 2h", "/mode plan", "/status", "/STOP"):
            self.assertEqual(self.kind(t), "command", t)

    def test_paths_are_text(self):
        for t in ("/shared/x/results.tsv is empty, please check", "/", "/a/b", "//x", "/tmp"):
            if t == "/tmp":
                self.assertEqual(self.kind(t), "unknown")     # looks like a command word
            else:
                self.assertEqual(self.kind(t), "text", t)
        self.assertEqual(self.kind("hello"), "text")
        self.assertEqual(self.kind(" /stop"), "text")

    def test_unknown_command(self):
        self.assertEqual(self.kind("/dance now"), "unknown")

    def test_unknown_command_keeps_the_text(self):
        body = re.search(r"function runChatSend\(t\)\{.*?\n return false\}", APP6, re.S).group(0)
        self.assertIn("runSlashKind(t)", body)
        # the box is cleared inside the known-command branch only
        self.assertRegex(body, r"kind==='command'\)\{[^\n]*q\.value=''|if\(kind==='command'\)\{\s*q\.value=''")
        self.assertRegex(body, r"(?i)not sent")


class AskBoxPick(unittest.TestCase):
    """64: the key handler answers a visible approval, and a chat's own before a pane's."""

    def pick(self, boxes):
        helper = fn_src(APP, "pickAskBox")
        js = """
function mk(name,vis,inwrap){return {name:name,_keys:function(){},_done:false,getClientRects:function(){return vis?[1]:[]},
 closest:function(s){return s==='#wrap'&&inwrap?{}:null}}}
var boxes=%s.map(function(b){return mk(b[0],b[1],b[2])});
""" % json.dumps(boxes)
        return node_eval("(function(){var p=pickAskBox(boxes);return p?p.name:null})()", helper + js)

    @unittest.skipUnless(NODE, "needs node")
    def test_hidden_pane_box_is_skipped(self):
        self.assertEqual(self.pick([["chat", True, True], ["runs_hidden", False, False]]), "chat")

    @unittest.skipUnless(NODE, "needs node")
    def test_only_hidden_boxes_means_none(self):
        self.assertIsNone(self.pick([["a", False, False], ["b", False, True]]))

    @unittest.skipUnless(NODE, "needs node")
    def test_chat_box_wins_when_several_are_visible(self):
        self.assertEqual(self.pick([["chat", True, True], ["banner", True, False]]), "chat")
        self.assertEqual(self.pick([["banner", True, False], ["runs", True, False]]), "runs")

    @unittest.skipUnless(NODE, "needs node")
    def test_answered_boxes_are_skipped(self):
        helper = fn_src(APP, "pickAskBox")
        js = "var a={_keys:function(){},_done:true,getClientRects:function(){return [1]},closest:function(){return null}};"
        self.assertIsNone(node_eval("pickAskBox([a])||null", helper + js))

    def test_handler_uses_it(self):
        self.assertIn("pickAskBox(", APP.split("function pickAskBox")[1].split("addEventListener('keydown'")[1][:800])


@unittest.skipUnless(NODE, "needs node")
class DetailPoll(unittest.TestCase):
    """65: the poll never redraws the tab under a half-written message; 68: and stops polling when the pane is hidden."""

    def test_typing_helper(self):
        js = """
function box(kids){return {contains:function(n){return kids.indexOf(n)>=0},querySelectorAll:function(){return kids}}}
var inp={tagName:'INPUT',type:'text',value:''},ta={tagName:'TEXTAREA',value:''},cb={tagName:'INPUT',type:'checkbox',value:'on'};
"""
        self.assertTrue(node_eval("runTypingIn(box([inp]),inp)", PURE + js))                      # focused
        self.assertFalse(node_eval("runTypingIn(box([inp,cb]),null)", PURE + js))                 # nothing typed
        self.assertFalse(node_eval("runTypingIn(box([cb]),cb)", PURE + js))                       # a checkbox is not typing
        self.assertTrue(node_eval("(function(){inp.value='half a sent';return runTypingIn(box([inp]),null)})()", PURE + js))
        self.assertTrue(node_eval("(function(){ta.value='why';return runTypingIn(box([ta]),null)})()", PURE + js))
        self.assertFalse(node_eval("(function(){inp.value='   ';return runTypingIn(box([inp]),null)})()", PURE + js))

    def test_redraw_plan(self):
        p = lambda sig, prev, tab, typing: node_eval("runRedrawPlan(%s,%s,%s,%s)" % (json.dumps(sig), json.dumps(prev), json.dumps(tab), json.dumps(typing)))
        self.assertEqual(p("b", "a", "overview", False), {"sig": "b", "draw": True})
        self.assertEqual(p("b", "b", "overview", False), {"sig": "b", "draw": False})
        self.assertEqual(p("b", "a", "live", False), {"sig": "b", "draw": False})
        # typing: no redraw, and the new signature is not recorded, so the next poll redraws
        self.assertEqual(p("b", "a", "overview", True), {"sig": "a", "draw": False})
        self.assertEqual(p("b", "a", "approvals", True), {"sig": "a", "draw": False})

    def test_guard_applies_on_every_path(self):
        body = re.search(r"async function detailPoll\(fromList\)\{.*?\nfunction drawDetail\(\)", APP6, re.S).group(0)
        self.assertIn("runRedrawPlan(", body)
        self.assertNotIn("fromList&&$('#rd_body')", body)

    def test_pollers_wait_for_the_pane(self):
        self.assertRegex(APP6, r"RD\.pollT=setInterval\(\(\)=>\{if\(RD\.id&&!document\.hidden&&paneVisible\(\)\)detailPoll\(\)\}")
        self.assertRegex(APP6, r"if\(RD\.id&&paneVisible\(\)\)detailPoll\(true\)")


@unittest.skipUnless(NODE, "needs node")
class Digest(unittest.TestCase):
    """66: a dismissed digest does not come back as an empty sheet."""

    def test_only_unseen_newer_items_are_shown(self):
        items = [{"id": "a", "at": 100, "seen": False}, {"id": "b", "at": 200, "seen": False}, {"id": "c", "at": 300, "seen": True}]
        ids = lambda prev: [i["id"] for i in node_eval("runDigestShow(%s,%d)" % (json.dumps(items), prev))]
        self.assertEqual(ids(0), ["a", "b"])
        self.assertEqual(ids(150), ["b"])
        self.assertEqual(ids(200), [])                      # dismissed at 200 with items still unseen: nothing new to show

    def test_open_digest_returns_when_nothing_is_new(self):
        body = re.search(r"async function openDigest\(\)\{.*?const groups=", APP6, re.S).group(0)
        self.assertIn("runDigestShow(", body)
        self.assertRegex(body, r"if\(!show\.length\)return;")
        self.assertNotIn("D.unseen>0&&!items.length", body)


@unittest.skipUnless(NODE, "needs node")
class StopFlag(unittest.TestCase):
    """67: a stale 'Stopping...' flag does not follow a run that was extended and resumed."""

    def test_state_table(self):
        js = "var M={r1:1000};"
        run = lambda expr: node_eval(expr, PURE + js)
        self.assertEqual(run("runStopState(M,{id:'r1',display:{key:'running'}},1000+5000)"), 1)
        self.assertEqual(run("runStopState(M,{id:'r1',display:{key:'running'}},1000+61000)"), 2)
        self.assertEqual(run("runStopState(M,{id:'zz',display:{key:'running'}},99999)"), 0)

    def test_terminal_clears_the_flag(self):
        js = "var M={r1:1000};"
        out = node_eval("(function(){var a=runStopState(M,{id:'r1',display:{key:'stopped'}},1000+5000);"
                        "var b=runStopState(M,{id:'r1',display:{key:'running'}},1000+90000);return [a,b,'r1' in M]})()", PURE + js)
        self.assertEqual(out, [0, 0, False])               # ended, then resumed a minute later: not "still stopping"

    def test_callers_use_the_card(self):
        self.assertNotIn("stopState(c.id)", APP6)
        self.assertRegex(APP6, r"function stopState\(c\)\{")

    def test_continue_clears_it_and_stop_now_asks(self):
        cont = re.search(r"async function runContinue\(c\)\{.*?\n", APP6 + "\n", re.S)
        body = APP6[APP6.index("async function runContinue(c)"):][:400]
        self.assertIn("delete STOPPING[c.id]", body)
        self.assertNotRegex(APP6, r"case 'stopnow':runStop\(c,'now'\)")
        self.assertNotRegex(APP6, r"b\.onclick=\(\)=>runStop\(c,'now'\)")


if __name__ == "__main__":
    unittest.main()
