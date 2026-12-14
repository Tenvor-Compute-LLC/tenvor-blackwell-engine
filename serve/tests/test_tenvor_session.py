"""Tenvor Blackwell Engine session routes and keys (added by Tenvor Compute LLC to its fork of Basalt v0.7.3, MIT).

The server side of the engine's --tenvor-session on, against the batch fake engine of test_parallel extended with the
session commands. The fake models the engine's rule (reuse only on reuse=<the sealed epoch>, else cold); what is
tested here is the server: which keys reach the engine line, the routes and their answers, 409 while a request runs,
the match route building the same prompt as the chat route, and --no-monitor keeping no record."""
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest import mock

from serve import frontend, monitor as monitor_module
from serve.engine.process import ProcessEngine, TenvorRequest, tenvor_note_done, tenvor_run_key
from serve.frontend import ChatTemplate
from serve.handler import serve
from serve.service import Service
from serve.tests.test_parallel import FAKE_BATCH
from serve.util.text import ByteTokenizer


def _patch(src: str, old: str, new: str) -> str:
    assert old in src, old[:60]
    return src.replace(old, new, 1)


# The fake engine with a Tenvor session: INFO tenvor_session=1, the TB commands, the reuse/cont keys, every GEN-family
# line logged without its ids, every held prompt's text logged.
FAKE = FAKE_BATCH
FAKE = _patch(FAKE, 'print("INFO engine=0.0.1" + (" text_prompt=1" if fit >= 2 else "") + (f" batch_slots={fit}" if fit >= 2 else "")',
              'print("INFO engine=0.0.1" + (" text_prompt=1" if fit >= 1 else "") + (f" batch_slots={fit}" if fit >= 1 else "")')
FAKE = _patch(FAKE, 'print(f"READY {ready} stop", flush=True)',
              'print("INFO tenvor_session=1 tb_boot=00c0ffee00c0ffee", flush=True)\nprint(f"READY {ready} stop", flush=True)')
FAKE = _patch(FAKE, '''        if l.startswith("PROMPT "):                # PROMPT <nbytes> [plain=..] and the text after the line: held at once
            hold(tok(rd.read(int(l.split()[1])).decode()))''',
              '''        if l.startswith("PROMPT "):                # PROMPT <nbytes> [plain=..] and the text after the line: held at once
            body = rd.read(int(l.split()[1])).decode()
            if tlog:
                open(tlog + ".prompts", "a").write(json.dumps(body) + "\\n")
            hold(tok(body))''')
FAKE = _patch(FAKE, "import os, queue, sys, threading, time\n",
              "import json, os, queue, sys, threading, time\n"
              "tlog = sys.argv[sys.argv.index('--lines') + 1] if '--lines' in sys.argv else None\n"
              "TB = {'epoch': 1000, 'sealed': None, 'last': None, 'forgets': 0}\n")
FAKE = _patch(FAKE, '''    if line.startswith("PMATCH "):''', '''    if line.startswith("TB"):
        if active:
            print("ERR " + line.split()[0] + ": busy", flush=True)
            continue
        if line == "TBSEAL" and tlog and os.path.exists(tlog + ".short"):
            print("ERR TBSEAL: tb_short_refused", flush=True)
        elif line in ("TBFORGET", "TBSEAL") and tlog and os.path.exists(tlog + ".fault"):
            print("ERR " + line + ": tb_forget_incomplete", flush=True)
        elif line == "TBFORGET":
            TB.update(sealed=None, last=None, forgets=TB['forgets'] + 1)
            print(f"TBFORGOT {TB['forgets']} 12 1 0 0.010 4096", flush=True)
        elif line == "TBSEAL":
            last = TB['last']
            k = max((i for i, t in enumerate(last or []) if t == 256), default=0)
            if not last or k <= 0:
                TB.update(sealed=None, last=None)
                print("TBSEALED 0", flush=True)
            else:
                TB['epoch'] += 1
                TB.update(sealed=last[:k], last=None)
                print(f"TBSEALED {TB['epoch']} {k} {len(last)} 0 100 200 " + ",".join(map(str, last[:k])), flush=True)
        elif line.startswith("TBMATCH "):
            _, h, e = line.split()
            p = prompts[int(h)]
            s = TB['sealed']
            ok = s is not None and int(e) == TB['epoch'] and len(p) > len(s) and p[:len(s)] == s
            print(f"TBMATCH {h} {e} {len(p)} {len(s) if ok else 0} {1 if ok else 0}", flush=True)
        elif line == "TBSTATE":
            s = TB['sealed']
            print(f"TBSTATE epoch={TB['epoch']} sealed={1 if s else 0} held={len(s) if s else 0} checks=0 "
                  f"forgets={TB['forgets']} boot=00c0ffee00c0ffee", flush=True)
        continue
    if line.startswith("PMATCH "):''')
FAKE = _patch(FAKE, '''        if slot is not None:
            held_slot.pop(slot, None)             # the run overwrites what the slot held''',
              '''        if tlog:
            open(tlog, "a").write(" ".join(f[:-1]) + "\\n")
        reuse = next((int(x[6:]) for x in f if x.startswith("reuse=")), 0)
        cont = any(x == "cont=1" for x in f)
        mine_ids = [int(x) for x in ids]
        tb_reused = 0
        if reuse:
            s = TB['sealed']
            if s is None or reuse != TB['epoch'] or len(mine_ids) <= len(s) or mine_ids[:len(s)] != s:
                print("ERR tb_reuse_refused", flush=True)
                continue
            tb_reused = len(s)
        TB['sealed'] = None
        if not cont:
            TB['last'] = mine_ids
        if slot is not None:
            held_slot.pop(slot, None)             # the run overwrites what the slot held''')
FAKE = _patch(FAKE, '''        reused = min(max([lcp([int(x) for x in ids], h) for h in held], default=0), len(ids) - 1) if keep else 0''',
              '''        reused = tb_reused''')
FAKE = _patch(FAKE, '''        if s0:
            src = [sstore.get(slot, [])]''', '''        if s0 and False:   # the session fake decides reuse by the keys alone
            src = [sstore.get(slot, [])]''')


class TenvorSession(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        script = Path(self.tmp.name) / "fake_engine.py"
        script.write_text(FAKE, encoding="utf-8")
        self.lines = Path(self.tmp.name) / "lines.log"
        real = subprocess.Popen
        extra = ["--max-running", "1", "--fit", "1", "--continuous", "--slot0solo", "--soloany", "--lines", str(self.lines)]
        with mock.patch.object(subprocess, "Popen", lambda cmd, **kw: real([sys.executable, str(script), *cmd[1:]], **kw)):
            self.engine = ProcessEngine("basalt", extra)
        tok = ByteTokenizer()
        self.svc = Service(self.engine, tok, ChatTemplate.from_file(Path(__file__).resolve().parents[1] / "chat_template.jinja"))
        self.httpd = serve(self.svc, port=0)
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"

    def tearDown(self):
        monitor_module.DISABLED = False
        frontend.TOOLS_AS_SENT = False   # module-wide: the other test modules run with the upstream order
        self.httpd.shutdown()
        self.httpd.server_close()
        self.engine.unload()
        self.tmp.cleanup()

    def body(self, turns, **extra):
        msgs = []
        for i, t in enumerate(turns):
            msgs.append({"role": "user" if i % 2 == 0 else "assistant", "content": t})
        return {"model": "basalt", "messages": msgs, "max_tokens": 16, "reasoning_effort": "none", **extra}

    def post(self, path, body):
        req = urllib.request.Request(self.base + path, data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.status, json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode() or "{}")

    def engine_lines(self):
        return self.lines.read_text().splitlines() if self.lines.exists() else []

    def test_health_names_the_session_and_its_process(self):
        with urllib.request.urlopen(self.base + "/health", timeout=10) as r:
            h = json.loads(r.read().decode())
        self.assertTrue(h["tenvor_session"])
        self.assertEqual(h["tb_boot"], "00c0ffee00c0ffee")

    def test_a_request_without_the_field_carries_no_key_and_reuses_nothing(self):
        code, out = self.post("/v1/chat/completions", self.body(["hello there"]))
        self.assertEqual(code, 200, out)
        self.assertEqual(out["usage"]["prompt_tokens_details"]["cached_tokens"], 0)
        line = self.engine_lines()[-1]
        self.assertNotIn("reuse=", line)
        self.assertNotIn("cont=", line)

    def test_seal_then_an_authorised_continuation_reuses_exactly_the_seal(self):
        code, _ = self.post("/v1/chat/completions", self.body(["hello there"]))
        self.assertEqual(code, 200)
        code, seal = self.post("/tenvor/v1/session/seal", {})
        self.assertEqual(code, 200, seal)
        self.assertGreater(seal["epoch"], 0)
        self.assertEqual(seal["boot"], "00c0ffee00c0ffee")
        n = len(seal["prefix_tokens"])
        self.assertGreater(n, 0)
        follow = self.body(["hello there", "ok, done.", "and then?"])
        code, m = self.post("/tenvor/v1/session/match", {"epoch": seal["epoch"], "request": follow})
        self.assertEqual((code, m["exact"], m["reused_tokens"]), (200, True, n), m)
        code, out = self.post("/v1/chat/completions", {**follow, "tenvor_reuse_epoch": seal["epoch"]})
        self.assertEqual(code, 200, out)
        self.assertEqual(out["usage"]["prompt_tokens_details"]["cached_tokens"], n)
        self.assertEqual(out["timings"]["cache_n"], n)
        self.assertEqual(out["timings"]["prompt_n"], out["usage"]["prompt_tokens"] - n)
        self.assertIn(f"reuse={seal['epoch']}", self.engine_lines()[-1])
        # the same handle again: the seal was taken by the run that used it
        code, out = self.post("/v1/chat/completions", {**follow, "tenvor_reuse_epoch": seal["epoch"]})
        self.assertEqual(code, 400, out)
        self.assertIn("tb_reuse_refused", json.dumps(out))
        self.assertNotIn("epoch=", json.dumps(out))

    def test_a_stale_or_forged_epoch_and_a_wrong_boot_are_refused(self):
        self.post("/v1/chat/completions", self.body(["hello there"]))
        _, seal = self.post("/tenvor/v1/session/seal", {})
        follow = self.body(["hello there", "ok, done.", "and then?"])
        code, out = self.post("/v1/chat/completions", {**follow, "tenvor_reuse_epoch": seal["epoch"] + 7})
        self.assertEqual(code, 400, out)
        code, out = self.post("/v1/chat/completions", {**follow, "tenvor_reuse_epoch": seal["epoch"],
                                                       "tenvor_reuse_boot": "0000000000000001"})
        self.assertEqual(code, 400, out)
        self.assertIn("another engine process", json.dumps(out))
        for bad in (-1, "5", True, 1.5):
            code, out = self.post("/v1/chat/completions", {**follow, "tenvor_reuse_epoch": bad})
            self.assertEqual(code, 400, (bad, out))

    def test_match_builds_the_prompt_the_chat_route_builds(self):
        follow = self.body(["hello there", "ok, done.", "and then?"])
        self.post("/tenvor/v1/session/match", {"epoch": 1, "request": dict(follow)})
        self.post("/v1/chat/completions", follow)
        prompts = [json.loads(x) for x in Path(str(self.lines) + ".prompts").read_text().splitlines()]
        self.assertEqual(len(prompts), 2)
        self.assertEqual(prompts[0], prompts[1])
        # and match ran no engine request
        self.assertEqual(len([x for x in self.engine_lines() if x.split()[0] in ("GEN", "BGEN", "SGEN")]), 1)

    def test_forget_and_state(self):
        self.post("/v1/chat/completions", self.body(["hello there"]))
        code, f = self.post("/tenvor/v1/session/forget", {})
        self.assertEqual(code, 200, f)
        self.assertEqual(f["forgets"], 1)
        self.assertEqual(f["boot"], "00c0ffee00c0ffee")
        with urllib.request.urlopen(self.base + "/tenvor/v1/session", timeout=10) as r:
            st = json.loads(r.read().decode())
        self.assertEqual((st["sealed"], st["held"], st["forgets"]), (False, 0, 1))

    def test_an_incomplete_forget_or_empty_seal_is_never_a_success(self):
        # the engine's forget did not complete (ERR <cmd>: tb_forget_incomplete): the route answers 503, which the bridge
        # takes as a forget not confirmed (it replaces the process tree); never 200 TBFORGOT / TBSEALED 0
        self.post("/v1/chat/completions", self.body(["hello there"]))
        Path(str(self.lines) + ".fault").write_text("1")
        code, f = self.post("/tenvor/v1/session/forget", {})
        self.assertEqual(code, 503, f)
        self.assertEqual(f["error"]["message"], "tb_forget_incomplete")
        code, f = self.post("/tenvor/v1/session/seal", {})
        self.assertEqual(code, 503, f)
        self.assertEqual(f["error"]["message"], "tb_forget_incomplete")

    def test_a_short_done_marks_the_process_and_the_timings(self):
        # guard 1 (round 9): ` tb_short=1` on a DONE/BDONE marks the process for replacement; the reply's timings say so
        from serve.engine import process as p
        from serve.service import request_timings
        p.TB_SHORT = False
        try:
            self.assertNotIn("tb_short", request_timings(10, 2, {"prompt_ms": 1.0, "decode_ms": 1.0}))
            with TenvorRequest(0):
                tenvor_note_done("DONE 4 300 1.0 2.0 stop 0 0 0 0 0 0 0 0.0 300 0 1 tbc=00ab00ab00ab00ab tb_short=1".split())
            self.assertTrue(p.TB_SHORT)
            self.assertTrue(request_timings(10, 2, {"prompt_ms": 1.0, "decode_ms": 1.0})["tb_short"] == 1)
        finally:
            p.TB_SHORT = False

    def test_a_marked_process_refuses_a_seal_and_a_new_engine_is_unmarked(self):
        from serve.engine import process as p
        Path(str(self.lines) + ".short").write_text("1")
        code, f = self.post("/tenvor/v1/session/seal", {})
        self.assertEqual(code, 503, f)
        self.assertEqual(f["error"]["message"], "tb_short_refused")
        p.TB_SHORT = True
        p.tenvor_engine_ready()                  # what a new engine's READY does
        self.assertFalse(p.TB_SHORT)

    def test_the_engine_log_stops_at_its_cap_and_never_raises(self):
        from serve.engine.process import CappedLog
        path = Path(self.tmp.name) / "capped.log"
        log = CappedLog(open(path, "a", encoding="utf-8"), cap=1000)
        for _ in range(50):
            log.write("x" * 99 + "\n")
            log.flush()
        text = path.read_text()
        self.assertLessEqual(path.stat().st_size, 1000 + 200)
        self.assertIn("reached its 0 MB cap", text)
        self.assertEqual(log.write("more\n"), 0)
        log.close()
        self.assertEqual(log.write("after close\n"), 0)   # a closed file is no error either

    def test_session_commands_answer_409_while_a_request_runs(self):
        done = threading.Event()

        def long():
            self.post("/v1/chat/completions", {**self.body(["LONGREPLY " * 4]), "max_tokens": 60})
            done.set()
        t = threading.Thread(target=long)
        t.start()
        deadline = time.time() + 10
        seen = None
        while time.time() < deadline and not done.is_set():
            code, out = self.post("/tenvor/v1/session/forget", {})
            if code == 409:
                seen = out
                break
            time.sleep(0.01)
        t.join(30)
        self.assertIsNotNone(seen, "no 409 while the request ran")
        self.assertEqual(seen["error"]["type"], "busy")

    def test_no_monitor_keeps_no_record(self):
        monitor_module.DISABLED = True
        self.post("/v1/chat/completions", self.body(["a private question"]))
        self.assertEqual(len(self.svc.monitor.records), 0)

    def test_run_keys_inside_and_outside_a_request(self):
        self.assertEqual(tenvor_run_key(), "")
        with TenvorRequest(41):
            self.assertEqual(tenvor_run_key(), " reuse=41")
            self.assertEqual(tenvor_run_key(), "")                              # no run of its own has ended: cold
            tenvor_note_done("DONE 4 300 1.0 2.0 stop 0 0 0 0 0 0 0 0.0 300 0 1 tbc=00ab00ab00ab00ab".split())
            self.assertEqual(tenvor_run_key(), " cont=00ab00ab00ab00ab")
            self.assertEqual(tenvor_run_key(), "")                              # a token is used once
            tenvor_note_done("BDONE 0 9 cancel 1.0 0 0 1 0 0 0 tbc=0000000000000000".split())
            self.assertEqual(tenvor_run_key(), "")
        tenvor_note_done("DONE 4 300 1.0 2.0 stop 0 0 0 tbc=00ab00ab00ab00ab".split())   # outside a request: ignored
        self.assertEqual(tenvor_run_key(), "")

    def test_interleaved_requests_each_keep_their_own_token(self):
        # finding 4, server side: X's later run must never carry the token of Y's run, whatever order lines arrive in
        got, step = {}, [threading.Event() for _ in range(4)]

        def request(name, tok, wait_for, then):
            with TenvorRequest(None):
                tenvor_run_key()                                               # the request's first run
                if wait_for is not None:
                    step[wait_for].wait(5)
                tenvor_note_done(f"BDONE 0 4 stop 1.0 0 0 1 0 0 0 tbc={tok}".split())
                step[then].set()
                step[then + 1 if then < 3 else then].wait(5)
                got[name] = tenvor_run_key()                                   # its wrap-up run
        x = threading.Thread(target=request, args=("x", "1111111111111111", None, 0))
        y = threading.Thread(target=request, args=("y", "2222222222222222", 0, 2))
        x.start(); y.start()
        step[1].set(); step[3].set()
        x.join(5); y.join(5)
        self.assertEqual(got, {"x": " cont=1111111111111111", "y": " cont=2222222222222222"})

    def test_tools_render_as_sent_whatever_ran_before(self):
        # finding 1: without the session an earlier request's tool order reorders a later one's
        tool = lambda n: {"type": "function", "function": {"name": n, "parameters": {"type": "object", "properties": {}}}}
        self.assertTrue(frontend.TOOLS_AS_SENT)
        first = self.body(["use a tool"], tools=[tool("alpha"), tool("beta"), tool("gamma")])
        second = self.body(["use a tool"], tools=[tool("gamma"), tool("beta"), tool("alpha")])
        for b in (first, second):
            code, out = self.post("/v1/chat/completions", b)
            self.assertEqual(code, 200, out)
        prompts = [json.loads(x) for x in Path(str(self.lines) + ".prompts").read_text().splitlines()]
        pos = lambda p: [p.index(n) for n in ("gamma", "beta", "alpha")]
        self.assertEqual(sorted(pos(prompts[1])), pos(prompts[1]), "the second request's tools were reordered")
        self.assertEqual(frontend._TOOL_ORDERS, {})

    def test_pick_slot_ignores_sessions_and_held_prefixes(self):
        self.engine.slot_owner[0] = "someone-else"
        with self.engine.slot_cv:
            self.assertEqual(self.engine.pick_slot([999], 1000, session="me", pin_session=True), 0)


if __name__ == "__main__":
    unittest.main()
