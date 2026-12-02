"""Prune: agent proposes, controller checks and posts, only a Slack-verified user reply with the current hash deletes."""
import json
import os
import subprocess
from pathlib import Path

import pytest

from watcher import loop as loop_mod
from watcher.prune import Pruner, list_hash, parse_proposal
from watcher.slack import Slack
from watcher.state import State


class FakeSlack:
    enabled = True

    def __init__(self, verified=True):
        self.posts: list[tuple[str, str | None]] = []
        self.verified = verified
        self.verify_calls = []

    def post(self, text, thread_ts=None):
        self.posts.append((text, thread_ts))
        return f"{100 + len(self.posts)}.0"

    def verify_user_message(self, ts, thread, text):
        self.verify_calls.append((ts, thread, text))
        return self.verified


def runner_with(jobs: dict[str, str]):
    """Fake slurm.run: `jobs` maps job id -> batch script text."""
    def run(cmd, timeout=60, **kw):
        if cmd[0] == "squeue":
            return subprocess.CompletedProcess(cmd, 0, "\n".join(jobs) + "\n", "")
        if cmd[:3] == ["scontrol", "show", "job"]:
            return subprocess.CompletedProcess(cmd, 0, f"JobId={cmd[3]} WorkDir=/w Command=/nonexistent\n", "")
        if cmd[:3] == ["scontrol", "write", "batch_script"]:
            return subprocess.CompletedProcess(cmd, 0, jobs[cmd[3]], "")
        raise AssertionError(cmd)
    return run


@pytest.fixture
def env(tmp_path):
    target = tmp_path / "repo"; target.mkdir()
    data = tmp_path / "data" / "h0"
    runs = {}
    for run, steps in (("r1", (5, 10)), ("r2", (5,))):
        for n in steps:
            ck = data / run / f"checkpoint-{n}"; ck.mkdir(parents=True)
            (ck / "adapter_model.safetensors").write_bytes(b"x" * 10)
            m = data / run / f"merged-{n}"; m.mkdir()
            (m / "model.safetensors").write_bytes(b"y" * 1000)
            runs[(run, n)] = str(m)
    old = 1_000_000_000
    for root, dirs, files in os.walk(data):
        for x in dirs + files:
            os.utime(os.path.join(root, x), (old, old))
    cfg = {"_target": str(target), "_state": str(target / ".watcher"),
           "prune": {"rules": [{"name": "merged", "pattern": rf"^{data}/(?P<run>[^/]+)/merged-(?P<n>\d+)$",
                                "require": ["../checkpoint-{n}/adapter_model.safetensors"]}],
                     "min_depth": 3, "min_age_hours": 1}}
    st = State(target / ".watcher")
    return cfg, st, data, runs


def make(env, jobs=None, slack=None, **over):
    cfg, st, data, runs = env
    cfg = {**cfg, "prune": {**cfg["prune"], **over}}
    return Pruner(cfg, st, slack, runner=runner_with(jobs or {}))


def test_parse_and_hash():
    paths = parse_proposal("# reason\n/a/b/\n\n/a/b\n/c\n")
    assert paths == ["/a/b", "/c"] and list_hash(paths) == list_hash(["/a/b", "/c"]) != list_hash(["/c", "/a/b"])


def test_checks(env, tmp_path):
    cfg, st, data, runs = env
    (data / "r2" / "checkpoint-5" / "adapter_model.safetensors").write_bytes(b"")          # empty keep-file
    os.symlink(data / "r1", data / "link")
    git = data / "r9" / "merged-1"; (git / ".git").mkdir(parents=True)
    (data / "r9" / "checkpoint-1").mkdir(); (data / "r9" / "checkpoint-1" / "adapter_model.safetensors").write_text("a")
    pr = make(env, jobs={"77": f"bash eval.sh {data}/r1/checkpoint-10\n"})
    ok, skipped = pr.check([runs[("r1", 5)], runs[("r2", 5)], f"{data}/link/merged-5", str(git),
                            str(tmp_path / "elsewhere"), "relative/x", str(data / "r1" / "checkpoint-5")])
    why = {s["path"]: s["why"] for s in skipped}
    assert ok == [] and len(why) == 7
    assert "parent dir is used by live job 77" in why[runs[("r1", 5)]]
    assert "keep-file missing or empty" in why[runs[("r2", 5)]]
    assert "symlink" in why[f"{data}/link/merged-5"]
    assert why[str(git)] == "contains .git"
    assert why[str(tmp_path / "elsewhere")] == "missing"
    assert why["relative/x"] == "not an absolute path"
    assert why[str(data / "r1" / "checkpoint-5")] == "matches no prune rule"


def test_in_use_path_only_and_recent(env):
    cfg, st, data, runs = env
    pr = make(env, jobs={"77": f"bash eval.sh {data}/r1/checkpoint-10\n"},
              rules=[{**cfg["prune"]["rules"][0], "in_use": "path"}])
    ok, skipped = pr.check([runs[("r1", 5)], runs[("r1", 10)]])
    assert [i["path"] for i in ok] == [runs[("r1", 5)], runs[("r1", 10)]]
    pr = make(env, jobs={"77": f"--model {runs[('r1', 10)]} --x"}, rules=[{**cfg["prune"]["rules"][0], "in_use": "path"}])
    ok, skipped = pr.check([runs[("r1", 10)]])
    assert skipped[0]["why"] == "used by live job 77"
    os.utime(Path(runs[("r2", 5)]) / "model.safetensors")   # touched now
    ok, skipped = make(env).check([runs[("r2", 5)]])
    assert "modified within" in skipped[0]["why"]


def write_proposal(pr, pid, paths):
    (pr.proposals / f"{pid}.txt").write_text("# merged weights; adapters kept\n" + "\n".join(paths) + "\n")


def test_full_flow(env):
    cfg, st, data, runs = env
    sl = FakeSlack()
    pr = make(env, slack=sl)
    paths = [runs[("r1", 5)], runs[("r1", 10)], runs[("r2", 5)]]
    write_proposal(pr, "m1", paths)
    assert pr.tick() == 1 and pr.tick() == 0          # posted once
    rec = pr.m["m1"]; h = rec["hash"]
    assert rec["status"] == "awaiting" and len(rec["ok"]) == 3 and f"approve prune m1 {h}" in sl.posts[-1][0]
    # not from Slack -> refused, nothing deleted
    assert pr.handle_reply({"source": "cli", "ts": "1.0"}, f"approve prune m1 {h}")
    assert "only as Slack DMs" in sl.posts[-1][0] and all(os.path.isdir(p) for p in paths)
    # Slack can't confirm -> refused
    sl.verified = False
    pr.handle_reply({"source": "slack", "ts": "2.0"}, f"approve prune m1 {h}")
    assert "couldn't confirm" in sl.posts[-1][0] and all(os.path.isdir(p) for p in paths)
    sl.verified = True
    # wrong / missing hash -> refused
    pr.handle_reply({"source": "slack", "ts": "3.0"}, "approve prune m1 deadbeef")
    pr.handle_reply({"source": "slack", "ts": "3.1"}, "approve prune m1")
    assert all(os.path.isdir(p) for p in paths) and "needs the current hash" in sl.posts[-1][0]
    # approved: deleted, keep-files intact, ledger + note + proposal moved
    assert pr.handle_reply({"source": "slack", "ts": "4.0"}, f"approve prune m1 {h}")
    assert not any(os.path.exists(p) for p in paths)
    assert (data / "r1" / "checkpoint-5" / "adapter_model.safetensors").exists()
    assert pr.m["m1"]["status"] == "done" and len(pr.m["m1"]["deleted"]) == 3
    led = [json.loads(l) for l in (pr.dir / "ledger.jsonl").read_text().splitlines()]
    assert led[0]["id"] == "m1" and len(led[0]["deleted"]) == 3
    assert "prune m1" in st.notes.read_text() and (pr.dir / "done" / "m1.txt").exists()
    assert "deleted 3 dir(s)" in sl.posts[-1][0]
    # replay of the same approval does nothing
    pr.handle_reply({"source": "slack", "ts": "4.0"}, f"approve prune m1 {h}")
    assert "is done" in sl.posts[-1][0]


def test_changed_after_post_and_recheck_at_run(env):
    cfg, st, data, runs = env
    sl = FakeSlack()
    pr = make(env, slack=sl)
    write_proposal(pr, "m2", [runs[("r1", 5)]])
    pr.tick(); h = pr.m["m2"]["hash"]
    write_proposal(pr, "m2", [runs[("r1", 5)], runs[("r2", 5)]])      # agent edits the list after posting
    pr.handle_reply({"source": "slack", "ts": "5.0"}, f"approve prune m2 {h}")
    assert "changed since it was posted" in sl.posts[-1][0] and os.path.isdir(runs[("r1", 5)])
    pr.tick(); h2 = pr.m["m2"]["hash"]
    assert h2 != h and pr.m["m2"]["status"] == "awaiting"
    # a job starts using r2 between post and approval: rechecked at run time, skipped
    pr.run = runner_with({"88": f"x {data}/r2/checkpoint-5"})
    pr.handle_reply({"source": "slack", "ts": "6.0"}, f"approve prune m2 {h2}")
    assert not os.path.exists(runs[("r1", 5)]) and os.path.isdir(runs[("r2", 5)])
    assert "used by live job 88" in sl.posts[-1][0]


def test_over_cap_reject_and_other_cluster(env):
    cfg, st, data, runs = env
    sl = FakeSlack()
    pr = make(env, slack=sl, max_paths_per_run=1)
    write_proposal(pr, "big", [runs[("r1", 5)], runs[("r2", 5)]])
    pr.tick()
    assert pr.m["big"]["status"] == "over_cap" and "can't be approved" in sl.posts[-1][0]
    pr.handle_reply({"source": "slack", "ts": "7.0"}, f"approve prune big {pr.m['big']['hash']}")
    assert os.path.isdir(runs[("r1", 5)]) and "not awaiting" in sl.posts[-1][0]
    n = len(sl.posts)
    assert pr.handle_reply({"source": "slack", "ts": "8.0"}, "approve prune nosuch abcdef12")
    assert len(sl.posts) == n and sl.verify_calls[-1][0] != "8.0"      # silent, and no Slack round trip
    pr2 = make(env, slack=sl)
    write_proposal(pr2, "small", [runs[("r2", 5)]]); pr2.tick()
    pr2.handle_reply({"source": "slack", "ts": "9.0"}, "reject prune small")
    assert pr2.m["small"]["status"] == "rejected" and os.path.isdir(runs[("r2", 5)])


def test_no_rules_nothing_passes(env):
    ok, skipped = make(env, rules=[]).check([env[3][("r1", 5)]])
    assert ok == [] and skipped[0]["why"] == "matches no prune rule"


# ---- Slack verification ------------------------------------------------------
def test_verify_user_message(tmp_path, monkeypatch):
    tok = tmp_path / "tok"; tok.write_text("x"); uid = tmp_path / "uid"; uid.write_text("U1")
    cfg = {"_target": str(tmp_path), "_state": str(tmp_path / ".w"), "slurm": {"cluster": "babel"},
           "slack": {"bot_token_file": str(tok), "user_id_file": str(uid)}}
    s = Slack(cfg, State(tmp_path / ".w"))
    s.channel = "D1"
    msgs = {"10.0": {"ts": "10.0", "user": "U1", "text": "[babel] approve prune m1 abcdef12"},
            "11.0": {"ts": "11.0", "user": "U1", "bot_id": "B1", "text": "approve prune m1 abcdef12"},
            "12.0": {"ts": "12.0", "user": "U2", "text": "approve prune m1 abcdef12"}}
    calls = []
    monkeypatch.setattr(s, "_api_get", lambda method, q: calls.append((method, q)) or {"ok": True, "messages": [msgs[q["latest"]]] if q["latest"] in msgs else []})
    assert s.verify_user_message("10.0", None, "approve prune m1 abcdef12")
    assert not s.verify_user_message("10.0", None, "approve prune m1 00000000")
    assert not s.verify_user_message("11.0", None, "approve prune m1 abcdef12")     # bot
    assert not s.verify_user_message("12.0", None, "approve prune m1 abcdef12")     # someone else
    assert not s.verify_user_message("99.0", None, "approve prune m1 abcdef12")     # never sent
    assert s.verify_user_message("10.0", "5.0", "approve prune m1 abcdef12")
    assert calls[-1][0] == "conversations.replies" and calls[-1][1]["ts"] == "5.0"


# ---- loop routing ------------------------------------------------------------
def test_loop_routes_approval_before_chat(env, monkeypatch):
    cfg, st, data, runs = env
    cfg = {**cfg, "slurm": {"cluster": "t"}, "claude": {"classify_unknown": False}}
    L = loop_mod.Loop(Path(cfg["_target"]), cfg)
    turns = []
    monkeypatch.setattr(loop_mod, "run_turn", lambda *a, **k: turns.append(a) or {})
    sl = FakeSlack()
    L.prune.slack = sl
    L.prune.run = runner_with({})
    write_proposal(L.prune, "m3", [runs[("r2", 5)]]); L.prune.tick()
    h = L.prune.m["m3"]["hash"]
    (L.state.inbox / "x.json").write_text(json.dumps({"ts": "1.0", "thread_ts": None, "text": f"approve prune m3 {h}",
                                                      "source": "cli"}))
    L.process_inbox([3])
    assert turns == [] and os.path.isdir(runs[("r2", 5)]) and "only as Slack DMs" in sl.posts[-1][0]
