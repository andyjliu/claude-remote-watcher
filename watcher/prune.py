"""Approved deletion of regenerable data ("prune"): the agent proposes, the user approves on Slack,
the controller checks and deletes.

Agents never get `rm` (it stays denied in both settings files). Instead:

1. A turn writes a proposal: <state>/prune/proposals/<id>.txt, one absolute path per line (`#` lines are
   comments; put the reason there). It deletes nothing.
2. The controller (this module, in the watcher loop, not a Claude turn) checks every path against the
   `prune.rules` in the config, sizes it, and posts the result to Slack with a short hash of the list:
   "reply `approve prune <id> <hash>`". A changed file gets a new hash and a new post.
3. Only a Slack DM that Slack itself confirms came from the user (re-fetched by ts; inbox files and
   `watch say` don't count) and names the current hash approves it. The controller then re-runs every
   check against fresh squeue data, deletes what still passes, reports disk before/after, appends a line
   to agent_notes.md and a record to <state>/prune/ledger.jsonl.

Checks for each path (all must pass, else the path is skipped and reported):
  - absolute, no symlink anywhere in it (realpath == path), an existing directory, not a mount point,
    at least `min_depth` components deep, not $HOME, not the watched dir or anything containing it,
    not inside <state>, no `.git` inside;
  - matches one rule's `pattern` (a full-match regex with named groups) and every `require` file of that
    rule exists and is non-empty (paths relative to the matched dir, formatted with the groups, e.g.
    `../checkpoint-{n}/adapter_model.safetensors`): the thing deleted can be rebuilt from what stays;
  - nothing in it changed in the last `min_age_hours`;
  - no live job of the user mentions it, or (rule `in_use: parent`, the default) its parent dir, in its
    batch script, command, work dir or stdout path.
Caps: `max_paths_per_run` and `max_gb_per_run`. An over-cap proposal can't be approved; split it.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import time
from pathlib import Path

from . import slurm
from .config import get
from .state import State, now_iso

USER = os.environ.get("USER") or os.environ.get("LOGNAME") or "unknown"
ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
APPROVE_RE = re.compile(r"^(approve|reject)\s+prune\s+(\S+)(?:\s+([0-9a-f]{6,64}))?$", re.I)
GiB = 1024 ** 3


def list_hash(paths: list[str]) -> str:
    return hashlib.sha256("\n".join(paths).encode()).hexdigest()[:8]


def parse_proposal(text: str) -> list[str]:
    """Paths in file order, de-duplicated; comments and blank lines dropped; trailing slashes stripped."""
    out: list[str] = []
    for line in text.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        s = s.rstrip("/") or "/"
        if s not in out:
            out.append(s)
    return out


class Pruner:
    def __init__(self, cfg: dict, state: State, slack=None, runner=slurm.run):
        self.cfg = cfg
        self.state = state
        self.slack = slack
        self.run = runner
        self.target = Path(cfg["_target"])
        self.dir = state.dir / "prune"
        self.proposals = self.dir / "proposals"
        self.enabled = bool(get(cfg, "prune.enabled", True))
        self.rules = [r for r in (get(cfg, "prune.rules", []) or []) if isinstance(r, dict) and r.get("pattern")]
        self.min_depth = int(get(cfg, "prune.min_depth", 4))
        self.min_age_h = float(get(cfg, "prune.min_age_hours", 2))
        self.max_paths = int(get(cfg, "prune.max_paths_per_run", 50))
        self.max_gb = float(get(cfg, "prune.max_gb_per_run", 500))
        self.approval_h = float(get(cfg, "prune.approval_hours", 48))
        self.disk_cmd = get(cfg, "prune.disk_cmd")
        if self.enabled:
            self.proposals.mkdir(parents=True, exist_ok=True)

    @property
    def m(self) -> dict:
        return self.state.meta.setdefault("prune", {})

    # ------------------------------------------------------------------ checks
    def rule_for(self, p: str) -> tuple[dict | None, dict]:
        for r in self.rules:
            try:
                mt = re.fullmatch(r["pattern"], p)
            except re.error:
                continue
            if mt:
                return r, mt.groupdict()
        return None, {}

    def structural(self, p: str) -> str | None:
        """Why this path may never be deleted, or None."""
        if not p.startswith("/"):
            return "not an absolute path"
        if os.path.realpath(p) != p:
            return "symlink in the path (or not normalized)"
        if not os.path.isdir(p):
            return "missing" if not os.path.lexists(p) else "not a directory"
        if os.path.ismount(p):
            return "is a mount point"
        if len(Path(p).parts) - 1 < self.min_depth:
            return f"fewer than {self.min_depth} path components"
        home = os.path.realpath(os.path.expanduser("~"))
        tgt = os.path.realpath(self.target)
        sd = os.path.realpath(self.state.dir)
        if p == home or tgt == p or tgt.startswith(p + "/") or sd == p or p.startswith(sd + "/") or sd.startswith(p + "/"):
            return "is or contains the home dir, the watched dir or the watcher state"
        if os.path.exists(os.path.join(p, ".git")):
            return "contains .git"
        return None

    def requires_ok(self, p: str, rule: dict, groups: dict) -> str | None:
        for req in rule.get("require", []) or []:
            try:
                rel = req.format(**groups)
            except (KeyError, IndexError):
                return f"rule {rule.get('name')}: require {req!r} uses a group the pattern lacks"
            f = os.path.normpath(os.path.join(p, rel))
            try:
                if not (os.path.isfile(f) and os.path.getsize(f) > 0):
                    return f"keep-file missing or empty: {f}"
            except OSError:
                return f"keep-file unreadable: {f}"
        return None

    def newest_mtime(self, p: str, limit: int = 2000) -> float:
        """Newest mtime of the dir and up to `limit` entries below it (bounded walk)."""
        newest, n = os.lstat(p).st_mtime, 0
        for root, dirs, files in os.walk(p):
            for name in dirs + files:
                try:
                    newest = max(newest, os.lstat(os.path.join(root, name)).st_mtime)
                except OSError:
                    pass
                n += 1
                if n >= limit:
                    return newest
        return newest

    def live_job_texts(self) -> dict[str, str]:
        """job id -> batch script + command + work dir + stdout of every live job of this user."""
        cp = self.run(["squeue", "-u", USER, "-h", "-o", "%i"])
        if cp.returncode != 0:
            raise RuntimeError(f"squeue failed: {(cp.stderr or '').strip()}")
        out: dict[str, str] = {}
        for jid in cp.stdout.split():
            parts = []
            sc = self.run(["scontrol", "show", "job", jid])
            if sc.returncode == 0:
                parts.append(sc.stdout)
            bs = self.run(["scontrol", "write", "batch_script", jid, "-"])
            if bs.returncode == 0:
                parts.append(bs.stdout)
            else:   # older Slurm: read the Command= file
                m = re.search(r"Command=(\S+)", sc.stdout if sc.returncode == 0 else "")
                if m and os.path.isfile(m.group(1)):
                    try:
                        parts.append(Path(m.group(1)).read_text(errors="replace")[:1_000_000])
                    except OSError:
                        pass
            out[jid] = "\n".join(parts)
        return out

    @staticmethod
    def mentions(text: str, p: str) -> bool:
        return re.search(re.escape(p) + r"(?![\w.-])", text) is not None

    def check(self, paths: list[str], jobs: dict[str, str] | None = None) -> tuple[list[dict], list[dict]]:
        """(ok, skipped); each item {"path", "rule"} plus "why" for skipped."""
        jobs = self.live_job_texts() if jobs is None else jobs
        ok, skipped = [], []
        now = time.time()
        for p in paths:
            rule, groups = self.rule_for(p)
            why = self.structural(p)
            if why is None and rule is None:
                why = "matches no prune rule"
            if why is None:
                why = self.requires_ok(p, rule, groups)
            if why is None and self.min_age_h > 0 and now - self.newest_mtime(p) < self.min_age_h * 3600:
                why = f"modified within the last {self.min_age_h:g} h"
            if why is None:
                parent = os.path.dirname(p) if (rule.get("in_use", "parent") == "parent") else None
                for jid, text in jobs.items():
                    if self.mentions(text, p):
                        why = f"used by live job {jid}"; break
                    if parent and self.mentions(text, parent):
                        why = f"its parent dir is used by live job {jid}"; break
            item = {"path": p, "rule": rule.get("name", "?") if rule else None}
            (skipped if why else ok).append({**item, "why": why} if why else item)
        return ok, skipped

    def size(self, p: str) -> int | None:
        try:
            cp = subprocess.run(["du", "-sb", p], capture_output=True, text=True, timeout=600)
            return int(cp.stdout.split()[0]) if cp.returncode == 0 else None
        except (subprocess.TimeoutExpired, ValueError, IndexError, OSError):
            return None

    def disk_report(self, near: str | None) -> str:
        bits = []
        if near:
            try:
                du = shutil.disk_usage(os.path.dirname(near))
                bits.append(f"{du.free / GiB:,.0f} GiB free of {du.total / GiB:,.0f} on its filesystem")
            except OSError:
                pass
        if self.disk_cmd:
            try:
                cp = subprocess.run(shlex.split(str(self.disk_cmd)), capture_output=True, text=True, timeout=180,
                                    cwd=self.target)
                bits.append((cp.stdout or cp.stderr).strip().splitlines()[-1][:300] if (cp.stdout or cp.stderr).strip() else f"rc {cp.returncode}")
            except (subprocess.TimeoutExpired, OSError) as e:
                bits.append(f"disk_cmd failed: {e}")
        return "; ".join(bits) or "(no disk report)"

    # ------------------------------------------------------------------ proposals
    def tick(self) -> int:
        """Post new or changed proposals; expire old ones. Returns how many were posted."""
        if not self.enabled:
            return 0
        posted = 0
        for f in sorted(self.proposals.glob("*.txt")):
            pid = f.stem
            rec = self.m.get(pid) or {}
            if not ID_RE.match(pid):
                if rec.get("status") != "bad_id":
                    self.m[pid] = {"status": "bad_id"}
                    self.say(f"prune proposal file {f.name}: bad id (letters, digits, _ . - only); ignored")
                continue
            try:
                paths = parse_proposal(f.read_text(errors="replace"))
            except OSError:
                continue
            h = list_hash(paths)
            if rec.get("hash") == h and rec.get("status") in ("awaiting", "over_cap", "empty", "done", "rejected", "expired"):
                if rec.get("status") == "awaiting" and time.time() - rec.get("posted_epoch", 0) > self.approval_h * 3600:
                    rec["status"] = "expired"
                    self.say(f"prune {pid} ({h}) expired unapproved after {self.approval_h:g} h", rec.get("thread"))
                continue
            if rec.get("status") in ("done",):
                continue   # an executed proposal is closed; a new list needs a new id
            self.post_proposal(pid, paths, h)
            posted += 1
        return posted

    def post_proposal(self, pid: str, paths: list[str], h: str) -> None:
        ok, skipped = self.check(paths)
        sizes = {i["path"]: self.size(i["path"]) for i in ok}
        total = sum(s or 0 for s in sizes.values())
        if not ok:
            status = "empty"
        elif len(ok) > self.max_paths or total > self.max_gb * GiB:
            status = "over_cap"
        else:
            status = "awaiting"
        lines = [f"prune proposal *{pid}* (hash `{h}`) from the agent: {len(paths)} path(s); "
                 f"{len(ok)} pass the checks, {total / GiB:,.1f} GiB."]
        rules = sorted({i['rule'] for i in ok})
        if ok:
            lines.append(f"rules: {', '.join(rules)}. e.g. {ok[0]['path']}" + (f" … {ok[-1]['path']}" if len(ok) > 1 else ""))
        if skipped:
            lines.append(f"{len(skipped)} skipped:")
            lines += [f"• {s['path']}: {s['why']}" for s in skipped[:15]]
            if len(skipped) > 15:
                lines.append(f"• … {len(skipped) - 15} more (full list: `watch prune {self.target} --show {pid}`)")
        if status == "awaiting":
            lines.append(f"Reply `approve prune {pid} {h}` within {self.approval_h:g} h to delete the {len(ok)} passing path(s) "
                         f"(rechecked at that time), or `reject prune {pid}`. Full list: `watch prune {self.target} --show {pid}`")
        elif status == "over_cap":
            lines.append(f"Over the cap ({self.max_paths} paths / {self.max_gb:g} GiB per run); can't be approved. Ask the agent to split it.")
        else:
            lines.append("Nothing to approve.")
        ts = self.say("\n".join(lines))
        self.m[pid] = {"hash": h, "status": status, "paths": paths, "ok": [i["path"] for i in ok],
                       "skipped": skipped, "bytes": total, "posted": now_iso(), "posted_epoch": time.time(), "thread": ts}
        self.state.logline(f"prune: posted {pid} ({h}): {len(ok)} ok, {len(skipped)} skipped, {total / GiB:.1f} GiB, {status}")

    def say(self, text: str, thread: str | None = None) -> str | None:
        if self.slack is None:
            self.state.logline(f"[prune] {text[:300]}")
            return None
        return self.slack.post(text, thread_ts=thread)

    # ------------------------------------------------------------------ approval
    def handle_reply(self, msg: dict, text: str) -> bool:
        """Approve/reject commands. Returns True when the message was one (handled, answered or refused)."""
        mt = APPROVE_RE.match(text.strip())
        if not mt:
            return False
        verb, pid, h = mt.group(1).lower(), mt.group(2), (mt.group(3) or "").lower()
        thread = msg.get("thread_ts")
        rec = self.m.get(pid)
        if not self.enabled:
            self.say("prune is disabled for this dir (prune.enabled: false)", thread); return True
        if rec is None:   # other clusters/dirs sharing the bot see the same DM; only the owner answers
            self.state.logline(f"prune: {verb} {pid}: no such proposal here; ignoring")
            if thread:
                self.say(f"no prune proposal named {pid}", thread)
            return True
        if msg.get("source") != "slack" or self.slack is None or not getattr(self.slack, "enabled", False):
            self.state.logline(f"prune: refused {verb} {pid} from source {msg.get('source')!r}: only Slack DMs count")
            self.say(f"refused `{verb} prune {pid}`: prune approvals count only as Slack DMs from you", thread); return True
        if not self.slack.verify_user_message(msg.get("ts"), thread, text):
            self.state.logline(f"prune: refused {verb} {pid}: Slack does not confirm message ts={msg.get('ts')} is yours")
            self.say(f"refused `{verb} prune {pid}`: couldn't confirm with Slack that the message is yours", thread); return True
        if verb == "reject":
            if rec.get("status") == "done":
                self.say(f"prune {pid} already ran", thread); return True
            rec["status"] = "rejected"; rec["closed"] = now_iso()
            self.state.note(f"prune {pid} ({rec.get('hash')}) rejected by the user on Slack; nothing deleted.")
            self.say(f"prune {pid} rejected; nothing deleted", thread or rec.get("thread")); return True
        if rec.get("status") != "awaiting":
            self.say(f"prune {pid} is {rec.get('status')}, not awaiting approval", thread); return True
        if not h or not rec["hash"].startswith(h) or len(h) < 6:
            self.say(f"refused: `approve prune {pid}` needs the current hash `{rec['hash']}`", thread); return True
        f = self.proposals / f"{pid}.txt"
        try:
            now_h = list_hash(parse_proposal(f.read_text(errors="replace")))
        except OSError:
            now_h = None
        if now_h != rec["hash"]:
            self.say(f"refused: proposal {pid} changed since it was posted (hash now {now_h}); I'll post the new version", thread)
            return True
        self.execute(pid, rec, reply_thread=thread or rec.get("thread"))
        return True

    def execute(self, pid: str, rec: dict, reply_thread: str | None) -> None:
        ok, skipped = self.check(rec["ok"])
        sizes = {i["path"]: self.size(i["path"]) for i in ok}
        total = sum(s or 0 for s in sizes.values())
        if len(ok) > self.max_paths or total > self.max_gb * GiB:
            rec["status"] = "over_cap"
            self.say(f"prune {pid}: refused at execution, {len(ok)} paths / {total / GiB:,.1f} GiB is over the cap", reply_thread)
            return
        near = ok[0]["path"] if ok else None
        before = self.disk_report(near)
        deleted, failed = [], []
        for i in ok:
            p = i["path"]
            # last-moment structural recheck (cheap) right before each delete
            why = self.structural(p)
            if why:
                skipped.append({**i, "why": f"at delete time: {why}"}); continue
            try:
                shutil.rmtree(p)
            except OSError as e:
                failed.append({**i, "why": f"{type(e).__name__}: {e}"})
            if os.path.lexists(p):
                if not any(x["path"] == p for x in failed):
                    failed.append({**i, "why": "still exists after rmtree"})
            else:
                deleted.append({**i, "bytes": sizes.get(p)})
        after = self.disk_report(near)
        freed = sum(d.get("bytes") or 0 for d in deleted)
        rec.update(status="done", closed=now_iso(), deleted=[d["path"] for d in deleted], failed=failed,
                   skipped_at_run=skipped, freed_bytes=freed, disk_before=before, disk_after=after)
        entry = {"at": now_iso(), "id": pid, "hash": rec["hash"], "deleted": deleted, "skipped": skipped, "failed": failed,
                 "freed_bytes": freed, "disk_before": before, "disk_after": after}
        with open(self.dir / "ledger.jsonl", "a") as fh:
            fh.write(json.dumps(entry) + "\n")
        try:
            done = self.dir / "done"; done.mkdir(exist_ok=True)
            (self.proposals / f"{pid}.txt").rename(done / f"{pid}.txt")
        except OSError:
            pass
        self.state.note(f"prune {pid} ({rec['hash']}) approved on Slack and run by the controller: deleted {len(deleted)} "
                        f"dir(s), ~{freed / GiB:,.0f} GiB by du; {len(skipped)} skipped, {len(failed)} failed. "
                        f"Disk before: {before}. After: {after}. Ledger: {self.dir / 'ledger.jsonl'}")
        msg = [f"prune {pid}: deleted {len(deleted)} dir(s), ~{freed / GiB:,.1f} GiB."]
        for s in (skipped + failed)[:15]:
            msg.append(f"• not deleted {s['path']}: {s['why']}")
        msg += [f"before: {before}", f"after: {after}"]
        self.say("\n".join(msg), reply_thread)
        self.state.logline(f"prune: ran {pid}: {len(deleted)} deleted, {len(skipped)} skipped, {len(failed)} failed, {freed / GiB:.1f} GiB")

    # ------------------------------------------------------------------ CLI
    def describe_rules(self) -> str:
        if not self.rules:
            return "no prune rules configured (prune.rules in cluster.yaml or .watcher/watcher.yaml); nothing can be proposed"
        out = [f"prune rules for {self.target} (caps: {self.max_paths} paths / {self.max_gb:g} GiB per run; "
               f"untouched for {self.min_age_h:g} h; approval window {self.approval_h:g} h):"]
        for r in self.rules:
            out.append(f"- {r.get('name', '?')}: pattern {r['pattern']}; keep-files {r.get('require') or []}; in_use {r.get('in_use', 'parent')}")
        out.append(f"Propose by writing absolute paths, one per line, to {self.proposals}/<id>.txt")
        return "\n".join(out)
