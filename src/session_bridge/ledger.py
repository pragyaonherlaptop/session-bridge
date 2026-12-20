"""SQLite-backed shared task ledger, cross-agent mailbox, and live inbox watcher.

Storage:
  - ~/.local/share/session-bridge/bridge.db  (SQLite WAL mode, 0600)
  - ~/.local/share/session-bridge/LEDGER.md  (auto-rendered Markdown board, 0600)

Python 3.9+ stdlib only.
"""

from __future__ import annotations

import datetime
import math
import os
import signal
import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from . import paths

VALID_TASK_STATUSES = (
    "in_progress",
    "needs_review",
    "changes_requested",
    "approved",
    "blocked",
    "done",
)
VALID_BALL_WITH = ("claude", "antigravity", "codex", "gemini", "user", "none")
KNOWN_ROLES = ("claude", "antigravity", "codex", "gemini")
VALID_QUOTA_STATUSES = ("available", "low", "rate_limited", "unknown")


def valid_ball_with() -> Tuple[str, ...]:
    """Return allowed ``ball_with`` owners plus any comma-separated ``SESSION_BRIDGE_EXTRA_BALL_WITH``."""
    raw_extra = os.environ.get("SESSION_BRIDGE_EXTRA_BALL_WITH", "")
    if not raw_extra.strip():
        return VALID_BALL_WITH
    out: List[str] = list(VALID_BALL_WITH)
    for item in raw_extra.split(","):
        clean = item.strip().lower()
        if clean and clean not in out:
            out.append(clean)
    return tuple(out)
VALID_MESSAGE_KINDS = (
    "handoff",
    "review_request",
    "review_verdict",
    "question",
    "note",
    "wake_request",
)

DELIVERY_LIVE = "live_wakeup"
DELIVERY_QUEUED = "queued_for_next_turn"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS tasks (
    slug TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'in_progress',
    ball_with TEXT NOT NULL DEFAULT 'none',
    owner_session TEXT NOT NULL DEFAULT '',
    worktree TEXT NOT NULL DEFAULT '',
    branch TEXT NOT NULL DEFAULT '',
    commit_sha TEXT NOT NULL DEFAULT '',
    pr_url TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    next_step TEXT NOT NULL DEFAULT '',
    updated_by TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_slug TEXT NOT NULL DEFAULT '',
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    workspace TEXT NOT NULL DEFAULT '',
    reply_to_id INTEGER,
    kind TEXT NOT NULL DEFAULT 'note',
    subject TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL,
    notified_at TEXT,
    acked_at TEXT,
    acked_by TEXT
);

CREATE TABLE IF NOT EXISTS message_notifications (
    message_id INTEGER NOT NULL,
    session_key TEXT NOT NULL,
    notified_at TEXT NOT NULL,
    PRIMARY KEY (message_id, session_key)
);

CREATE INDEX IF NOT EXISTS idx_messages_recipient_ack ON messages(recipient, acked_at);
CREATE INDEX IF NOT EXISTS idx_messages_ack ON messages(acked_at);
CREATE INDEX IF NOT EXISTS idx_messages_task ON messages(task_slug);
CREATE INDEX IF NOT EXISTS idx_msg_notif_session ON message_notifications(session_key);

-- Heartbeat rows written by each running `wait-inbox`; cleared on exit/timeout.
-- Used by send_message to report whether delivery is live_wakeup or queued_for_next_turn.
CREATE TABLE IF NOT EXISTS watchers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    target TEXT NOT NULL,
    session_prefix TEXT NOT NULL DEFAULT '',
    task_slug TEXT NOT NULL DEFAULT '',
    workspace TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'inbox',
    pid INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    expires_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS agent_quotas (
    agent TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'unknown',
    window_left_pct REAL,
    weekly_left_pct REAL,
    resets_at REAL,
    blocked_until REAL,
    source TEXT NOT NULL DEFAULT 'manual',
    note TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
"""


def _resolve_storage(data_dir: Optional[Path] = None) -> Tuple[Path, Path, Path]:
    base = Path(data_dir) if data_dir is not None else paths.bridge_data_dir()
    return base, base / "bridge.db", base / "LEDGER.md"


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")


def _pid_alive(pid: Optional[int]) -> bool:
    return paths.pid_alive(pid)


def _connect(data_dir: Optional[Path] = None) -> Tuple[sqlite3.Connection, Path, Path, Path]:
    base, db_path, ledger_md_path = _resolve_storage(data_dir)
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    paths.chmod_dir_0700(base)
    conn = sqlite3.connect(str(db_path), timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=3000")
    conn.executescript(SCHEMA_SQL)
    for alter_sql in (
        "ALTER TABLE watchers ADD COLUMN kind TEXT NOT NULL DEFAULT 'inbox'",
        "ALTER TABLE watchers ADD COLUMN workspace TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE messages ADD COLUMN workspace TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE messages ADD COLUMN reply_to_id INTEGER",
    ):
        try:
            conn.execute(alter_sql)
        except sqlite3.OperationalError:
            pass
    try:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_messages_reply_to ON messages(reply_to_id)")
    except sqlite3.OperationalError:
        pass
    paths.enforce_db_permissions(base, db_path)
    return conn, base, db_path, ledger_md_path


def _commit_and_secure(conn: sqlite3.Connection, base: Path, db_path: Path) -> None:
    conn.commit()
    paths.enforce_db_permissions(base, db_path)


def _render_ledger_md(conn: sqlite3.Connection, db_path: Path, ledger_md_path: Path) -> None:
    tasks = [dict(r) for r in conn.execute("SELECT * FROM tasks ORDER BY updated_at DESC").fetchall()]
    unread = [
        dict(r)
        for r in conn.execute("SELECT * FROM messages WHERE acked_at IS NULL ORDER BY id DESC LIMIT 30").fetchall()
    ]

    lines: List[str] = [
        "# Cross-Agent Session Ledger",
        "",
        f"_Auto-generated at {_now_iso()} from `{db_path}`._",
        "",
        "## Active Tasks",
        "",
    ]
    active = [t for t in tasks if t["status"] != "done"]
    done = [t for t in tasks if t["status"] == "done"]

    if not active:
        lines.append("_No active tasks._")
    else:
        lines.append("| Slug | Status | Ball With | Branch / Commit | Worktree | Updated |")
        lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
        for t in active:
            br = t["branch"] or "-"
            if t["commit_sha"]:
                br = f"`{br}` @ `{t['commit_sha'][:8]}`"
            else:
                br = f"`{br}`"
            wt = f"`{t['worktree']}`" if t["worktree"] else "-"
            lines.append(
                f"| **{t['slug']}** — {t['title']} | `{t['status']}` | **{t['ball_with']}** | {br} | {wt} | {t['updated_at']} |"
            )
        lines.append("")
        for t in active:
            lines.append(f"### `{t['slug']}`: {t['title']}")
            lines.append(
                f"- **Status:** `{t['status']}` | **Ball with:** `{t['ball_with']}` | **Updated by:** `{t['updated_by'] or '-'}`"
            )
            if t["worktree"]:
                lines.append(f"- **Worktree:** `{t['worktree']}`")
            if t["branch"] or t["commit_sha"]:
                lines.append(f"- **Branch / Commit:** `{t['branch']}` `{t['commit_sha']}`")
            if t["pr_url"]:
                lines.append(f"- **PR:** {t['pr_url']}")
            if t["summary"]:
                lines.append(f"- **Summary:** {t['summary']}")
            if t["next_step"]:
                lines.append(f"- **Next step:** {t['next_step']}")
            lines.append("")

    lines.append("## Unacknowledged Messages")
    lines.append("")
    if not unread:
        lines.append("_Inbox clear._")
    else:
        for m in unread:
            task_part = f" (`{m['task_slug']}`)" if m["task_slug"] else ""
            re_part = f" [re: #{m['reply_to_id']}]" if m.get("reply_to_id") else ""
            ws = str(m.get("workspace") or "").strip()
            ws_part = f" [ws: `{Path(ws).name or ws}`]" if ws else ""
            lines.append(
                f"- **#{m['id']} [{m['kind']}]** `{m['sender']}` -> **`{m['recipient']}`**{task_part}{re_part}{ws_part} ({m['created_at']}): **{m['subject']}**"
            )
    lines.append("")

    if done:
        lines.append("## Recently Completed")
        lines.append("")
        for t in done[:15]:
            lines.append(f"- **`{t['slug']}`** ({t['title']}) — completed {t['updated_at']}")
        lines.append("")

    tmp = ledger_md_path.with_suffix(".md.tmp")
    tmp.write_text("\n".join(lines), encoding="utf-8")
    paths.chmod_file_0600(tmp)
    os.replace(tmp, ledger_md_path)


def upsert_task(
    slug: str,
    title: Optional[str] = None,
    status: Optional[str] = None,
    ball_with: Optional[str] = None,
    owner_session: Optional[str] = None,
    worktree: Optional[str] = None,
    branch: Optional[str] = None,
    commit_sha: Optional[str] = None,
    pr_url: Optional[str] = None,
    summary: Optional[str] = None,
    next_step: Optional[str] = None,
    updated_by: str = "",
    data_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    clean_slug = slug.strip()
    if not clean_slug:
        raise ValueError("slug must be non-empty")
    if status is not None and status not in VALID_TASK_STATUSES:
        raise ValueError(f"status must be one of {VALID_TASK_STATUSES}, got {status!r}")
    allowed_ball = valid_ball_with()
    if ball_with is not None and ball_with not in allowed_ball:
        raise ValueError(f"ball_with must be one of {allowed_ball}, got {ball_with!r}")

    now = _now_iso()
    conn, base, db_path, ledger_md_path = _connect(data_dir)
    try:
        existing_row = conn.execute("SELECT * FROM tasks WHERE slug = ?", (clean_slug,)).fetchone()
        existing = dict(existing_row) if existing_row else {}
        merged = {
            "slug": clean_slug,
            "title": title if title is not None else (existing.get("title") or clean_slug),
            "status": status if status is not None else (existing.get("status") or "in_progress"),
            "ball_with": ball_with if ball_with is not None else (existing.get("ball_with") or "none"),
            "owner_session": owner_session if owner_session is not None else existing.get("owner_session", ""),
            "worktree": worktree if worktree is not None else existing.get("worktree", ""),
            "branch": branch if branch is not None else existing.get("branch", ""),
            "commit_sha": commit_sha if commit_sha is not None else existing.get("commit_sha", ""),
            "pr_url": pr_url if pr_url is not None else existing.get("pr_url", ""),
            "summary": summary if summary is not None else existing.get("summary", ""),
            "next_step": next_step if next_step is not None else existing.get("next_step", ""),
            "updated_by": updated_by or existing.get("updated_by", ""),
            "created_at": existing.get("created_at") or now,
            "updated_at": now,
        }

        conflicts: List[str] = []
        if merged["worktree"] and merged["status"] != "done":
            rows = conn.execute(
                "SELECT slug, owner_session, status FROM tasks WHERE worktree = ? AND slug != ? AND status != 'done'",
                (merged["worktree"], clean_slug),
            ).fetchall()
            for r in rows:
                conflicts.append(
                    f"Worktree {merged['worktree']} is also claimed by active task '{r['slug']}' ({r['status']}, owner={r['owner_session'] or 'unset'})"
                )

        conn.execute(
            """
            INSERT INTO tasks (
                slug, title, status, ball_with, owner_session, worktree, branch,
                commit_sha, pr_url, summary, next_step, updated_by, created_at, updated_at
            ) VALUES (
                :slug, :title, :status, :ball_with, :owner_session, :worktree, :branch,
                :commit_sha, :pr_url, :summary, :next_step, :updated_by, :created_at, :updated_at
            )
            ON CONFLICT(slug) DO UPDATE SET
                title=excluded.title,
                status=excluded.status,
                ball_with=excluded.ball_with,
                owner_session=excluded.owner_session,
                worktree=excluded.worktree,
                branch=excluded.branch,
                commit_sha=excluded.commit_sha,
                pr_url=excluded.pr_url,
                summary=excluded.summary,
                next_step=excluded.next_step,
                updated_by=excluded.updated_by,
                updated_at=excluded.updated_at
            """,
            merged,
        )
        _commit_and_secure(conn, base, db_path)
        _render_ledger_md(conn, db_path, ledger_md_path)
        out: Dict[str, Any] = {"task": merged, "ledger_markdown": str(ledger_md_path)}
        if conflicts:
            out["warnings"] = conflicts
        return out
    finally:
        conn.close()


def list_tasks(
    status: str = "",
    ball_with: str = "",
    slug: str = "",
    include_done: bool = False,
    data_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    _, db_path, ledger_md_path = _resolve_storage(data_dir)
    if not db_path.is_file():
        return {"tasks": [], "unread_messages_total": 0, "ledger_markdown": str(ledger_md_path)}
    conn, _, _, _ = _connect(data_dir)
    try:
        clauses: List[str] = []
        params: List[Any] = []
        if slug:
            clauses.append("slug = ?")
            params.append(slug.strip())
        if status:
            clauses.append("status = ?")
            params.append(status.strip())
        elif not include_done and not slug:
            clauses.append("status != 'done'")
        if ball_with:
            clauses.append("ball_with = ?")
            params.append(ball_with.strip().lower())

        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        rows = [
            dict(r)
            for r in conn.execute(f"SELECT * FROM tasks {where} ORDER BY updated_at DESC", params).fetchall()
        ]
        unread_by_task = {
            r["task_slug"]: r["c"]
            for r in conn.execute(
                "SELECT task_slug, COUNT(*) AS c FROM messages WHERE acked_at IS NULL GROUP BY task_slug"
            ).fetchall()
        }
        for row in rows:
            row["unread_messages"] = unread_by_task.get(row["slug"], 0)
        total_unread = conn.execute("SELECT COUNT(*) FROM messages WHERE acked_at IS NULL").fetchone()[0]
        return {
            "tasks": rows,
            "unread_messages_total": total_unread,
            "ledger_markdown": str(ledger_md_path),
        }
    finally:
        conn.close()


def record_agent_quota(
    agent: str,
    *,
    status: str = "unknown",
    window_left_pct: Optional[float] = None,
    weekly_left_pct: Optional[float] = None,
    resets_at: Optional[float] = None,
    blocked_until: Optional[float] = None,
    source: str = "manual",
    note: str = "",
    data_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Persist or update quota/cooldown telemetry for one coding CLI agent."""
    clean_agent = (agent or "").strip().lower()
    if clean_agent not in KNOWN_ROLES:
        raise ValueError(f"agent must be one of {KNOWN_ROLES}, got {agent!r}")
    clean_status = (status or "unknown").strip().lower()
    if clean_status not in VALID_QUOTA_STATUSES:
        raise ValueError(f"status must be one of {VALID_QUOTA_STATUSES}, got {status!r}")

    def _validate_pct(name: str, val: Optional[float]) -> Optional[float]:
        if val is None:
            return None
        fval = float(val)
        if not math.isfinite(fval) or fval < 0.0 or fval > 100.0:
            raise ValueError(f"{name} must be finite and between 0 and 100, got {val!r}")
        return fval

    def _validate_epoch(name: str, val: Optional[float]) -> Optional[float]:
        if val is None:
            return None
        fval = float(val)
        if not math.isfinite(fval):
            raise ValueError(f"{name} must be finite, got {val!r}")
        return fval

    clean_win = _validate_pct("window_left_pct", window_left_pct)
    clean_week = _validate_pct("weekly_left_pct", weekly_left_pct)
    clean_reset = _validate_epoch("resets_at", resets_at)
    clean_blocked = _validate_epoch("blocked_until", blocked_until)
    clean_source = (source or "manual").strip() or "manual"
    clean_note = (note or "").strip()[:500]
    now = time.time()

    conn, base, db_path, _ = _connect(data_dir)
    try:
        conn.execute(
            """
            INSERT INTO agent_quotas (
                agent, status, window_left_pct, weekly_left_pct,
                resets_at, blocked_until, source, note, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(agent) DO UPDATE SET
                status = excluded.status,
                window_left_pct = excluded.window_left_pct,
                weekly_left_pct = excluded.weekly_left_pct,
                resets_at = excluded.resets_at,
                blocked_until = excluded.blocked_until,
                source = excluded.source,
                note = excluded.note,
                updated_at = excluded.updated_at
            """,
            (
                clean_agent,
                clean_status,
                clean_win,
                clean_week,
                clean_reset,
                clean_blocked,
                clean_source,
                clean_note,
                now,
            ),
        )
        _commit_and_secure(conn, base, db_path)
        row = conn.execute("SELECT * FROM agent_quotas WHERE agent = ?", (clean_agent,)).fetchone()
        return dict(row) if row else {
            "agent": clean_agent,
            "status": clean_status,
            "window_left_pct": clean_win,
            "weekly_left_pct": clean_week,
            "resets_at": clean_reset,
            "blocked_until": clean_blocked,
            "source": clean_source,
            "note": clean_note,
            "updated_at": now,
        }
    finally:
        conn.close()


def get_stored_agent_quotas(*, data_dir: Optional[Path] = None) -> Dict[str, Dict[str, Any]]:
    """Read stored agent quota/cooldown rows without creating bridge.db if absent."""
    _, db_path, _ = _resolve_storage(data_dir)
    if not db_path.is_file():
        return {}
    conn, _, _, _ = _connect(data_dir)
    try:
        rows = conn.execute("SELECT * FROM agent_quotas ORDER BY agent ASC").fetchall()
        return {str(r["agent"]): dict(r) for r in rows}
    finally:
        conn.close()


def clear_agent_quota(agent: str, *, data_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Delete any stored quota/cooldown row for ``agent``."""
    clean_agent = (agent or "").strip().lower()
    if clean_agent not in KNOWN_ROLES:
        raise ValueError(f"agent must be one of {KNOWN_ROLES}, got {agent!r}")
    _, db_path, _ = _resolve_storage(data_dir)
    if not db_path.is_file():
        return {"agent": clean_agent, "cleared": False}
    conn, base, db_path, _ = _connect(data_dir)
    try:
        cur = conn.execute("DELETE FROM agent_quotas WHERE agent = ?", (clean_agent,))
        _commit_and_secure(conn, base, db_path)
        return {"agent": clean_agent, "cleared": cur.rowcount > 0}
    finally:
        conn.close()


def bridge_status(data_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Return a read-only dashboard snapshot of active tasks, grouped unread mail, and live watchers."""
    _, db_path, ledger_md_path = _resolve_storage(data_dir)
    if not db_path.is_file():
        return {
            "active_tasks": [],
            "unread_messages": {
                "total": 0,
                "direct": [],
                "workspace_scoped": [],
                "unscoped_broadcasts": [],
            },
            "watchers": [],
            "dispatchers": [],
            "agent_quotas": {},
            "ledger_markdown": str(ledger_md_path),
        }
    conn, base, db_path, _ = _connect(data_dir)
    try:
        active_tasks = [
            dict(r)
            for r in conn.execute(
                "SELECT slug, title, status, ball_with, worktree, branch, updated_at "
                "FROM tasks WHERE status != 'done' ORDER BY updated_at DESC"
            ).fetchall()
        ]
        unread_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT id, task_slug, sender, recipient, workspace, reply_to_id, kind, subject, created_at "
                "FROM messages WHERE acked_at IS NULL ORDER BY id ASC"
            ).fetchall()
        ]
        direct: List[Dict[str, Any]] = []
        workspace_scoped: List[Dict[str, Any]] = []
        unscoped_broadcasts: List[Dict[str, Any]] = []
        for m in unread_rows:
            _, rec_sid = _split_recipient(str(m.get("recipient") or ""))
            if rec_sid:
                direct.append(m)
            elif str(m.get("workspace") or "").strip():
                workspace_scoped.append(m)
            else:
                unscoped_broadcasts.append(m)

        live_rows = _prune_and_fetch_watchers(conn, base, db_path)
        watchers = [r for r in live_rows if (r.get("kind") or "inbox") == "inbox"]
        dispatchers = [r for r in live_rows if (r.get("kind") or "inbox") == "dispatcher"]
        quota_rows = conn.execute("SELECT * FROM agent_quotas ORDER BY agent ASC").fetchall()
        agent_quotas = {str(r["agent"]): dict(r) for r in quota_rows}
        return {
            "active_tasks": active_tasks,
            "unread_messages": {
                "total": len(unread_rows),
                "direct": direct,
                "workspace_scoped": workspace_scoped,
                "unscoped_broadcasts": unscoped_broadcasts,
            },
            "watchers": watchers,
            "dispatchers": dispatchers,
            "agent_quotas": agent_quotas,
            "ledger_markdown": str(ledger_md_path),
        }
    finally:
        conn.close()


def _split_recipient(raw: str) -> Tuple[str, str]:
    """Split a recipient/target into ``(role, session_id)``.

    Bare known roles (e.g. ``'claude'``) return ``('claude', '')``.
    Prefixed direct targets (e.g. ``'claude:beautiful-heisenberg'``) return
    ``('claude', 'beautiful-heisenberg')``.
    Unprefixed IDs or special targets return ``('', normalized)``.
    """
    s = (raw or "").strip().lower()
    if not s:
        return "", ""
    if s in KNOWN_ROLES:
        return s, ""
    if ":" in s:
        prefix, rest = s.split(":", 1)
        clean_rest = rest.strip()
        if prefix in KNOWN_ROLES and clean_rest:
            return prefix, clean_rest
    return "", s


def _id_matches(a: str, b: str) -> bool:
    """Return True if two session/target IDs match exactly or via >=6-char prefix."""
    ka = (a or "").strip().lower()
    kb = (b or "").strip().lower()
    if not ka or not kb:
        return False
    if ka == kb:
        return True
    return len(ka) >= 6 and len(kb) >= 6 and (ka.startswith(kb) or kb.startswith(ka))


def canonicalize_workspace(path_str: str) -> str:
    """Resolve a working directory or git worktree path to its canonical repo root.

    Uses pure-Python filesystem traversal (no subprocesses) so hooks stay <5 ms.
    """
    raw = (path_str or "").strip()
    if not raw:
        return ""
    expanded = os.path.expanduser(raw)
    try:
        p = Path(expanded).resolve()
    except OSError:
        p = Path(os.path.normpath(expanded))

    for cur in (p, *p.parents):
        git_entry = cur / ".git"
        try:
            if git_entry.is_dir():
                return str(cur).rstrip("/") or str(cur)
            if git_entry.is_file():
                txt = git_entry.read_text(encoding="utf-8", errors="ignore")
                gitdir_raw = ""
                for line in txt.splitlines():
                    if line.lower().startswith("gitdir:"):
                        gitdir_raw = line.split(":", 1)[1].strip()
                        break
                if gitdir_raw:
                    gd = Path(gitdir_raw)
                    if not gd.is_absolute():
                        gd = cur / gd
                    try:
                        gd = gd.resolve()
                    except OSError:
                        gd = Path(os.path.normpath(str(gd)))
                    commondir_file = gd / "commondir"
                    try:
                        if commondir_file.is_file():
                            cd_raw = commondir_file.read_text(encoding="utf-8", errors="ignore").strip()
                            if cd_raw:
                                cd = Path(cd_raw)
                                if not cd.is_absolute():
                                    cd = gd / cd
                                try:
                                    cd = cd.resolve()
                                except OSError:
                                    cd = Path(os.path.normpath(str(cd)))
                                if cd.name == ".git":
                                    return str(cd.parent).rstrip("/") or str(cd.parent)
                    except OSError:
                        pass
                    gd_norm = str(gd).replace("\\", "/")
                    if "/.git/worktrees/" in gd_norm:
                        prefix = gd_norm.split("/.git/worktrees/", 1)[0]
                        if prefix:
                            return prefix.rstrip("/") or prefix
                return str(cur).rstrip("/") or str(cur)
        except OSError:
            continue

    norm = str(p).replace("\\", "/")
    for marker in ("/.claude/worktrees/", "/.git/worktrees/"):
        if marker in norm:
            prefix = norm.split(marker, 1)[0]
            if prefix:
                return prefix.rstrip("/") or prefix
    return norm.rstrip("/") or norm


def _recipient_matches(
    recipient: str,
    target: str,
    session_id: str = "",
    *,
    msg_workspace: str = "",
    caller_workspace: str = "",
    include_broadcasts: bool = True,
) -> bool:
    """Return True if a caller/watcher matches ``recipient`` under Direct + Same-Repo scoping."""
    rec_role, rec_sid = _split_recipient(recipient)
    if not rec_role and not rec_sid:
        return False

    tgt_role, tgt_sid = _split_recipient(target)
    cal_role, cal_sid = _split_recipient(session_id)
    caller_role = tgt_role or cal_role
    caller_sids = [x for x in (tgt_sid, cal_sid) if x]

    # Direct message (<role>:<id> or bare <id> / special target): ignore workspace, require ID match.
    if rec_sid:
        if rec_role and caller_role and rec_role != caller_role:
            return False
        return any(_id_matches(rec_sid, sid) for sid in caller_sids)

    # Role message (bare 'claude', 'antigravity', 'codex', 'gemini').
    if caller_role != rec_role:
        return False

    mw = canonicalize_workspace(msg_workspace)
    cw = canonicalize_workspace(caller_workspace)
    if mw:
        if cw:
            return mw == cw
        return bool(include_broadcasts and not caller_sids)
    return bool(include_broadcasts)


def _is_direct_or_scoped(msg: Dict[str, Any], task_slug_filter: str = "") -> bool:
    _, rec_sid = _split_recipient(str(msg.get("recipient") or ""))
    return bool(rec_sid or str(msg.get("workspace") or "").strip() or task_slug_filter.strip())


def _prune_and_fetch_watchers(conn: sqlite3.Connection, base: Path, db_path: Path) -> List[Dict[str, Any]]:
    now = time.time()
    rows = [dict(r) for r in conn.execute("SELECT * FROM watchers ORDER BY id ASC").fetchall()]
    stale = [r["id"] for r in rows if r["expires_at"] < now or not _pid_alive(r["pid"])]
    if stale:
        placeholders = ",".join("?" for _ in stale)
        conn.execute(f"DELETE FROM watchers WHERE id IN ({placeholders})", stale)
        _commit_and_secure(conn, base, db_path)
    return [r for r in rows if r["id"] not in stale]


def list_watchers(
    data_dir: Optional[Path] = None,
    kind: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Prune stale watchers and return currently active ``wait-inbox`` / ``dispatcher`` rows."""
    _, db_path, _ = _resolve_storage(data_dir)
    if not db_path.is_file():
        return []
    conn, base, db_path, _ = _connect(data_dir)
    try:
        rows = _prune_and_fetch_watchers(conn, base, db_path)
        if kind is not None:
            return [r for r in rows if (r.get("kind") or "inbox") == kind]
        return rows
    finally:
        conn.close()


def list_dispatchers(data_dir: Optional[Path] = None) -> List[Dict[str, Any]]:
    """Return currently active in-App ``agy-dispatcher`` watcher rows."""
    return list_watchers(data_dir=data_dir, kind="dispatcher")


def _live_watchers_for(
    conn: sqlite3.Connection,
    base: Path,
    db_path: Path,
    recipient: str,
    task_slug: str = "",
    workspace: str = "",
    kind: Optional[str] = "inbox",
) -> List[Dict[str, Any]]:
    live: List[Dict[str, Any]] = []
    for r in _prune_and_fetch_watchers(conn, base, db_path):
        if kind is not None and (r.get("kind") or "inbox") != kind:
            continue
        if r["task_slug"] and r["task_slug"] != task_slug:
            continue
        caller_ws = str(r.get("workspace") or "")
        include_bcast = not r["session_prefix"] and not caller_ws
        if _recipient_matches(
            recipient,
            r["target"],
            r["session_prefix"],
            msg_workspace=workspace,
            caller_workspace=caller_ws,
            include_broadcasts=include_bcast,
        ):
            live.append(r)
    return live


def _register_watcher(
    target: str,
    session_id: str,
    task_slug: str,
    timeout_seconds: int,
    workspace: str = "",
    data_dir: Optional[Path] = None,
    kind: str = "inbox",
) -> int:
    conn, base, db_path, _ = _connect(data_dir)
    canon_ws = canonicalize_workspace(workspace)
    try:
        cur = conn.execute(
            "INSERT INTO watchers (target, session_prefix, task_slug, workspace, kind, pid, started_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                target.strip().lower(),
                session_id.strip().lower(),
                task_slug.strip(),
                canon_ws,
                kind.strip().lower() or "inbox",
                os.getpid(),
                _now_iso(),
                time.time() + max(1, timeout_seconds) + 5,
            ),
        )
        _commit_and_secure(conn, base, db_path)
        return int(cur.lastrowid or 0)
    finally:
        conn.close()


def _touch_watcher(
    watcher_id: int,
    timeout_seconds: int,
    data_dir: Optional[Path] = None,
) -> None:
    try:
        conn, base, db_path, _ = _connect(data_dir)
        try:
            conn.execute(
                "UPDATE watchers SET expires_at = ? WHERE id = ?",
                (time.time() + max(1, timeout_seconds) + 5, watcher_id),
            )
            _commit_and_secure(conn, base, db_path)
        finally:
            conn.close()
    except Exception:
        pass


def _unregister_watcher(watcher_id: int, data_dir: Optional[Path] = None) -> None:
    try:
        conn, base, db_path, _ = _connect(data_dir)
        try:
            conn.execute("DELETE FROM watchers WHERE id = ?", (watcher_id,))
            _commit_and_secure(conn, base, db_path)
        finally:
            conn.close()
    except Exception:
        pass


def send_message(
    recipient: str = "",
    subject: str = "",
    body: str = "",
    sender: str = "unknown",
    kind: str = "note",
    task_slug: str = "",
    workspace: str = "",
    reply_to_id: Optional[int] = None,
    update_task_status: Optional[str] = None,
    update_ball_with: Optional[str] = None,
    data_dir: Optional[Path] = None,
    home: Optional[Path] = None,
) -> Dict[str, Any]:
    rec = recipient.strip().lower()
    clean_subject = subject.strip()
    clean_slug = task_slug.strip()
    clean_reply_to: Optional[int] = int(reply_to_id) if reply_to_id is not None else None
    if kind not in VALID_MESSAGE_KINDS:
        raise ValueError(f"kind must be one of {VALID_MESSAGE_KINDS}, got {kind!r}")
    if update_task_status is not None and update_task_status not in VALID_TASK_STATUSES:
        raise ValueError(f"update_task_status must be one of {VALID_TASK_STATUSES}")
    allowed_ball = valid_ball_with()
    if update_ball_with is not None and update_ball_with not in allowed_ball:
        raise ValueError(f"update_ball_with must be one of {allowed_ball}")

    now = _now_iso()
    conn, base, db_path, ledger_md_path = _connect(data_dir)
    try:
        parent_ws = ""
        if clean_reply_to is not None:
            parent_row = conn.execute("SELECT * FROM messages WHERE id = ?", (clean_reply_to,)).fetchone()
            if not parent_row:
                raise ValueError(f"reply_to_id {clean_reply_to} not found")
            parent = dict(parent_row)
            if not rec:
                parent_sender = str(parent.get("sender") or "").strip().lower()
                if not parent_sender or parent_sender == "unknown":
                    raise ValueError(
                        f"Parent message #{clean_reply_to} has unknown sender; pass recipient explicitly."
                    )
                rec = parent_sender
            if not clean_slug:
                clean_slug = str(parent.get("task_slug") or "").strip()
            parent_ws = str(parent.get("workspace") or "").strip()
            if not clean_subject:
                parent_subj = str(parent.get("subject") or "").strip()
                if parent_subj.lower().startswith("re:"):
                    clean_subject = parent_subj
                elif parent_subj:
                    clean_subject = f"Re: {parent_subj}"
                else:
                    clean_subject = f"Re: #{clean_reply_to}"

        if not rec:
            raise ValueError("recipient must be non-empty (agent role, session_id, or reply_to_id)")

        t_row = None
        if clean_slug:
            t_row = conn.execute("SELECT * FROM tasks WHERE slug = ?", (clean_slug,)).fetchone()

        resolved_ws = canonicalize_workspace(workspace)
        if not resolved_ws and parent_ws:
            resolved_ws = canonicalize_workspace(parent_ws)
        if not resolved_ws and t_row and str(t_row["worktree"] or "").strip():
            resolved_ws = canonicalize_workspace(str(t_row["worktree"]))

        cur = conn.execute(
            """
            INSERT INTO messages (task_slug, sender, recipient, workspace, reply_to_id, kind, subject, body, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                clean_slug,
                sender.strip() or "unknown",
                rec,
                resolved_ws,
                clean_reply_to,
                kind,
                clean_subject,
                body,
                now,
            ),
        )
        msg_id = cur.lastrowid

        updated_task = None
        if clean_slug and (update_task_status is not None or update_ball_with is not None) and t_row:
            new_status = update_task_status if update_task_status is not None else t_row["status"]
            new_ball = update_ball_with if update_ball_with is not None else t_row["ball_with"]
            conn.execute(
                "UPDATE tasks SET status = ?, ball_with = ?, updated_by = ?, updated_at = ? WHERE slug = ?",
                (new_status, new_ball, sender.strip(), now, clean_slug),
            )
            updated_task = {"slug": clean_slug, "status": new_status, "ball_with": new_ball}

        _commit_and_secure(conn, base, db_path)
        _render_ledger_md(conn, db_path, ledger_md_path)
        watcher_kind = "dispatcher" if rec == "antigravity-dispatcher" else "inbox"
        watchers = _live_watchers_for(
            conn, base, db_path, rec, clean_slug, workspace=resolved_ws, kind=watcher_kind
        )
        watcher_pids = [int(w["pid"]) for w in watchers]
        dispatchers = _live_watchers_for(
            conn, base, db_path, "antigravity-dispatcher", "", kind="dispatcher"
        )
        dispatcher_pids = [int(w["pid"]) for w in dispatchers]

        res: Dict[str, Any] = {
            "message_id": msg_id,
            "recipient": rec,
            "workspace": resolved_ws,
            "reply_to_id": clean_reply_to,
            "kind": kind,
            "task_slug": clean_slug,
            "subject": clean_subject,
            "created_at": now,
            "watcher_pids": watcher_pids,
        }
        rec_role, rec_sid = _split_recipient(rec)
        if rec_role in KNOWN_ROLES and not rec_sid and not resolved_ws:
            res["routing_warning"] = (
                f"Unscoped broadcast sent to bare role '{rec_role}' without a session_id or workspace. "
                "Turn hooks stay silent on unscoped broadcasts so unrelated sessions aren't distracted; "
                f"prefer recipient='{rec_role}:<session_id>' or pass workspace='/path/to/repo' (or a task_slug with a worktree)."
            )
        if watchers:
            res["delivery"] = DELIVERY_LIVE
            res["delivery_note"] = (
                f"Active watcher(s) {watcher_pids} detected for this recipient; "
                "message will be picked up within ~1 s."
            )
        else:
            res["delivery"] = DELIVERY_QUEUED
            target_surface = ""
            resolved_id = rec_sid or rec
            agy_meta = None
            claude_meta = None
            if rec_role == "antigravity" and not rec_sid:
                target_surface = "antigravity"
            elif rec != "antigravity-dispatcher" and (rec_role == "antigravity" or not rec_role) and len(resolved_id) >= 6:
                try:
                    from .adapters import antigravity

                    agy_meta = antigravity.resolve_antigravity_target(resolved_id, home=home)
                except Exception:
                    agy_meta = None
                if agy_meta:
                    target_surface = str(agy_meta.get("surface") or "")
                    resolved_id = str(agy_meta.get("conversation_id") or resolved_id)

            if not target_surface and (
                rec_role == "claude"
                or (not rec_role and agy_meta is None and rec != "antigravity-dispatcher" and len(resolved_id) >= 6)
            ):
                if rec_sid or not rec_role:
                    try:
                        from .adapters import claude as claude_adapter

                        claude_meta = claude_adapter.resolve_claude_target(resolved_id, home=home)
                    except Exception:
                        claude_meta = None
                if claude_meta:
                    resolved_id = str(claude_meta.get("session_id") or resolved_id)
                    is_busy = bool(claude_meta.get("live") and claude_meta.get("status") == "busy")
                    target_surface = "claude_busy" if is_busy else "claude"
                elif rec_role == "claude":
                    target_surface = "claude"

            codex_meta = None
            gemini_meta = None
            if not target_surface and (
                rec_role == "codex"
                or (not rec_role and rec != "antigravity-dispatcher" and len(resolved_id) >= 6)
            ):
                if rec_sid or not rec_role:
                    try:
                        from .adapters import codex as codex_adapter

                        codex_meta = codex_adapter.resolve_codex_target(resolved_id, home=home)
                    except Exception:
                        codex_meta = None
                if codex_meta:
                    resolved_id = str(codex_meta.get("session_id") or resolved_id)
                    target_surface = "codex"
                elif rec_role == "codex":
                    target_surface = "codex"

            if not target_surface and (
                rec_role == "gemini"
                or (not rec_role and rec != "antigravity-dispatcher" and len(resolved_id) >= 6)
            ):
                if rec_sid or not rec_role:
                    try:
                        from .adapters import gemini as gemini_adapter

                        gemini_meta = gemini_adapter.resolve_gemini_target(resolved_id, home=home)
                    except Exception:
                        gemini_meta = None
                if gemini_meta:
                    resolved_id = str(gemini_meta.get("session_id") or resolved_id)
                    target_surface = "gemini"
                elif rec_role == "gemini":
                    target_surface = "gemini"

            wake_options: List[str] = []
            if target_surface == "cli":
                wake_options.append(
                    f"session-bridge wake --target {resolved_id} --mode resume"
                )
            elif target_surface in ("app", "ide", "antigravity"):
                if dispatcher_pids:
                    wake_options.append(
                        f"session-bridge wake --target {resolved_id} --mode dispatch (live in-App dispatcher active)"
                    )
                wake_options.append(
                    f"session-bridge wake --target {resolved_id} --mode spawn (fresh headless agy --print turn)"
                )
                wake_options.append(
                    "Ask the user to type 'check inbox' in the open Antigravity App tab"
                )
            elif target_surface in ("claude", "claude_busy"):
                if claude_meta and target_surface == "claude":
                    wake_options.append(
                        f"session-bridge wake --target claude:{resolved_id} --mode resume"
                    )
                spawn_target = f"claude:{resolved_id}" if claude_meta else "claude"
                wake_options.append(
                    f"session-bridge wake --target {spawn_target} --mode spawn (fresh headless claude --print turn)"
                )
                wake_options.append(
                    "Ask the user to prompt the target Claude Code session to check inbox"
                )
            elif target_surface == "codex":
                if codex_meta:
                    wake_options.append(
                        f"session-bridge wake --target codex:{resolved_id} --mode resume"
                    )
                spawn_target = f"codex:{resolved_id}" if codex_meta else "codex"
                wake_options.append(
                    f"session-bridge wake --target {spawn_target} --mode spawn (fresh headless codex exec turn)"
                )
            elif target_surface == "gemini":
                if gemini_meta:
                    wake_options.append(
                        f"session-bridge wake --target gemini:{resolved_id} --mode resume"
                    )
                spawn_target = f"gemini:{resolved_id}" if gemini_meta else "gemini"
                wake_options.append(
                    f"session-bridge wake --target {spawn_target} --mode spawn (fresh headless gemini --prompt turn)"
                )

            res["target_surface"] = target_surface
            res["dispatcher_pids"] = dispatcher_pids
            res["wake_options"] = wake_options

            if target_surface in ("app", "ide"):
                res["delivery_note"] = (
                    f"Target conversation lives in Antigravity {target_surface.upper()} (surface={target_surface}) "
                    "and has no active wait-inbox watcher. Sending does NOT wake an existing App tab, and "
                    "`agy --conversation <id>` only works for CLI threads ('trajectory not found' on App threads). "
                    "Use `bridge_wake_peer` / `session-bridge wake` (mode='dispatch' if a dispatcher is running, "
                    "or mode='spawn' for a fresh headless turn), or ask the user to prompt the open App tab."
                )
            elif target_surface == "cli":
                res["delivery_note"] = (
                    "Target is an Antigravity CLI conversation with no active wait-inbox watcher. "
                    "Use `bridge_wake_peer` (`mode='resume'`) or ask the user to prompt it."
                )
            elif target_surface == "claude_busy":
                res["delivery_note"] = (
                    f"Target Claude Code session ({resolved_id[:8]}) is currently busy and has no active wait-inbox watcher. "
                    "Avoid --mode resume while busy; the hook will surface this on its next idle prompt, or use "
                    "`bridge_wake_peer` (`mode='spawn'`) for a separate headless responder."
                )
            elif target_surface == "claude":
                if claude_meta:
                    res["delivery_note"] = (
                        f"Target Claude Code session ({resolved_id[:8]}) has no active wait-inbox watcher. "
                        "Use `bridge_wake_peer` (`mode='auto'` / `'resume'` / `'spawn'`) to wake it headlessly, "
                        "or ask the user to prompt that session."
                    )
                else:
                    res["delivery_note"] = (
                        "No active wait-inbox watcher is running for Claude Code. The message is queued "
                        "and will surface via hooks on the next matching turn, or use `bridge_wake_peer` (`mode='spawn'`)."
                    )
            else:
                res["delivery_note"] = (
                    "No active wait-inbox watcher is running for this recipient. The message is queued "
                    "in bridge.db and will only be seen when the recipient starts or resumes its next turn "
                    "(the session-bridge hook surfaces it then). Sending does NOT wake an idle session; "
                    "ask the user to nudge the recipient if an immediate reply is needed."
                )
        if updated_task:
            res["updated_task"] = updated_task
        return res
    finally:
        conn.close()


def check_inbox(
    target: str,
    session_id: str = "",
    task_slug: str = "",
    unread_only: bool = True,
    ack: Optional[bool] = None,
    limit: int = 20,
    workspace: str = "",
    include_broadcasts: Optional[bool] = None,
    data_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    if not (target or "").strip():
        raise ValueError("target must be non-empty")
    _, db_path, ledger_md_path = _resolve_storage(data_dir)
    if not db_path.is_file():
        return {"messages": [], "acknowledged_ids": []}
    conn, base, db_path, ledger_md_path = _connect(data_dir)
    try:
        tgt_role, tgt_sid = _split_recipient(target)
        cal_role, cal_sid = _split_recipient(session_id)
        caller_role = tgt_role or cal_role
        cw = canonicalize_workspace(workspace)
        clean_slug = task_slug.strip()

        is_scoped = bool(tgt_sid or session_id.strip() or cw or clean_slug)
        eff_include_broadcasts = (not is_scoped) if include_broadcasts is None else bool(include_broadcasts)

        clauses: List[str] = []
        params: List[str] = []
        if unread_only:
            clauses.append("acked_at IS NULL")
        if clean_slug:
            clauses.append("task_slug = ?")
            params.append(clean_slug)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        candidates = [
            dict(r)
            for r in conn.execute(
                f"SELECT * FROM messages {where} ORDER BY id ASC",
                params,
            ).fetchall()
        ]
        rows: List[Dict[str, Any]] = []
        for r in candidates:
            if _recipient_matches(
                str(r.get("recipient") or ""),
                target,
                session_id,
                msg_workspace=str(r.get("workspace") or ""),
                caller_workspace=cw,
                include_broadcasts=eff_include_broadcasts,
            ):
                rows.append(r)
                if len(rows) >= max(1, limit):
                    break

        acked_ids: List[int] = []
        ack_skipped_reason = ""
        if rows:
            to_ack: List[int] = []
            if ack is True:
                to_ack = [int(r["id"]) for r in rows if not r["acked_at"]]
            elif ack is None:
                if not is_scoped:
                    ack_skipped_reason = (
                        "Unscoped inbox check left messages unacknowledged; pass ack=true or "
                        "scope by session_id / workspace / task_slug to auto-ack."
                    )
                else:
                    to_ack = [
                        int(r["id"])
                        for r in rows
                        if not r["acked_at"] and _is_direct_or_scoped(r, clean_slug)
                    ]

            if to_ack:
                now = _now_iso()
                who = f"{target}:{session_id}".strip(":")
                acked_ids = to_ack
                placeholders = ",".join("?" for _ in acked_ids)
                conn.execute(
                    f"UPDATE messages SET acked_at = ?, notified_at = COALESCE(notified_at, ?), acked_by = ? "
                    f"WHERE id IN ({placeholders})",
                    [now, now, who, *acked_ids],
                )
                _commit_and_secure(conn, base, db_path)
                _render_ledger_md(conn, db_path, ledger_md_path)
                for r in rows:
                    if int(r["id"]) in acked_ids:
                        r["acked_at"] = now
                        r["acked_by"] = who

        out: Dict[str, Any] = {"messages": rows, "acknowledged_ids": acked_ids}
        if ack_skipped_reason:
            out["ack_skipped_reason"] = ack_skipped_reason
        if unread_only and not eff_include_broadcasts and caller_role:
            bcast_count = sum(
                1
                for r in candidates
                if not r.get("acked_at")
                and str(r.get("recipient") or "").strip().lower() == caller_role
                and not str(r.get("workspace") or "").strip()
            )
            if bcast_count > 0:
                out["unscoped_broadcasts_available"] = bcast_count
        return out
    finally:
        conn.close()


def ack_messages(
    ids: Sequence[int],
    acked_by: str = "",
    data_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    clean_ids = [int(i) for i in ids]
    _, db_path, _ = _resolve_storage(data_dir)
    if not clean_ids or not db_path.is_file():
        return {"acknowledged_ids": []}
    now = _now_iso()
    conn, base, db_path, ledger_md_path = _connect(data_dir)
    try:
        placeholders = ",".join("?" for _ in clean_ids)
        conn.execute(
            f"UPDATE messages SET acked_at = ?, notified_at = COALESCE(notified_at, ?), acked_by = ? "
            f"WHERE id IN ({placeholders})",
            [now, now, acked_by, *clean_ids],
        )
        _commit_and_secure(conn, base, db_path)
        _render_ledger_md(conn, db_path, ledger_md_path)
        return {"acknowledged_ids": clean_ids, "acked_at": now}
    finally:
        conn.close()


def hook_peek_unnotified(
    role: str,
    session_id: str = "",
    workspace: str = "",
    data_dir: Optional[Path] = None,
) -> Optional[str]:
    """Fast (<5ms) check used by SessionStart/UserPromptSubmit/PreInvocation/BeforeAgent hooks.

    Only surfaces direct messages (addressed to ``session_id`` or ``role:session_id``)
    and same-repo messages (matching ``canonicalize_workspace(workspace)``). Tracks
    notified state per ``(message_id, session_key)`` without acknowledging messages.
    """
    _, db_path, _ = _resolve_storage(data_dir)
    if not db_path.is_file():
        return None
    clean_role = role.strip().lower()
    clean_sid = session_id.strip().lower()
    cw = canonicalize_workspace(workspace)
    if clean_sid:
        session_key = f"{clean_role}:{clean_sid}"
    elif cw:
        session_key = f"{clean_role}@ws:{cw}"
    else:
        session_key = clean_role

    conn, base, db_path, _ = _connect(data_dir)
    try:
        candidates = [
            dict(r)
            for r in conn.execute(
                """
                SELECT m.id, m.task_slug, m.sender, m.recipient, m.workspace, m.reply_to_id,
                       m.kind, m.subject, m.created_at, m.notified_at
                FROM messages m
                WHERE m.acked_at IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM message_notifications n
                      WHERE n.message_id = m.id AND n.session_key = ?
                  )
                ORDER BY m.id ASC
                """,
                (session_key,),
            ).fetchall()
        ]
        msgs: List[Dict[str, Any]] = []
        for m in candidates:
            _, rec_sid = _split_recipient(str(m.get("recipient") or ""))
            # Avoid re-notifying direct messages that were already notified prior to migration.
            if rec_sid and m.get("notified_at"):
                continue
            if _recipient_matches(
                str(m.get("recipient") or ""),
                clean_role,
                clean_sid,
                msg_workspace=str(m.get("workspace") or ""),
                caller_workspace=cw,
                include_broadcasts=False,
            ):
                msgs.append(m)
                if len(msgs) >= 10:
                    break
        if not msgs:
            return None

        now = _now_iso()
        ids = [int(m["id"]) for m in msgs]
        conn.executemany(
            "INSERT OR IGNORE INTO message_notifications (message_id, session_key, notified_at) VALUES (?, ?, ?)",
            [(mid, session_key, now) for mid in ids],
        )
        placeholders = ",".join("?" for _ in ids)
        conn.execute(
            f"UPDATE messages SET notified_at = COALESCE(notified_at, ?) WHERE id IN ({placeholders})",
            [now, *ids],
        )
        _commit_and_secure(conn, base, db_path)

        check_args = [f'target="{clean_role}"']
        if clean_sid:
            check_args.append(f'session_id="{session_id.strip()}"')
        if cw:
            check_args.append(f'workspace="{cw}"')
        lines = [
            f"[session-bridge] {len(msgs)} new cross-agent message(s) waiting for {clean_role}"
            + (f" ({session_id.strip()[:8]})" if clean_sid else "")
            + f". Call `bridge_check_inbox({', '.join(check_args)})` to read full details:"
        ]
        for m in msgs:
            tpart = f" [task: {m['task_slug']}]" if m["task_slug"] else ""
            rpart = f" [re: #{m['reply_to_id']}]" if m.get("reply_to_id") else ""
            lines.append(f"  - #{m['id']} ({m['kind']}) from {m['sender']}{tpart}{rpart}: {m['subject']}")
        return "\n".join(lines)
    finally:
        conn.close()


def wait_for_inbox(
    target: str,
    session_id: str = "",
    task_slug: str = "",
    timeout_seconds: int = 1800,
    poll_interval: float = 1.0,
    ack: bool = False,
    workspace: str = "",
    data_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Block until at least one unacknowledged message arrives, or timeout.

    While waiting, a row in ``watchers`` advertises this process PID so senders get
    ``delivery: "live_wakeup"``. The row is removed on return, timeout, Ctrl-C, or
    SIGTERM; if the process is killed hard, the stale row is pruned on the next
    watcher check or ``send_message`` call.
    """
    watcher_id = _register_watcher(
        target, session_id, task_slug, timeout_seconds, workspace=workspace, data_dir=data_dir
    )
    prev_term = None
    try:
        def _on_term(signum, frame):
            raise SystemExit(128 + signum)

        prev_term = signal.signal(signal.SIGTERM, _on_term)
    except (ValueError, OSError):
        prev_term = None

    try:
        deadline = time.monotonic() + max(1, timeout_seconds)
        while True:
            res = check_inbox(
                target=target,
                session_id=session_id,
                task_slug=task_slug,
                unread_only=True,
                ack=ack,
                limit=10,
                workspace=workspace,
                data_dir=data_dir,
            )
            if res["messages"]:
                return {"status": "received", **res}
            if time.monotonic() >= deadline:
                return {"status": "timeout", "messages": [], "acknowledged_ids": []}
            time.sleep(max(0.2, poll_interval))
    finally:
        _unregister_watcher(watcher_id, data_dir=data_dir)
        if prev_term is not None:
            try:
                signal.signal(signal.SIGTERM, prev_term)
            except (ValueError, OSError):
                pass
