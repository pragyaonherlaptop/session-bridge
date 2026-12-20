"""Tests for the SQLite task ledger, mailbox, watcher wakeup tracking, and permissions."""

from __future__ import annotations

import os
import stat
import threading
import time
from pathlib import Path

import pytest

from session_bridge import ledger


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


@pytest.mark.skipif(os.name != "posix", reason="POSIX permission bits required")
def test_ledger_permissions_0700_0600(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    res = ledger.upsert_task(
        slug="auth-fix",
        title="Fix auth flow",
        status="in_progress",
        ball_with="claude",
        worktree="/tmp/wt-auth",
        data_dir=data_dir,
    )
    assert res["task"]["slug"] == "auth-fix"
    assert _mode(data_dir) == 0o700
    assert _mode(data_dir / "bridge.db") == 0o600
    assert _mode(data_dir / "LEDGER.md") == 0o600
    for suffix in ("-wal", "-shm"):
        sidecar = data_dir / f"bridge.db{suffix}"
        if sidecar.exists():
            assert _mode(sidecar) == 0o600


def test_worktree_collision_warning(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    ledger.upsert_task(slug="task-a", status="in_progress", worktree="/tmp/shared-wt", owner_session="s1", data_dir=data_dir)
    res = ledger.upsert_task(slug="task-b", status="in_progress", worktree="/tmp/shared-wt", owner_session="s2", data_dir=data_dir)
    assert "warnings" in res
    assert "task-a" in res["warnings"][0]


def test_queued_delivery_and_ack(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    ledger.upsert_task(slug="t1", title="Task 1", status="in_progress", ball_with="antigravity", data_dir=data_dir)
    sent = ledger.send_message(
        recipient="claude",
        sender="antigravity:12345678",
        subject="Ready for review",
        body="Please review branch.",
        kind="review_request",
        task_slug="t1",
        update_task_status="needs_review",
        update_ball_with="claude",
        data_dir=data_dir,
    )
    assert sent["delivery"] == "queued_for_next_turn"
    assert sent["watcher_pids"] == []
    assert sent["updated_task"]["status"] == "needs_review"

    inbox_no_ack = ledger.check_inbox("claude", ack=False, data_dir=data_dir)
    assert len(inbox_no_ack["messages"]) == 1
    assert inbox_no_ack["acknowledged_ids"] == []

    inbox_ack = ledger.check_inbox("claude", ack=True, data_dir=data_dir)
    assert len(inbox_ack["acknowledged_ids"]) == 1
    assert ledger.check_inbox("claude", data_dir=data_dir)["messages"] == []


def test_live_wakeup_watcher_delivery(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    received = {}

    def _watcher() -> None:
        received["result"] = ledger.wait_for_inbox(
            target="claude",
            session_id="abcdef123456",
            timeout_seconds=5,
            poll_interval=0.2,
            ack=True,
            data_dir=data_dir,
        )

    t = threading.Thread(target=_watcher, daemon=True)
    t.start()

    # Wait briefly for watcher registration
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and not ledger.list_watchers(data_dir=data_dir):
        time.sleep(0.05)

    sent = ledger.send_message(
        recipient="abcdef12",
        sender="codex:999999",
        subject="Ping",
        body="Live wakeup test",
        data_dir=data_dir,
    )
    assert sent["delivery"] == "live_wakeup"
    assert os.getpid() in sent["watcher_pids"]

    t.join(timeout=3.0)
    assert received["result"]["status"] == "received"
    assert received["result"]["messages"][0]["subject"] == "Ping"
    assert ledger.list_watchers(data_dir=data_dir) == []


def test_stale_watcher_pruning_and_short_prefix_safety(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    conn, base, db_path, _ = ledger._connect(data_dir=data_dir)
    try:
        conn.execute(
            "INSERT INTO watchers (target, session_prefix, task_slug, pid, started_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("claude", "abcdef123456", "", 99999999, "2026-01-01", time.time() + 600),
        )
        ledger._commit_and_secure(conn, base, db_path)
    finally:
        conn.close()

    assert ledger.list_watchers(data_dir=data_dir) == []

    # Short 1-char recipient must not match a 12-char session prefix, nor LIKE wildcards
    assert ledger._recipient_matches("a", "claude", "abcdef123456") is False
    assert ledger._recipient_matches("%", "claude", "abcdef123456") is False
    assert ledger._recipient_matches("abcdef", "claude", "abcdef123456") is True
    assert ledger._recipient_matches("claude", "claude", "abcdef123456") is True


def test_role_prefix_bug_fixed_and_scoping_safe_auto_ack(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    repo_main = tmp_home["tmp_path"] / "proj"
    (repo_main / ".git" / "worktrees" / "wt1").mkdir(parents=True)
    wt_dir = tmp_home["tmp_path"] / "wt1"
    wt_dir.mkdir(parents=True)
    (wt_dir / ".git").write_text(f"gitdir: {repo_main / '.git' / 'worktrees' / 'wt1'}\n", encoding="utf-8")
    (repo_main / ".git" / "worktrees" / "wt1" / "commondir").write_text("../..\n", encoding="utf-8")

    # Canonicalization resolves linked git worktree to the main repo root
    canon_main = ledger.canonicalize_workspace(str(repo_main))
    canon_wt = ledger.canonicalize_workspace(str(wt_dir / "subdir"))
    assert canon_main == canon_wt

    # Direct message addressed as role:<session> must NEVER leak to bare role or other sessions
    assert ledger._recipient_matches("claude:beautiful-heisenberg", "claude") is False
    assert ledger._recipient_matches("claude:beautiful-heisenberg", "claude", "other-session-123") is False
    assert ledger._recipient_matches("claude:beautiful-heisenberg", "claude", "beautiful") is True
    assert ledger._recipient_matches("antigravity:2e1a84a1", "antigravity") is False
    assert ledger._recipient_matches("antigravity:2e1a84a1", "antigravity", "ea62c4e2") is False
    assert ledger._recipient_matches("antigravity:2e1a84a1", "antigravity", "2e1a84a1-full-uuid") is True

    # Linked task worktree is inherited into message workspace automatically
    ledger.upsert_task(
        slug="wt-task",
        title="Worktree scoped task",
        status="needs_review",
        ball_with="claude",
        worktree=str(wt_dir),
        data_dir=data_dir,
    )
    scoped = ledger.send_message(
        recipient="claude",
        sender="antigravity:2e1a84a1",
        subject="Repo review",
        body="Check worktree",
        task_slug="wt-task",
        data_dir=data_dir,
    )
    assert scoped["workspace"] == canon_main
    assert "routing_warning" not in scoped

    # Unscoped bare broadcast
    ledger.send_message(
        recipient="claude",
        sender="antigravity:2e1a84a1",
        subject="General broadcast",
        body="Anyone around",
        data_dir=data_dir,
    )
    # Direct message to specific session
    ledger.send_message(
        recipient="claude:target-sess-99",
        sender="antigravity:2e1a84a1",
        subject="Direct reply",
        body="Just for target-sess-99",
        data_dir=data_dir,
    )

    # 1. Generic unscoped read returns role messages (not direct msg to another session),
    #    and does NOT auto-ack by default (ack=None).
    broad = ledger.check_inbox("claude", data_dir=data_dir)
    broad_subjects = [m["subject"] for m in broad["messages"]]
    assert "Direct reply" not in broad_subjects
    assert "Repo review" in broad_subjects
    assert "General broadcast" in broad_subjects
    assert broad["acknowledged_ids"] == []
    assert "ack_skipped_reason" in broad

    # 2. Scoped read by workspace only returns same-repo messages, auto-acks the scoped msg,
    #    and reports unscoped_broadcasts_available without acking the broadcast.
    scoped_read = ledger.check_inbox("claude", workspace=str(wt_dir), data_dir=data_dir)
    assert [m["subject"] for m in scoped_read["messages"]] == ["Repo review"]
    assert len(scoped_read["acknowledged_ids"]) == 1
    assert scoped_read["unscoped_broadcasts_available"] == 1

    # 3. Direct session read returns only the direct message and auto-acks it.
    direct_read = ledger.check_inbox("claude", session_id="target-sess-99", data_dir=data_dir)
    assert [m["subject"] for m in direct_read["messages"]] == ["Direct reply"]
    assert len(direct_read["acknowledged_ids"]) == 1

    # 4. Unscoped broadcast is still unread until explicitly acknowledged with ack=True.
    still_unread = ledger.check_inbox("claude", data_dir=data_dir)
    assert [m["subject"] for m in still_unread["messages"]] == ["General broadcast"]
    assert still_unread["acknowledged_ids"] == []

    explicit_ack = ledger.check_inbox("claude", include_broadcasts=True, ack=True, data_dir=data_dir)
    assert len(explicit_ack["acknowledged_ids"]) == 1
    assert ledger.check_inbox("claude", data_dir=data_dir)["messages"] == []


def test_extra_ball_with_env_var(tmp_home, monkeypatch) -> None:
    data_dir = tmp_home["data_dir"]
    assert "maintainer" not in ledger.valid_ball_with()

    monkeypatch.setenv("SESSION_BRIDGE_EXTRA_BALL_WITH", "maintainer, reviewer, claude")
    allowed = ledger.valid_ball_with()
    assert "maintainer" in allowed
    assert "reviewer" in allowed
    assert allowed.count("claude") == 1

    upserted = ledger.upsert_task(
        slug="custom-owner-task",
        title="Custom owner",
        status="blocked",
        ball_with="maintainer",
        data_dir=data_dir,
    )
    assert upserted["task"]["ball_with"] == "maintainer"

    sent = ledger.send_message(
        recipient="claude:sess1",
        sender="antigravity:conv1",
        subject="Needs human",
        body="Passing ball to reviewer.",
        task_slug="custom-owner-task",
        update_ball_with="reviewer",
        data_dir=data_dir,
    )
    assert sent["updated_task"]["ball_with"] == "reviewer"


def test_reply_to_id_inheritance_and_validation(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    repo = tmp_home["tmp_path"] / "repo-reply"
    (repo / ".git").mkdir(parents=True)

    ledger.upsert_task(
        slug="reply-task",
        title="Reply Task",
        status="in_progress",
        ball_with="claude",
        worktree=str(repo),
        data_dir=data_dir,
    )
    parent = ledger.send_message(
        recipient="claude:sess-a",
        sender="antigravity:conv-1",
        subject="Initial review",
        body="Please inspect.",
        task_slug="reply-task",
        data_dir=data_dir,
    )
    pid = int(parent["message_id"])

    # Reply inherits recipient, task_slug, workspace, and "Re:" subject.
    reply1 = ledger.send_message(
        reply_to_id=pid,
        sender="claude:sess-a",
        body="Looks good!",
        data_dir=data_dir,
    )
    assert reply1["recipient"] == "antigravity:conv-1"
    assert reply1["task_slug"] == "reply-task"
    assert reply1["workspace"] == parent["workspace"]
    assert reply1["subject"] == "Re: Initial review"
    assert reply1["reply_to_id"] == pid

    # Replying to a "Re: ..." message does not double the "Re:" prefix.
    reply2 = ledger.send_message(
        reply_to_id=int(reply1["message_id"]),
        sender="antigravity:conv-1",
        body="Thanks!",
        data_dir=data_dir,
    )
    assert reply2["recipient"] == "claude:sess-a"
    assert reply2["subject"] == "Re: Initial review"

    notice = ledger.hook_peek_unnotified("claude", "sess-a", data_dir=data_dir)
    assert notice is not None and f"[re: #{reply1['message_id']}]" in notice
    assert f"[re: #{pid}]" in (data_dir / "LEDGER.md").read_text(encoding="utf-8")

    with pytest.raises(ValueError, match="not found"):
        ledger.send_message(reply_to_id=999999, sender="claude:s", body="b", data_dir=data_dir)

    unk = ledger.send_message(
        recipient="claude:sess-a",
        sender="",
        subject="Anon",
        body="hi",
        data_dir=data_dir,
    )
    with pytest.raises(ValueError, match="unknown sender"):
        ledger.send_message(reply_to_id=int(unk["message_id"]), sender="claude:s", body="b", data_dir=data_dir)


def test_legacy_db_migration_before_reply_to_index(tmp_home) -> None:
    import sqlite3

    data_dir = tmp_home["data_dir"]
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "bridge.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_slug TEXT NOT NULL DEFAULT '',
            sender TEXT NOT NULL,
            recipient TEXT NOT NULL,
            kind TEXT NOT NULL DEFAULT 'note',
            subject TEXT NOT NULL,
            body TEXT NOT NULL,
            created_at TEXT NOT NULL,
            notified_at TEXT,
            acked_at TEXT,
            acked_by TEXT
        );
        INSERT INTO messages (task_slug, sender, recipient, kind, subject, body, created_at)
        VALUES ('', 'antigravity:old1', 'claude:old2', 'note', 'Legacy msg', 'Old body', '2026-01-01');
        """
    )
    conn.commit()
    conn.close()

    # Opening via list_watchers / send_message must migrate columns before creating indexes.
    assert ledger.list_watchers(data_dir=data_dir) == []
    reply = ledger.send_message(reply_to_id=1, sender="claude:old2", body="Migrated reply", data_dir=data_dir)
    assert reply["reply_to_id"] == 1
    assert reply["recipient"] == "antigravity:old1"


def test_bridge_status_groups_tasks_and_unread_scopes(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    empty = ledger.bridge_status(data_dir=data_dir)
    assert empty["active_tasks"] == []
    assert empty["unread_messages"]["total"] == 0
    assert not (data_dir / "bridge.db").exists()

    repo = tmp_home["tmp_path"] / "repo-status"
    (repo / ".git").mkdir(parents=True)
    ledger.upsert_task(slug="active-t", title="Open", status="in_progress", ball_with="claude", data_dir=data_dir)
    ledger.upsert_task(slug="done-t", title="Done", status="done", ball_with="none", data_dir=data_dir)

    ledger.send_message(recipient="claude:sess-1", sender="antigravity:c1", subject="Direct", body="d", data_dir=data_dir)
    ledger.send_message(recipient="claude", sender="antigravity:c1", subject="Repo scoped", body="w", workspace=str(repo), data_dir=data_dir)
    ledger.send_message(recipient="claude", sender="antigravity:c1", subject="Broadcast", body="b", data_dir=data_dir)

    st = ledger.bridge_status(data_dir=data_dir)
    assert [t["slug"] for t in st["active_tasks"]] == ["active-t"]
    assert st["unread_messages"]["total"] == 3
    assert [m["subject"] for m in st["unread_messages"]["direct"]] == ["Direct"]
    assert [m["subject"] for m in st["unread_messages"]["workspace_scoped"]] == ["Repo scoped"]
    assert [m["subject"] for m in st["unread_messages"]["unscoped_broadcasts"]] == ["Broadcast"]


def test_check_inbox_rejects_blank_target(tmp_home) -> None:
    data_dir = tmp_home["data_dir"]
    for blank in ("", "   "):
        with pytest.raises(ValueError, match="target must be non-empty"):
            ledger.check_inbox(blank, data_dir=data_dir)
    assert not (data_dir / "bridge.db").exists()
