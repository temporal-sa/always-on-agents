"""The application's own systems, simulated with SQLite and local folders.

Temporal coordinates work; it does not replace the application's database,
compute provider, or storage. This module stands in for those so the reference
implementation runs on a laptop:

* memory store (interactions, memory revisions, consolidation batches)
* reports and an outbox for delivered messages
* a fake compute provider (VMs are folders) and snapshot storage
* an operation log, so recovery drills can show exactly which operations ran
  (and which repeated) after a crash
* fault injection, so drills can make a dependency fail or a worker crash at a
  precise point
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .domain import TurnOutcome
from .inbox import SCHEMA as INBOX_SCHEMA

# Fault points used by the provider adapters and the recovery drills.
FAULT_POINTS = (
    "model_call",
    "after_model_call",
    "write_report",
    "save_finding",
    "deliver",
    "after_delivery",
    "after_assistant_commit",
    "publish_memory",
    "provision_vm",
    "snapshot_workspace",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS ops (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    op TEXT NOT NULL, key TEXT NOT NULL, attempt INTEGER NOT NULL,
    detail TEXT NOT NULL DEFAULT '', at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ops_by_key ON ops(op,key,attempt);
CREATE TABLE IF NOT EXISTS faults (
    name TEXT PRIMARY KEY, remaining INTEGER NOT NULL, mode TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS interactions (
    interaction_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, text TEXT NOT NULL,
    created_at TEXT NOT NULL, batch_id TEXT
);
CREATE TABLE IF NOT EXISTS memory_revisions (
    user_id TEXT NOT NULL, revision INTEGER NOT NULL, notes_json TEXT NOT NULL,
    batch_id TEXT NOT NULL, created_at TEXT NOT NULL,
    PRIMARY KEY (user_id, revision)
);
CREATE TABLE IF NOT EXISTS memory_batches (
    batch_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, interaction_ids_json TEXT NOT NULL,
    base_revision INTEGER NOT NULL, proposal_json TEXT, status TEXT NOT NULL,
    published_revision INTEGER, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reports (
    report_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, title TEXT NOT NULL,
    body TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    message_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, channel TEXT NOT NULL,
    body TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS briefing_receipts (
    message_id TEXT PRIMARY KEY, report_id TEXT, reply TEXT NOT NULL, model_calls INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS operator_alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, subject TEXT NOT NULL,
    detail TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS vms (
    vm_id TEXT PRIMARY KEY, request_id TEXT UNIQUE NOT NULL, status TEXT NOT NULL,
    healthy INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, vm_id TEXT NOT NULL,
    files INTEGER NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS workspace_writes (
    operation_id TEXT PRIMARY KEY, vm_id TEXT NOT NULL, name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS workspace_leases (
    owner_run_id TEXT PRIMARY KEY, vm_id TEXT NOT NULL, owner_workflow_id TEXT NOT NULL,
    status TEXT NOT NULL, restored INTEGER NOT NULL DEFAULT 0, restored_snapshot TEXT,
    has_writes INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS workspace_one_active_lease ON workspace_leases(vm_id) WHERE status = 'active';
CREATE TABLE IF NOT EXISTS portfolio_sources (
    user_id TEXT PRIMARY KEY, snapshot_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS portfolio_checks (
    check_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, context_json TEXT NOT NULL,
    finding_json TEXT, summary_id TEXT, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS portfolio_summaries (
    summary_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, check_ids_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


class InjectedFault(RuntimeError):
    """Raised by ``maybe_fail`` to simulate a dependency outage."""


class DeliveryRejectedError(ValueError):
    """The approval expired, or the report or delivery key conflicts with this request."""


# agent(constraint): workflows/memory.py names this class as a string in its retry policy.
class StaleBatchError(RuntimeError):
    """The memory changed since a batch was prepared; its proposal can't be published."""


class StaleWorkspaceLeaseError(RuntimeError):
    """A delayed operation no longer owns the VM it would mutate."""


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


@dataclass
class MemoryNote:
    text: str
    sources: list[str]


class AppStore:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "agent.db"
        with self._conn() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA + INBOX_SCHEMA)

    # -- plumbing -----------------------------------------------------------

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        """A write transaction that takes the database lock up front."""
        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    # -- operation log ------------------------------------------------------

    def log_op(self, op: str, key: str, attempt: int = 1, detail: str = "") -> None:
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO ops (op, key, attempt, detail, at) VALUES (?, ?, ?, ?, ?)",
                (op, key, attempt, detail, now_iso()),
            )

    def model_unavailable(self, key: str, attempt: int) -> bool:
        with self._conn() as conn:
            return (
                conn.execute(
                    "SELECT 1 FROM ops WHERE op='model_unavailable' AND key=? AND attempt=?", (key, attempt)
                ).fetchone()
                is not None
            )

    def ops(
        self, op: str | None = None, key_prefix: str | None = None, limit: int | None = None
    ) -> list[dict[str, Any]]:
        """Operations in the order they ran. With ``limit``, only the most recent ones."""
        sql, args = "SELECT id, op, key, attempt, detail, at FROM ops WHERE 1=1", []
        if op:
            sql += " AND op = ?"
            args.append(op)
        if key_prefix:
            sql += " AND key LIKE ?"
            args.append(key_prefix + "%")
        sql += " ORDER BY id DESC"
        if limit:
            sql += f" LIMIT {int(limit)}"
        with self._conn() as conn:
            return [dict(r) for r in conn.execute(sql, args)][::-1]

    # -- fault injection ----------------------------------------------------

    def set_fault(self, name: str, count: int, mode: str = "error") -> None:
        """Make the next ``count`` calls at fault point ``name`` fail.

        mode="error" raises (a retryable dependency outage); mode="crash" kills
        the worker process on the spot, which is how drills simulate a host
        dying at an exact point.
        """
        if name not in FAULT_POINTS:
            raise ValueError(f"unknown fault point {name!r}. Choose one of {', '.join(FAULT_POINTS)}.")
        if count < 1:
            raise ValueError("fault count must be at least one")
        if mode not in ("error", "crash"):
            raise ValueError("mode must be 'error' or 'crash'")
        with self._tx() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO faults (name, remaining, mode) VALUES (?, ?, ?)",
                (name, count, mode),
            )

    def clear_faults(self) -> None:
        with self._tx() as conn:
            conn.execute("DELETE FROM faults")

    def faults(self) -> list[dict[str, Any]]:
        with self._conn() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM faults WHERE remaining > 0")]

    # agent(constraint): new points must be listed in FAULT_POINTS to be configurable.
    def maybe_fail(self, point: str) -> None:
        with self._tx() as conn:
            row = conn.execute(
                "SELECT remaining, mode FROM faults WHERE name = ? AND remaining > 0", (point,)
            ).fetchone()
            if row is None:
                return
            conn.execute("UPDATE faults SET remaining = remaining - 1 WHERE name = ?", (point,))
            mode = row["mode"]
        if mode == "crash":
            print(f"[fault] simulated worker crash at {point!r}", flush=True)
            os._exit(42)
        raise InjectedFault(f"injected fault at {point!r}")

    # -- interactions and memory -------------------------------------------

    def record_interaction(self, user_id: str, text: str, interaction_id: str | None = None) -> str:
        interaction_id = interaction_id or f"ix-{uuid.uuid4().hex[:12]}"
        with self._tx() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO interactions (interaction_id, user_id, text, created_at) VALUES (?, ?, ?, ?)",
                (interaction_id, user_id, text, now_iso()),
            )
        return interaction_id

    def unprocessed_count(self, user_id: str) -> int:
        with self._conn() as conn:
            return conn.execute(
                "SELECT COUNT(*) FROM interactions WHERE user_id = ? AND batch_id IS NULL",
                (user_id,),
            ).fetchone()[0]

    def current_memory(self, user_id: str) -> tuple[int, list[MemoryNote]]:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT revision, notes_json FROM memory_revisions WHERE user_id = ? ORDER BY revision DESC LIMIT 1",
                (user_id,),
            ).fetchone()
        if row is None:
            return 0, []
        return row["revision"], [MemoryNote(**n) for n in json.loads(row["notes_json"])]

    def unprocessed_count_for_batch(self, batch_id: str) -> int:
        """Remaining source interactions for the user whose batch just published."""
        with self._conn() as conn:
            return conn.execute(
                "SELECT COUNT(*) FROM interactions AS i JOIN memory_batches AS b ON i.user_id = b.user_id"
                " WHERE b.batch_id = ? AND i.batch_id IS NULL",
                (batch_id,),
            ).fetchone()[0]

    def create_or_load_batch(self, batch_id: str, user_id: str, max_interactions: int) -> dict[str, Any]:
        """Create a batch record under a stable ID, or reload it on retry.

        The record pins a fixed snapshot of the unprocessed interactions, so a
        retried preparation works on exactly the same inputs; anything that
        arrives later stays unprocessed for a future batch.
        """
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM memory_batches WHERE batch_id = ?", (batch_id,)).fetchone()
            if row is None:
                ids = [
                    r[0]
                    for r in conn.execute(
                        "SELECT interaction_id FROM interactions WHERE user_id = ? AND batch_id IS NULL"
                        " ORDER BY rowid LIMIT ?",
                        (user_id, max_interactions),
                    )
                ]
                base = conn.execute(
                    "SELECT COALESCE(MAX(revision), 0) FROM memory_revisions WHERE user_id = ?",
                    (user_id,),
                ).fetchone()[0]
                conn.execute(
                    "INSERT INTO memory_batches (batch_id, user_id, interaction_ids_json, base_revision,"
                    " status, created_at) VALUES (?, ?, ?, ?, 'prepared', ?)",
                    (batch_id, user_id, json.dumps(ids), base, now_iso()),
                )
                row = conn.execute("SELECT * FROM memory_batches WHERE batch_id = ?", (batch_id,)).fetchone()
        batch = dict(row)
        batch["interaction_ids"] = json.loads(batch.pop("interaction_ids_json"))
        proposal = batch.pop("proposal_json")
        batch["proposal"] = json.loads(proposal) if proposal else None
        return batch

    def interactions(self, ids: list[str]) -> list[dict[str, Any]]:
        if not ids:
            return []
        marks = ",".join("?" * len(ids))
        with self._conn() as conn:
            rows = conn.execute(
                f"SELECT interaction_id, text, created_at FROM interactions WHERE interaction_id IN ({marks})"
                " ORDER BY rowid",
                ids,
            )
            return [dict(r) for r in rows]

    def save_proposal(self, batch_id: str, notes: list[MemoryNote]) -> None:
        with self._tx() as conn:
            conn.execute(
                "UPDATE memory_batches SET proposal_json = ?, status = 'proposed' WHERE batch_id = ?"
                " AND status = 'prepared'",
                (json.dumps([n.__dict__ for n in notes]), batch_id),
            )

    def publish_batch(self, batch_id: str) -> tuple[int, int, bool]:
        """Commit a saved proposal and the interactions it covers in one transaction.

        Returns (revision, covered_interactions, already_published). Idempotent:
        publishing the same batch twice returns the original revision.
        """
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM memory_batches WHERE batch_id = ?", (batch_id,)).fetchone()
            if row is None or row["proposal_json"] is None:
                raise ValueError(f"batch {batch_id} has no saved proposal")
            ids = json.loads(row["interaction_ids_json"])
            if row["status"] == "published":
                return row["published_revision"], len(ids), True
            current = conn.execute(
                "SELECT COALESCE(MAX(revision), 0) FROM memory_revisions WHERE user_id = ?",
                (row["user_id"],),
            ).fetchone()[0]
            marks = ",".join("?" * len(ids)) or "''"
            taken = conn.execute(
                f"SELECT COUNT(*) FROM interactions WHERE interaction_id IN ({marks}) AND batch_id IS NOT NULL",
                ids,
            ).fetchone()[0]
            if current != row["base_revision"] or taken:
                raise StaleBatchError(
                    f"memory for {row['user_id']} is at revision {current}, batch was prepared"
                    f" against {row['base_revision']}"
                )
            revision = current + 1
            conn.execute(
                "INSERT INTO memory_revisions (user_id, revision, notes_json, batch_id, created_at)"
                " VALUES (?, ?, ?, ?, ?)",
                (row["user_id"], revision, row["proposal_json"], batch_id, now_iso()),
            )
            conn.execute(f"UPDATE interactions SET batch_id = ? WHERE interaction_id IN ({marks})", [batch_id, *ids])
            conn.execute(
                "UPDATE memory_batches SET status = 'published', published_revision = ? WHERE batch_id = ?",
                (revision, batch_id),
            )
            return revision, len(ids), False

    def add_alert(self, kind: str, subject: str, detail: str) -> None:
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO operator_alerts (kind, subject, detail, created_at) VALUES (?, ?, ?, ?)",
                (kind, subject, detail, now_iso()),
            )

    def alerts(self) -> list[dict[str, Any]]:
        with self._conn() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM operator_alerts ORDER BY id")]

    # -- reports and outbox -------------------------------------------------

    def upsert_report(self, report_id: str, user_id: str, title: str, body: str) -> None:
        with self._tx() as conn:
            report = conn.execute("SELECT user_id FROM reports WHERE report_id = ?", (report_id,)).fetchone()
            if report and report["user_id"] != user_id:
                raise DeliveryRejectedError("the report belongs to another user")
            # A timed-out attempt can still be running after another attempt delivered.
            sent = conn.execute(
                "SELECT user_id FROM outbox WHERE message_id = ?", (f"{report_id}:delivery",)
            ).fetchone()
            if sent:
                if sent["user_id"] != user_id:
                    raise DeliveryRejectedError("the delivery belongs to another user")
                return
            conn.execute(
                "INSERT INTO reports (report_id, user_id, title, body, updated_at) VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT(report_id) DO UPDATE SET title = excluded.title, body = excluded.body,"
                " updated_at = excluded.updated_at",
                (report_id, user_id, title, body, now_iso()),
            )

    def get_report(self, report_id: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM reports WHERE report_id = ?", (report_id,)).fetchone()
            return dict(row) if row else None

    def latest_report(self, user_id: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM reports WHERE user_id = ? ORDER BY updated_at DESC LIMIT 1", (user_id,)
            ).fetchone()
            return dict(row) if row else None

    def reports(self, user_id: str, limit: int = 20) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT report_id, title, updated_at FROM reports WHERE user_id = ? ORDER BY updated_at DESC LIMIT ?",
                (user_id, limit),
            )
            return [dict(r) for r in rows]

    def delivered_briefing(self, turn_id: str, user_id: str) -> TurnOutcome | None:
        """Recover the whole-turn result if the Worker died after the send committed."""
        with self._conn() as conn:
            row = conn.execute(
                "SELECT user_id, report_id, reply, model_calls FROM outbox LEFT JOIN briefing_receipts USING (message_id)"
                " WHERE message_id = ?",
                (f"{turn_id}:delivery",),
            ).fetchone()
        if row is None:
            return None
        if row["user_id"] != user_id or row["reply"] is None:
            raise DeliveryRejectedError("the delivery key has no matching briefing receipt")
        return TurnOutcome(turn_id, row["report_id"], row["reply"], row["model_calls"], delivered=True)

    def deliver(
        self,
        message_id: str,
        user_id: str,
        channel: str,
        body: str,
        *,
        expires_at: str | None = None,
        report_id: str | None = None,
        model_calls: int | None = None,
        require_match: bool = False,
    ) -> bool:
        """Return True for a new send and False for a duplicate.

        A whole-turn briefing supplies its model call count so we can save a receipt.
        A Workflow retry already has the exact message in history and requires a match.
        Approved sends also require a match, even when reconciling after expiry.
        """
        with self._tx() as conn:
            reply = body
            if report_id is not None:
                report = conn.execute(
                    "SELECT body FROM reports WHERE report_id = ? AND user_id = ?", (report_id, user_id)
                ).fetchone()
                if report is None:
                    raise DeliveryRejectedError("no matching report for this user")
                body = f"{body}\n\n{report['body']}"
            prior = conn.execute(
                "SELECT user_id, channel, body FROM outbox WHERE message_id = ?", (message_id,)
            ).fetchone()
            if prior is not None:
                if (prior["user_id"], prior["channel"]) != (user_id, channel) or (
                    (expires_at is not None or require_match) and prior["body"] != body
                ):
                    raise DeliveryRejectedError("the delivery key already names a different message")
                return False
            if expires_at is not None and datetime.now(UTC) > datetime.fromisoformat(expires_at):
                raise DeliveryRejectedError("the approval expired before the action ran")
            conn.execute(
                "INSERT INTO outbox (message_id, user_id, channel, body, created_at) VALUES (?, ?, ?, ?, ?)",
                (message_id, user_id, channel, body, now_iso()),
            )
            if model_calls is not None:
                # agent(invariant): a whole-turn retry must find both the send and its original result, or neither.
                conn.execute(
                    "INSERT INTO briefing_receipts VALUES (?, ?, ?, ?)", (message_id, report_id, reply, model_calls)
                )
            return True

    def outbox(self, user_id: str | None = None) -> list[dict[str, Any]]:
        sql, args = "SELECT * FROM outbox", []
        if user_id:
            sql, args = sql + " WHERE user_id = ?", [user_id]
        with self._conn() as conn:
            return [dict(r) for r in conn.execute(sql + " ORDER BY created_at", args)]

    # -- portfolio findings and notification ledger ------------------------

    def set_portfolio_source(self, user_id: str, snapshot: dict[str, Any]) -> None:
        from .agent.portfolio import calculate

        calculate(snapshot)
        with self._tx() as conn:
            conn.execute("INSERT OR REPLACE INTO portfolio_sources VALUES (?, ?)", (user_id, json.dumps(snapshot)))

    def portfolio_source(self, user_id: str) -> dict[str, Any]:
        from .agent.portfolio import example_snapshot

        with self._conn() as conn:
            row = conn.execute("SELECT snapshot_json FROM portfolio_sources WHERE user_id = ?", (user_id,)).fetchone()
        return json.loads(row[0]) if row else example_snapshot()

    def portfolio_checks(self, user_id: str, limit: int = 50) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM portfolio_checks WHERE user_id = ? ORDER BY created_at DESC, check_id DESC LIMIT ?",
                (user_id, limit),
            )
            return [self._portfolio_row(r) for r in rows]

    @staticmethod
    def _portfolio_row(row: sqlite3.Row) -> dict[str, Any]:
        item = dict(row)
        item["context"] = json.loads(item.pop("context_json"))
        item["finding"] = json.loads(item.pop("finding_json") or "null")
        return item

    def pin_portfolio_check(self, check_id: str, user_id: str, context: dict[str, Any]) -> dict[str, Any]:
        """Freeze feed data, memory, and notification context before inference."""
        with self._tx() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO portfolio_checks (check_id, user_id, context_json, created_at) VALUES (?, ?, ?, ?)",
                (check_id, user_id, json.dumps(context), now_iso()),
            )
            row = conn.execute("SELECT * FROM portfolio_checks WHERE check_id = ?", (check_id,)).fetchone()
            if row["user_id"] != user_id:
                raise ValueError("check belongs to another user")
            return self._portfolio_row(row)

    def save_portfolio_finding(self, check_id: str, finding: dict[str, Any]) -> dict[str, Any]:
        with self._tx() as conn:
            conn.execute(
                "UPDATE portfolio_checks SET finding_json = ? WHERE check_id = ? AND finding_json IS NULL",
                (json.dumps(finding), check_id),
            )
            row = conn.execute("SELECT * FROM portfolio_checks WHERE check_id = ?", (check_id,)).fetchone()
            if row is None:
                raise ValueError("unknown portfolio check")
            return self._portfolio_row(row)

    def prepare_portfolio_summary(self, summary_id: str, user_id: str) -> list[str]:
        """Pin a fixed batch once; coverage is committed only with actual delivery."""
        with self._tx() as conn:
            prior = conn.execute("SELECT * FROM portfolio_summaries WHERE summary_id = ?", (summary_id,)).fetchone()
            if prior:
                if prior["user_id"] != user_id:
                    raise ValueError("summary belongs to another user")
                return json.loads(prior["check_ids_json"])
            ids = [
                r[0]
                for r in conn.execute(
                    "SELECT check_id FROM portfolio_checks WHERE user_id = ? AND finding_json IS NOT NULL"
                    " AND summary_id IS NULL ORDER BY created_at, check_id LIMIT 100",
                    (user_id,),
                )
            ]
            conn.execute(
                "INSERT INTO portfolio_summaries VALUES (?, ?, ?, ?)", (summary_id, user_id, json.dumps(ids), now_iso())
            )
            return ids

    def deliver_portfolio(self, user_id: str, kind: str, reference_id: str, message_id: str) -> bool:
        """The local delivery provider: deduplicate and record coverage atomically.

        A real provider must accept the same message_id as its idempotency key.
        A morning report describes what was *actually delivered*, even if an
        alert was still retrying when the report was prepared.
        """
        from .agent.portfolio import alert_message_id, snapshot_key

        with self._tx() as conn:
            if conn.execute("SELECT 1 FROM outbox WHERE message_id = ?", (message_id,)).fetchone():
                return False
            if kind == "alert":
                row = conn.execute(
                    "SELECT * FROM portfolio_checks WHERE check_id = ? AND user_id = ?", (reference_id, user_id)
                ).fetchone()
                if row is None or row["finding_json"] is None:
                    raise ValueError("unknown finding")
                check = self._portfolio_row(row)
                if message_id != alert_message_id(user_id, check["context"]["snapshot"]):
                    raise ValueError("alert message id does not match its feed event")
                # An alert delayed past a morning report should not announce the
                # same finding again. Look across checks of this same snapshot.
                covered = conn.execute(
                    "SELECT c.context_json FROM portfolio_checks c JOIN outbox o"
                    " ON o.message_id = 'portfolio-summary-' || c.summary_id WHERE c.user_id = ?",
                    (user_id,),
                )
                key = snapshot_key(check["context"]["snapshot"])
                if any(snapshot_key(json.loads(r[0])["snapshot"]) == key for r in covered):
                    return False
                body = f"Portfolio alert\n\n{check['finding']['headline']}\n\n{check['finding']['summary']}"
            elif kind == "summary":
                batch = conn.execute(
                    "SELECT * FROM portfolio_summaries WHERE summary_id = ? AND user_id = ?", (reference_id, user_id)
                ).fetchone()
                if batch is None or message_id != f"portfolio-summary-{reference_id}":
                    raise ValueError("unknown summary or message id")
                parts, seen, covered_ids = ["# Morning portfolio report"], set(), []
                for cid in json.loads(batch["check_ids_json"]):
                    row = conn.execute("SELECT * FROM portfolio_checks WHERE check_id = ?", (cid,)).fetchone()
                    check = self._portfolio_row(row)
                    if check["summary_id"] is not None:
                        continue  # A competing report already delivered this check.
                    covered_ids.append(cid)
                    snapshot = check["context"]["snapshot"]
                    key = snapshot_key(snapshot)
                    if key in seen:
                        continue
                    seen.add(key)
                    alerted = conn.execute(
                        "SELECT 1 FROM outbox WHERE message_id = ?", (alert_message_id(user_id, snapshot),)
                    ).fetchone()
                    label = "Already alerted" if alerted else "Since the last report"
                    finding = check["finding"]
                    parts.append(f"## {label}: {finding['headline']}\n\n{finding['summary']}")
                if not covered_ids:
                    return False
                body = "\n\n".join(parts)
                conn.execute(
                    "INSERT OR IGNORE INTO reports VALUES (?, ?, ?, ?, ?)",
                    (reference_id, user_id, "Morning portfolio report", body, now_iso()),
                )
                conn.executemany(
                    "UPDATE portfolio_checks SET summary_id = ? WHERE check_id = ?",
                    [(reference_id, cid) for cid in covered_ids],
                )
            else:
                raise ValueError("delivery kind must be alert or summary")
            conn.execute("INSERT INTO outbox VALUES (?, ?, ?, ?, ?)", (message_id, user_id, "email", body, now_iso()))
            return True

    # -- fake compute provider ---------------------------------------------

    def vm_dir(self, vm_id: str) -> Path:
        return self.data_dir / "vms" / vm_id / "workspace"

    def provision_vm(self, request_id: str) -> tuple[str, bool]:
        """Create a VM, deduplicated on request_id. Returns (vm_id, created)."""
        vm_id = "vm-" + hashlib.sha256(request_id.encode()).hexdigest()[:10]
        with self._tx() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO vms (vm_id, request_id, status, created_at) VALUES (?, ?, 'running', ?)",
                (vm_id, request_id, now_iso()),
            )
            created = cur.rowcount == 1
        self.vm_dir(vm_id).mkdir(parents=True, exist_ok=True)
        return vm_id, created

    def running_vms(self) -> list[str]:
        with self._conn() as conn:
            return [r[0] for r in conn.execute("SELECT vm_id FROM vms WHERE status = 'running' ORDER BY vm_id")]

    def vm_healthy(self, vm_id: str) -> bool:
        with self._conn() as conn:
            row = conn.execute("SELECT status, healthy FROM vms WHERE vm_id = ?", (vm_id,)).fetchone()
        return bool(row and row["status"] == "running" and row["healthy"])

    def mark_vm_unhealthy(self, vm_id: str) -> None:
        with self._tx() as conn:
            conn.execute("UPDATE vms SET healthy = 0 WHERE vm_id = ?", (vm_id,))

    def destroy_vm(self, vm_id: str) -> bool:
        with self._tx() as conn:
            lease = conn.execute(
                "SELECT owner_run_id FROM workspace_leases WHERE vm_id = ? AND status = 'active'", (vm_id,)
            ).fetchone()
            if lease:
                return False
            conn.execute("UPDATE vms SET status = 'destroyed' WHERE vm_id = ?", (vm_id,))
            shutil.rmtree(self.vm_dir(vm_id).parent, ignore_errors=True)
        return True

    def wipe_vm(self, vm_id: str) -> None:
        # Old recorded recycle Activities carry no generation. They must not
        # wipe a VM that has since entered a generation-aware lease.
        with self._tx() as conn:
            if conn.execute("SELECT 1 FROM workspace_leases WHERE vm_id = ?", (vm_id,)).fetchone():
                return
            shutil.rmtree(self.vm_dir(vm_id), ignore_errors=True)
            self.vm_dir(vm_id).mkdir(parents=True, exist_ok=True)

    def activate_workspace_lease(self, vm_id: str, owner_workflow_id: str, owner_run_id: str) -> bool:
        """Publish an allocation unless an earlier cleanup already revoked it."""
        if not owner_run_id:
            return True
        with self._tx() as conn:
            vm = conn.execute("SELECT status FROM vms WHERE vm_id = ?", (vm_id,)).fetchone()
            if vm is None or vm[0] != "running":
                return False
            prior = conn.execute(
                "SELECT status, vm_id FROM workspace_leases WHERE owner_run_id = ?", (owner_run_id,)
            ).fetchone()
            current = conn.execute(
                "SELECT owner_run_id FROM workspace_leases WHERE vm_id = ? AND status = 'active'", (vm_id,)
            ).fetchone()
            if prior and (prior["status"] != "active" or prior["vm_id"] != vm_id):
                return False
            if current and current[0] != owner_run_id:
                return False
            conn.execute(
                "INSERT OR IGNORE INTO workspace_leases (owner_run_id, vm_id, owner_workflow_id, status) VALUES (?, ?, ?, 'active')",
                (owner_run_id, vm_id, owner_workflow_id),
            )
        return True

    def recycle_workspace_vm(
        self,
        vm_id: str,
        owner_workflow_id: str,
        owner_run_id: str,
        *,
        workspace_id: str = "",
        preserve_files: bool = False,
    ) -> bool:
        """Commit preservation and revocation before wiping an old allocation."""
        with self._tx() as conn:
            current = conn.execute(
                "SELECT * FROM workspace_leases WHERE vm_id = ? AND status = 'active'", (vm_id,)
            ).fetchone()
            if owner_run_id:
                conn.execute(
                    "INSERT INTO workspace_leases (owner_run_id, vm_id, owner_workflow_id, status) VALUES (?, ?, ?, 'revoked')"
                    " ON CONFLICT(owner_run_id) DO UPDATE SET status = 'revoked'",
                    (owner_run_id, vm_id, owner_workflow_id),
                )
            if current and current["owner_run_id"] != owner_run_id:
                return False
            if preserve_files and workspace_id and current and (current["restored"] or current["has_writes"]):
                self._snapshot_workspace_locked(conn, workspace_id, vm_id, f"orphan-{owner_run_id}")
        # The saved snapshot and revoke tombstone must survive a crash during
        # wiping. A retry then keeps the recorded snapshot instead of copying
        # a partly emptied VM over its only durable copy.
        with self._tx() as conn:
            current = conn.execute(
                "SELECT owner_run_id FROM workspace_leases WHERE vm_id = ? AND status = 'active'", (vm_id,)
            ).fetchone()
            if current:
                return False
            try:
                shutil.rmtree(self.vm_dir(vm_id))
            except FileNotFoundError:
                pass
            self.vm_dir(vm_id).mkdir(parents=True, exist_ok=True)
        return True

    @staticmethod
    def _require_workspace_lease(conn: sqlite3.Connection, vm_id: str, owner_run_id: str) -> None:
        current = conn.execute(
            "SELECT owner_run_id FROM workspace_leases WHERE vm_id = ? AND status = 'active'", (vm_id,)
        ).fetchone()
        fenced = conn.execute("SELECT 1 FROM workspace_leases WHERE vm_id = ?", (vm_id,)).fetchone()
        if (owner_run_id and (current is None or current[0] != owner_run_id)) or (not owner_run_id and fenced):
            raise StaleWorkspaceLeaseError(f"workspace operation no longer owns {vm_id}")

    def workspace_file_previews(self, vm_id: str, owner_run_id: str, limit: int = 4000) -> list[dict[str, Any]]:
        """Check the owner and read files while the provider lock prevents recycling."""
        with self._tx() as conn:
            self._require_workspace_lease(conn, vm_id, owner_run_id)
            files = []
            for path in sorted(self.vm_dir(vm_id).glob("*")):
                if path.is_file() and not path.is_symlink():
                    with path.open(encoding="utf-8", errors="replace") as file:
                        text = file.read(limit + 1)
                    preview: dict[str, Any] = {"name": path.name, "text": text[:limit]}
                    if len(text) > limit:
                        preview["truncated"] = True
                    files.append(preview)
            return files

    def write_workspace_file(self, vm_id: str, name: str, text: str, operation_id: str, owner_run_id: str = "") -> str:
        """Write once per accepted lease Update, even after an unrecorded completion."""
        self.write_workspace_files(vm_id, {name: text}, operation_id, owner_run_id)
        return str((self.vm_dir(vm_id) / name).resolve())

    def write_workspace_files(
        self, vm_id: str, files: dict[str, str], operation_id: str, owner_run_id: str = ""
    ) -> None:
        """Fence file effects with recycling under the local provider's lock."""
        root = self.vm_dir(vm_id).resolve()
        for name in files:
            if not name or (root / name).resolve().parent != root or name in (".", ".."):
                raise ValueError("file name must stay inside the workspace")
        with self._tx() as conn:
            done = conn.execute("SELECT 1 FROM workspace_writes WHERE operation_id = ?", (operation_id,)).fetchone()
            if done is None:
                self._require_workspace_lease(conn, vm_id, owner_run_id)
                for name, text in files.items():
                    (root / name).write_text(text)
                conn.execute(
                    "INSERT INTO workspace_writes (operation_id, vm_id, name) VALUES (?, ?, ?)",
                    (operation_id, vm_id, ",".join(sorted(files))),
                )
                if owner_run_id:
                    conn.execute("UPDATE workspace_leases SET has_writes = 1 WHERE owner_run_id = ?", (owner_run_id,))

    # -- snapshot storage ---------------------------------------------------

    def snapshot_dir(self, workspace_id: str, snapshot_id: str) -> Path:
        return self.data_dir / "snapshots" / workspace_id / snapshot_id

    def snapshot_workspace(self, workspace_id: str, vm_id: str, snapshot_id: str, owner_run_id: str = "") -> int | None:
        """Copy the VM's workspace to durable storage. Idempotent per snapshot_id."""
        with self._tx() as conn:
            row = conn.execute("SELECT files FROM snapshots WHERE snapshot_id = ?", (snapshot_id,)).fetchone()
            if row:
                return row["files"]
            self._require_workspace_lease(conn, vm_id, owner_run_id)
            if owner_run_id:
                lease = conn.execute(
                    "SELECT restored, has_writes FROM workspace_leases WHERE owner_run_id = ?", (owner_run_id,)
                ).fetchone()
                if not lease["restored"] and not lease["has_writes"]:
                    return None  # Keep the prior good snapshot when restoration never ran.
            return self._snapshot_workspace_locked(conn, workspace_id, vm_id, snapshot_id)

    def _snapshot_workspace_locked(
        self, conn: sqlite3.Connection, workspace_id: str, vm_id: str, snapshot_id: str
    ) -> int:
        row = conn.execute("SELECT files FROM snapshots WHERE snapshot_id = ?", (snapshot_id,)).fetchone()
        if row:
            return row["files"]
        target = self.snapshot_dir(workspace_id, snapshot_id)
        shutil.rmtree(target, ignore_errors=True)
        shutil.copytree(self.vm_dir(vm_id), target)
        files = sum(1 for p in target.rglob("*") if p.is_file())
        conn.execute(
            "INSERT INTO snapshots (snapshot_id, workspace_id, vm_id, files, created_at) VALUES (?, ?, ?, ?, ?)",
            (snapshot_id, workspace_id, vm_id, files, now_iso()),
        )
        return files

    def latest_snapshot(self, workspace_id: str) -> str | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT snapshot_id FROM snapshots WHERE workspace_id = ? ORDER BY rowid DESC LIMIT 1",
                (workspace_id,),
            ).fetchone()
        return row["snapshot_id"] if row else None

    def restore_workspace(self, workspace_id: str, vm_id: str, owner_run_id: str = "") -> str | None:
        with self._tx() as conn:
            self._require_workspace_lease(conn, vm_id, owner_run_id)
            restored = conn.execute(
                "SELECT restored, restored_snapshot FROM workspace_leases WHERE owner_run_id = ?", (owner_run_id,)
            ).fetchone()
            if owner_run_id and restored and restored["restored"]:
                return restored["restored_snapshot"]
            row = conn.execute(
                "SELECT snapshot_id FROM snapshots WHERE workspace_id = ? ORDER BY rowid DESC LIMIT 1", (workspace_id,)
            ).fetchone()
            snapshot_id = row[0] if row else None
            shutil.rmtree(self.vm_dir(vm_id), ignore_errors=True)
            self.vm_dir(vm_id).mkdir(parents=True, exist_ok=True)
            if snapshot_id:
                shutil.copytree(self.snapshot_dir(workspace_id, snapshot_id), self.vm_dir(vm_id), dirs_exist_ok=True)
            if owner_run_id:
                conn.execute(
                    "UPDATE workspace_leases SET restored = 1, restored_snapshot = ? WHERE owner_run_id = ?",
                    (snapshot_id, owner_run_id),
                )
            return snapshot_id
