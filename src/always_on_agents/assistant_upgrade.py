"""Retire the SQLite inbox for conversations started before the fourth run argument.

Drain old turns before replacing workers. An idle conversation replays its
recorded commands, wakes on a signal or timer, then imports the old records
once. New runs and Continue-As-New snapshots skip this module entirely.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from temporalio import workflow
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ActivityError, WorkflowAlreadyStartedError

with workflow.unsafe.imports_passed_through():
    from . import transcript
    from .agent.assistant_state import AssistantState, task_key
    from .agent.messages import serialized_size

if TYPE_CHECKING:
    from .store import AppStore


def _has_legacy_inbox(db) -> bool:
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='assistant_events'").fetchone())


def slack_cursor(store: AppStore, user: str) -> int:
    """Skip pre-opt-in replies even when the owner Workflow has yet to import them."""
    latest = transcript.last_seq(store, user)
    with store._conn() as db:
        if not _has_legacy_inbox(db):
            return latest
        previous = db.execute(
            "SELECT MAX(seq) FROM assistant_events WHERE owner=? AND status IN ('done','failed')", (user,)
        ).fetchone()[0]
    return max(latest, previous or 0)


def import_assistant(store: AppStore, user: str) -> dict:
    """Activity body. Leave the previous tables intact and copy finished turns idempotently."""
    now = datetime.now(UTC).isoformat()
    state = AssistantState(user)
    queued = []
    sequence = 0
    with store._conn() as db:
        if not _has_legacy_inbox(db):
            raise ValueError("Restore the original AGENT_DATA_DIR before upgrading an existing assistant.")
        profile = db.execute("SELECT data FROM assistant_profiles WHERE owner=?", (user,)).fetchone()
        if profile:
            state.profile.update(json.loads(profile["data"]))
        for row in db.execute("SELECT * FROM assistant_events WHERE owner=? ORDER BY seq", (user,)):
            sequence = row["seq"]
            if row["status"] == "queued":
                queued.append({field: row[field] for field in ("seq", "id", "source", "sender", "text", "created_at")})
                continue
            event = transcript._event(row)
            transcript.record(store, user, event, {})
            card = event["card"]
            if card and card["status"] == "pending" and card["expires_at"] > now:
                state.pending[event["id"]] = {"seq": sequence, "source": event["source"], "card": card}

    snapshot = {"profile": state.profile, "pending": state.pending, "queued": queued, "sequence": sequence}
    if serialized_size(snapshot) > 1536 * 1024:
        raise ValueError("Drain outstanding turns and reviews on the previous version before upgrading.")
    return snapshot


class LegacyRun:
    """Compatibility only. Keep the commands from 5aa82ea isolated from the new loop."""

    def __init__(self) -> None:
        self.changed = False

    async def resume(self, user: str, background: str, pool_id: str) -> tuple[AssistantState, list[dict], int]:
        # Each recorded read needs its own patch check. After replay reaches
        # the live wake-up, the next check records the cutover in history.
        iteration = 0
        turns = 0
        while not workflow.patched(f"owner-state-{iteration}"):
            iteration += 1
            self.changed = False
            item = await workflow.execute_activity(
                "next_assistant_event", args=[user, workflow.now()], start_to_close_timeout=timedelta(seconds=15)
            )
            if "id" in item:
                await self._turn(user, item, background, pool_id)
                turns += 1
            elif not self.changed:
                due = item["due"]
                delay = max(timedelta(), datetime.fromisoformat(due) - workflow.now()) if due else None
                try:
                    await workflow.wait_condition(lambda: self.changed, timeout=delay)
                except TimeoutError:
                    pass
            if turns >= 50 or workflow.info().is_continue_as_new_suggested():
                await workflow.wait_condition(workflow.all_handlers_finished)
                workflow.continue_as_new(args=[user, background, pool_id])

        data = await workflow.execute_activity(
            "import_assistant",
            user,
            start_to_close_timeout=timedelta(minutes=2),
            summary="Move the previous inbox, goals and pending reviews into this Workflow",
        )
        state = AssistantState(user, data["profile"], data["pending"])
        return state, data["queued"], data["sequence"]

    async def _turn(self, user: str, item: dict, background: str, pool_id: str) -> None:
        key = item["id"]
        try:
            plan = await workflow.execute_activity(
                "run_assistant_turn",
                args=[user, key],
                start_to_close_timeout=timedelta(minutes=5),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(maximum_attempts=3),
            )
            await self._save(user, key, plan, failed=False)
        except ActivityError as err:
            failure = {"reply": "I couldn’t finish this request. You can try again.", "attention": "notify"}
            if getattr(err.cause, "type", None) == "InvalidGoal":
                failure["reply"] = str(err.cause)
            await self._save(user, key, failure, failed=True)
            return
        if not plan["research"] or item["source"] != "user":
            return
        task_id = task_key(user, key)
        try:
            await workflow.start_child_workflow(
                "AssistantResearchWorkflow",
                {
                    "user_id": user,
                    "task_id": task_id,
                    "question": plan["research"],
                    "pool_workflow_id": pool_id,
                    "parent_id": workflow.info().workflow_id,
                    "event_id": key,
                },
                id=transcript.research_workflow_id(task_id),
                task_queue=background,
                parent_close_policy=workflow.ParentClosePolicy.ABANDON,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
        except WorkflowAlreadyStartedError:
            pass

    async def _save(self, user: str, key: str, plan: dict, *, failed: bool) -> None:
        await workflow.execute_activity(
            "save_assistant_turn", args=[user, key, plan, failed], start_to_close_timeout=timedelta(seconds=15)
        )
