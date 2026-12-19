"""I/O for the owner Workflow. No Activity decides what is due or permitted."""

from __future__ import annotations

import asyncio
from datetime import datetime

from temporalio import activity

from .. import transcript
from ..agent.assistant_state import next_morning, validate_schedule
from ..agent.personal import RunTurn, preparation, validate_plan
from ..store import AppStore
from .heartbeat import heartbeating


class AssistantActivities:
    def __init__(self, store: AppStore, run_turn: RunTurn):
        self.store = store
        self.run_turn = run_turn

    def registered(self) -> list:
        """The compact adapter and the full worker use the same boundaries."""
        return [
            self.run_assistant_turn,
            self.record_turn,
            self.read_receipt,
            self.morning_deadline,
            self.import_assistant,
        ]

    @activity.defn
    async def run_assistant_turn(self, user: str, event: dict, profile: dict) -> dict | None:
        """One existing agent call. A late redelivery can outlive the Workflow's recent IDs."""
        async with heartbeating(lambda: event["id"]):
            inputs = await asyncio.to_thread(
                transcript.context_for, self.store, user, event, profile, skip_recorded=True
            )
            if inputs is None:
                return None
            plan = validate_plan(await self.run_turn(inputs))
            if event["source"] == "prep":
                return preparation(plan, inputs["organizer"]["selected"])
            return plan

    @activity.defn
    async def record_turn(self, user: str, event: dict | None, changes: dict[str, dict]) -> None:
        """A lost acknowledgement retries publication with the same message key."""
        await asyncio.to_thread(transcript.record, self.store, user, event, changes)
        await asyncio.to_thread(self.store.maybe_fail, "after_assistant_commit")

    @activity.defn
    async def read_receipt(self, user: str, key: str) -> dict | None:
        return await asyncio.to_thread(transcript.lookup, self.store, user, key)

    @activity.defn
    async def morning_deadline(self, now: datetime, timezone: str, morning_at: str) -> str:
        # Time zone rules come from the host. Record their result for deterministic replay.
        validate_schedule(timezone, morning_at)
        return next_morning(now, timezone, morning_at)

    @activity.defn
    async def import_assistant(self, user: str) -> dict:
        from ..assistant_upgrade import import_assistant

        return await asyncio.to_thread(import_assistant, self.store, user)
