"""The whole-turn integration. Inject your own run_turn when building the worker."""

from __future__ import annotations

import asyncio
from datetime import datetime

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .. import inbox
from ..agent.personal import RunTurn, validate_plan
from ..store import AppStore
from .heartbeat import heartbeating


class AssistantActivities:
    def __init__(self, store: AppStore, run_turn: RunTurn):
        self.store = store
        self.run_turn = run_turn

    @activity.defn
    async def next_assistant_event(self, user: str, now: datetime) -> dict:
        return await asyncio.to_thread(inbox.next_event, self.store, user, now)

    @activity.defn
    async def run_assistant_turn(self, user: str, key: str) -> dict:
        context = await asyncio.to_thread(inbox.context_for, self.store, user, key)
        async with heartbeating(lambda: key):
            proposal = await self.run_turn(context)
        try:
            return validate_plan(proposal)
        except ValueError as err:
            raise ApplicationError(str(err), type="InvalidPlan") from err

    @activity.defn
    async def save_assistant_turn(self, user: str, key: str, plan: dict, failed: bool) -> None:
        try:
            await asyncio.to_thread(inbox.finish, self.store, user, key, plan, failed=failed)
        except ValueError as err:
            raise ApplicationError(str(err), type="InvalidGoal", non_retryable=True) from err
        # Losing this acknowledgement must not repeat the agent or create another message.
        await asyncio.to_thread(self.store.maybe_fail, "after_assistant_commit")
