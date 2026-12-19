"""A conversation owns its inbox, clocks and approvals across worker restarts.

Read run() first. Signals deliver work without waiting for a worker. Updates
return a decision, and a Query lets the browser rejoin the conversation.
The only external writes happen in Activities.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ActivityError, ApplicationError, WorkflowAlreadyStartedError

with workflow.unsafe.imports_passed_through():
    from ..activities.assistant import AssistantActivities
    from ..agent.assistant_state import AssistantState, task_key
    from ..agent.messages import serialized_size
    from ..assistant_upgrade import LegacyRun
    from ..transcript import research_workflow_id
    from .assistant_research import AssistantResearchWorkflow

EVENTS_PER_RUN = 50
RECENT_IDS = 200
SNAPSHOT_BYTES = 1500 * 1024
STORE_TIMEOUT = timedelta(seconds=15)


@dataclass
class Conversation:
    owner: AssistantState
    queue: list[dict] = field(default_factory=list)
    sequence: int = 0
    recent: list[tuple[str, str]] = field(default_factory=list)

    @property
    def has_older_receipts(self) -> bool:
        return self.sequence > len(self.recent) + len(self.queue)

    def known(self, key: str) -> str | None:
        for event in self.queue:
            if event["id"] == key:
                return fingerprint(event)
        return dict(self.recent).get(key)

    def accept(self, event: dict, now: datetime) -> None:
        self.sequence += 1
        self.queue.append(dict(event, seq=self.sequence, created_at=now.isoformat()))

    def complete(self) -> None:
        event = self.queue.pop(0)
        if "status" in event:
            # Keep order across Continue-As-New even when JSON sorts object keys.
            self.recent.append((event["id"], fingerprint(event)))
            self.recent = self.recent[-RECENT_IDS:]


def fingerprint(event: dict) -> str:
    return task_key(event["source"], json.dumps([event["sender"], event["text"]]))


@workflow.defn
class AssistantWorkflow:
    @workflow.init
    def __init__(self, user: str, background: str, pool_id: str, snapshot: Conversation | None = None):
        self.user = user
        self.conversation = snapshot or Conversation(AssistantState(user))
        self.owner = self.conversation.owner
        self.queue = self.conversation.queue
        self.commit = asyncio.Lock()
        self.active_turn: workflow.ActivityHandle | None = None
        self.stopped = False
        self.legacy = None if snapshot else LegacyRun()

    @workflow.run
    async def run(self, user: str, background: str, pool_id: str, snapshot: Conversation | None = None) -> None:
        if self.legacy:
            await self._upgrade(background, pool_id)

        processed = 0
        while True:
            self.owner.expire(workflow.now())
            if processed >= EVENTS_PER_RUN or workflow.info().is_continue_as_new_suggested():
                # Never trim accepted messages to fit the next run. Drain a large burst first.
                await workflow.wait_condition(workflow.all_handlers_finished)
                if serialized_size(self.conversation) <= SNAPSHOT_BYTES:
                    workflow.continue_as_new(args=[user, background, pool_id, self.conversation])

            if not self.queue:
                await self._wait_for_work()
                continue

            # A correction or pause can invalidate a reminder while the model runs.
            event = self.queue[0]
            if event["source"] == "compose":
                # A typed draft already has exact content. Publish it in sequence with model turns.
                if not self.conversation.has_older_receipts or not await self._receipt(event["id"]):
                    await self._publish(event, event.pop("plan"))
                question = ""
            else:
                question = await self._turn(event)
            if question:
                await self._start_research(event["id"], question, background, pool_id)
            self.conversation.complete()
            processed += 1

    async def _wait_for_work(self) -> None:
        due = self.owner.due()
        now = workflow.now()
        if not due or due > now.isoformat():
            delay = datetime.fromisoformat(due) - now if due else None
            try:
                # Duplicate deliveries can grow history without adding any work.
                await workflow.wait_condition(
                    lambda: bool(self.queue)
                    or self.owner.due() != due
                    or workflow.info().is_continue_as_new_suggested(),
                    timeout=delay,
                )
            except TimeoutError:
                pass  # Recheck the current definition first, even after an outage.
            return

        async with self.commit:
            if self.queue:
                return
            self.owner.expire(workflow.now())
            profile = self.owner.profile
            following = ""
            if profile["next_morning"] and profile["next_morning"] <= workflow.now().isoformat():
                following = await self._morning(profile["timezone"], profile["morning_at"])
                if self.queue or following <= workflow.now().isoformat():
                    return
            if occurrence := self.owner.take_due(workflow.now(), following):
                self.conversation.accept(occurrence, workflow.now())

    async def _turn(self, event: dict) -> str:
        self.stopped = False
        versions = {g["id"]: g.get("version", 0) for g in self.owner.profile["goals"]}
        self.active_turn = workflow.start_activity_method(
            AssistantActivities.run_assistant_turn,
            args=[self.user, event, self.owner.profile],
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=3),
            summary="Run one turn of the existing agent",
        )
        failed = False
        try:
            plan = await self.active_turn
        except (ActivityError, asyncio.CancelledError) as err:
            if isinstance(err, asyncio.CancelledError) and not self.stopped:
                raise
            failed = True
            plan = {"reply": "I couldn’t finish this request. You can try again.", "attention": "notify"}
        finally:
            self.active_turn = None
        if (self.stopped or failed) and self.conversation.has_older_receipts:
            # Cancellation or failure may have interrupted the Activity's duplicate check.
            if await self._receipt(event["id"]):
                return ""
        if self.stopped:
            # The provider may still finish. Never apply its plan after accepting Stop.
            event.update(
                status="done", reply="Stopped. Send your correction when ready.", attention="notify", card=None
            )
            await self._record(event, {})
            return ""
        if plan is None:
            return ""  # A delayed Signal repeated an already archived event.

        await self._publish(event, plan, failed, versions)
        if event["source"] == "user" and event["status"] == "done":
            return plan["research"]
        return ""

    async def _publish(self, event: dict, plan: dict, failed: bool = False, versions: dict | None = None) -> None:
        async with self.commit:
            try:
                if versions is not None and plan.get("goal_action") in ("pause", "done", "update"):
                    current = next((g for g in self.owner.profile["goals"] if g["id"] == plan["goal_id"]), None)
                    if current and current.get("version", 0) != versions.get(current["id"]):
                        raise ValueError("The task changed while I was working. I kept your latest edit.")
                changes = self.owner.finish(event, plan, workflow.now(), failed=failed)
            except ValueError as error:
                failure = {"reply": str(error), "attention": "notify"}
                changes = self.owner.finish(event, failure, workflow.now(), failed=True)
            await self._record(event, changes)

    # -- Intake ---------------------------------------------------------------

    @workflow.signal
    def enqueue(self, event: dict) -> None:
        """Receipt only. The first payload for an ID wins, including during an outage."""
        if self.legacy:
            self.legacy.changed = True
        if self.conversation.known(event["id"]) is None:
            self.conversation.accept(event, workflow.now())

    @workflow.update
    async def submit(self, event: dict) -> bool:
        """Use an Update when a caller needs a duplicate or conflict decision."""
        await self._ready()
        key = event["id"]
        state = self.conversation
        prior = state.known(key)
        if prior is None and state.has_older_receipts:
            # Old receipts outlive the bounded set of recent IDs carried across runs.
            receipt = await self._receipt(key)
            prior = fingerprint(receipt) if receipt else state.known(key)
        if prior is not None:
            if prior != fingerprint(event):
                raise ApplicationError("That event ID already belongs to different content.")
            return False
        state.accept(event, workflow.now())
        return True

    @workflow.query
    def current(self) -> dict | None:
        if self.legacy:
            return None
        # The browser receives only the page it can show. The complete queue stays here.
        queued = self.queue[-100:]
        while serialized_size(queued) > 512 * 1024:
            queued = queued[len(queued) // 2 :]
        return {
            "profile": self.owner.profile,
            "queued": queued,
            "pending_ids": list(self.owner.pending),
            "interruptible_id": self._interruptible_id(),
        }

    # -- Decisions ------------------------------------------------------------

    def _interruptible_id(self) -> str:
        if self.active_turn and not self.active_turn.done() and not self.stopped and self.queue[0]["source"] == "user":
            return self.queue[0]["id"]
        return ""

    @workflow.update
    def interrupt(self, key: str) -> bool:
        """Bind Stop to one direct message. A late click cannot stop the next turn."""
        if not key or key != self._interruptible_id():
            return False
        self.stopped = True
        self.active_turn.cancel()
        return True

    @workflow.update
    async def configure(self, enabled: bool, timezone: str, morning_at: str) -> None:
        await self._ready()
        async with self.commit:
            following = await self._morning(timezone, morning_at) if enabled else ""
            if initial := self.owner.configure(enabled, timezone, morning_at, following):
                self.conversation.accept(initial, workflow.now())

    @workflow.update
    async def pause_goal(self, goal_id: str) -> None:
        await self._ready()
        try:
            self.owner.pause_goal(goal_id)
        except ValueError as error:
            raise ApplicationError(str(error)) from None

    @workflow.update
    async def organize(self, change: dict) -> None:
        await self._ready()
        async with self.commit:
            try:
                self.owner.organize(change, workflow.now())
            except ValueError as error:
                raise ApplicationError(str(error)) from None

    @workflow.update
    async def edit_draft(self, key: str, digest: str, recipient: str, body: str) -> str:
        await self._ready()
        async with self.commit:
            try:
                changes = self.owner.edit_draft(key, digest, recipient, body, workflow.now())
            except ValueError as error:
                raise ApplicationError(str(error)) from None
            await self._record(None, changes)
            return "pending"

    @workflow.update
    async def review(self, key: str, digest: str, approve: bool) -> str:
        await self._ready()
        async with self.commit:
            if key not in self.owner.pending:
                # A client can lose the response after a successful decision.
                receipt = await self._receipt(key)
                card = receipt and receipt.get("card")
                if (
                    card
                    and card["digest"] == digest
                    and card["status"] in ({"sent", "approved"} if approve else {"denied"})
                ):
                    return card["status"]
            try:
                changes = self.owner.review(key, digest, approve, workflow.now())
            except ValueError as error:
                raise ApplicationError(str(error)) from None
            await self._record(None, changes)
            return changes[key]["status"]

    async def _morning(self, timezone: str, morning_at: str) -> str:
        return await workflow.execute_activity_method(
            AssistantActivities.morning_deadline,
            args=[workflow.now(), timezone, morning_at],
            start_to_close_timeout=STORE_TIMEOUT,
        )

    async def _receipt(self, key: str) -> dict | None:
        return await workflow.execute_activity_method(
            AssistantActivities.read_receipt, args=[self.user, key], start_to_close_timeout=STORE_TIMEOUT
        )

    async def _record(self, event: dict | None, changes: dict) -> None:
        await workflow.execute_activity_method(
            AssistantActivities.record_turn,
            args=[self.user, event, changes],
            start_to_close_timeout=STORE_TIMEOUT,
            summary="Publish the result and any authorized local delivery",
        )

    async def _start_research(self, key: str, question: str, background: str, pool_id: str) -> None:
        """Wait for startup only. The helper returns a new event, even after rollover."""
        task_id = task_key(self.user, key)
        try:
            await workflow.start_child_workflow(
                AssistantResearchWorkflow.run,
                {
                    "user_id": self.user,
                    "task_id": task_id,
                    "question": question,
                    "pool_workflow_id": pool_id,
                    "parent_id": workflow.info().workflow_id,
                    "event_id": key,
                    "enabled": self.owner.profile["enabled"],
                },
                id=research_workflow_id(task_id),
                task_queue=background,
                parent_close_policy=workflow.ParentClosePolicy.ABANDON,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
        except WorkflowAlreadyStartedError:
            pass  # The same event already started this task.

    # -- Upgrade existing three-argument runs --------------------------------

    @workflow.signal
    def wake(self) -> None:
        if self.legacy:
            self.legacy.changed = True

    async def _ready(self) -> None:
        if self.legacy:
            self.legacy.changed = True
            await workflow.wait_condition(lambda: self.legacy is None)

    async def _upgrade(self, background: str, pool_id: str) -> None:
        owner, queued, sequence = await self.legacy.resume(self.user, background, pool_id)
        received = self.queue
        self.owner = owner
        self.queue = queued
        self.conversation = Conversation(owner, queued, sequence)
        for event in received:
            self.enqueue(event)
        self.legacy = None
