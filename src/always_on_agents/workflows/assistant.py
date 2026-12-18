"""One conversation per owner. Wait without polling, then drain the durable inbox."""

from __future__ import annotations

from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ActivityError, WorkflowAlreadyStartedError

with workflow.unsafe.imports_passed_through():
    from ..activities.assistant import AssistantActivities
    from ..inbox import research_workflow_id, task_key
    from .assistant_research import AssistantResearchWorkflow

TURN_RETRY = RetryPolicy(maximum_attempts=3)
STORE_TIMEOUT = timedelta(seconds=15)
EVENTS_PER_RUN = 50


@workflow.defn
class AssistantWorkflow:
    def __init__(self) -> None:
        self.changed = False

    @workflow.signal
    def wake(self) -> None:
        # Several simultaneous changes need only one read of the inbox.
        self.changed = True

    @workflow.run
    async def run(self, user: str, background: str, pool_id: str) -> None:
        count = 0
        while True:
            self.changed = False
            item = await workflow.execute_activity_method(
                AssistantActivities.next_assistant_event,
                args=[user, workflow.now()],
                start_to_close_timeout=STORE_TIMEOUT,
                summary="Check queued work and reload current schedules",
            )
            if "id" in item:
                await self._turn(user, item, background, pool_id)
                count += 1
            elif not self.changed:
                due = item["due"]
                delay = max(timedelta(), datetime.fromisoformat(due) - workflow.now()) if due else None
                try:
                    await workflow.wait_condition(lambda: self.changed, timeout=delay)
                except TimeoutError:
                    pass  # A timer is a reason to recheck the current definition.
            if count >= EVENTS_PER_RUN or workflow.info().is_continue_as_new_suggested():
                await workflow.wait_condition(workflow.all_handlers_finished)
                # Every receipt is already durable, even if a signal raced this rollover.
                workflow.continue_as_new(args=[user, background, pool_id])

    async def _turn(self, user: str, item: dict, background: str, pool_id: str) -> None:
        key = item["id"]
        try:
            plan = await workflow.execute_activity_method(
                AssistantActivities.run_assistant_turn,
                args=[user, key],
                start_to_close_timeout=timedelta(minutes=5),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=TURN_RETRY,
                summary="Let the existing agent decide what to do",
            )
            await self._save(user, key, plan, failed=False)
            if plan["research"] and item["source"] == "user":
                await self._start_research(user, key, plan["research"], background, pool_id)
        except ActivityError as err:
            failure = {"reply": "I couldn’t finish this request. You can try again.", "attention": "notify"}
            if getattr(err.cause, "type", None) == "InvalidGoal":
                failure["reply"] = str(err.cause)
            await self._save(user, key, failure, failed=True)

    async def _start_research(self, user: str, key: str, question: str, background: str, pool_id: str) -> None:
        """Wait for the start. The helper survives Continue-As-New and queues its own answer."""
        task_id = task_key(user, key)
        try:
            await workflow.start_child_workflow(
                AssistantResearchWorkflow.run,
                {
                    "user_id": user,
                    "task_id": task_id,
                    "question": question,
                    "pool_workflow_id": pool_id,
                    "parent_id": workflow.info().workflow_id,
                    "event_id": key,
                },
                id=research_workflow_id(task_id),
                task_queue=background,
                parent_close_policy=workflow.ParentClosePolicy.ABANDON,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
        except WorkflowAlreadyStartedError:
            pass  # The same event already started this task.

    async def _save(self, user: str, key: str, plan: dict, *, failed: bool) -> None:
        await workflow.execute_activity_method(
            AssistantActivities.save_assistant_turn,
            args=[user, key, plan, failed],
            start_to_close_timeout=STORE_TIMEOUT,
            summary="Apply current permissions and record the outcome",
        )
