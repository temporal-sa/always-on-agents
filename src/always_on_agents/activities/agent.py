"""Activities for agent turns.

Two integration styles share these:

* Coarse: ``run_briefing_turn`` wraps a whole agent turn. It is the job the
  scheduling helper submits as a Standalone Activity (now or after a delay).
* Fine-grained: ``call_model`` and ``run_tool`` are single operations that a
  Workflow strings together, so Temporal records each result separately.

An Activity is where anything non-deterministic belongs: model calls, tools,
email, the clock. Temporal retries an Activity that fails or whose worker
dies, so each one here is written to be safe to run twice. A delivery is keyed
by message id and a report by turn id, so a second attempt finds the first
attempt's work instead of repeating it.

The ``maybe_fail`` calls are fault points for the recovery drills. They do
nothing unless a drill turns them on.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import activity
from temporalio.client import ActivityFailureError, Client
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.service import RPCError, RPCStatusCode

from ..agent.messages import (
    ACTIVITY_RESULT_BYTES,
    APPROVAL_REPORT_BYTES,
    MODEL_REQUEST_BYTES,
    TOOL_CALL_BYTES,
    require_payload_budget,
)
from ..agent.prompts import BRIEFING_SYSTEM, BRIEFING_TOOLS
from ..agent.runtime import AgentRuntime
from ..agent.tools import ToolExecutor
from ..config import Settings
from ..domain import (
    DeliveryRequest,
    InteractionRecord,
    ModelRequest,
    ModelResponse,
    ToolCall,
    ToolResult,
    TurnOutcome,
    WakeUp,
)
from ..llm import ModelClient
from ..store import AppStore, DeliveryRejectedError
from .heartbeat import heartbeating

# Chat sends small batches to memory. Later briefings read the last published
# revision while a new one is being prepared.
CHAT_MEMORY_BATCH_SIZE = 3
CHAT_MEMORY_MAX_WAIT = timedelta(minutes=5)


class AgentActivities:
    def __init__(self, store: AppStore, model: ModelClient, temporal: Client, settings: Settings) -> None:
        self._store = store
        self._model = model
        self._temporal = temporal
        self._settings = settings

    def _tools(self) -> ToolExecutor:
        # Chat can delegate to the background queue. Briefings collect
        # research inline on their own queue.
        return ToolExecutor(
            self._store, self._temporal, activity.info().task_queue, self._settings.scheduled_queue, self._settings
        )

    # -- coarse: one Activity owns the whole turn ---------------------------

    @activity.defn
    async def run_briefing_turn(self, user_id: str) -> TurnOutcome:
        """Run one complete briefing turn, then deliver it.

        The Activity ID (for example ``briefing-alice-2026-11-23``) names the
        turn. Before delivery commits, a retry repeats the agent loop. After
        it commits, the local provider can return the original result even
        if the Worker stopped before reporting completion to Temporal.
        """
        try:
            return await self._run_briefing(user_id, activity.info().activity_id)
        except DeliveryRejectedError as err:
            raise ApplicationError(str(err), non_retryable=True) from err

    async def _run_briefing(self, user_id: str, turn_id: str) -> TurnOutcome:
        prior = await asyncio.to_thread(self._store.delivered_briefing, turn_id, user_id)
        if prior is not None:
            return prior
        progress = {"step": "starting"}
        runtime = AgentRuntime(self._model, self._tools(), on_step=lambda step: progress.update(step=step))
        # Heartbeat in the background, so a slow model call is not mistaken for
        # a dead worker, while a real crash is noticed within the heartbeat timeout.
        async with heartbeating(lambda: progress["step"]):
            reply = await runtime.run(
                purpose="briefing",
                system=BRIEFING_SYSTEM,
                tools=BRIEFING_TOOLS,
                messages=[{"role": "user", "content": "Prepare my weekly briefing."}],
                user_id=user_id,
                turn_id=turn_id,
            )
        report_id = turn_id if "write_report" in runtime.tools_called else None
        await asyncio.to_thread(
            self._deliver,
            DeliveryRequest(message_id=f"{turn_id}:delivery", user_id=user_id, body=reply, report_id=report_id),
            model_calls=runtime.model_calls,
        )
        # Another attempt may have delivered first. The receipt identifies the winning reply.
        receipt = await asyncio.to_thread(self._store.delivered_briefing, turn_id, user_id)
        if receipt is None:
            raise DeliveryRejectedError("the briefing receipt is missing")
        return receipt

    # -- fine-grained: one Activity per operation ---------------------------

    @activity.defn
    async def call_model(self, request: ModelRequest) -> ModelResponse:
        require_payload_budget(request, MODEL_REQUEST_BYTES, "Model request")
        await asyncio.to_thread(self._store.maybe_fail, "model_call")
        async with heartbeating(lambda: request.log_key):
            response = await self._model.complete(request)
        require_payload_budget(response, ACTIVITY_RESULT_BYTES, "Model response")
        # Fault point for drills: the expensive call finished, but the worker
        # dies before Temporal records the result.
        await asyncio.to_thread(self._store.maybe_fail, "after_model_call")
        return response

    @activity.defn
    async def run_tool(self, call: ToolCall) -> ToolResult:
        require_payload_budget(call, TOOL_CALL_BYTES, "Tool request")
        async with heartbeating(lambda: call.name):
            result = await self._tools().execute(call)
        require_payload_budget(result, ACTIVITY_RESULT_BYTES, "Tool response")
        return result

    @activity.defn
    def prepare_report_share(self, user_id: str) -> dict[str, str] | None:
        """Record the exact report before asking permission to share it.

        The Activity result fixes the content in session history, so editing
        the report or preparing another one cannot change a pending approval.
        """
        report = self._store.latest_report(user_id)
        require_payload_budget(report, APPROVAL_REPORT_BYTES, "Report prepared for approval")
        return report

    @activity.defn
    def deliver_message(self, request: DeliveryRequest) -> bool:
        """A matching prior delivery also means the requested message reached the outbox."""
        try:
            self._deliver(request, require_match=True)
        except DeliveryRejectedError as err:
            raise ApplicationError(str(err), non_retryable=True) from err
        return True

    # -- the agent's timer tool ---------------------------------------------

    @activity.defn
    async def schedule_wakeup(self, wake: WakeUp, delay_seconds: int) -> bool:
        """Submit the delayed wake-up job through the shared scheduling path."""
        from ..scheduling import schedule_wakeup  # local import: scheduling imports this module

        return await schedule_wakeup(
            self._temporal, wake, timedelta(seconds=delay_seconds), task_queue=self._settings.scheduled_queue
        )

    @activity.defn
    async def cancel_wakeup(self, timer_id: str) -> bool:
        """Confirm cancellation before telling the user the reminder is gone."""
        job = self._temporal.get_activity_handle(f"timer-{timer_id}")
        try:
            await job.cancel()
        except RPCError as err:
            if err.status != RPCStatusCode.FAILED_PRECONDITION:
                raise
            # Already terminal, possibly because our previous attempt succeeded.
        try:
            await job.result()
        except ActivityFailureError as err:
            if isinstance(err.cause, CancelledError):
                return True
            raise
        return False  # The wake-up won the race.

    @activity.defn
    async def wake_session(self, wake: WakeUp) -> str:
        """The delayed job itself: wake the conversation that set the timer.

        If that session has already ended, the note still reaches the user,
        through the outbox instead.
        """
        await asyncio.to_thread(self._store.log_op, "timer:fired", wake.timer_id, activity.info().attempt, wake.note)
        try:
            await self._temporal.get_workflow_handle(wake.session_workflow_id).signal("timer_fired", wake)
            return "woke the session"
        except RPCError as err:
            # agent(constraint): signalling a Workflow that has already closed also returns
            # NOT_FOUND. That is the case this fallback exists for.
            if err.status != RPCStatusCode.NOT_FOUND:
                raise
        await asyncio.to_thread(
            self._deliver,
            DeliveryRequest(message_id=f"timer:{wake.timer_id}", user_id=wake.user_id, body=f"Reminder: {wake.note}"),
        )
        return "session had ended; delivered to the outbox"

    # -- conversations feed memory ------------------------------------------

    @activity.defn
    async def record_interaction(self, record: InteractionRecord) -> None:
        """Keep what the user said as source material for memory consolidation."""
        from ..app import notify_consolidation  # local import: app imports the Workflows

        await asyncio.to_thread(self._store.record_interaction, record.user_id, record.text, record.interaction_id)
        await notify_consolidation(
            self._temporal,
            self._settings,
            record.user_id,
            record.interaction_id,
            batch_size=CHAT_MEMORY_BATCH_SIZE,
            max_wait=CHAT_MEMORY_MAX_WAIT,
        )

    def _deliver(
        self, request: DeliveryRequest, *, model_calls: int | None = None, require_match: bool = False
    ) -> None:
        self._store.maybe_fail("deliver")
        sent = self._store.deliver(
            request.message_id,
            request.user_id,
            request.channel,
            request.body,
            report_id=request.report_id,
            model_calls=model_calls,
            require_match=require_match,
        )
        attempt = activity.info().attempt if activity.in_activity() else 1
        self._store.log_op("deliver", request.message_id, attempt, "sent" if sent else "duplicate suppressed")
        if sent:
            self._store.maybe_fail("after_delivery")
