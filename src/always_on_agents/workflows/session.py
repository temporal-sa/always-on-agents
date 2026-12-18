"""One Workflow coordinates a whole session across turns, approvals, and clients.

A simplified version of the patterns in Temporal Agent Kit (experimental:
https://github.com/temporal-community/temporal-agent-kit):

* Accepting a message is separate from finishing the work it asks for. The
  ``send_message`` Update returns as soon as the message is accepted, saying
  whether it started a turn, joined the running turn, or was queued.
* Approval is separate from the action's result. When the agent wants to run a
  tool that affects other people, the session records a pending approval for
  that exact action and those exact parameters, then waits, with a deadline.
  The pending approval survives the client disconnecting and the worker
  restarting. If the deadline passes, the approval expires and cleanup runs.
* Clients follow the session by reading its event log from an offset
  (``events_since``). Disconnecting stops nothing; reconnecting resumes from
  the last event the client saw.

And the session is wired to the rest of the system:

* The agent can wake itself up. Its ``set_timer`` tool submits a delayed job
  through the same scheduling path as briefings (a Standalone Activity with a
  start delay). When the job runs, it signals this session, which runs a turn
  with the agent's note. The session stays open while timers are pending; if
  it has ended anyway, the note goes to the user's outbox.
* A research job signals its ID back to this session. The answer waits its
  turn behind any open approval. Only user messages become memory sources.
* What the user says is source material for memory: each message is recorded
  and the user's consolidation Workflow is notified.

Why a Workflow and not a chat server's memory: the session outlives any one
process. A browser can close, the worker can restart, and an approval can sit
pending for minutes; the session's state lives in Temporal, so all of that
just resumes.

What to notice:

* Updates have validators. A rejected message or approval never enters the
  Workflow's history, so a bad request leaves no trace to replay.
* ``@workflow.init`` builds the state before any handler runs, so a message
  that arrives together with the start is handled correctly.
* Long sessions call Continue-As-New and carry a snapshot forward
  (``_snapshot``), so no single run's history grows without bound.

See it happen: recovery drill 5 in docs/reference.md, or chat in the web UI while
restarting the worker.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from ..activities.agent import AgentActivities
    from ..agent.messages import (
        RECENT_CONTEXT_BYTES,
        approval_digest,
        require_payload_budget,
        serialized_size,
        trim_completed_turns,
    )
    from ..agent.prompts import MAX_DELAY_SECONDS, SESSION_SYSTEM, SESSION_TOOLS
    from ..domain import (
        ApprovalDecision,
        ApprovalGrant,
        DeliveryRequest,
        InteractionRecord,
        MessageAccepted,
        PendingApproval,
        PendingTimer,
        SendMessageInput,
        SessionEvent,
        SessionInput,
        SessionState,
        SessionStatus,
        ToolCall,
        ToolResult,
        WakeUp,
        research_job_id,
    )
    from .agent_loop import TOOL_RETRY, WorkflowAgentLoop, execute_tool
    from .briefing import DELIVERY_RETRY

# agent(trade-off): only the newest events and message ids survive Continue-As-New, to
# bound history size. A client behind this count or byte window skips older events.
EVENTS_CARRIED_ACROSS_RUNS = 200
SEEN_IDS_CARRIED_ACROSS_RUNS = 500
EVENT_BYTES = 128 * 1024
PENDING_BYTES = 128 * 1024
SESSION_STATE_BYTES = 768 * 1024
MESSAGE_BYTES = 16 * 1024
MESSAGE_ID_BYTES = 128
TIMER_NOTE_BYTES = 1024
MAX_PENDING_ITEMS = 32
MAX_PENDING_TIMERS = 16
TURNS_PER_RUN = 40
# agent(constraint): agent/prompts.py (SESSION_SYSTEM, SET_TIMER) and tests/fake_model.py
# match this exact text.
WAKE_UP_PREFIX = "[Automated wake-up]"


def _timer_turn(timer_id: str, note: str) -> dict[str, str]:
    return {
        "message_id": f"timer:{timer_id}",
        "kind": "timer",
        "text": f"{WAKE_UP_PREFIX} A timer you set has fired. Your note to yourself: {note}\n"
        "Do it now. Your reply is shown to the user.",
    }


def _research_turn(job_id: str) -> dict[str, str]:
    return {"message_id": job_id, "kind": "research", "text": f"[Research ready] {job_id}"}


@workflow.defn
class SessionWorkflow:
    @workflow.init
    def __init__(self, request: SessionInput) -> None:
        state = request.state or SessionState()
        self._request = request
        self._messages = state.messages
        self._events = state.events
        self._next_seq = state.next_seq
        self._seen = {key: state.message_fingerprints.get(key) for key in state.seen_client_message_ids}
        self._queue: list[dict[str, str]] = list(state.queued)
        self._turns = state.turns
        self._turns_this_run = 0
        self._bounded = False
        self._joined: list[dict[str, Any]] = []
        self._recordings: list[asyncio.Task[None]] = []
        self._recording_tail: asyncio.Future[Any] | None = None
        self._approvals: dict[str, PendingApproval] = {}
        self._timers: dict[str, PendingTimer] = {t.timer_id: t for t in state.timers}
        self._research = {job_id: _research_turn(job_id) for job_id in state.pending_research}
        self._turn_running = False
        self._closed = False
        # agent(invariant): emitted here, not in run(). A message that arrives with the
        # start is handled before run() begins, and must not become event #1.
        if not self._events:
            self._emit("session_started", f"Session for {request.user_id}.")

    # -- client-facing handlers ---------------------------------------------

    @workflow.update
    def send_message(self, message: SendMessageInput) -> MessageAccepted:
        # Exact requests share an Update ID. The logical message ID also deduplicates
        # across runs and lets the validator reject conflicting reuse.
        if message.client_message_id in self._seen:
            return MessageAccepted(message.client_message_id, "duplicate")
        self._bounded = workflow.patched("session-payload-budgets-v1")
        if self._bounded:
            self._recordings = [r for r in self._recordings if not r.done() or r.exception() is not None]
            if (
                self._recording_tail is not None
                and self._recording_tail.done()
                and self._recording_tail.exception() is None
            ):
                self._recording_tail = None
        self._seen[message.client_message_id] = message.fingerprint()
        record_on_accept = workflow.patched("session-record-every-accepted-message")
        if self._turn_running and message.mode == "auto":
            self._joined.append({"type": "text", "text": message.text, "recorded": record_on_accept})
            disposition = "joined"
        else:
            disposition = "started" if not self._turn_running and not self._queue else "queued"
            queued = {"message_id": message.client_message_id, "text": message.text}
            if record_on_accept:
                queued["recorded"] = "true"
            self._queue.append(queued)
        self._emit("message_accepted", message.text, message_id=message.client_message_id, disposition=disposition)
        if record_on_accept:
            record = InteractionRecord(
                self._request.user_id,
                f"{workflow.info().workflow_id}/message-{message.client_message_id}",
                message.text,
            )
            if workflow.patched("session-record-in-acceptance-order"):
                recording = asyncio.create_task(self._record_after(self._recording_tail, record))
                self._recording_tail = recording
            else:
                # Replay the concurrent starts from the earlier implementation.
                recording = self._start_recording(record)
                self._recording_tail = (
                    asyncio.gather(self._recording_tail, recording) if self._recording_tail else recording
                )
            self._recordings.append(recording)
        return MessageAccepted(message.client_message_id, disposition)

    @send_message.validator
    def _validate_message(self, message: SendMessageInput) -> None:
        if self._closed:
            raise ApplicationError("This session is closed.")
        if not message.text.strip():
            raise ApplicationError("Message is empty.")
        if message.mode not in ("auto", "queue"):
            raise ApplicationError("mode must be 'auto' or 'queue'.")
        require_payload_budget(message.text, MESSAGE_BYTES, "Message")
        require_payload_budget(message.client_message_id, MESSAGE_ID_BYTES, "Client message ID")
        if not message.client_message_id:
            raise ApplicationError("Client message ID is empty.")
        if message.client_message_id in self._seen:
            fingerprint = self._seen[message.client_message_id]
            if fingerprint is not None and fingerprint != message.fingerprint():
                raise ApplicationError("This message ID was already used for different text or delivery mode.")
            return
        if self._pending_count() >= MAX_PENDING_ITEMS:
            raise ApplicationError("The session has too much pending work. Wait before sending another message.")
        if sum(not recording.done() for recording in self._recordings) >= MAX_PENDING_ITEMS:
            raise ApplicationError("Memory source writes are backed up. Wait before sending another message.")
        require_payload_budget(self._pending_reserve(message), PENDING_BYTES, "Pending session work")

    @workflow.update
    def decide_approval(self, decision: ApprovalDecision) -> str:
        approval = self._approvals[decision.approval_id]
        approval.status = "approved" if decision.approve else "denied"
        self._emit(
            f"approval_{approval.status}", f"{approval.tool} {approval.status}", approval_id=approval.approval_id
        )
        return approval.status

    @decide_approval.validator
    def _validate_decision(self, decision: ApprovalDecision) -> None:
        approval = self._approvals.get(decision.approval_id)
        if approval is None:
            raise ApplicationError(f"Unknown approval {decision.approval_id}.")
        if approval.status != "pending":
            raise ApplicationError(f"Approval is already {approval.status}.")
        # agent(invariant): the digest and deadline are checked here and again when the tool
        # runs (agent/tools.py, _tool_share_report). Both checks are required.
        if decision.digest != approval.digest:
            raise ApplicationError("Digest does not match: approve exactly the action that was shown.")
        if workflow.now() > datetime.fromisoformat(approval.expires_at):
            raise ApplicationError("Approval has expired.")

    @workflow.signal
    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._emit("session_closed", "Closed by the client.")

    @workflow.signal
    def timer_fired(self, wake: WakeUp) -> None:
        """Sent by the delayed wake-up job. Queues a turn that acts on the agent's note."""
        timer = self._timers.pop(wake.timer_id, None)
        # A signal can arrive before run() on a fresh continuation.
        if self._bounded or workflow.patched("session-payload-budgets-v1"):
            if timer is None:
                return  # Cancelled, already handled, or never scheduled here.
            note = timer.note
        else:  # Earlier histories used the note carried by the signal.
            key = f"timer:{wake.timer_id}"
            if key in self._seen:
                return
            self._seen[key] = None
            note = wake.note
        self._emit("timer_fired", note, timer_id=wake.timer_id)
        self._queue.append(_timer_turn(wake.timer_id, note))

    @workflow.signal
    def research_ready(self, job_id: str) -> None:
        turn = self._research.pop(job_id, None)
        if turn and not self._closed:
            self._emit("research_ready", "Research finished.", job_id=job_id)
            self._queue.append(turn)

    @workflow.query
    def events_since(self, after_seq: int) -> list[SessionEvent]:
        events = [e for e in self._events if e.seq > after_seq]
        # Return the earliest page after the cursor, so a connected client can
        # drain a large turn's events without exceeding a Query response budget.
        window: list[SessionEvent] = []
        for event in events:
            if window and serialized_size([*window, event]) > EVENT_BYTES:
                break
            window.append(event)
        return window

    @workflow.query
    def status(self) -> SessionStatus:
        return SessionStatus(
            session_id=self._request.session_id,
            turn_running=self._turn_running,
            queued_messages=len(self._queue),
            pending_approvals=[a for a in self._approvals.values() if a.status == "pending"],
            last_seq=self._next_seq - 1,
            closed=self._closed,
            pending_timers=list(self._timers.values()),
            pending_research=list(self._research),
        )

    # -- main loop -----------------------------------------------------------

    @workflow.run
    async def run(self, request: SessionInput) -> str:
        self._bounded = workflow.patched("session-payload-budgets-v1")
        idle = timedelta(seconds=request.idle_timeout_seconds)
        while True:
            try:
                await workflow.wait_condition(lambda: bool(self._queue) or self._closed, timeout=idle)
            except TimeoutError:
                if self._timers or self._research:
                    continue  # A pending job will wake this session.
                self._closed = True
                self._emit("session_closed", "Closed after being idle.")
            if not self._queue:
                await self._finish_recordings()
                if self._queue:
                    continue  # A timer was accepted while memory writes finished.
                break  # closed and nothing left to do
            await self._run_turn(self._queue.pop(0))
            self._turns_this_run += 1
            rollover = workflow.info().is_continue_as_new_suggested()
            if self._bounded:
                rollover = (rollover or self._turns_this_run >= TURNS_PER_RUN) and not self._closed
            if rollover:
                await self._finish_recordings()
                await workflow.wait_condition(workflow.all_handlers_finished)
                # Close can arrive while the source writes drain. Do not restart
                # a closing session with a fresh run's default open state.
                if not self._bounded or not self._closed:
                    workflow.continue_as_new(replace(request, state=self._snapshot()))
        await workflow.wait_condition(workflow.all_handlers_finished)
        return "closed"

    async def _run_turn(self, queued: dict[str, str]) -> None:
        self._turns += 1
        turn_id = f"{workflow.info().workflow_id}/turn-{self._turns}"
        self._turn_running = True
        self._emit("turn_started", queued["text"], turn_id=turn_id)
        if self._bounded:
            trim_completed_turns(self._messages, RECENT_CONTEXT_BYTES)
        previous = list(self._messages)
        opening = {"role": "user", "content": queued["text"]}
        self._messages.append(opening)
        remember = None
        if queued.get("kind", "user") == "user" and queued.get("recorded") != "true":
            # Runs alongside the turn; memory never holds up a reply.
            # agent(invariant): awaited in the finally block below. An Activity still pending
            # when the run closes or continues as new may never run.
            remember = workflow.start_activity_method(
                AgentActivities.record_interaction,
                InteractionRecord(self._request.user_id, turn_id, queued["text"]),
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=TOOL_RETRY,
                summary="record for memory",
            )
        loop = WorkflowAgentLoop(
            purpose="session",
            system=SESSION_SYSTEM,
            tools=SESSION_TOOLS,
            user_id=self._request.user_id,
            turn_id=turn_id,
            approval_gate=self._approval_gate,
            drain_joined=self._drain_joined,
            local_tools={
                "set_timer": self._set_timer,
                "list_timers": self._list_timers,
                "cancel_timer": self._cancel_timer,
                "start_research": self._start_research,
                "get_research_result": self._get_research_result,
            },
            bounded_context=self._bounded,
        )
        try:
            reply = await loop.run(self._messages)
            self._emit("assistant", reply, turn_id=turn_id)
        except (ActivityError, ApplicationError) as err:
            # Keep the conversation valid for the next turn and tell the client.
            # agent(invariant): the Claude API rejects a conversation with an unanswered
            # tool_use, so roll back to this turn's user message before replying.
            self._messages[:] = [*previous, opening]
            self._messages.append({"role": "assistant", "content": "I could not finish that request."})
            detail = str(err.cause if isinstance(err, ActivityError) else err)
            self._emit("turn_failed", detail[:2048] if self._bounded else detail, turn_id=turn_id)
        finally:
            if remember is not None:
                try:
                    await remember
                except ActivityError as err:
                    workflow.logger.warning("could not record %s for memory: %s", turn_id, err.cause)
            self._turn_running = False
            if self._bounded:
                trim_completed_turns(self._messages, RECENT_CONTEXT_BYTES)
                self._events = self._recent_events()
            late_recorded = all(item.get("recorded") for item in self._joined)
            late = self._drain_joined()
            if late:
                # Joined after the turn's last model call: answer them next.
                queued_late = {"message_id": f"{turn_id}-late", "text": "\n".join(b["text"] for b in late)}
                if late_recorded:
                    queued_late["recorded"] = "true"
                self._queue.insert(0, queued_late)

    # -- callbacks ------------------------------------------------------------

    async def _start_research(self, call: ToolCall) -> ToolResult:
        if not workflow.patched("session-research-callback-v1"):
            return await execute_tool(call, bounded=self._bounded)
        job_id = research_job_id(call)
        if self._pending_count() >= MAX_PENDING_ITEMS or job_id in self._research:
            return ToolResult(call.tool_use_id, "Cannot accept another research job right now.", True)
        # Reserve before submitting. A fast helper can signal before the
        # Activity that started it returns, even on its first attempt.
        require_payload_budget(job_id, 512, "Research job ID")
        call.reply_to = workflow.info().workflow_id
        self._research[job_id] = _research_turn(job_id)
        try:
            require_payload_budget(self._pending_reserve(), PENDING_BYTES, "Pending session work")
            result = await execute_tool(call, bounded=self._bounded)
        except (ActivityError, ApplicationError):
            self._research.pop(job_id, None)
            raise
        if result.is_error:
            self._research.pop(job_id, None)
        return result

    async def _get_research_result(self, call: ToolCall) -> ToolResult:
        # Even if the model asks early, never hold a chat turn open for a helper.
        job_id = str(call.input.get("job_id", ""))
        if job_id in self._research:
            return ToolResult(call.tool_use_id, json.dumps({"job_id": job_id, "status": "running"}))
        return await execute_tool(call, bounded=self._bounded)

    async def _list_timers(self, call: ToolCall) -> ToolResult:
        return ToolResult(call.tool_use_id, json.dumps([t.__dict__ for t in self._timers.values()]))

    async def _cancel_timer(self, call: ToolCall) -> ToolResult:
        timer_id = str(call.input.get("timer_id", ""))
        if timer_id in self._timers:
            cancelled = await workflow.execute_activity_method(
                AgentActivities.cancel_wakeup,
                timer_id,
                start_to_close_timeout=timedelta(minutes=1),
                retry_policy=TOOL_RETRY,
                summary="cancel reminder",
            )
            if cancelled and (timer := self._timers.pop(timer_id, None)):
                self._emit("timer_cancelled", timer.note, timer_id=timer_id)
                return ToolResult(call.tool_use_id, "Reminder cancelled.")
        return ToolResult(call.tool_use_id, "That reminder is no longer pending in this chat.", True)

    async def _set_timer(self, call: ToolCall) -> ToolResult:
        try:
            delay = int(call.input.get("delay_seconds", 0))
        except (TypeError, ValueError):
            delay = 0
        note = str(call.input.get("note", "")).strip()
        if not 1 <= delay <= MAX_DELAY_SECONDS or not note:
            return ToolResult(
                call.tool_use_id, f"delay_seconds must be 1 to {MAX_DELAY_SECONDS}, and note must not be empty.", True
            )
        # Named after this tool call, so a retry can't create a second timer.
        timer_id = f"{call.turn_id}/{call.tool_use_id}"
        fires_at = (workflow.now() + timedelta(seconds=delay)).isoformat()
        timer = PendingTimer(timer_id, note, fires_at)
        if self._bounded:
            try:
                require_payload_budget(note, TIMER_NOTE_BYTES, "Timer note")
                require_payload_budget(timer_id, 512, "Timer ID")
                if len(self._timers) >= MAX_PENDING_TIMERS or self._pending_count() >= MAX_PENDING_ITEMS:
                    return ToolResult(
                        call.tool_use_id, "Too many pending timers or messages. Wait before scheduling more.", True
                    )
                require_payload_budget(self._pending_reserve(timer=timer), PENDING_BYTES, "Pending session work")
            except ApplicationError as err:
                return ToolResult(call.tool_use_id, str(err), True)
        # Reserve before dispatch, including replay of older scheduling paths:
        # a live old run can receive its wake-up before this Activity returns.
        self._timers[timer_id] = timer
        try:
            await workflow.execute_activity_method(
                AgentActivities.schedule_wakeup,
                args=[WakeUp(workflow.info().workflow_id, self._request.user_id, timer_id, note), delay],
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=TOOL_RETRY,
                summary=f"set timer: {delay}s",
            )
        except ActivityError:
            self._timers.pop(timer_id, None)
            raise
        self._emit("timer_set", note, timer_id=timer_id, fires_at=fires_at, delay_seconds=delay)
        return ToolResult(call.tool_use_id, json.dumps({"timer_id": timer_id, "fires_at": fires_at}))

    # -- approvals ------------------------------------------------------------

    async def _approval_gate(self, call: ToolCall) -> ToolResult:
        if call.name == "share_report" and workflow.patched("pin-approved-report-content"):
            report = await workflow.execute_activity_method(
                AgentActivities.prepare_report_share,
                self._request.user_id,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=TOOL_RETRY,
                summary="pin report for approval",
            )
            if report is None:
                return ToolResult(call.tool_use_id, "There is no report to share yet.", True)
            # Include the content in the displayed parameters and digest. A
            # report ID alone would still allow an edit under the same ID.
            call.input = {**call.input, "report": report}
        if self._bounded:
            require_payload_budget(call.input, 48 * 1024, "Approval parameters")
        now = workflow.now()
        expires_at = now + timedelta(seconds=self._request.approval_timeout_seconds)
        approval = PendingApproval(
            approval_id=f"{call.turn_id}/{call.tool_use_id}",
            tool_use_id=call.tool_use_id,
            tool=call.name,
            input=call.input,
            digest=approval_digest(call.name, call.input),
            requested_at=now.isoformat(),
            expires_at=expires_at.isoformat(),
        )
        self._approvals[approval.approval_id] = approval
        self._emit(
            "approval_requested",
            f"Approve {call.name}?"
            if self._bounded
            else f"Approve {call.name} {json.dumps(call.input, sort_keys=True)}?",
            approval_id=approval.approval_id,
            digest=approval.digest,
            expires_at=approval.expires_at,
            tool=call.name,
            input=call.input,
        )
        try:
            await workflow.wait_condition(lambda: approval.status != "pending", timeout=expires_at - now)
        except TimeoutError:
            approval.status = "expired"
            self._emit("approval_expired", f"{call.name} was not approved in time.", approval_id=approval.approval_id)
            # Cleanup on expiry: tell the user nothing was done.
            await workflow.execute_activity_method(
                AgentActivities.deliver_message,
                DeliveryRequest(
                    message_id=f"{approval.approval_id}:expired",
                    user_id=self._request.user_id,
                    body=f"Your approval to run {call.name} expired, so nothing was sent.",
                ),
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=DELIVERY_RETRY,
                summary="notify: approval expired",
            )
            return ToolResult(
                call.tool_use_id, "The user did not approve this before the deadline. Nothing was done.", True
            )
        if approval.status == "denied":
            return ToolResult(call.tool_use_id, "The user declined this action. Nothing was done.", True)
        call.approval = ApprovalGrant(approval.approval_id, approval.digest, approval.expires_at)
        return await execute_tool(call, bounded=self._bounded)

    # -- helpers --------------------------------------------------------------

    def _drain_joined(self) -> list[dict[str, Any]]:
        joined, self._joined = self._joined, []
        return [{"type": "text", "text": item["text"]} for item in joined]

    async def _finish_recordings(self) -> None:
        # Accepted messages outlive the turn they joined. Drain newly accepted
        # writes too before closing or carrying state into another run.
        while self._recordings:
            recordings, self._recordings = self._recordings, []
            await asyncio.gather(*recordings)

    async def _record_after(self, previous: asyncio.Future[Any] | None, record: InteractionRecord) -> None:
        # A retried earlier write must finish before a later correction enters
        # consolidation. Waiting here leaves message acceptance and turns free.
        if previous is not None:
            await previous
        await self._start_recording(record)

    def _start_recording(self, record: InteractionRecord) -> asyncio.Task[None]:
        return workflow.start_activity_method(
            AgentActivities.record_interaction,
            record,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=30)),
            summary="record accepted message for memory",
        )

    def _emit(self, kind: str, text: str, **data: Any) -> None:
        self._events.append(SessionEvent(seq=self._next_seq, kind=kind, text=text, data=data))
        self._next_seq += 1

    def _pending_count(self) -> int:
        return len(self._queue) + len(self._joined) + len(self._timers) + len(self._research)

    def _pending_reserve(
        self, message: SendMessageInput | None = None, *, timer: PendingTimer | None = None
    ) -> dict[str, Any]:
        # Reserve the exact turn each callback will enqueue, so an accepted
        # job can finish even while the user fills the rest of the backlog.
        timers = [*self._timers.values(), *([timer] if timer is not None else [])]
        reserve = {
            "queued": self._queue,
            "joined": self._joined,
            "incoming": [{"message_id": message.client_message_id, "text": message.text, "recorded": "true"}]
            if message
            else [],
            "timers": [{"pending": item, "wake": _timer_turn(item.timer_id, item.note)} for item in timers],
        }
        if self._research:
            reserve["research"] = list(self._research.values())
        return reserve

    def _recent_events(self) -> list[SessionEvent]:
        events: list[SessionEvent] = []
        for event in reversed(self._events[-EVENTS_CARRIED_ACROSS_RUNS:]):
            if serialized_size([event, *events]) > EVENT_BYTES:
                break
            events.insert(0, event)
        return events

    def _snapshot(self) -> SessionState:
        seen = list(self._seen)[-SEEN_IDS_CARRIED_ACROSS_RUNS:]
        state = SessionState(
            messages=self._messages,
            events=self._recent_events() if self._bounded else self._events[-EVENTS_CARRIED_ACROSS_RUNS:],
            next_seq=self._next_seq,
            seen_client_message_ids=seen,
            queued=self._queue,
            turns=self._turns,
            timers=list(self._timers.values()),
            pending_research=list(self._research),
            message_fingerprints={key: self._seen[key] for key in seen if self._seen[key] is not None},
        )
        if self._bounded:
            require_payload_budget(state, SESSION_STATE_BYTES, "Session continuation state")
        return state
