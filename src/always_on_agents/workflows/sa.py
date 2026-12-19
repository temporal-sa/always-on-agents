"""A workload keeps its deadlines across changes of SA, worker and Workflow run.

Signals carry normalized evidence. Recompute what is due after each wake-up,
including after an Activity returns. People can still ask questions while a
background comparison runs. Only a reviewed customer draft can leave the queue.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from ..activities.sa import SAActivities
    from ..sa.records import facts
    from ..sa.state import Workload
    from .sa_research import SAResearchWorkflow


@dataclass
class AccountRun:
    book: Workload
    background_queue: str
    pool_id: str
    # Only the walkthrough shifts Workflow time to the date of the synthetic meeting.
    demo_at: str = ""
    customer: str = ""
    meeting_revision: int = 0
    offset: float | None = None
    revision: int = 0
    delivered: dict[str, dict] = field(default_factory=dict)
    draft: dict | None = None
    answers: list[dict] = field(default_factory=list)
    research: dict = field(default_factory=lambda: {"status": "idle"})
    compare: bool = False
    trials: int = 0


@workflow.defn
class WorkloadWorkflow:
    @workflow.init
    def __init__(self, state: AccountRun):
        self.state = state
        self.book = state.book
        self.chat_lock = asyncio.Lock()
        self.changed = True
        self.busy = True

    def _now(self) -> datetime:
        return workflow.now() + timedelta(seconds=self.state.offset or 0)

    @workflow.run
    async def run(self, state: AccountRun) -> None:
        if state.demo_at and state.offset is None:
            state.offset = (datetime.fromisoformat(state.demo_at) - workflow.now()).total_seconds()
        while True:
            self.changed = False
            self.busy = True
            if workflow.info().is_continue_as_new_suggested():
                await workflow.wait_condition(workflow.all_handlers_finished)
                workflow.continue_as_new(state)
            now = self._now()
            owner = self.book.current_sa(now)
            if effect := self._next_effect():
                await self._deliver(effect)
                continue
            if state.compare and owner:
                await self._start_comparison()
                continue
            if self._needs_draft(owner):
                draft = await workflow.execute_activity_method(
                    SAActivities.draft_follow_up, self._view(owner), start_to_close_timeout=timedelta(seconds=20)
                )
                if self._needs_draft(owner) and draft["revision"] == state.revision:
                    state.draft = draft
                continue
            due = self.book.due(now)
            timeout = datetime.fromisoformat(due) - now if due else None
            self.busy = False
            try:
                await workflow.wait_condition(
                    lambda: self.changed or workflow.info().is_continue_as_new_suggested(), timeout=timeout
                )
            except TimeoutError:
                pass  # Recheck evidence before acting on any missed deadline.

    @workflow.signal
    def ingest(self, events: list[dict]) -> None:
        for raw in events:
            try:
                event = facts(raw)
            except ValueError:
                # A malformed Signal must not prevent all subsequent corrections.
                workflow.logger.warning("Rejected malformed workload evidence")
                continue
            if not self.book.apply(event):
                continue
            self.state.revision += 1
            self.changed = True
            if event.get("kind") == "meeting":
                self.state.meeting_revision = self.state.revision
            if event.get("comparison") and event["source"] == "opine":
                self.state.compare = True

    def _needs_draft(self, owner: str) -> bool:
        draft = self.state.draft
        if (
            not owner
            or not self.state.customer
            or not self.state.meeting_revision
            or (draft and draft["status"] == "sending")
        ):
            return False
        return (
            not draft
            or draft["revision"] < self.state.meeting_revision
            or (draft["status"] == "pending" and (draft["author"] != owner or draft["revision"] != self.state.revision))
        )

    def _effects(self) -> list[dict]:
        return [e for e in self.book.decisions(self._now()) if e["key"] not in self.state.delivered]

    def _next_effect(self) -> dict | None:
        return next((item for item in self._effects() if not item["held"]), None)

    @workflow.query
    def permits(self, effect: dict) -> bool:
        """The provider checks again on every attempt, even after a long outage."""
        if effect["kind"] != "customer":
            return effect in self._effects() and not effect["held"]
        draft = self.state.draft
        return bool(
            draft
            and draft["status"] == "sending"
            and draft["digest"] == effect["key"]
            and draft["revision"] == self.state.revision
            and draft["author"] == self.book.current_sa(self._now())
        )

    async def _deliver(self, effect: dict) -> bool:
        sent = await workflow.execute_activity_method(
            SAActivities.deliver,
            args=[workflow.info().workflow_id, effect, self.state.revision],
            start_to_close_timeout=timedelta(seconds=15),
            summary="Recheck recipient and authority, then record a private local receipt",
        )
        if sent:
            self.state.delivered[effect["key"]] = effect
        return sent

    def _notifications(self, viewer: str, owner: str) -> list[dict]:
        """Keep past receipts visible without presenting an old alert as urgent."""
        active = {event["key"]: event for event in self.book.decisions(self._now())}
        items = []
        for key, event in (self.state.delivered | active).items():
            audience = event["recipient"] if event["kind"] == "sa_alert" else owner
            if event["kind"] == "customer" or audience != viewer:
                continue
            sent = key in self.state.delivered
            status = "sent" if sent else "held" if event["held"] else "pending"
            items.append(self.state.delivered.get(key, event) | {"status": status, "active": key in active})
        return items

    def _view(self, viewer: str) -> dict:
        now = self._now()
        view = self.book.brief(viewer, now)
        research = self.state.research
        if research.get("revision", self.state.revision) != self.state.revision:
            research = {"status": "stale", "workflow_id": research["workflow_id"]}
        draft = self.state.draft
        return view | {
            "now": now.isoformat(),
            "workflow_id": workflow.info().workflow_id,
            "revisions": self.book.revisions,
            "revision": self.state.revision,
            "research": research,
            "draft": draft if draft and draft["author"] == viewer and not self._needs_draft(viewer) else None,
            "answers": [
                a["ref"]
                for a in self.state.answers
                if a["viewer"] == viewer
                and a["revision"] == self.state.revision
                and (not a.get("follow_up") or viewer == view["current_sa"])
            ],
            "notifications": self._notifications(viewer, view["current_sa"]),
            "busy": self.busy or self.changed,
        }

    @workflow.query
    def brief(self, viewer: str) -> dict | None:
        return self._view(viewer) if self.book.can_read(viewer) else None

    def _authorize(self, viewer: str) -> None:
        if not viewer or self.book.current_sa(self._now()) != viewer:
            raise ApplicationError("Only the SA currently covering this workload can act.")

    @workflow.update
    def rule(self, viewer: str, name: str, enabled: bool) -> None:
        try:
            self.book.set_rule(viewer, name, enabled, self._now())
        except ValueError as error:
            raise ApplicationError(str(error)) from None
        self.changed = True

    @workflow.update
    def edit(self, viewer: str, previous: str, draft: dict) -> None:
        self._authorize(viewer)
        current = self.state.draft
        if (
            not current
            or current["status"] != "pending"
            or current["digest"] != previous
            or draft["status"] != "pending"
            or draft["author"] != viewer
            or draft["revision"] != self.state.revision
        ):
            raise ApplicationError("Refresh the current draft before editing.")
        self.state.draft = draft

    @workflow.update
    async def review(self, viewer: str, digest: str, approve: bool) -> str:
        self._authorize(viewer)
        draft = self.state.draft
        if (
            not draft
            or draft["digest"] != digest
            or draft["author"] != viewer
            or draft["revision"] != self.state.revision
        ):
            raise ApplicationError("The evidence or draft changed. Review the latest version.")
        if draft["status"] == ("sent" if approve else "denied"):
            return draft["status"]
        if draft["status"] != "pending":
            raise ApplicationError("This draft has already been reviewed.")
        if not approve:
            draft["status"] = "denied"
            return "denied"
        draft["status"] = "sending"
        sent = await self._deliver(
            {
                "kind": "customer",
                "key": digest,
                "recipient": self.state.customer,
                "author": viewer,
                "account_id": self.book.account["id"],
                "workload_id": self.book.workload_id,
            }
        )
        draft["status"] = "sent" if sent else "pending"
        self.changed = True
        if not sent:
            raise ApplicationError("Delivery stopped. Check access, coverage and the current attachments.")
        return draft["status"]

    @workflow.update
    async def ask(self, viewer: str, question_ref: str, follow_up: bool = False) -> None:
        async with self.chat_lock:
            if not self.book.can_read(viewer):
                raise ApplicationError("Access changed. Refresh the account.")
            revision = self.state.revision
            if follow_up:
                self._authorize(viewer)
                if any(a.get("follow_up") == question_ref and a["revision"] == revision for a in self.state.answers):
                    return
            try:
                ref = await workflow.execute_activity_method(
                    SAActivities.answer,
                    args=[viewer, question_ref, revision],
                    start_to_close_timeout=timedelta(minutes=5),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=RetryPolicy(maximum_attempts=3),
                )
            except ActivityError as exc:
                if revision != self.state.revision or not self.book.can_read(viewer):
                    raise ApplicationError("The evidence or access changed. Refresh the account.") from exc
                raise ApplicationError("The account question failed. Check the configured model.") from exc
            if revision != self.state.revision or not self.book.can_read(viewer):
                raise ApplicationError("The evidence changed. Ask again against the current record.")
            item = {"viewer": viewer, "revision": revision, "ref": ref}
            if follow_up:
                self._authorize(viewer)
                item["follow_up"] = question_ref
            self.state.answers = [*self.state.answers, item][-24:]

    @workflow.update
    def research(self, viewer: str) -> None:
        self._authorize(viewer)
        if self.state.research["status"] != "running" or self.state.research["revision"] != self.state.revision:
            self.state.compare = True
            self.changed = True

    async def _start_comparison(self) -> None:
        state = self.state
        state.compare = False
        state.trials += 1
        parent = workflow.info().workflow_id
        key = f"{parent}-comparison-{state.trials}"
        state.research = {"status": "running", "revision": state.revision, "workflow_id": key}
        await workflow.start_child_workflow(
            SAResearchWorkflow.run,
            {
                "account_id": self.book.account["id"],
                "workload_id": self.book.workload_id,
                "pool_workflow_id": state.pool_id,
                "revision": state.revision,
                "parent_id": parent,
            },
            id=key,
            task_queue=state.background_queue,
            parent_close_policy=workflow.ParentClosePolicy.ABANDON,
        )

    @workflow.signal
    def research_ready(self, result: dict) -> None:
        if (
            self.state.research["status"] == "running"
            and result.get("workflow_id") == self.state.research["workflow_id"]
            and result.get("revision") == self.state.research["revision"]
        ):
            self.state.research = result | {"status": "failed" if result.get("error") else "ready"}

    @workflow.signal
    def demo_clock(self, stamp: str) -> None:
        """Advance the synthetic case. Production runs have no clock override."""
        if self.state.demo_at and (target := datetime.fromisoformat(stamp)) > self._now():
            self.state.offset = (target - workflow.now()).total_seconds()
            self.changed = True
