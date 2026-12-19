"""A delegated question has its own history, retries and workspace.

The assistant starts this child and keeps accepting events. Record the source
set, draft and fact check independently so a failure saving files or returning
the answer never sends the question back through the model.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from ..activities.assistant_research import AssistantResearchActivities
    from .agent_loop import HEARTBEAT_TIMEOUT, MODEL_RETRY, TOOL_RETRY
    from .briefing import DELIVERY_RETRY


@workflow.defn
class AssistantResearchWorkflow:
    @workflow.run
    async def run(self, request: dict) -> str:
        try:
            answer = await self._research(request)
        except ActivityError:
            await self._return(request, "I couldn’t finish this research. You can ask me to try again.")
            raise
        except asyncio.CancelledError:
            # Cache eviction also cancels Python tasks. Only a real cancellation is news.
            if workflow.cancellation_reason() is not None:
                await self._return(request, "This research was cancelled.")
            raise
        await self._return(request, answer)
        return answer

    async def _research(self, request: dict) -> str:
        evidence = await workflow.execute_activity_method(
            AssistantResearchActivities.collect_evidence,
            request,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=TOOL_RETRY,
            summary="Read documents and inbox through the original request",
        )
        draft = await workflow.execute_activity_method(
            AssistantResearchActivities.synthesize_research,
            evidence,
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=HEARTBEAT_TIMEOUT,
            retry_policy=MODEL_RETRY,
            summary="Draft an answer from the saved sources",
        )
        answer = await workflow.execute_activity_method(
            AssistantResearchActivities.verify_research,
            args=[evidence, draft],
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=HEARTBEAT_TIMEOUT,
            retry_policy=MODEL_RETRY,
            summary="Check the draft against the same sources",
        )
        # The lease is needed only for the files. No VM waits on a model or the user.
        await workflow.execute_activity_method(
            AssistantResearchActivities.archive_research,
            args=[request, evidence, answer],
            start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=HEARTBEAT_TIMEOUT,
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
            retry_policy=TOOL_RETRY,
            summary="Save sources and answer, snapshot the workspace and release it",
        )
        return answer

    async def _return(self, request: dict, text: str) -> None:
        await workflow.execute_activity_method(
            AssistantResearchActivities.return_research,
            args=[request, text],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=DELIVERY_RETRY,
            summary="Return the result to the assistant inbox",
        )
