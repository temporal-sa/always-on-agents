"""Compare a fixed support task with three recovery boundaries on real Temporal workers."""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from ..activities.sa_research import SAResearchActivities
    from .agent_loop import HEARTBEAT_TIMEOUT, TOOL_RETRY

# A group is one Activity. The same late failure lands in the last group each time.
BOUNDARIES = {
    "turn": [["search", "rank", "render", "write"]],
    "selected": [["search", "rank"], ["render", "write"]],
    "inner": [["search"], ["rank"], ["render"], ["write"]],
}


@workflow.defn
class SAResearchWorkflow:
    def __init__(self) -> None:
        self.results: list[dict] = []

    @workflow.query
    def measurements(self) -> list[dict]:
        return self.results

    @workflow.run
    async def run(self, request: dict) -> dict:
        result = {"revision": request["revision"], "workflow_id": workflow.info().workflow_id}
        try:
            for mode, groups in BOUNDARIES.items():
                for failure in (False, True):
                    self.results.append(await self._trial(mode, groups, failure))
            # File or provider failures retry the archive without repeating the trials.
            bundle = await workflow.execute_activity_method(
                SAResearchActivities.archive_comparison,
                args=[request["pool_workflow_id"], self.results],
                start_to_close_timeout=timedelta(minutes=10),
                heartbeat_timeout=HEARTBEAT_TIMEOUT,
                cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
                retry_policy=TOOL_RETRY,
                summary="Snapshot the comparison, source and setup notes",
            )
        except (ActivityError, asyncio.CancelledError) as err:
            # Replay cache eviction can also cancel the task. Only report actual cancellation.
            if isinstance(err, ActivityError) or workflow.cancellation_reason() is not None:
                await self._notify(request, result | {"error": "Comparison incomplete. Check the helper history."})
            raise
        result.update(bundle, results=self.results)
        await self._notify(request, result)
        return result

    async def _trial(self, mode: str, groups: list[list[str]], failure: bool) -> dict:
        started = workflow.now()
        value = ""
        calls = []
        attempts = 0
        for steps in groups:
            measured = await workflow.execute_activity_method(
                SAResearchActivities.measure_segment,
                args=[steps, value, failure and "write" in steps],
                start_to_close_timeout=timedelta(seconds=15),
                heartbeat_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(initial_interval=timedelta(milliseconds=100), maximum_attempts=2),
                summary=f"{mode}, {'late failure' if failure else 'clean'} · {', '.join(steps)}",
            )
            value = measured["value"]
            calls.extend(measured["calls"])
            attempts += measured["attempts"]
        return {
            "mode": mode,
            "failure": failure,
            "calls": len(calls),
            "trace": calls,
            "activities": len(groups),
            "attempts": attempts,
            "elapsed_ms": round((workflow.now() - started).total_seconds() * 1000),
            "output": value,
        }

    async def _notify(self, request: dict, result: dict) -> None:
        if parent := request.get("parent_id"):
            # Signal the stable workload ID even if it continued as new during the trial.
            try:
                await workflow.get_external_workflow_handle(parent).signal("research_ready", result)
            except ApplicationError as err:
                if err.type != "ExternalWorkflowExecutionNotFound":
                    raise
                # A closed workload can still retrieve the result by the helper ID.
