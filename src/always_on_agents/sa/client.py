"""The intake boundary for a signed workload. A receiver needs no application database."""

from __future__ import annotations

import re

from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy

from ..config import Settings
from ..workflows.sa import AccountRun, WorkloadWorkflow
from .records import facts, sample, workload

BRIEF_AT = "2027-01-12T10:10:00-08:00"
AFTER_DEADLINE = "2027-01-12T12:05:00-08:00"


def workflow_id(account: str, work: str) -> str:
    if not all(re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", key) for key in [account, work]):
        raise ValueError("Expected stable account and workload IDs.")
    return f"sa-{account}:{work}"


async def submit_evidence(client: Client, settings: Settings, state: AccountRun, records: list[dict]):
    """The source owns the originals. Signal an authorized, normalized change set."""
    key = workflow_id(state.book.account["id"], state.book.workload_id)
    return await client.start_workflow(
        WorkloadWorkflow.run,
        state,
        id=key,
        task_queue=settings.interactive_queue,
        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        start_signal="ingest",
        start_signal_args=[[facts(e) for e in records]],
    )


async def start_sample(client: Client, settings: Settings) -> None:
    """Start or safely revisit the same workloads. Keep Opine records separate."""
    data = sample()
    for key, plan in data["plans"].items():
        state = AccountRun(
            workload(data, key),
            settings.background_queue,
            settings.pool_workflow_id,
            demo_at=BRIEF_AT,
            customer=plan.get("customer", ""),
        )
        events = [e for e in data["events"] if key == "support" or e["kind"] == "coverage"]
        await submit_evidence(client, settings, state, events)
