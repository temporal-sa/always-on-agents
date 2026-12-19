"""Reproduce the comparison with a real Temporal server and only the fixed support fixture."""

import asyncio
import json
import subprocess
import sys
from collections import Counter

import pytest
from temporalio import workflow
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from always_on_agents.activities import sa_research
from always_on_agents.sa import reuse
from always_on_agents.workflows.sa_research import SAResearchWorkflow
from always_on_agents.workflows.workspace import WorkspacePoolWorkflow

from .conftest import assert_replays, eventually, running_workers


def test_lookup_reuse_reference(tmp_path):
    result = subprocess.run(
        [sys.executable, "-I", "-S", reuse.__file__],
        cwd=tmp_path,
        env={},
        text=True,
        capture_output=True,
        check=True,
        timeout=5,
    )
    assert result.stdout.strip() == "['lookup', 'write', 'write'] ['Article A']"


def _request(settings):
    return {
        "account_id": "account-fernbridge",
        "workload_id": "support",
        "revision": 3,
        "pool_workflow_id": settings.pool_workflow_id,
    }


async def test_retry_comparison(client, settings, store, monkeypatch):
    # Lose the acknowledgement after snapshotting. A second archive must rejoin the first.
    save = sa_research.save_research_files
    snapshots = []

    async def lose_first_receipt(*args):
        snapshot = await save(*args)
        snapshots.append(snapshot)
        if len(snapshots) == 1:
            raise ConnectionError("Snapshot saved. Lost response.")
        return snapshot

    monkeypatch.setattr(sa_research, "save_research_files", lose_first_receipt)
    async with running_workers(client, settings):
        job = await client.start_workflow(
            SAResearchWorkflow.run,
            _request(settings),
            id=f"sa-comparison-{settings.pool_workflow_id}",
            task_queue=settings.background_queue,
        )
        result = await asyncio.wait_for(job.result(), 35)
        rows = result["results"]
        assert await job.query(SAResearchWorkflow.measurements) == rows
        assert [(r["mode"], r["failure"], r["calls"], r["activities"], r["attempts"]) for r in rows] == [
            ("turn", False, 3, 1, 1),
            ("turn", True, 6, 1, 2),
            ("selected", False, 3, 2, 2),
            ("selected", True, 4, 2, 3),
            ("inner", False, 3, 4, 4),
            ("inner", True, 3, 4, 5),
        ]
        assert rows[3]["trace"] == ["search", "rank", "render", "render"]
        assert result["workflow_id"] == job.id and result["revision"] == 3
        assert "pricing" in result["summary"] and "synthetic" in result["summary"]
        print(result["summary"])

        history = await job.fetch_history()
        scheduled = Counter(
            event.activity_task_scheduled_event_attributes.activity_type.name
            for event in history.events
            if event.HasField("activity_task_scheduled_event_attributes")
        )
        assert scheduled == {"measure_segment": 14, "archive_comparison": 1}
        assert snapshots == [result["snapshot_id"]] * 2
        assert len(store.ops("workspace:snapshot")) == 1
        assert not store.ops("model_call")
        folder = store.snapshot_dir(result["workspace"], result["snapshot_id"])
        assert (
            set(result["files"])
            == {f.name for f in folder.iterdir()}
            == {"README.md", "architecture.mmd", "comparison.json", "benchmark.py"}
        )
        assert json.loads((folder / "comparison.json").read_text()) == rows
        assert "article A" in (folder / "README.md").read_text()
        completed = subprocess.run(
            [sys.executable, "-I", "-S", "benchmark.py"],
            cwd=folder,
            env={},
            text=True,
            capture_output=True,
            check=True,
            timeout=5,
        )
        assert {r["output"] for r in rows} == {json.loads(completed.stdout)["value"]}

        async def released():
            pool = client.get_workflow_handle(settings.pool_workflow_id)
            return not (await pool.query(WorkspacePoolWorkflow.status)).claimed and store.ops("vm:recycle")

        await eventually(released)
        await assert_replays(job)


@workflow.defn(sandboxed=False)
class ResultReceiver:
    def __init__(self):
        self.received = None

    @workflow.signal
    def research_ready(self, result: dict):
        self.received = result

    @workflow.run
    async def run(self) -> dict:
        await workflow.wait_condition(lambda: self.received is not None)
        return self.received


async def test_terminal_failure_notifies_workload_without_provider_details(client, settings, monkeypatch):
    async def unavailable(*args):
        raise ApplicationError("private provider detail", non_retryable=True)

    monkeypatch.setattr(sa_research, "save_research_files", unavailable)
    queue = f"receiver-{settings.pool_workflow_id}"
    async with running_workers(client, settings), Worker(client, task_queue=queue, workflows=[ResultReceiver]):
        receiver = await client.start_workflow(ResultReceiver.run, id=queue, task_queue=queue)
        helper = await client.start_workflow(
            SAResearchWorkflow.run,
            _request(settings) | {"parent_id": receiver.id},
            id=f"failed-{queue}",
            task_queue=settings.background_queue,
        )
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(helper.result(), 20)
        notice = await asyncio.wait_for(receiver.result(), 5)
        assert notice["workflow_id"] == helper.id and notice["revision"] == 3
        assert "error" in notice and "private" not in str(notice)
        await assert_replays(helper)
