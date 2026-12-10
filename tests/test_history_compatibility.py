"""Replay captured pre-change histories, independently of today's execution path."""

from pathlib import Path

import pytest
from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from always_on_agents.worker import WORKFLOWS


@pytest.mark.parametrize(
    ("name", "workflow_id"),
    [
        ("session", "session-baseline-session"),
        ("memory", "memory-consolidation-baseline"),
        ("workspace", "workspace-baseline-ws"),
    ],
)
async def test_pre_change_history_replays(name, workflow_id):
    path = Path(__file__).parent / "histories" / f"{name}.json"
    history = WorkflowHistory.from_json(workflow_id, path.read_text())
    await Replayer(workflows=WORKFLOWS).replay_workflow(history)
