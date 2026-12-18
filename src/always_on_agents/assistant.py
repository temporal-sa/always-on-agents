"""The web app, Slack and incoming webhooks all call the same entry point."""

from __future__ import annotations

import asyncio
import re
from typing import TYPE_CHECKING

from temporalio.client import Client

from .config import Settings
from .store import AppStore

if TYPE_CHECKING:
    from temporalio.worker import Worker

    from .agent.personal import RunTurn


async def wake(client: Client, settings: Settings, user_id: str) -> None:
    """Signal the owner’s Workflow, starting it atomically on the first event."""
    from .workflows.assistant import AssistantWorkflow

    await client.start_workflow(
        AssistantWorkflow.run,
        args=[user_id, settings.background_queue, settings.pool_workflow_id],
        id=f"assistant-{user_id}",
        task_queue=settings.interactive_queue,
        start_signal="wake",
    )


async def submit_event(
    client: Client, settings: Settings, user_id: str, *, event_id: str, source: str, sender: str, text: str
) -> bool:
    """Persist first. On an ambiguous response, retry with the same source ID.

    A duplicate still wakes the assistant in case the first process died
    between committing the receipt and signaling Temporal.
    """
    from .inbox import receive

    if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", user_id) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", event_id):
        raise ValueError("Invalid user or event ID")
    if event_id.startswith(("start:", "morning:", "follow:")) or (
        event_id.startswith("research:") and source != "research"
    ):
        raise ValueError("Use a distinct source prefix for incoming events")
    if source not in {"mail", "calendar", "chat", "user", "research", "slack"}:
        raise ValueError("Unknown source")
    if not text.strip() or len(text) > 4000 or not 1 <= len(sender) <= 120:
        raise ValueError("Expected a sender and a message of 1–4000 characters")

    def save() -> bool:
        return receive(AppStore(settings.data_dir), user_id, event_id, source, sender, text.strip())

    inserted = await asyncio.to_thread(save)
    await wake(client, settings, user_id)
    return inserted


def assistant_view(settings: Settings, user_id: str) -> dict:
    from .inbox import view

    return view(AppStore(settings.data_dir), user_id)


def assistant_worker(client: Client, settings: Settings, run_turn: RunTurn) -> Worker:
    """Wrap an existing async turn without starting the demo's other workers.

    Use a dedicated interactive queue. The optional research helper requires
    a background worker from worker.build_workers on the background queue.
    """
    from temporalio.worker import Worker

    from .activities.assistant import AssistantActivities
    from .workflows.assistant import AssistantWorkflow

    steps = AssistantActivities(AppStore(settings.data_dir), run_turn)
    return Worker(
        client,
        task_queue=settings.interactive_queue,
        workflows=[AssistantWorkflow],
        activities=[steps.next_assistant_event, steps.run_assistant_turn, steps.save_assistant_turn],
    )
