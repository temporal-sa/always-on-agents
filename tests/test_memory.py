"""Memory consolidation: batching, saved proposals, publication recovery."""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import timedelta

import pytest
from temporalio.exceptions import ApplicationError

from always_on_agents import app, cli
from always_on_agents.activities.memory import _validate
from always_on_agents.domain import ConsolidationInput, ConsolidationOutcome
from always_on_agents.store import AppStore, InjectedFault, StaleBatchError
from always_on_agents.workflows.memory import MemoryConsolidationWorkflow, consolidation_workflow_id

from .conftest import assert_replays, eventually, running_workers

FEEDBACK = "Next time, lead with the decisions that need my attention."


def _handle(client, user_id):
    return client.get_workflow_handle_for(MemoryConsolidationWorkflow.run, consolidation_workflow_id(user_id))


async def _record(client, settings, user, text, **options):
    """Wait until the source is saved and the consolidation run has started."""
    job = await app.record_interaction(client, settings, user, text, **options)
    await job.result()


@pytest.mark.parametrize(
    "proposal",
    [
        {"notes": {}},
        {"notes": [{"text": None, "sources": ["1"]}]},
        {"notes": [{"text": "A note", "sources": "1"}]},
        {"notes": [{"text": "A note", "sources": [1]}]},
        {"notes": [{"text": "A note", "sources": ["other"]}]},
    ],
)
def test_malformed_proposals_cannot_replace_saved_memory(proposal):
    with pytest.raises(ApplicationError) as err:
        _validate(json.dumps(proposal), allowed_sources={"1"})
    assert err.value.type == "InvalidProposal"
    assert not err.value.non_retryable


async def test_cli_accepts_feedback_offline_and_retries_after_the_write(client, settings, store, monkeypatch, capsys):
    user = "feedback-test"
    args = cli.build_parser().parse_args(["feedback", user, FEEDBACK, "--id", "meeting", "--batch-size", "1"])
    await args.fn(client, settings, args)
    job = await app.record_interaction(client, settings, user, FEEDBACK, interaction_id="meeting", batch_size=1)
    assert job.id in capsys.readouterr().out
    assert not store.interactions([job.id])
    with pytest.raises(ValueError, match="different request"):
        await app.record_interaction(client, settings, user, "Changed text.", interaction_id="meeting", batch_size=1)

    notify = app.notify_consolidation
    attempts = []

    async def interrupt_once(client, settings, owner, key, **options):
        assert store.interactions([key])[0]["text"] == FEEDBACK
        attempts.append(key)
        if len(attempts) == 1:
            raise InjectedFault("worker stopped between writing the source and signaling consolidation")
        await notify(client, settings, owner, key, **options)

    monkeypatch.setattr(app, "notify_consolidation", interrupt_once)
    async with running_workers(client, settings):
        watch = cli.build_parser().parse_args(["job", job.id, "--wait"])
        await watch.fn(client, settings, watch)
        assert "Feedback saved" in capsys.readouterr().out
        assert (await _handle(client, user).result()).revisions_published == [1]
        await _record(client, settings, user, FEEDBACK, interaction_id="meeting", batch_size=1)
    assert attempts == [job.id, job.id]
    assert len(store.ops("model_call")) == 1
    assert store.current_memory(user)[1][0].sources == [job.id]
    await assert_replays(_handle(client, user))


async def test_batches_by_count(client, settings, store, workers):
    for i in range(2):
        await _record(client, settings, "alice", f"note {i}", batch_size=3)
    status = await eventually(lambda: _status_is(client, "alice", "batching"))
    assert status["pending"] == 2
    assert store.current_memory("alice")[0] == 0  # nothing published yet

    await _record(client, settings, "alice", FEEDBACK, batch_size=3)
    outcome = await _handle(client, "alice").result()
    assert outcome.revisions_published == [1]
    revision, notes = store.current_memory("alice")
    assert revision == 1 and len(notes) == 3
    assert store.unprocessed_count("alice") == 0
    await assert_replays(_handle(client, "alice"))


async def test_batches_by_time(client, settings, workers):
    await _record(client, settings, "bob", FEEDBACK, batch_size=10, max_wait=timedelta(seconds=2))
    outcome = await _handle(client, "bob").result()
    assert outcome.revisions_published == [1]


async def test_flush_drains_every_batch_even_without_interaction_signals(client, settings, store, workers):
    # A nightly/explicit flush can discover more saved input than one model
    # pass accepts. Missing notifications must not strand the later batches.
    for i in range(121):
        store.record_interaction("backlog", "Keep the report concise.", f"backlog-{i:03d}")
    store.set_fault("publish_memory", 1)
    assert await app.consolidate_now(client, settings, "backlog")
    handle = _handle(client, "backlog")
    outcome = await handle.result()
    assert outcome.revisions_published == [1, 2, 3]
    assert store.unprocessed_count("backlog") == 0
    assert len(store.ops("model_call")) == 3
    assert len(store.ops("memory:publish_attempt")) == 4
    await assert_replays(handle)


@pytest.mark.parametrize("boundary", ["empty_preparation", "publication_count"])
async def test_flush_does_not_drop_a_notification_arriving_during_a_batch(
    client, settings, store, workers, monkeypatch, boundary
):
    user_id = f"late-{boundary}"
    sampled, resume = threading.Event(), threading.Event()
    if boundary == "empty_preparation":
        method = "create_or_load_batch"
        seeded_revisions = []
    else:
        store.record_interaction(user_id, "Keep it brief.", "existing-interaction")
        method = "unprocessed_count_for_batch"
        seeded_revisions = [1]
    original = getattr(AppStore, method)

    def pause_after_read(self, *args):
        result = original(self, *args)
        if not sampled.is_set():
            sampled.set()
            assert resume.wait(10), "test did not release the Activity"
        return result

    monkeypatch.setattr(AppStore, method, pause_after_read)
    try:
        assert await app.consolidate_now(client, settings, user_id)
        assert await asyncio.to_thread(sampled.wait, 5)
        await _record(client, settings, user_id, FEEDBACK)

        async def signaled():
            status = await _handle(client, user_id).query(MemoryConsolidationWorkflow.status)
            return status["pending"] == 1

        await eventually(signaled)
    finally:
        resume.set()

    handle = _handle(client, user_id)
    assert (await handle.result()).revisions_published == [*seeded_revisions, len(seeded_revisions) + 1]
    assert store.unprocessed_count(user_id) == 0
    await assert_replays(handle)


async def test_publication_retries_from_saved_proposal(client, settings, store, workers):
    # The memory database is down for the first two publication attempts.
    store.set_fault("publish_memory", 2)
    await _record(client, settings, "carol", FEEDBACK, batch_size=1)
    await _handle(client, "carol").result()

    assert len(store.ops("model_call")) == 1  # the paid model pass ran once
    assert [o["attempt"] for o in store.ops("memory:publish_attempt")] == [1, 2, 3]
    assert store.current_memory("carol")[0] == 1


async def test_preparation_reuses_saved_proposal_after_lost_completion(client, settings, store, workers, monkeypatch):
    save_proposal = AppStore.save_proposal
    first_attempt = True

    def save_then_fail(self, batch_id, notes):
        nonlocal first_attempt
        save_proposal(self, batch_id, notes)
        if first_attempt:
            first_attempt = False
            raise InjectedFault("saved proposal, but preparation completion was not recorded")

    monkeypatch.setattr(AppStore, "save_proposal", save_then_fail)
    await _record(client, settings, "saved-proposal", FEEDBACK, batch_size=1)
    handle = _handle(client, "saved-proposal")
    assert (await handle.result()).revisions_published == [1]
    assert len(store.ops("model_call")) == 1
    assert len(store.ops("memory:proposal_reused")) == 1
    assert store.unprocessed_count("saved-proposal") == 0
    await assert_replays(handle)


async def test_exhausted_retries_wait_for_an_operator(client, settings, store, workers):
    store.set_fault("publish_memory", 100)
    store.record_interaction("dave", FEEDBACK, "ix-dave-1")
    handle = await client.start_workflow(
        MemoryConsolidationWorkflow.run,
        ConsolidationInput(user_id="dave", batch_size=1, max_publish_attempts=2),
        id=consolidation_workflow_id("dave"),
        task_queue=settings.background_queue,
        start_signal="interaction_recorded",
        start_signal_args=["ix-dave-1"],
    )
    await eventually(lambda: _status_is(client, "dave", "waiting_for_operator"))
    alerts = await eventually(lambda: asyncio.to_thread(store.alerts))  # raised just after
    assert alerts[0]["kind"] == "memory_publication_failed"
    assert store.current_memory("dave")[0] == 0  # later sessions still read the old revision

    store.clear_faults()  # the operator fixes the database...
    await app.retry_memory_publication(client, "dave")  # ...and tells the Workflow
    outcome: ConsolidationOutcome = await handle.result()
    assert outcome.revisions_published == [1]
    assert len(store.ops("model_call")) == 1
    await assert_replays(handle)


async def test_second_start_is_rejected_while_running(client, settings, workers):
    await _record(client, settings, "erin", "hello", batch_size=5)
    await eventually(lambda: _status_is(client, "erin", "batching"))
    assert not await app.consolidate_now(client, settings, "erin")  # Fail conflict policy
    await _handle(client, "erin").signal(MemoryConsolidationWorkflow.flush)
    assert (await _handle(client, "erin").result()).revisions_published == [1]
    # Now nothing is running, so a direct start is accepted (and finds nothing to do).
    assert await app.consolidate_now(client, settings, "erin")
    assert (await _handle(client, "erin").result()).revisions_published == []


async def test_new_preference_reaches_the_next_briefing(client, settings, store, workers):
    before = await (await app.start_turn(client, settings, "frank", "turn-frank-before")).result()
    await _record(client, settings, "frank", FEEDBACK, batch_size=1)
    await _handle(client, "frank").result()
    after = await (await app.start_turn(client, settings, "frank", "turn-frank-after")).result()

    def first_section(turn_id):
        return store.get_report(turn_id)["body"].split("## ")[1].splitlines()[0]

    assert first_section(before.turn_id) == "Updates"
    assert first_section(after.turn_id) == "Decisions that need your attention"


def test_stale_batch_is_never_published(store):
    for i in range(2):
        store.record_interaction("gina", f"note {i}", f"ix-{i}")
    first = store.create_or_load_batch("b1", "gina", 10)
    second = store.create_or_load_batch("b2", "gina", 10)  # overlapping snapshot
    assert first["interaction_ids"] == second["interaction_ids"]
    from always_on_agents.store import MemoryNote

    for batch in ("b1", "b2"):
        store.save_proposal(batch, [MemoryNote("n", ["ix-0"])])
    assert store.publish_batch("b1") == (1, 2, False)
    assert store.publish_batch("b1") == (1, 2, True)  # idempotent
    with pytest.raises(StaleBatchError):
        store.publish_batch("b2")


async def _status_is(client, user_id, wanted):
    status = await _handle(client, user_id).query(MemoryConsolidationWorkflow.status)
    return status if status["status"] == wanted else None
