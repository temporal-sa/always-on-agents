"""A delivery can commit before the Worker reports success to Temporal."""

from dataclasses import replace

import pytest
from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from always_on_agents import app
from always_on_agents.activities.agent import AgentActivities
from always_on_agents.domain import DeliveryRequest, TurnOutcome
from always_on_agents.store import DeliveryRejectedError, InjectedFault

from .conftest import assert_replays, running_workers
from .fake_model import FakeModel, _text, _tool_calls


@pytest.mark.parametrize("write_report", [True, False])
async def test_whole_turn_recovers_the_original_reply_after_a_lost_completion(settings, store, write_report):
    class ChangingModel(FakeModel):
        calls = 0

        async def complete(self, request):
            self.calls += 1
            attempt = activity.info().attempt
            if write_report and len(request.messages) == 1:
                return _tool_calls(request.messages, [("write_report", {"markdown": f"Report {attempt}"})])
            return _text(f"Reply {attempt}")

    model = ChangingModel()
    agent = AgentActivities(store, model, None, settings)
    env = ActivityEnvironment()
    store.set_fault("after_delivery", 1)
    with pytest.raises(InjectedFault):
        await env.run(agent.run_briefing_turn, "alice")
    original = store.outbox("alice")
    assert [row["body"] for row in original] == ["Reply 1\n\nReport 1" if write_report else "Reply 1"]

    env.info = replace(env.info, attempt=2)
    outcome = await env.run(agent.run_briefing_turn, "alice")
    assert outcome == TurnOutcome(
        env.info.activity_id, env.info.activity_id if write_report else None, "Reply 1", 2 if write_report else 1, True
    )
    assert model.calls == outcome.model_calls
    assert store.outbox("alice") == original
    with pytest.raises(ApplicationError, match="no matching briefing receipt"):
        await env.run(agent.run_briefing_turn, "bob")
    assert not store.outbox("bob")
    if write_report:
        # A stale attempt could still reach its write after delivery.
        store.upsert_report(outcome.report_id, "alice", "Late overwrite", "Report 2")
        assert store.get_report(outcome.report_id)["body"] == "Report 1"


def test_report_and_delivery_keys_cannot_be_reassigned(settings, store):
    agent = AgentActivities(store, FakeModel(), None, settings)
    store.upsert_report("turn", "alice", "Weekly", "Original")
    with pytest.raises(DeliveryRejectedError, match="another user"):
        store.upsert_report("turn", "bob", "Weekly", "Changed")
    assert store.get_report("turn")["body"] == "Original"
    request = DeliveryRequest("turn:delivery", "alice", "Ready", report_id="turn")
    with pytest.raises(ApplicationError, match="no matching report") as err:
        agent.deliver_message(replace(request, user_id="bob"))
    assert err.value.non_retryable
    assert not store.outbox()
    assert agent.deliver_message(request)
    assert agent.deliver_message(request)
    with pytest.raises(ApplicationError, match="different message"):
        agent.deliver_message(replace(request, body="Changed"))
    assert [row["body"] for row in store.outbox()] == ["Ready\n\nOriginal"]


async def test_duplicate_turn_recovers_the_same_run_only_for_matching_input(client, settings, store):
    turn_id = "interactive-lost-completion"
    first = await app.start_turn(client, settings, "alice", turn_id)
    # Reattaching works while the Worker is down, before it can answer Queries.
    duplicate = await app.start_turn(client, settings, "alice", turn_id)
    assert (await duplicate.describe()).run_id == (await first.describe()).run_id
    with pytest.raises(ValueError, match="different request"):
        await app.start_turn(client, settings, "bob", turn_id)

    store.set_fault("after_delivery", 1)
    async with running_workers(client, settings):
        original = await first.result()
        assert original.delivered
        assert [row["detail"] for row in store.ops("deliver")] == ["sent", "duplicate suppressed"]
        assert len(store.outbox("alice")) == 1
        assert len(store.ops("model_call", key_prefix=turn_id)) == original.model_calls
        await assert_replays(first)

    closed = await app.start_turn(client, settings, "alice", turn_id)
    assert (await closed.describe()).run_id == (await first.describe()).run_id
    assert await closed.result() == original
    with pytest.raises(ValueError, match="different request"):
        await app.start_turn(client, settings, "alice", turn_id, deliver=False)
