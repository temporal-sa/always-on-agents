"""The conversation and the tools we execute must agree, even after a fallback."""

import pytest

from always_on_agents import app
from always_on_agents.domain import ModelResponse, TurnOutcome
from always_on_agents.scheduling import schedule_briefing

from .conftest import assert_replays, running_workers
from .fake_model import FakeModel, _text


class FallbackModel(FakeModel):
    def __init__(self, *, final_answer: bool):
        super().__init__()
        self.final_answer = final_answer
        self.followups = []

    def _briefing(self, messages):
        if len(messages) > 1:
            self.followups.append(messages[-2:])
            return _text("Done.")

        blocks = [
            {"type": "tool_use", "id": "discarded", "name": "write_report", "input": {"markdown": "Discard me."}},
            {"type": "fallback"},
        ]
        if self.final_answer:
            return ModelResponse("end_turn", [*blocks, {"type": "text", "text": "Done."}], "fake")
        # A real handler exists for cancellation, but only chat offers it.
        blocks.extend(
            [
                {"type": "tool_use", "id": "chat-only", "name": "cancel_weekly_briefing", "input": {}},
                {"type": "tool_use", "id": "malformed", "name": "write_report", "input": []},
                {"type": "tool_use", "id": "allowed", "name": "read_memory", "input": {}},
            ]
        )
        return ModelResponse("tool_use", blocks, "fake")


@pytest.mark.parametrize("boundary", ["whole-turn", "per-step"])
@pytest.mark.parametrize("final_answer", [True, False])
async def test_dispatch_only_final_advertised_tools(client, settings, store, boundary, final_answer):
    model = FallbackModel(final_answer=final_answer)
    user = f"dispatch-{boundary}-{final_answer}"
    async with running_workers(client, settings, model):
        if boundary == "whole-turn":
            await schedule_briefing(client, user, "test", task_queue=settings.scheduled_queue)
            outcome = await client.get_activity_handle(f"briefing-{user}-test", result_type=TurnOutcome).result()
        else:
            handle = await app.start_turn(client, settings, user, f"turn-{user}")
            outcome = await handle.result()
            await assert_replays(handle)

    assert outcome.reply == "Done."
    assert outcome.report_id is None
    assert store.get_report(outcome.turn_id) is None
    assert not store.ops("tool:write_report")
    assert not store.ops("tool:cancel_weekly_briefing")
    if final_answer:
        assert model.followups == []
        return

    assert len(store.ops("tool:read_memory")) == 1
    ((assistant, user_message),) = model.followups
    assert [b["id"] for b in assistant["content"] if b["type"] == "tool_use"] == ["chat-only", "malformed", "allowed"]
    results = user_message["content"]
    assert [b["tool_use_id"] for b in results] == ["chat-only", "malformed", "allowed"]
    assert [b.get("is_error", False) for b in results] == [True, True, False]
