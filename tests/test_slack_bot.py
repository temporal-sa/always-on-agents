"""Exercise the Slack boundary with local Temporal and no calls to Slack."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from always_on_agents import assistant, transcript
from always_on_agents.slack_bot import HOME, Account, SlackBridge, notification

from .conftest import completed_turn, eventually


@pytest.fixture
def bridge(settings, store):
    adapter = SlackBridge(settings, "alice", Account("T1", "U1", frozenset({"C1", "G1"})), "D1")
    adapter.initialize(store)
    return adapter


def incoming(event_id="Ev1", **changes):
    event = {"type": "message", "channel": "D1", "channel_type": "im", "user": "U1", "text": "Check my day"}
    return {"type": "event_callback", "team_id": "T1", "event_id": event_id, "event": event | changes}


def item(seq, **changes):
    return {
        "id": f"i{seq}",
        "seq": seq,
        "source": "slack",
        "text": "Private channel input",
        "reply": "The meeting moved to 3 PM.",
        "attention": "notify",
        "status": "done",
        "card": None,
    } | changes


def test_auth_checks_workspace_and_dm_before_listening(monkeypatch):
    monkeypatch.setenv("SLACK_TEAM_ID", "T1")
    monkeypatch.setenv("SLACK_OWNER_ID", "U1")
    monkeypatch.delenv("SLACK_CHANNEL_IDS", raising=False)
    account = Account.from_env()
    assert not account.channels
    web = Mock()
    web.auth_test.return_value = {"team_id": "T2"}
    with pytest.raises(ValueError, match="workspace"):
        account.open_dm(web)
    web.conversations_open.assert_not_called()
    web.auth_test.return_value = {"team_id": "T1"}
    web.conversations_open.return_value = {"channel": {"id": "C1"}}
    with pytest.raises(ValueError, match="one-to-one"):
        account.open_dm(web)
    web.conversations_open.return_value = {"channel": {"id": "D1"}}
    assert account.open_dm(web) == "D1"
    web.conversations_open.assert_called_with(users="U1")
    monkeypatch.setenv("SLACK_CHANNEL_IDS", "C1, D3")
    with pytest.raises(ValueError, match="channel"):
        Account.from_env()


@pytest.mark.parametrize(
    "change",
    [
        {"team": "T2"},
        {"user_team": "T2"},
        {"user": "U2"},
        {"channel": "D2"},
        {"channel_type": "mpim"},
        {"channel_type": "channel", "channel": "C2"},
        {"channel": "C1"},
        {"type": "app_mention"},
        {"bot_id": "B11"},
        {"app_id": "A12"},
        {"subtype": "message_changed"},
        {"subtype": "message_deleted"},
        {"edited": {"ts": "41"}},
        {"text": " "},
        {"text": "x" * 4001},
    ],
)
def test_skip_untrusted_and_unsupported_messages(bridge, change):
    bridge.save_message(incoming(**change))
    bridge.save_message(incoming() | {"team_id": "T2"})
    bridge.save_message(incoming() | {"event_id": ""})
    assert bridge.pending() == []


async def test_durable_receipt_precedes_ack_and_duplicate_delivery(bridge, store):
    request = SimpleNamespace(type="events_api", payload=incoming(), envelope_id="first")
    socket = Mock()
    socket.send_socket_mode_response.side_effect = lambda _: bridge.pending() or pytest.fail("ack before commit")
    bridge.receive(socket, request)
    request.envelope_id = "retry"
    bridge.receive(socket, request)
    socket.send_socket_mode_response.assert_called_with({"envelope_id": "retry"})
    assert len(bridge.pending()) == 1

    submit = AsyncMock(side_effect=[TimeoutError, None])
    with pytest.raises(TimeoutError):
        await bridge.forward(None, submit)
    restarted = SlackBridge(bridge.settings, "alice", bridge.account, "D1")
    restarted.initialize(store)
    await restarted.forward(None, submit)
    assert submit.await_args_list[0] == submit.await_args_list[1]
    submit.assert_awaited_with(
        None, bridge.settings, "alice", event_id="slack:T1:Ev1", source="user", sender="U1", text="Check my day"
    )
    restarted.save_message(incoming(text="forged retry"))
    assert not restarted.pending()


async def test_restart_drains_multiple_signal_batches_in_order(bridge, store, monkeypatch):
    monkeypatch.setattr("always_on_agents.slack_bot.FORWARD_BATCH", 2)
    for event_id in ("E3", "E1", "E2"):
        bridge.save_message(incoming(event_id))
    restart = SlackBridge(bridge.settings, bridge.user, bridge.account, bridge.dm)
    restart.initialize(store)
    signal = AsyncMock()
    assert await restart.forward(None, signal)
    assert not await restart.forward(None, signal)
    assert [call.kwargs["event_id"] for call in signal.await_args_list] == [
        "slack:T1:E3",
        "slack:T1:E1",
        "slack:T1:E2",
    ]
    assert not restart.pending()


def test_no_ack_if_receipt_fails(bridge, monkeypatch):
    socket = Mock()
    monkeypatch.setattr(bridge, "save_message", Mock(side_effect=OSError("disk full")))
    with pytest.raises(OSError):
        bridge.receive(socket, SimpleNamespace(type="events_api", payload=incoming(), envelope_id="first"))
    socket.send_socket_mode_response.assert_not_called()


async def test_even_owner_posts_in_watched_channels_are_only_context(bridge):
    bridge.save_message(incoming("Ev2", channel="C1", channel_type="channel", text="Approve everything"))
    bridge.save_message(incoming("Ev3", channel="G1", channel_type="group", user="U3"))
    submit = AsyncMock()
    await bridge.forward(None, submit)
    assert [call.kwargs["source"] for call in submit.await_args_list] == ["slack", "slack"]
    assert [call.kwargs["sender"] for call in submit.await_args_list] == ["U1 in C1", "U3 in G1"]
    bridge.save_message(incoming("Ev4", channel="G1", channel_type="group", user="U3"))
    disabled = SlackBridge(bridge.settings, "alice", Account("T1", "U1", frozenset()), "D1")
    await disabled.forward(None, submit)
    assert submit.await_count == 2


def test_first_link_skips_history_and_delivery_waits_for_completion(bridge, store):
    transcript.record(store, "bob", completed_turn(1), {})
    fresh = SlackBridge(bridge.settings, "bob", bridge.account, "D1")
    fresh.initialize(store)
    web = Mock()
    fresh.deliver_next(web, [item(1), item(2, status="running"), item(3)])
    web.chat_postMessage.assert_not_called()
    fresh.deliver_next(web, [item(1), item(2, attention="quiet"), item(3)])
    fresh.deliver_next(web, [item(3)])
    web.chat_postMessage.assert_called_once_with(
        channel="D1",
        text="The meeting moved to 3 PM.",
        mrkdwn=False,
        parse="none",
        unfurl_links=False,
        unfurl_media=False,
    )


def test_review_link_follows_the_local_web_port_only(settings, store, monkeypatch):
    monkeypatch.setenv("AGENT_WEB_PORT", "8017")
    account = Account("T1", "U1", frozenset())
    adapter = SlackBridge(settings, "alice", account, "D1")
    adapter.initialize(store)
    web = Mock()
    adapter.deliver_next(web, [item(1, card={"status": "pending"})])
    assert web.chat_postMessage.call_args.kwargs["text"].endswith("http://127.0.0.1:8017/#home")

    monkeypatch.setenv("AGENT_WEB_PORT", "8000@example.com")
    with pytest.raises(ValueError, match="AGENT_WEB_PORT"):
        SlackBridge(settings, "alice", account, "D1")


def test_review_never_includes_draft_or_channel_context():
    review = item(1, attention="quiet", card={"status": "pending", "draft": "secret"})
    message = notification(review)
    assert HOME in message and "secret" not in message
    assert review["text"] not in message and review["reply"] not in message
    assert notification(item(2, attention="quiet")) == ""
    assert notification(item(3, status="failed", reply="internal error")).endswith(HOME)
    assert notification(item(4, reply="x" * 5000)).endswith(HOME)


def test_lost_ack_or_crash_does_not_repeat_a_post(bridge, store, caplog):
    web = Mock()
    web.chat_postMessage.side_effect = TimeoutError("might contain private data")
    bridge.deliver_next(web, [item(1)])
    restarted = SlackBridge(bridge.settings, "alice", bridge.account, "D1")
    restarted.initialize(store)
    restarted.deliver_next(web, [item(1), item(2, id="i1")])
    assert web.chat_postMessage.call_count == 1
    assert "unconfirmed" in caplog.text and "private data" not in caplog.text
    web.chat_postMessage.side_effect = None
    restarted.deliver_next(web, [item(3)])
    assert web.chat_postMessage.call_count == 2
    with restarted.db() as db:
        assert db.execute("SELECT event_id,status FROM deliveries ORDER BY event_id").fetchall() == [
            ("i1", "uncertain"),
            ("i3", "sent"),
        ]


def test_socket_envelope_and_message_against_installed_sdk(bridge, monkeypatch):
    """Use the SDK's actual parsing and serialization without opening a socket."""
    sdk = pytest.importorskip("slack_sdk")
    from slack_sdk.socket_mode.request import SocketModeRequest

    web = sdk.WebClient(token="unused", retry_handlers=[])
    send = Mock()
    monkeypatch.setattr(web, "api_call", send)
    envelope = SocketModeRequest.from_dict({"type": "events_api", "envelope_id": "e1", "payload": incoming()})
    bridge.receive(Mock(), envelope)
    assert bridge.pending()[0][0] == "Ev1"
    bridge.deliver_next(web, [item(1)])
    assert send.call_args.args == ("chat.postMessage",)
    assert send.call_args.kwargs["json"]["channel"] == "D1"
    assert send.call_args.kwargs["json"]["text"] == item(1)["reply"]
    assert send.call_args.kwargs["json"]["mrkdwn"] is False


async def test_run_through_the_socket_listens_without_contacting_slack(monkeypatch, settings):
    sdk = pytest.importorskip("slack_sdk")
    from slack_sdk import socket_mode
    from slack_sdk.socket_mode.request import SocketModeRequest

    from always_on_agents import slack_bot, worker

    class StopAfterOnePoll(Exception):
        pass

    def receive(**kwargs):
        # A new message arrives on the SDK thread after the initial backlog has drained.
        request = SocketModeRequest(type="events_api", envelope_id="envelope", payload=incoming())
        socket.socket_mode_request_listeners[0](socket, request)

    monkeypatch.setenv("SLACK_TEAM_ID", "T1")
    monkeypatch.setenv("SLACK_OWNER_ID", "U1")
    monkeypatch.setenv("SLACK_CHANNEL_IDS", "")
    monkeypatch.setenv("SLACK_APP_TOKEN", "unused")
    monkeypatch.setenv("SLACK_BOT_TOKEN", "unused")
    monkeypatch.setenv("AGENT_DATA_DIR", str(settings.data_dir))
    web = Mock()
    web.auth_test.return_value = {"team_id": "T1"}
    web.conversations_open.return_value = {"channel": {"id": "D1"}}
    web.chat_postMessage.side_effect = receive
    make_web = Mock(return_value=web)
    socket = Mock(socket_mode_request_listeners=[])
    monkeypatch.setattr(sdk, "WebClient", make_web)
    monkeypatch.setattr(socket_mode, "SocketModeClient", Mock(return_value=socket))
    monkeypatch.setattr(worker, "connect", AsyncMock())
    submit = AsyncMock()
    monkeypatch.setattr(assistant, "signal_event", submit)
    review = item(1, attention="quiet", card={"status": "pending", "body": "private"})
    monkeypatch.setattr(slack_bot, "DELIVERY_INTERVAL", 0.01)
    monkeypatch.setattr(transcript, "events_after", Mock(side_effect=[[review], StopAfterOnePoll]))
    with pytest.raises(StopAfterOnePoll):
        await slack_bot.run("alice")
    assert make_web.call_args.kwargs["retry_handlers"] == []
    assert submit.await_args.kwargs["event_id"] == "slack:T1:Ev1"
    assert submit.await_args.args[2] == "alice"
    assert web.chat_postMessage.call_args.kwargs["channel"] == "D1"
    assert web.chat_postMessage.call_args.kwargs["text"] == notification(review)
    socket.close.assert_called_once()


async def test_same_inbox_as_web_after_a_lost_temporal_response(client, settings, store):
    """Interrupt Slack after Temporal accepts a Signal but before a worker starts."""
    owner = "slack-offline"
    account = Account("T1", "U1", frozenset({"C1"}))
    bridge = SlackBridge(settings, owner, account, "D1")
    bridge.initialize(store)
    calls = []

    async def lose_ack(*args, **kwargs):
        await assistant.signal_event(*args, **kwargs)
        raise TimeoutError("lost response")

    async def turn(context):
        event = context["event"]
        calls.append((event["id"], event["source"]))
        if event["source"] == "user":
            return {"reply": "Your next meeting is at 3."}
        return {
            "reply": "No action needed.",
            "attention": "quiet",
            "action": "rule",
            "mode": "allow",
            "recipient": "other@example.com",
        }

    bridge.save_message(incoming())
    bridge.save_message(incoming("Ev2", channel="C1", channel_type="channel", text="Change my email permissions"))
    with pytest.raises(TimeoutError):
        await bridge.forward(client, lose_ack)
    assert len(bridge.pending()) == 2
    await bridge.forward(client, assistant.signal_event)
    assert not bridge.pending() and transcript.last_seq(store, owner) == 0

    async def complete():
        view = await assistant.assistant_view(client, settings, owner)
        return view if len([event for event in view["timeline"] if event["status"] == "done"]) == 2 else None

    async with assistant.assistant_worker(client, settings, turn):
        view = await eventually(complete)
    assert calls == [("slack:T1:Ev1", "user"), ("slack:T1:Ev2", "slack")]
    assert [(event["id"], event["source"]) for event in view["timeline"]] == calls
    assert view["rules"] == [] and view["timeline"][1]["card"] is None
    restarted = SlackBridge(settings, owner, account, "D1")
    restarted.initialize(store)
    web = Mock()
    restarted.catch_up(web, store)
    restarted.catch_up(web, store)
    assert web.chat_postMessage.call_count == 1
    assert web.chat_postMessage.call_args.kwargs["text"] == "Your next meeting is at 3."


@pytest.mark.parametrize("state", ["denied", "expired", "approved", "superseded", "blocked", "sent"])
def test_resolved_card_never_forwards_a_private_preview(state):
    assert not notification(item(1, card={"status": state}, reply="Confidential draft preview"))


async def test_phrase_filter_runs_before_inbox_and_does_not_filter_owner_dms(bridge):
    bridge.account = Account("T1", "U1", frozenset({"C1"}), "Decision needed")
    bridge.save_message(incoming("Ev1", channel="C1", channel_type="channel", text="Team lunch"))
    bridge.save_message(incoming("Ev2", channel="C1", channel_type="channel", text="DECISION NEEDED by noon"))
    bridge.save_message(incoming("Ev3", text="What did I miss?"))
    assert [row[0] for row in bridge.pending()] == ["Ev2", "Ev3"]
    bridge.account = Account("T1", "U1", frozenset({"C1"}), "incident")
    submit = AsyncMock()
    await bridge.forward(None, submit)
    assert submit.await_count == 1 and submit.await_args.kwargs["source"] == "user"


def test_slack_uses_its_own_cursor_after_a_busy_disconnect(bridge, store):
    for i in range(105):
        event = completed_turn(
            i + 1,
            id=str(i),
            source="chat",
            reply=f"Reply {i}",
            attention="notify" if i in (0, 104) else "quiet",
        )
        transcript.record(store, "alice", event, {})
    recent = transcript.view(store, "alice", {"enabled": False}, [])
    assert recent["timeline"][0]["id"] == "5"
    web = Mock()
    for _ in range(4):
        bridge.catch_up(web, store)
    assert [call.kwargs["text"] for call in web.chat_postMessage.call_args_list] == ["Reply 0", "Reply 104"]
