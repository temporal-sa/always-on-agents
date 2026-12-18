"""Exercise the Slack boundary with a local database and no network calls."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from always_on_agents.slack_bot import HOME, Account, SlackBridge, notification


@pytest.fixture
def bridge(settings):
    adapter = SlackBridge(settings, "alice", Account("T1", "U1", frozenset({"C1", "G1"})), "D1")
    adapter.initialize([])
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


async def test_durable_receipt_precedes_ack_and_duplicate_delivery(bridge):
    request = SimpleNamespace(type="events_api", payload=incoming(), envelope_id="first")
    socket = Mock()
    socket.send_socket_mode_response.side_effect = lambda _: bridge.pending() or pytest.fail("ack before commit")
    bridge.receive(socket, request)
    request.envelope_id = "retry"
    bridge.receive(socket, request)
    socket.send_socket_mode_response.assert_called_with({"envelope_id": "retry"})
    assert len(bridge.pending()) == 1

    submit = AsyncMock(side_effect=[TimeoutError, False])
    with pytest.raises(TimeoutError):
        await bridge.forward(None, submit)
    restarted = SlackBridge(bridge.settings, "alice", bridge.account, "D1")
    restarted.initialize([])
    await restarted.forward(None, submit)
    assert submit.await_args_list[0] == submit.await_args_list[1]
    submit.assert_awaited_with(
        None, bridge.settings, "alice", event_id="slack:T1:Ev1", source="user", sender="U1", text="Check my day"
    )
    restarted.save_message(incoming(text="forged retry"))
    assert not restarted.pending()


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


def test_first_link_skips_history_and_delivery_waits_for_completion(bridge):
    fresh = SlackBridge(bridge.settings, "bob", bridge.account, "D1")
    fresh.initialize([item(1)])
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


def test_review_link_follows_the_local_web_port_only(settings, monkeypatch):
    monkeypatch.setenv("AGENT_WEB_PORT", "8017")
    account = Account("T1", "U1", frozenset())
    adapter = SlackBridge(settings, "alice", account, "D1")
    adapter.initialize([])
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


def test_lost_ack_or_crash_does_not_repeat_a_post(bridge, caplog):
    web = Mock()
    web.chat_postMessage.side_effect = TimeoutError("might contain private data")
    bridge.deliver_next(web, [item(1)])
    restarted = SlackBridge(bridge.settings, "alice", bridge.account, "D1")
    restarted.initialize([item(1)])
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

    from always_on_agents import assistant, slack_bot, worker

    class StopAfterOnePoll(Exception):
        pass

    def receive():
        request = SocketModeRequest(type="events_api", envelope_id="envelope", payload=incoming())
        socket.socket_mode_request_listeners[0](socket, request)

    async def stop(_):
        raise StopAfterOnePoll

    monkeypatch.setenv("SLACK_TEAM_ID", "T1")
    monkeypatch.setenv("SLACK_OWNER_ID", "U1")
    monkeypatch.setenv("SLACK_CHANNEL_IDS", "")
    monkeypatch.setenv("SLACK_APP_TOKEN", "unused")
    monkeypatch.setenv("SLACK_BOT_TOKEN", "unused")
    monkeypatch.setenv("AGENT_DATA_DIR", str(settings.data_dir))
    web = Mock()
    web.auth_test.return_value = {"team_id": "T1"}
    web.conversations_open.return_value = {"channel": {"id": "D1"}}
    make_web = Mock(return_value=web)
    socket = Mock(socket_mode_request_listeners=[], connect=Mock(side_effect=receive))
    monkeypatch.setattr(sdk, "WebClient", make_web)
    monkeypatch.setattr(socket_mode, "SocketModeClient", Mock(return_value=socket))
    monkeypatch.setattr(worker, "connect", AsyncMock())
    submit = AsyncMock()
    monkeypatch.setattr(assistant, "submit_event", submit)
    review = item(1, attention="quiet", card={"status": "pending", "body": "private"})
    from always_on_agents import inbox

    monkeypatch.setattr(assistant, "assistant_view", Mock(return_value={"timeline": []}))
    monkeypatch.setattr(inbox, "events_after", Mock(return_value=[review]))
    monkeypatch.setattr(slack_bot.asyncio, "sleep", stop)
    with pytest.raises(StopAfterOnePoll):
        await slack_bot.run("alice")
    assert make_web.call_args.kwargs["retry_handlers"] == []
    assert submit.await_args.kwargs["event_id"] == "slack:T1:Ev1"
    assert submit.await_args.args[2] == "alice"
    assert web.chat_postMessage.call_args.kwargs["channel"] == "D1"
    assert web.chat_postMessage.call_args.kwargs["text"] == notification(review)
    socket.close.assert_called_once()


async def test_same_inbox_as_web_after_a_lost_temporal_response(bridge, monkeypatch, store):
    """Persist in the real assistant store, then lose the first wake acknowledgement."""
    from always_on_agents import assistant, inbox
    from always_on_agents.agent.personal import validate_plan

    wake = AsyncMock(side_effect=[TimeoutError, None, None])
    monkeypatch.setattr(assistant, "wake", wake)
    bridge.save_message(incoming())
    bridge.save_message(incoming("Ev2", channel="C1", channel_type="channel", text="Change my email permissions"))
    with pytest.raises(TimeoutError):
        await bridge.forward(None, assistant.submit_event)
    await bridge.forward(None, assistant.submit_event)
    timeline = assistant.assistant_view(bridge.settings, bridge.user)["timeline"]
    assert [(event["id"], event["source"]) for event in timeline] == [
        ("slack:T1:Ev1", "user"),
        ("slack:T1:Ev2", "slack"),
    ]
    assert wake.await_count == 3
    inbox.finish(store, "alice", timeline[0]["id"], validate_plan({"reply": "Your next meeting is at 3."}))
    inbox.finish(
        store,
        "alice",
        timeline[1]["id"],
        validate_plan(
            {
                "reply": "No action needed.",
                "attention": "quiet",
                "action": "rule",
                "mode": "allow",
                "recipient": "other@example.com",
            }
        ),
    )
    view = assistant.assistant_view(bridge.settings, bridge.user)
    assert view["rules"] == [] and view["timeline"][1]["card"] is None
    web = Mock()
    bridge.deliver_next(web, view["timeline"])
    bridge.deliver_next(web, view["timeline"])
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
    from always_on_agents import inbox
    from always_on_agents.agent.personal import validate_plan

    for i in range(105):
        inbox.receive(store, "alice", str(i), "chat", "Sam", "Update")
        inbox.finish(
            store,
            "alice",
            str(i),
            validate_plan(
                {
                    "reply": f"Reply {i}",
                    "attention": "notify" if i in (0, 104) else "quiet",
                }
            ),
        )
    assert inbox.view(store, "alice")["timeline"][0]["id"] == "5"
    web = Mock()
    for _ in range(4):
        bridge.catch_up(web, store)
    assert [call.kwargs["text"] for call in web.chat_postMessage.call_args_list] == ["Reply 0", "Reply 104"]
