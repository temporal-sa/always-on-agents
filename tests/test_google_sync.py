"""The Google bridge runs offline here, including the lost-signal recovery case."""

import json
from argparse import Namespace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from always_on_agents import google_sync as google

NOW = datetime(2026, 3, 8, 12, tzinfo=UTC)
BASE = {"synced_at": NOW.isoformat(), "mail": [], "meetings": []}
UNREAD = {"id": "google:mail:1", "sender": "Someone <secret@example.com>", "text": "Private", "unread": True}
MEETING = {"id": "google:calendar:meeting", "title": "Private", "end": (NOW + timedelta(hours=2)).isoformat()}


def test_read_only_google_requests_and_local_dates():
    def respond(request):
        assert request.method == "GET"
        url = str(request.url).split("?")[0]
        params = request.url.params
        if url == google.INBOX:
            assert params["labelIds"] == "INBOX" and params["maxResults"] == "20"
            return httpx.Response(200, json={"messages": [{"id": "1"}, {"id": "deleted"}], "nextPageToken": "hidden"})
        if url == google.INBOX + "/deleted":
            return httpx.Response(404)
        if url == google.INBOX + "/1":
            assert params["fields"] == "id,internalDate,labelIds,snippet,payload/headers"
            return httpx.Response(
                200,
                json={
                    "id": "1",
                    "snippet": "Choice A &amp; B",
                    "labelIds": ["INBOX", "UNREAD"],
                    "internalDate": str(int(NOW.timestamp() * 1000)),
                    "payload": {
                        "headers": [
                            {"name": "FROM", "value": "From User <owner@example.com>"},
                            {"name": "Subject", "value": "Options"},
                            {"name": "To", "value": "hidden@example.com"},
                        ]
                    },
                },
            )
        assert url == google.CALENDAR
        assert params["timeMin"] == NOW.isoformat() and params["timeMax"] == (NOW + timedelta(days=7)).isoformat()
        assert params["singleEvents"] == "true" and params["orderBy"] == "startTime"
        return httpx.Response(
            200,
            json={
                "timeZone": "America/New_York",
                "items": [
                    {
                        "id": "all-day",
                        "start": {"date": "2026-03-08"},
                        "end": {"date": "2026-03-09"},
                        "transparency": "transparent",
                    },
                    {
                        "id": "busy",
                        "summary": "Meeting",
                        "description": "Prep",
                        "attendees": [{"email": "someone@example.com"}],
                        "start": {"dateTime": "2026-03-08T12:00:00-04:00"},
                        "end": {"dateTime": "2026-03-08T12:30:00-04:00"},
                    },
                    {"id": "declined", "attendees": [{"self": True, "responseStatus": "declined"}]},
                    {"id": "cancelled", "status": "cancelled"},
                ],
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        snapshot = google.fetch(client, NOW)
    assert snapshot["mail_truncated"] and not snapshot["meetings_truncated"]
    assert snapshot["mail"] == [
        {
            "id": google._source_id("mail", "1"),
            "sender": "From User <owner@example.com>",
            "subject": "Options",
            "text": "Choice A & B",
            "received_at": NOW.isoformat(),
            "unread": True,
        }
    ]
    day, meeting = snapshot["meetings"]
    assert day["all_day"] and not day["busy"]
    assert day["start"] == "2026-03-08T05:00:00+00:00"
    assert day["end"] == "2026-03-09T04:00:00+00:00"
    assert meeting == {
        "id": google._source_id("calendar", "busy"),
        "title": "Meeting",
        "start": "2026-03-08T16:00:00+00:00",
        "end": "2026-03-08T16:30:00+00:00",
        "busy": True,
        "all_day": False,
        "attendees": ["someone@example.com"],
        "notes": "Prep",
    }


async def test_owner_isolation_initial_load_quiet_poll_and_disconnect(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("AGENT_DATA_DIR", str(tmp_path / "data"))
    root = tmp_path / "data"
    path = google._snapshot_path(root, "Alice")
    credentials = google._token_path(path)
    google._write(credentials, "secret")
    assert not credentials.is_relative_to(root)
    with pytest.raises(ValueError):
        google.read_snapshot(root, "../alice")
    wake = AsyncMock()
    await google.sync_once(path, lambda: dict(BASE, mail=[UNREAD]), wake)
    assert google.read_snapshot(root, "alice") == {}
    assert google.read_snapshot(root, "Alice")["mail"] == [UNREAD]
    assert path.stat().st_mode & 0o777 == credentials.stat().st_mode & 0o777 == 0o600
    await google.sync_once(path, lambda: dict(BASE, mail=[UNREAD]), wake)
    await google.sync_once(path, lambda: dict(BASE, meetings=[MEETING]), None)
    await google.sync_once(path, lambda: dict(BASE, meetings=[MEETING]), wake)
    wake.assert_not_awaited()
    assert google.read_snapshot(root, "Alice")["mail"] == []
    await google.run(Namespace(user="Alice", disconnect=True))
    assert not credentials.exists() and google.read_snapshot(root, "Alice") == {}


async def test_lost_receipt_resends_the_same_signal_before_fetching_another_snapshot(tmp_path):
    path = google._snapshot_path(tmp_path, "alice")
    before = dict(BASE, meetings=[MEETING])
    after = dict(BASE, mail=[UNREAD])
    wake = AsyncMock(side_effect=[RuntimeError("lost connection"), None])
    await google.sync_once(path, lambda: before, wake)
    with pytest.raises(RuntimeError):
        await google.sync_once(path, lambda: after.copy(), wake)
    assert google.read_snapshot(tmp_path, "alice") == after
    event = wake.await_args.kwargs
    assert event["source"] == "mail" and event["sender"] == "Google sync"
    assert "secret" not in json.dumps(event) and "Private" not in json.dumps(event)
    assert (
        event["event_id"]
        == google._changes(before, dict(after, synced_at=(NOW + timedelta(minutes=1)).isoformat()))["event_id"]
    )

    def interrupted_fetch():
        assert wake.await_count == 2
        raise OSError("upstream unavailable")

    with pytest.raises(OSError):
        await google.sync_once(path, interrupted_fetch, wake)
    assert wake.await_args_list[0] == wake.await_args_list[1]
    await google.sync_once(path, lambda: after.copy(), wake)
    assert wake.await_count == 2 and google.read_snapshot(tmp_path, "alice") == after


def test_changes_distinguish_cancellations_and_reschedules_from_an_event_ending():
    previous = dict(BASE, meetings=[MEETING])
    assert google._changes(previous, BASE)["source"] == "calendar"
    changed = dict(MEETING, end=(NOW + timedelta(hours=3)).isoformat())
    assert google._changes(previous, dict(BASE, meetings=[changed]))["source"] == "calendar"
    assert google._changes(previous, dict(BASE, synced_at=MEETING["end"])) is None
    assert google._changes(BASE, dict(BASE, mail=[dict(UNREAD, unread=False)])) is None


def test_optional_oauth_uses_only_read_scopes_and_reuses_token(tmp_path, monkeypatch):
    oauth = pytest.importorskip("google_auth_oauthlib.flow")
    google_credentials = pytest.importorskip("google.oauth2.credentials")
    credentials = google_credentials.Credentials(
        "token",
        refresh_token="refresh",
        scopes=google.SCOPES,
        client_id="sample",
        client_secret="sample",
        expiry=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
    )
    secret = tmp_path / "client.json"
    secret.write_text("{}")
    token = tmp_path / "credentials.json"
    flow = Mock()
    flow.return_value.run_local_server.return_value = credentials
    monkeypatch.setattr(oauth.InstalledAppFlow, "from_client_secrets_file", flow)
    assert google._access_token(token, secret) == "token"
    assert google._access_token(token, None) == "token"
    flow.assert_called_once_with(
        str(secret),
        [
            "https://www.googleapis.com/auth/gmail.readonly",
            "https://www.googleapis.com/auth/calendar.events.owned.readonly",
        ],
        autogenerate_code_verifier=True,
    )
    assert flow.return_value.run_local_server.call_args.kwargs["host"] == "127.0.0.1"
    token.write_text(json.dumps(dict(json.loads(token.read_text()), scopes=["extra"])))
    with pytest.raises(SystemExit, match="permissions changed"):
        google._access_token(token, None)


async def test_google_turn_after_offline_worker_and_lost_ack(client, settings, store, monkeypatch):
    from always_on_agents import assistant, worker

    from .conftest import assert_replays, eventually

    owner = "google-offline"
    args = Namespace(user=owner, disconnect=False, watch=False, quiet=False, client_secret=None)
    message = dict(UNREAD, subject="Meeting", received_at=NOW.isoformat())
    changed = dict(BASE, mail=[message])
    monkeypatch.setattr(google.Settings, "from_env", lambda: settings)
    monkeypatch.setattr(google, "_access_token", lambda *_: "private-access-token")
    monkeypatch.setattr(google, "fetch", Mock(side_effect=[BASE.copy(), changed.copy(), changed.copy()]))
    monkeypatch.setattr(worker, "connect", AsyncMock(return_value=client))
    await google.run(args)
    signal = assistant.signal_event

    async def lost_ack(*args, **kwargs):
        await signal(*args, **kwargs)
        raise RuntimeError("Lost acknowledgement")

    monkeypatch.setattr(assistant, "signal_event", lost_ack)
    with pytest.raises(SystemExit):
        await google.run(args)
    monkeypatch.setattr(assistant, "signal_event", signal)
    await google.run(args)
    handle = client.get_workflow_handle("assistant-" + owner)
    history = await handle.fetch_history()
    signals = [e for e in history.events if e.HasField("workflow_execution_signaled_event_attributes")]
    assert len(signals) == 2
    for e in signals:
        payload = e.workflow_execution_signaled_event_attributes.input.payloads[0].data
        assert b"private-access-token" not in payload and b"secret@example.com" not in payload

    async def done():
        rows = (await assistant.assistant_view(client, settings, owner, store=store))["timeline"]
        return rows and rows[0]["status"] == "done"

    turn = AsyncMock(return_value={"reply": "Checked for changes."})
    async with assistant.assistant_worker(client, settings, turn):
        await eventually(done)
        turn.assert_awaited_once()
        context = turn.await_args.args[0]
        assert context["event"]["source"] == "mail"
        assert context["organizer"]["mail"] == [dict(message, archived=False)]
        assert not store.outbox(owner)
    await assert_replays(handle)
