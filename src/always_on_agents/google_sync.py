"""Read Gmail and Calendar into a local owner's workspace. See docs/google.md."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from html import unescape
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

import httpx
from temporalio.service import RPCError

from .config import Settings, load_dotenv

SCOPES = [
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/calendar.events.owned.readonly",
]
INBOX = "https://gmail.googleapis.com/gmail/v1/users/me/messages"
CALENDAR = "https://www.googleapis.com/calendar/v3/calendars/primary/events"


def _owner_id(user: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", user):
        raise ValueError("Invalid owner ID")
    return user


def _snapshot_path(data_dir: Path, user: str) -> Path:
    # Owners are case sensitive even on a case-insensitive filesystem.
    return data_dir / "google" / (hashlib.sha256(_owner_id(user).encode()).hexdigest() + ".json")


def _token_path(snapshot: Path) -> Path:
    name = hashlib.sha256(str(snapshot.resolve()).encode()).hexdigest()
    return Path.home() / ".config" / "always-on-agents" / "google" / (name + ".json")


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete_on_close=False) as temp:
        temp.write(text)
        temp.close()
        Path(temp.name).replace(path)


def _load(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}


def read_snapshot(data_dir: Path, user: str) -> dict:
    """Usable by workers and the web app without OAuth libraries or credentials."""
    snapshot = _load(_snapshot_path(data_dir, user))
    snapshot.pop("pending", None)
    return snapshot


def _access_token(path: Path, secret: Path | None) -> str:
    from google.auth.transport.requests import Request
    from google.oauth2.credentials import Credentials
    from google_auth_oauthlib.flow import InstalledAppFlow

    if path.exists():
        credentials = Credentials.from_authorized_user_file(str(path))
        if set(credentials.scopes or ()) != set(SCOPES):
            raise SystemExit("Google permissions changed. Disconnect and sign in again.")
        if credentials.valid:
            return credentials.token
        credentials.refresh(Request())
    else:
        if not secret or not secret.is_file():
            raise SystemExit("First sync requires --client-secret pointing to a Google desktop client JSON file.")
        flow = InstalledAppFlow.from_client_secrets_file(str(secret), SCOPES, autogenerate_code_verifier=True)
        credentials = flow.run_local_server(
            host="127.0.0.1",
            port=0,
            authorization_prompt_message="Finish Google sign-in in the browser.",
            prompt="consent",
        )
    if not credentials.refresh_token or set(credentials.granted_scopes or SCOPES) != set(SCOPES):
        raise SystemExit("Grant both read-only permissions using a dedicated Google desktop client.")
    _write(path, credentials.to_json())
    return credentials.token


def _source_id(kind: str, provider_id: str) -> str:
    # Local task and archive IDs can enter Workflow history. Keep provider IDs out of it.
    return f"google:{kind}:" + hashlib.sha256(provider_id.encode()).hexdigest()


def _message(item: dict) -> dict:
    headers = {h["name"].lower(): h["value"] for h in item.get("payload", {}).get("headers", [])}
    return {
        "id": _source_id("mail", item["id"]),
        "sender": headers.get("from", "Unknown sender")[:240],
        "subject": headers.get("subject", "(no subject)")[:250],
        "text": unescape(item.get("snippet", ""))[:600],
        "received_at": datetime.fromtimestamp(int(item["internalDate"]) / 1000, UTC).isoformat(),
        "unread": "UNREAD" in item.get("labelIds", []),
    }


def _meeting(item: dict, timezone: str) -> dict:
    def boundary(value: dict) -> str:
        # All-day events end at local midnight on the first day outside the event.
        moment = datetime.fromisoformat(value.get("dateTime") or value["date"])
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=ZoneInfo(value.get("timeZone", timezone)))
        return moment.astimezone(UTC).isoformat()

    return {
        "id": _source_id("calendar", item["id"]),
        "title": item.get("summary", "(untitled)")[:250],
        "start": boundary(item["start"]),
        "end": boundary(item["end"]),
        "all_day": "date" in item["start"],
        "busy": item.get("transparency") != "transparent",
        "notes": item.get("description", "")[:1000],
        "attendees": [a["email"][:254] for a in item.get("attendees", []) if a.get("email")][:20],
    }


def fetch(client: httpx.Client, now: datetime) -> dict:
    """Fetch a bounded replacement so deleted or moved items disappear on refresh."""
    inbox = client.get(INBOX, params={"labelIds": "INBOX", "maxResults": 20}).raise_for_status().json()
    mail = []
    for entry in inbox.get("messages", []):
        response = client.get(
            f"{INBOX}/{entry['id']}",
            params={"format": "full", "fields": "id,internalDate,labelIds,snippet,payload/headers"},
        )
        if response.status_code == 404:
            continue  # Deleted between listing the inbox and reading the message.
        message = response.raise_for_status().json()
        if "INBOX" in message.get("labelIds", []):
            mail.append(_message(message))

    events = (
        client.get(
            CALENDAR,
            params={
                "timeMin": now.isoformat(),
                "timeMax": (now + timedelta(days=7)).isoformat(),
                "singleEvents": True,
                "orderBy": "startTime",
                "maxResults": 50,
                "fields": "nextPageToken,timeZone,items(id,start,end,summary,description,attendees(email,self,responseStatus),status,transparency)",
            },
        )
        .raise_for_status()
        .json()
    )
    meetings = [
        _meeting(event, events["timeZone"])
        for event in events.get("items", [])
        if event.get("status") != "cancelled"
        and not any(a.get("self") and a.get("responseStatus") == "declined" for a in event.get("attendees", []))
    ]
    return {
        "synced_at": now.isoformat(),
        "timezone": events["timeZone"],
        "mail": mail,
        "meetings": meetings,
        "mail_truncated": bool(inbox.get("nextPageToken")),
        "meetings_truncated": bool(events.get("nextPageToken")),
    }


def _changes(before: dict, after: dict) -> dict | None:
    if not before:
        return None
    old = {m["id"]: m for m in before["mail"]}
    new_mail = [m["id"] for m in after["mail"] if m["unread"] and m != old.get(m["id"])]
    unread = len(new_mail)
    current = {m["id"]: m for m in after["meetings"]}
    prior = {m["id"]: m for m in before["meetings"] if m["end"] > after["synced_at"]}
    if not unread and prior == current:
        return None
    # The previous checkpoint and new content identify this change even if the clock advances on a retry.
    change = json.dumps([before, after["mail"], after["meetings"]], sort_keys=True)
    text = ""
    if unread:
        text = "One unread message appeared." if unread == 1 else f"{unread} unread messages appeared."
    changed = [key for key, meeting in current.items() if prior.get(key) != meeting]
    if changed:
        text += f" Upcoming meetings added or updated: {len(changed)}."
    if missing := prior.keys() - current.keys():
        text += (
            f" Meetings no longer visible in this window: {len(missing)}. Check Calendar before assuming cancellation."
        )
    return {
        "event_id": "google:" + hashlib.sha256(change.encode()).hexdigest(),
        "source": "mail" if unread else "calendar",
        "sender": "Google sync",
        "text": text.strip(),
        "changed_ids": new_mail + changed,
    }


async def sync_once(
    path: Path, fetch_snapshot: Callable[[], dict], wake: Callable[..., Awaitable[None]] | None
) -> dict:
    """Keep a missed acknowledgement with its snapshot until Temporal accepts it."""

    async def notify(snapshot: dict) -> None:
        if event := snapshot.pop("pending", None):
            if wake:
                await wake(**event)
            _write(path, json.dumps(snapshot))

    previous = _load(path)
    await notify(previous)
    snapshot = await asyncio.to_thread(fetch_snapshot)
    if wake and (event := _changes(previous, snapshot)):
        snapshot["pending"] = event
    _write(path, json.dumps(snapshot))
    await notify(snapshot)
    return snapshot


async def run(args: argparse.Namespace) -> None:
    settings = Settings.from_env()
    path = _snapshot_path(settings.data_dir, args.user)
    token = _token_path(path)
    if args.disconnect:
        token.unlink(missing_ok=True)
        path.unlink(missing_ok=True)
        print("Removed the local Google token and snapshot. See docs/google.md to revoke Google access.")
        return

    temporal = None

    async def wake(**event):
        nonlocal temporal
        from .assistant import signal_event
        from .worker import connect

        if temporal is None:
            temporal = await connect()
        await signal_event(temporal, settings, args.user, **event)

    def refresh():
        key = _access_token(token, args.client_secret)
        with httpx.Client(headers={"Authorization": f"Bearer {key}"}, timeout=15) as client:
            return fetch(client, datetime.now(UTC))

    while True:
        try:
            snapshot = await sync_once(path, refresh, None if args.quiet else wake)
            print(f"Synced {len(snapshot['mail'])} inbox messages and {len(snapshot['meetings'])} calendar events.")
        except (httpx.HTTPError, RPCError, RuntimeError) as exc:
            status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else type(exc).__name__
            print(f"Sync incomplete ({status}). Check Google API access and the Temporal address.")
            if not args.watch:
                raise SystemExit(1) from None
        if not args.watch:
            return
        args.client_secret = None
        await asyncio.sleep(300)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--user", type=_owner_id, required=True, help="local assistant owner ID")
    parser.add_argument("--client-secret", type=Path, help="Google desktop client JSON for first sign-in")
    parser.add_argument("--quiet", action="store_true", help="refresh data without waking the assistant")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--watch", action="store_true", help="refresh every five minutes")
    modes.add_argument("--disconnect", action="store_true", help="remove the local token and snapshot")
    args = parser.parse_args()
    load_dotenv()
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass
    except ModuleNotFoundError:
        raise SystemExit(
            "Install Google support with uv run --locked --extra google agent-google --user OWNER"
        ) from None
    except Exception as exc:
        # Authentication errors can contain a token, an authorization code or account data.
        raise SystemExit(
            f"Sync failed ({type(exc).__name__}). Check sign-in and local setup in docs/google.md."
        ) from None
