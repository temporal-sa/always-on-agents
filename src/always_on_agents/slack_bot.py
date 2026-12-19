"""Optional Socket Mode bridge for one person's assistant. See docs/slack.md."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import re
import sqlite3
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass

from .config import Settings, load_dotenv

log = logging.getLogger(__name__)
HOME = "http://127.0.0.1:8000/#home"
FORWARD_BATCH = 25
DELIVERY_INTERVAL = 1.1


@dataclass(frozen=True)
class Account:
    team: str
    owner: str
    channels: frozenset[str]
    phrase: str = ""

    def watches(self, channel: str, text: str) -> bool:
        return channel in self.channels and self.phrase.casefold() in text.casefold()

    @classmethod
    def from_env(cls) -> Account:
        team = os.getenv("SLACK_TEAM_ID", "").strip()
        owner = os.getenv("SLACK_OWNER_ID", "").strip()
        channels = frozenset(c.strip() for c in os.getenv("SLACK_CHANNEL_IDS", "").split(",") if c.strip())
        if not re.fullmatch(r"T[A-Z0-9]+", team) or not re.fullmatch(r"[UW][A-Z0-9]+", owner):
            raise ValueError("Set SLACK_TEAM_ID and SLACK_OWNER_ID to a workspace ID and a member ID.")
        if any(not re.fullmatch(r"[CG][A-Z0-9]+", c) for c in channels):
            raise ValueError("SLACK_CHANNEL_IDS must contain comma-separated channel IDs.")
        return cls(team, owner, channels, os.getenv("SLACK_WATCH_PHRASE", "").strip())

    def open_dm(self, web) -> str:
        if web.auth_test().get("team_id") != self.team:
            raise ValueError("The bot token belongs to a different workspace.")
        channel = web.conversations_open(users=self.owner)["channel"]["id"]
        if not re.fullmatch(r"D[A-Z0-9]+", channel):
            raise ValueError("Slack did not return a one-to-one conversation.")
        return channel


def notification(item: dict, home: str = HOME) -> str:
    """Only the assistant's final answer can cross this boundary. Keep review details local."""
    if item["status"] == "failed":
        return f"An assistant task failed. Check activity on your computer. {home}"
    if (item.get("card") or {}).get("status") == "pending":
        return f"Your assistant needs a decision. Review it on your computer. {home}"
    if item.get("card"):
        return ""  # A resolved review can still contain private draft text in the reply.
    if item["status"] == "done" and item["attention"] == "notify":
        reply = item["reply"].strip()
        return reply if len(reply) <= 3800 else f"{reply[:3700]}…\nRead the full answer on your computer. {home}"
    return ""


class SlackBridge:
    """Bridge Slack acknowledgements to Temporal Signals.

    The existing slack.db inbox holds unforwarded Socket Mode envelopes during
    an outage. Clear each body when Temporal accepts it, even without a worker.
    The assistant Workflow owns pending turns and decisions.
    """

    def __init__(self, settings: Settings, user_id: str, account: Account, dm: str):
        port = os.getenv("AGENT_WEB_PORT", "8000")
        if not port.isdecimal() or not 1 <= int(port) <= 65535:
            raise ValueError("AGENT_WEB_PORT must be a local port from 1 to 65535.")
        self.home = f"http://127.0.0.1:{int(port)}/#home"
        self.settings = settings
        self.user = user_id
        self.account = account
        self.dm = dm
        self.scope = f"{account.team}:{account.owner}:{user_id}"

    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.settings.data_dir / "slack.db")) as db, db:
            yield db

    def initialize(self, store) -> None:
        from .assistant_upgrade import slack_cursor

        self.settings.data_dir.mkdir(parents=True, exist_ok=True)
        last_completed = slack_cursor(store, self.user)
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS inbox (
                    scope TEXT, event_id TEXT, channel TEXT, sender TEXT, body TEXT,
                    PRIMARY KEY(scope, event_id));
                CREATE TABLE IF NOT EXISTS cursor (scope TEXT PRIMARY KEY, seq INTEGER);
                CREATE TABLE IF NOT EXISTS deliveries (
                    scope TEXT, event_id TEXT, status TEXT, PRIMARY KEY(scope, event_id));
            """)
            # At first opt-in skip completed history only. A reconnect resumes its own cursor.
            db.execute("INSERT OR IGNORE INTO cursor VALUES (?,?)", (self.scope, last_completed))
            for (event_id,) in db.execute(
                "SELECT event_id FROM deliveries WHERE scope=? AND status='uncertain'", (self.scope,)
            ):
                log.warning(
                    "Check Slack and local activity for unconfirmed delivery %s. No automatic resend.", event_id
                )

    def receive(self, socket, request) -> None:
        """Acknowledge eligible events only after a local commit, even if Temporal is down."""
        if request.type == "events_api":
            self.save_message(request.payload)
        socket.send_socket_mode_response({"envelope_id": request.envelope_id})

    def save_message(self, payload: dict) -> None:
        if payload.get("team_id") != self.account.team or payload.get("type") != "event_callback":
            return
        event = payload.get("event") or {}
        if any(event.get(k, self.account.team) != self.account.team for k in ("team", "user_team")):
            return
        if event.get("type") != "message" or any(
            event.get(k) for k in ("subtype", "bot_id", "bot_profile", "app_id", "hidden", "edited")
        ):
            return
        sender, channel = event.get("user"), event.get("channel")
        kind = event.get("channel_type")
        owner_dm = kind == "im" and channel == self.dm and sender == self.account.owner
        if not re.fullmatch(r"[UW][A-Z0-9]+", sender or ""):
            return
        event_id, text = payload.get("event_id"), event.get("text")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", event_id or "") or not isinstance(text, str) or not text.strip():
            return
        watched = kind in ("channel", "group") and self.account.watches(channel, text)
        if not (owner_dm or watched):
            return
        if len(text) > 4000:
            log.warning("Skipped oversized Slack message %s (limit 4000 characters).", event_id)
            return
        with self.db() as db:
            db.execute("INSERT OR IGNORE INTO inbox VALUES (?,?,?,?,?)", (self.scope, event_id, channel, sender, text))

    def pending(self) -> list:
        with self.db() as db:
            return db.execute(
                "SELECT event_id,channel,sender,body FROM inbox WHERE scope=? AND body IS NOT NULL ORDER BY rowid LIMIT ?",
                (self.scope, FORWARD_BATCH),
            ).fetchall()

    def accepted(self, event_id: str) -> None:
        with self.db() as db:
            db.execute("UPDATE inbox SET body=NULL WHERE scope=? AND event_id=?", (self.scope, event_id))

    async def forward(self, client, signal_event) -> bool:
        """Forward in receipt order. A full batch means more input may be waiting."""
        batch = await asyncio.to_thread(self.pending)
        for event_id, channel, sender, text in batch:
            direct = channel == self.dm and sender == self.account.owner
            # Recheck the allowlist in case the owner removed a channel during an outage.
            if direct or self.account.watches(channel, text):
                await signal_event(
                    client,
                    self.settings,
                    self.user,
                    event_id=f"slack:{self.account.team}:{event_id}",
                    source="user" if direct else "slack",
                    sender=sender if direct else f"{sender} in {channel}",
                    text=text,
                )
            # A Signal is durable even when no assistant worker is running.
            await asyncio.to_thread(self.accepted, event_id)
        return len(batch) == FORWARD_BATCH

    def catch_up(self, web, store) -> None:
        from .transcript import events_after

        with self.db() as db:
            position = db.execute("SELECT seq FROM cursor WHERE scope=?", (self.scope,)).fetchone()[0]
        self.deliver_next(web, events_after(store, self.user, position))

    def deliver_next(self, web, timeline: list[dict]) -> None:
        """Advance over quiet rows and deliver at most one DM per poll."""
        with self.db() as db:
            position = db.execute("SELECT seq FROM cursor WHERE scope=?", (self.scope,)).fetchone()[0]
            for item in timeline:
                if item["seq"] <= position:
                    continue
                if item["status"] not in ("done", "failed"):
                    return
                message = notification(item, self.home)
                position = item["seq"]
                db.execute("UPDATE cursor SET seq=? WHERE scope=? AND seq<?", (position, self.scope, position))
                if not message:
                    continue
                # agent(invariant): record uncertainty *before* posting. Even a crash after
                # Slack accepts the DM must not cause a second post on startup.
                key = (self.scope, item["id"])
                if db.execute("INSERT OR IGNORE INTO deliveries VALUES (?,?,'uncertain')", key).rowcount:
                    break
            else:
                return

        try:
            web.chat_postMessage(
                channel=self.dm,
                text=message,
                mrkdwn=False,
                # Only the fixed review and failure notices should link outside Slack.
                parse="full"
                if item["status"] == "failed" or (item.get("card") or {}).get("status") == "pending"
                else "none",
                unfurl_links=False,
                unfurl_media=False,
            )
        except Exception as exc:
            log.warning(
                "Slack delivery %s unconfirmed (%s). Check the DM before resending.", item["id"], type(exc).__name__
            )
            return
        with self.db() as db:
            db.execute("UPDATE deliveries SET status='sent' WHERE scope=? AND event_id=?", key)


async def run(user_id: str) -> None:
    from slack_sdk import WebClient
    from slack_sdk.socket_mode import SocketModeClient

    from .assistant import signal_event
    from .store import AppStore
    from .worker import connect

    if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", user_id):
        raise ValueError("Use a local assistant ID with 1–48 letters, digits, underscores or hyphens.")
    settings = Settings.from_env()
    account = Account.from_env()
    web = WebClient(token=os.environ["SLACK_BOT_TOKEN"], retry_handlers=[], timeout=10)
    dm = await asyncio.to_thread(account.open_dm, web)
    client = await connect()
    bridge = SlackBridge(settings, user_id, account, dm)
    store = await asyncio.to_thread(AppStore, settings.data_dir)
    await asyncio.to_thread(bridge.initialize, store)

    loop = asyncio.get_running_loop()
    new_input = asyncio.Event()

    def receive(socket, request):
        # The SDK callback runs on another thread. Wake the relay after the receipt commits.
        try:
            bridge.receive(socket, request)
        finally:
            # Slack can lose the acknowledgement after the database commit.
            loop.call_soon_threadsafe(new_input.set)

    with closing(SocketModeClient(app_token=os.environ["SLACK_APP_TOKEN"], web_client=web, concurrency=1)) as socket:
        socket.socket_mode_request_listeners.append(receive)
        await asyncio.to_thread(socket.connect)
        log.info("Connected for %s. Listening to the owner and %d selected channels.", user_id, len(account.channels))
        backlog = True  # Recover any unconfirmed receipts on startup.
        next_delivery = loop.time()
        while True:
            if backlog or new_input.is_set():
                new_input.clear()
                try:
                    backlog = await bridge.forward(client, signal_event)
                except Exception as exc:
                    backlog = True
                    log.warning("Slack input still queued (%s). Check the Temporal connection.", type(exc).__name__)
            # Forward input immediately but keep the same DM cadence during bursts.
            if loop.time() >= next_delivery:
                await asyncio.to_thread(bridge.catch_up, web, store)
                next_delivery = loop.time() + DELIVERY_INTERVAL
            with suppress(TimeoutError):
                await asyncio.wait_for(new_input.wait(), timeout=next_delivery - loop.time())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--user", default="alice", help="same local user as agent-web (default alice)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    load_dotenv()
    try:
        asyncio.run(run(args.user))
    except ModuleNotFoundError as exc:
        if exc.name == "slack_sdk":
            raise SystemExit("Install Slack support with: uv run --extra slack agent-slack") from None
        raise
    except KeyError as exc:
        raise SystemExit(f"Missing setting or response field: {exc}") from None
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    except KeyboardInterrupt:
        pass
