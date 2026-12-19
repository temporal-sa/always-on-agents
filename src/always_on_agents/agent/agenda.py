"""Build the owner's day from read-only sources and local inbox decisions.

Both the browser and a model turn see the same conflicts and proposed times.
Only the caller reads files or supplies the clock.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from email.utils import parseaddr
from zoneinfo import ZoneInfo

from .sample_data import CONNECTED_APPS, SAMPLE_EVENTS


def _sample_schedule(local: datetime, events: list[dict]) -> list[dict]:
    def upcoming(weekday, hour):
        start = local.replace(hour=hour, minute=0, second=0, microsecond=0)
        start += timedelta(days=(weekday - local.weekday()) % 7)
        return start if start >= local else start + timedelta(days=7)

    def meeting(key, title, start, minutes, attendees, notes):
        return {
            "id": f"sample:{key}:{start.date()}",
            "title": title,
            "start": start.astimezone(UTC).isoformat(),
            "end": (start + timedelta(minutes=minutes)).astimezone(UTC).isoformat(),
            "attendees": attendees,
            "notes": notes,
            "all_day": False,
        }

    changes = {s["text"]: s["id"] for s in SAMPLE_EVENTS if s["source"] == "calendar"}
    latest = {}
    for event in events:
        if key := changes.get(event["text"]):
            latest.setdefault(key, datetime.fromisoformat(event["created_at"]).astimezone(local.tzinfo))
    decision = upcoming(4, 11)
    if "moved" in latest and latest["moved"].date() == local.date():
        decision = latest["moved"] + timedelta(minutes=30)
    partner = upcoming(2, 16)
    result = [
        meeting(
            "vendor",
            "Warehouse migration decision",
            decision,
            30,
            ["Maya Chen <maya@example.com>", "Dev"],
            "Decide on weekend support within the $45k budget.",
        ),
        meeting("partner", "Partner review", partner, 60, ["jo@example.com"], "Agree on the next implementation step."),
        meeting(
            "support",
            "Fernbridge · Support agent",
            upcoming(1, 10),
            45,
            ["Platform team"],
            "Review retry costs, framework changes and what the team wants to test on Temporal Cloud. Confirm owners and dates.",
        ),
    ]
    if "travel" in latest and (local - latest["travel"]).days < 7:
        result.append(
            meeting("travel", "Flight home", partner + timedelta(minutes=20), 120, [], "Departure moved earlier.")
        )
    return result


def _availability(meetings: list[dict], local: datetime, until: datetime) -> list[dict]:
    busy = [
        (datetime.fromisoformat(m["start"]), datetime.fromisoformat(m["end"]), m)
        for m in meetings
        if m.get("busy", True)
    ]
    for start, end, item in busy:
        item["conflicts"] = [other["title"] for a, b, other in busy if item != other and start < b and a < end][:5]

    # Half-open intervals let a conversation start when another meeting ends.
    slots = []
    for day in range(8):
        candidate = (local + timedelta(days=day)).replace(hour=9, minute=0, second=0, microsecond=0)
        if candidate.weekday() >= 5:
            continue
        while candidate.hour < 17:
            start = candidate
            candidate += timedelta(minutes=30)
            if start <= local or candidate > until or any(start < b and a < candidate for a, b, _ in busy):
                continue
            slots.append({"start": start.astimezone(UTC).isoformat(), "end": candidate.astimezone(UTC).isoformat()})
            if len(slots) == 3:
                return slots
    return slots


def agenda(profile: dict, now: datetime, snapshot: dict, events: list[dict]) -> dict:
    zone = profile.get("timezone", "UTC")
    if not profile.get("revision"):
        zone = snapshot.get("timezone", zone)
    local = now.astimezone(ZoneInfo(zone))
    mail = [dict(item) for item in snapshot.get("mail", [])]
    meetings = snapshot.get("meetings", [])
    until = datetime.fromisoformat(snapshot.get("synced_at", now.isoformat())) + timedelta(days=7)
    if profile["enabled"] and not snapshot:
        initial = CONNECTED_APPS[0]
        mail.append(
            {
                "id": "sample:vendor",
                "sender": initial["sender"],
                "subject": "Weekend support for the cutover",
                "text": initial["text"],
                "received_at": "",
                "unread": True,
            }
        )
        meetings = _sample_schedule(local, events)
    for event in events:
        if not snapshot and event["source"] == "mail" and event["sender"] != "Google sync":
            mail.append(
                {
                    "id": "event:" + event["id"],
                    "sender": event["sender"],
                    "subject": "",
                    "text": event["text"],
                    "received_at": event["created_at"],
                    "unread": True,
                }
            )
    for item in mail:
        local_state = profile.get("triage", {}).get(item["id"], {})
        item.update(archived=local_state.get("archived", False), unread=local_state.get("unread", item["unread"]))
    mail.sort(key=lambda item: item["received_at"], reverse=True)
    meetings = [dict(m, conflicts=[]) for m in meetings if datetime.fromisoformat(m["end"]) > now]
    meetings.sort(key=lambda item: item["start"])
    slots = _availability(meetings, local, until) if snapshot or profile["enabled"] else []
    return {
        "synced_at": snapshot.get("synced_at", ""),
        "mail": mail,
        "meetings": meetings,
        "slots": [] if snapshot.get("meetings_truncated") else slots,
        "meetings_truncated": snapshot.get("meetings_truncated", False),
        "mail_truncated": snapshot.get("mail_truncated", False),
    }


def find_source(day: dict, goals: list[dict], key: str) -> dict:
    for kind, items in (("mail", day["mail"]), ("meeting", day["meetings"]), ("task", goals)):
        for item in items:
            if item["id"] == key:
                return dict(item, kind=kind)
    raise ValueError("This item is no longer available. Refresh Today.")


def evidence(day: dict, event: dict) -> dict:
    """Keep the chosen source in full. Bound the surrounding evidence on busy days."""
    context = {k: day[k] for k in ("synced_at", "slots", "meetings_truncated", "mail_truncated")}
    visible = [m for m in day["mail"] if not m["archived"]]
    if event["source"] == "prep":
        selected = find_source(day, [], event["source_id"])
        # A busy calendar is poor context for a specific call. Match attendees by mailbox.
        people = {parseaddr(a)[1].lower() for a in selected.get("attendees", []) if "@" in a} - {""}
        related = [m for m in visible if parseaddr(m["sender"])[1].lower() in people]
        return {"selected": selected, "synced_at": day["synced_at"], "mail": related[:4]}
    # A change on Friday can be more relevant than Monday's first eight meetings.
    changed = set(event.get("changed_ids", []))
    meetings = day["meetings"]
    if changed:
        visible.sort(key=lambda m: m["id"] not in changed)
        meetings = sorted(meetings, key=lambda m: m["id"] not in changed)
        context["changes_visible"] = [m["id"] for m in visible[:6] + meetings[:8] if m["id"] in changed]
    context["mail"] = [dict(m, text=m["text"][:500]) for m in visible[:6]]
    context["meetings"] = [dict(m, notes=m["notes"][:300], attendees=m["attendees"][:8]) for m in meetings[:8]]
    context["mail_truncated"] |= len(visible) > 6
    context["meetings_truncated"] |= len(day["meetings"]) > 8
    return context
