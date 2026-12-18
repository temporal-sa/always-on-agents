"""Sample inbox, calendar, team chat, documents and web results."""

from __future__ import annotations

DOCUMENTS = [
    {
        "id": "doc-hiring",
        "kind": "decision",
        "title": "Approve the Q1 hiring plan",
        "body": "Finance needs a yes or no on four new platform roles by Friday.",
    },
    {
        "id": "doc-vendor",
        "kind": "decision",
        "title": "Pick a warehouse migration vendor",
        "body": "Two bids remain. Procurement asks for a choice before the contract window closes on the 30th.",
    },
    {
        "id": "doc-launch",
        "kind": "update",
        "title": "Launch metrics",
        "body": "Weekly active teams rose 8% after the onboarding redesign; activation is flat.",
    },
    {
        "id": "doc-incident",
        "kind": "update",
        "title": "Incident review",
        "body": "Tuesday's 40-minute API outage traced to an expired certificate; rotation is now automated.",
    },
]


def research_sources(question: str) -> list[dict[str, str]]:
    return [
        {
            "title": "Analyst note",
            "snippet": f"Two competitors cut entry-tier prices about 10% this week ({question[:40]}...).",
        },
        {
            "title": "Public pricing pages",
            "snippet": "Enterprise tiers were unchanged across the three largest vendors.",
        },
    ]


# The connected inbox, calendar and chat start with these facts. Only the
# source events are fixtures. The agent decides what, if anything, to do.
CONNECTED_APPS = [
    {
        "source": "mail",
        "sender": "Maya Chen <maya@example.com>",
        "text": "Procurement needs a warehouse migration vendor by Friday at noon. Northstar is $42k with weekend support. Juniper is $38k, support weekdays only. Can you send me a recommendation?",
    },
    {
        "source": "calendar",
        "sender": "Calendar",
        "text": "Friday at 11:00 · Warehouse migration decision with Maya and Dev. Agenda: support coverage and the $45k budget.",
    },
    {
        "source": "chat",
        "sender": "Dev · #migration",
        "text": "Operations confirmed that the cutover has to happen on a Saturday. We need someone on call that weekend.",
    },
]

SAMPLE_EVENTS = [
    {
        "id": "moved",
        "source": "calendar",
        "sender": "Calendar",
        "title": "The decision meeting moved",
        "text": "Maya moved the warehouse migration decision from Friday at 11:00 to today, 30 minutes from now. The recommendation is needed before the meeting.",
    },
    {
        "id": "quote",
        "source": "mail",
        "sender": "Maya Chen <maya@example.com>",
        "title": "A revised quote arrives",
        "text": "Juniper just offered guaranteed weekend coverage for $2k extra. The updated total is $40k. Can you revisit the recommendation before we meet?",
    },
    {
        "id": "routine",
        "source": "chat",
        "sender": "Kai · #team",
        "title": "A routine team update",
        "text": "The weekly team photos are in the shared drive. No action needed.",
    },
    {
        "id": "hiring",
        "source": "mail",
        "sender": "Finance <finance@example.com>",
        "title": "A separate deadline",
        "text": "The hiring plan for four platform roles expires in an hour. Please confirm whether you have the final headcount figures before you approve anything.",
    },
    {
        "id": "travel",
        "source": "calendar",
        "sender": "Calendar",
        "title": "Travel plans change",
        "text": "Your flight home on Wednesday now leaves at 16:20, two hours earlier. It overlaps the partner review at 16:00. The review organizer is jo@example.com.",
    },
]
