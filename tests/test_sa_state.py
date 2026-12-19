"""Exercise workload decisions against a supplied clock and source records."""

from dataclasses import asdict
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.converter import DataConverter

from always_on_agents.sa.state import Workload

MORNING = datetime.fromisoformat("2027-01-12T09:00:00-08:00")
NOON = MORNING + timedelta(hours=3)
LATER = NOON + timedelta(hours=3)
ACCOUNT = {
    "id": "acct",
    "signed": True,
    "assigned_sa": "jordan",
    "ae": "taylor",
    "workloads": [{"id": "orders", "state": "live"}, {"id": "support", "state": "evaluating"}],
}
PEOPLE = [
    {"id": "jordan", "role": "assigned_sa", "internal": True},
    {"id": "casey", "role": "covering_sa", "internal": True},
    {"id": "lee", "role": "technical_owner", "internal": True},
    {"id": "taylor", "role": "account_executive", "internal": True},
    {"id": "ren", "role": "customer_engineer", "internal": False},
]
COMPARISON = {"id": "retry", "action": "compare_retries", "owner": "lee", "due_at": NOON.isoformat()}
TRACE = {"id": "trace", "action": "provide_trace", "owner": "ren", "due_at": MORNING.isoformat()}
MEETING = {"source": "opine", "kind": "meeting", "id": "plan", "revision": 1, "actions": [TRACE, COMPARISON]}
COVERAGE = {
    "source": "team_roster",
    "kind": "coverage",
    "id": "handoff",
    "revision": 1,
    "covering_sa": "casey",
    "until": LATER.isoformat(),
}
MAIL = {"source": "mail", "kind": "mail", "id": "letter", "revision": 1, "sender": "ren"}
ROLE_CHANGE = {
    "source": "team_roster",
    "kind": "person",
    "id": "lee",
    "revision": 1,
    "at": NOON.isoformat(),
    "role": "account_executive",
    "internal": True,
}


@pytest.fixture
def state():
    readers = ["jordan", "casey"]
    approvals = {who: {"task_reminder": True, "ae_request": True} for who in readers}
    return Workload(ACCOUNT, "support", PEOPLE.copy(), readers, rules=approvals)


def test_reader_access_alone_grants_no_outreach_authority():
    book = Workload(ACCOUNT, "support", PEOPLE, ["jordan", "casey"])
    book.apply(MEETING | {"actions": [COMPARISON]})
    book.apply(MAIL | {"commercial": True})
    assert book.brief("jordan", MORNING)["rules"] == {"task_reminder": False, "ae_request": False}
    assert [d["held"] for d in book.decisions(NOON)] == [True, True]
    book.set_rule("jordan", "task_reminder", True, MORNING)
    assert [d["held"] for d in book.decisions(NOON)] == [True, False]
    book.apply(COVERAGE)
    assert [d["held"] for d in book.decisions(NOON)] == [True, True]


def test_signed_account_and_workload_boundaries(state):
    with pytest.raises(ValueError, match="signed"):
        Workload(ACCOUNT | {"signed": False}, "support", PEOPLE, ["jordan"])
    with pytest.raises(ValueError, match="workload"):
        Workload(ACCOUNT, "missing", PEOPLE, ["jordan"])
    assert not state.apply(MEETING | {"account_id": "other"})
    assert not state.apply(MEETING | {"workload_id": "orders"})
    assert not state.actions
    with pytest.raises(ValueError, match="access"):
        state.brief("lee", MORNING)


def test_handoff_rechecks_current_evidence_before_due_reminders(state):
    assert state.apply(MEETING)
    assert not state.apply(MEETING)
    assert not state.apply(MEETING | {"actions": []})
    assert state.apply(COVERAGE)
    state.apply(MAIL | {"fulfills": "trace", "verified_received": True})
    brief = state.brief("casey", MORNING)
    assert brief["current_sa"] == "casey"
    assert [a["owner"] for a in brief["actions"]] == ["ren", "lee"]
    assert state.actions["trace"]["state"] == "fulfilled"
    assert state.actions["trace"]["evidence"] == "mail/letter"
    assert not state.decisions(MORNING)
    assert state.due(MORNING) == NOON.astimezone(UTC).isoformat()
    (reminder,) = state.decisions(NOON)
    assert reminder["kind"] == "task_reminder" and reminder["recipient"] == "lee" and not reminder["held"]
    assert state.due(NOON) == LATER.astimezone(UTC).isoformat()
    assert state.current_sa(LATER) == "jordan"
    assert state.decisions(LATER) == [reminder]
    assert not state.due(LATER)


def test_changed_opine_deadline_replaces_old_timer_without_reopening_a_completed_action(state):
    state.apply(MEETING)
    state.apply(MAIL | {"fulfills": "trace", "verified_received": True})
    state.apply(MEETING | {"revision": 2, "actions": [TRACE, COMPARISON | {"due_at": LATER.isoformat()}]})
    assert not state.apply(MEETING)
    assert not state.decisions(NOON)
    assert state.due(NOON) == LATER.astimezone(UTC).isoformat()
    (decision,) = state.decisions(LATER)
    assert decision["recipient"] == "lee"
    state.apply(MEETING | {"id": "followup", "actions": [{"id": "retry", "owner": "lee"}]})
    assert state.decisions(LATER) == [decision]


def test_new_agreement_with_same_revision_and_deadline_gets_its_own_reminder(state):
    state.apply(MEETING | {"actions": [COMPARISON]})
    original = state.decisions(NOON)[0]
    state.apply(MEETING | {"id": "next", "actions": [COMPARISON | {"action": "measure_cost"}]})
    (updated,) = state.decisions(NOON)
    assert updated["key"] != original["key"]
    assert updated["source"] == "opine/next"


def test_hold_conflicting_evidence_without_overwriting_opine(state):
    state.apply(MEETING | {"actions": [COMPARISON]})
    state.apply(MAIL | {"at": MORNING.isoformat(), "actions": [{"id": "retry", "due_at": LATER.isoformat()}]})
    (change,) = state.brief("jordan", MORNING)["proposals"]
    assert change["source"] == "mail/letter" and change["at"] == MORNING.isoformat()
    assert change["current"] == {"due_at": NOON.isoformat()}
    assert change["proposed"] == {"due_at": LATER.isoformat()}
    assert state.actions["retry"]["due_at"] == NOON.isoformat()
    assert state.decisions(NOON)[0]["held"]
    state.apply(MEETING | {"revision": 2, "actions": [COMPARISON]})
    assert not state.decisions(NOON)[0]["held"]


@pytest.mark.parametrize("owner", ["unknown", "ren", ""])
def test_external_or_unverified_owner_never_receives_an_automatic_nudge(state, owner):
    state.apply(MEETING | {"actions": [COMPARISON | {"owner": owner}]})
    assert state.decisions(NOON)[0]["held"]


def test_ambiguous_receipt_and_missing_owner_or_date_are_reviewed(state):
    state.apply(MEETING | {"actions": [TRACE, {"id": "question", "action": "confirm_scope"}]})
    state.apply(MAIL | {"fulfills": "trace", "sender": "other", "verified_received": True})
    assert state.actions["trace"]["state"] == "open"
    assert set(state.proposals) == {"trace", "question"}
    assert not state.due(MORNING)
    state.apply(MAIL | {"revision": 2, "fulfills": "trace", "verified_received": True})
    assert set(state.proposals) == {"question"}
    assert not state.decisions(LATER)


def test_alert_and_ae_authority_are_independent(state):
    state.apply(MAIL | {"commercial": True})
    (request,) = state.decisions(MORNING)
    assert request["kind"] == "ae_request" and request["recipient"] == "taylor" and not request["held"]
    state.apply(MAIL | {"revision": 2, "time_sensitive": True, "relationship_risk": True})
    state.apply({"source": "salesforce", "id": "acct", "revision": 1, "kind": "account", "ae": "ren"})
    alert, request = state.decisions(MORNING)
    assert alert["recipient"] == "jordan" and not alert["held"]
    assert request["held"]


def test_earlier_meeting_wakes_sa_without_changing_commitment(state):
    state.apply(MEETING | {"actions": [COMPARISON]})
    calendar = {"source": "calendar", "kind": "calendar", "id": "review", "revision": 1}
    state.apply(calendar | {"starts_at": (MORNING + timedelta(days=3)).isoformat()})
    state.apply(calendar | {"revision": 2, "starts_at": LATER.isoformat()})
    state.apply(COVERAGE)
    (alert,) = state.decisions(MORNING)
    assert alert["recipient"] == "casey" and alert["kind"] == "sa_alert"
    assert state.actions["retry"]["due_at"] == NOON.isoformat()
    state.apply(calendar | {"revision": 3, "starts_at": LATER.isoformat()})
    assert state.decisions(MORNING) == [alert]
    state.apply(calendar | {"revision": 4, "starts_at": (LATER + timedelta(days=1)).isoformat()})
    assert not state.decisions(MORNING)


def test_handoff_neither_grants_access_nor_transfers_personal_authority(state):
    state.apply(MAIL | {"commercial": True})
    state.set_rule("jordan", "ae_request", False, MORNING)
    assert state.decisions(MORNING)[0]["held"]
    with pytest.raises(ValueError):
        state.set_rule("jordan", "customer", True, MORNING)
    assert not state.apply(COVERAGE | {"source": "mail"})
    state.apply(COVERAGE)
    assert not state.decisions(MORNING)[0]["held"]
    with pytest.raises(ValueError):
        state.set_rule("jordan", "ae_request", True, MORNING)
    access = {"source": "team_roster", "id": "acl", "kind": "access", "readers": ["jordan"], "revision": 1}
    assert not state.apply(access | {"source": "mail"})
    state.apply(access)
    assert not state.current_sa(MORNING) and state.decisions(MORNING)[0]["held"]
    with pytest.raises(ValueError):
        state.brief("casey", MORNING)
    state.apply(access | {"revision": 2, "readers": ["jordan", "casey"]})
    assert state.decisions(MORNING)[0]["held"]
    assert state.decisions(LATER)[0]["held"]


def test_future_handoff_and_late_access_change_do_not_expose_the_brief(state):
    state.apply(COVERAGE | {"at": NOON.isoformat()})
    assert state.current_sa(MORNING) == "jordan"
    assert state.due(MORNING) == NOON.astimezone(UTC).isoformat()
    assert state.current_sa(NOON) == "casey"
    access = {"kind": "access", "revision": 1, "source": "team_roster"}
    state.apply(access | {"id": "new", "at": NOON.isoformat(), "readers": ["jordan"]})
    assert not state.apply(access | {"id": "old", "at": MORNING.isoformat(), "readers": ["jordan", "casey"]})
    assert not state.apply(access | {"id": "undated", "readers": ["jordan", "casey"]})
    assert not state.apply(access | {"id": "invalid", "at": "noon", "readers": ["jordan", "casey"]})
    assert not state.can_read("casey")


def test_receipt_received_before_agreement_reconciles_once(state):
    state.apply(MAIL | {"at": NOON.isoformat(), "verified_received": True, "fulfills": "trace"})
    assert not state.actions and not state.decisions(NOON)
    agreement = MEETING | {"at": MORNING.isoformat(), "actions": [TRACE]}
    state.apply(agreement)
    assert state.actions["trace"]["state"] == "fulfilled"
    assert state.actions["trace"]["evidence"] == "mail/letter"
    assert not state.decisions(NOON) and not state.unmatched

    # A new agreement under the same ID needs fresh evidence.
    state.apply(
        agreement | {"revision": 2, "at": LATER.isoformat(), "actions": [TRACE | {"due_at": LATER.isoformat()}]}
    )
    state.apply(MAIL | {"at": NOON.isoformat(), "revision": 2, "verified_received": True, "fulfills": "trace"})
    assert state.actions["trace"]["state"] == "open"


def test_unmatched_receipt_older_than_the_agreement_cannot_close_it(state):
    state.apply(MAIL | {"at": MORNING.isoformat(), "verified_received": True, "fulfills": "trace"})
    state.apply(MEETING | {"at": NOON.isoformat(), "actions": [TRACE | {"due_at": LATER.isoformat()}]})
    assert state.actions["trace"]["state"] == "open"
    assert state.decisions(LATER)[0]["held"]


def test_old_opine_record_cannot_overwrite_a_revised_deadline_for_the_same_action(state):
    update = MEETING | {
        "id": "revision",
        "at": NOON.isoformat(),
        "actions": [COMPARISON | {"due_at": LATER.isoformat()}],
    }
    state.apply(update)
    # The older meeting also contains an unrelated task that still belongs in the brief.
    state.apply(MEETING | {"at": MORNING.isoformat()})
    assert state.actions["retry"]["due_at"] == LATER.isoformat()
    assert state.actions["retry"]["agreement"] == "opine/revision"
    assert state.actions["trace"]["owner"] == "ren"
    assert not any(d["recipient"] == "lee" for d in state.decisions(NOON))


def test_role_and_owner_changes_pause_internal_reminders(state):
    state.apply(MEETING | {"actions": [COMPARISON]})
    assert not state.decisions(NOON)[0]["held"]
    assert state.apply(ROLE_CHANGE)
    assert not state.apply(ROLE_CHANGE)
    previous = ROLE_CHANGE | {"role": "technical_owner", "revision": 2}
    assert not state.apply(previous | {"at": MORNING.isoformat()})
    assert not state.apply(previous | {"at": ""})
    assert state.decisions(NOON)[0]["held"]
    state.apply(MEETING | {"revision": 2, "actions": [COMPARISON | {"owner": "casey"}]})
    (reminder,) = state.decisions(NOON)
    assert reminder["held"] and reminder["recipient"] == "casey"
    assert state.proposals["retry"]["current"] == {"owner": "lee"}


def test_role_changes_require_one_known_identity_and_trusted_roster(state):
    assert not state.apply(ROLE_CHANGE | {"source": "mail"})
    assert not state.apply(ROLE_CHANGE | {"id": "unknown"})
    assert not state.apply(ROLE_CHANGE | {"internal": "true"})
    assert not state.apply(ROLE_CHANGE | {"role": ["technical_owner", "account_executive"]})
    state.people.append(PEOPLE[2].copy())
    assert not state.apply(ROLE_CHANGE)
    state.apply(MEETING | {"actions": [COMPARISON]})
    assert state.decisions(NOON)[0]["held"]


def test_each_person_has_independent_roster_updates_and_lost_authority_stays_revoked(state):
    assert state.apply(ROLE_CHANGE)
    departed = ROLE_CHANGE | {"id": "jordan", "internal": False, "at": MORNING.isoformat()}
    assert state.apply(departed)
    assert not state.current_sa(NOON)
    assert not state.can_read("jordan")
    assert state.apply(ROLE_CHANGE | {"id": "jordan", "role": "assigned_sa", "revision": 2})
    assert state.current_sa(NOON) == "jordan"
    assert not any(state.brief("jordan", NOON)["rules"].values())


def test_verified_answers_can_be_reopened_without_changing_workload_adoption(state):
    question = {"id": "cost", "question": "Which steps repeat?", "owner": "lee"}
    state.apply(MEETING | {"questions": [question]})
    state.apply(MAIL | {"questions": [{"id": "cost", "answer": "No steps."}]})
    assert state.questions["cost"]["state"] == "open"
    state.apply(MAIL | {"revision": 2, "questions": [{"id": "cost", "answer": "The turn.", "verified": True}]})
    assert state.questions["cost"]["state"] == "answered"
    state.apply(MAIL | {"revision": 3, "questions": [{"id": "cost", "contradicts": True}]})
    assert state.questions["cost"]["state"] == "open"
    assert state.questions["cost"]["question"] == question["question"]
    claim = {"kind": "milestone", "id": "choice", "revision": 1, "state": "committed", "verified": True}
    assert not state.apply(claim | {"source": "mail"})
    assert not state.apply(claim | {"source": "opine", "verified": False})
    assert state.account["workloads"][1]["state"] == "evaluating"
    assert state.apply(claim | {"source": "opine"})
    assert [w["state"] for w in state.account["workloads"]] == ["live", "committed"]


async def test_temporal_round_trip_preserves_decisions_and_individual_permissions(state):
    state.apply(COVERAGE)
    state.apply(MEETING)
    state.apply(MAIL | {"commercial": True})
    state.set_rule("casey", "task_reminder", False, MORNING)
    converter = DataConverter.default
    (restored,) = await converter.decode(await converter.encode([state]), [Workload])
    assert asdict(restored) == asdict(state)
    assert restored.decisions(NOON) == state.decisions(NOON)
    assert restored.brief("casey", NOON)["rules"] == {"task_reminder": False, "ae_request": True}
