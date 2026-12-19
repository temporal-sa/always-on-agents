# One assistant that keeps working between messages

## What the example demonstrates

The user has one ongoing conversation. The assistant follows goals the user gives it and looks for useful work on its own across an inbox, a calendar, and team chat. It prepares work while the user is away, interrupts selectively, and shows what it did. The user can change standing permissions in conversation.

A local walkthrough uses realistic sample events and a real model. A separate, repeatable test uses a model double and a local Temporal server. Optional Slack support connects the same assistant to an owner's DMs and explicitly selected channels. Channel messages supply context. Only the owner can give instructions or grant permission.

The [Solutions Architect example](solutions-architect.md) uses the same three layers for a signed customer's workloads. Each workload has a stable Workflow ID so a coverage change preserves its deadlines. A new SA brings their own permissions. The example separates evidence of a meeting action, a decision to build and a production deployment.

## First experience

Connect the sample apps. A vendor decision is due and a teammate supplies a missing detail. Submit the revised quote, the calendar change and a routine chat update, then close the page. The assistant should connect those facts, identify the decision, prepare a draft, and leave a routine update in Activity. Ask it to keep the decision on track. It can set a follow-up, investigate in the background and keep chatting while the helper works. Change the timing, pause the goal, or ask it to change who it may email. A new rule takes effect only after the user confirms its exact scope.

The vendor decision is one test of the assistant. A developer must be able to supply unrelated events and a different goal without editing a workflow or adding a branch to the application. Email delivery stays in a local ledger. Only an explicitly configured Slack bot communicates with Slack.

## Personal work and account coverage

The owner can search mail, mark it read, archive it locally, edit a draft and review its exact recipient and text. A stale approval must fail after an edit. The calendar identifies overlaps and suggests open times. Meeting prep uses the selected invitation, mail from its attendees and tasks linked to that meeting. A task created in Today shares its timer and status with the goal the owner sees in conversation. Changing the task while a check is running invalidates that result.

The optional [Google adapter](google.md) reads an owner's Gmail inbox and primary calendar. Credentials stay with the connector. The local snapshot supplies evidence to the worker. The Workflow retains the pending work, decisions and timer. Drafts and delivery receipts remain local.

The owner may share a reviewed note from an email, meeting or task with the [covering SA](solutions-architect.md#bring-a-meeting-action-into-accounts). The note can suggest a change. It cannot grant a permission, send a message or change the authoritative account or technical record.

## Architecture

Follow one calendar change. The adapter gives it a stable ID and signals the owner's Workflow. Temporal accepts the message even if the worker is down. When the worker returns, the Workflow runs the agent, checks the proposed action against current permissions, and records the result. The next message can start before an independent research job finishes.

```mermaid
flowchart TD
    event[Owner message or app event] -->|Update or Signal| conversation[Temporal Workflow per owner]
    conversation -->|Next accepted event| turn[Run agent in an Activity]
    turn -->|Proposal| policy[Check current permissions in the Workflow]
    policy --> save[Activity publishes the turn and authorized local effects]
    save --> records[(Transcript and receipts)]
    save -->|Owner requested research| helper[Child Workflow]
    helper --> draft[Collect evidence, draft, verify]
    draft --> archive[Lease workspace, save files, release]
    archive -->|Signal the answer| conversation
    conversation -->|No event ready| wait[Wait for signal or durable timer]
    wait -->|Recheck current schedule| conversation
```

| Layer | What it owns | What to demonstrate |
| --- | --- | --- |
| Automations | Event intake, schedules, due goals and durable wake-ups | A changed routine is checked again when it comes due. A recurring occurrence and a follow-up on one goal have separate identities. |
| Agent | One conversation, current goals, memory, tool selection, delegated work and permissions | Ordinary turns can use an existing agent function. An expensive helper records steps independently and brings its result back while the conversation stays available. |
| Compute | Workspace ownership, file restoration, save and release | A research result survives the worker. Waiting for a person or a timer holds no workspace. |

The [Workflow](../src/always_on_agents/workflows/assistant.py) carries accepted work, goals, preferences, standing rules, expiring reviews and recent event IDs into the next run. Its [decision code](../src/always_on_agents/agent/assistant_state.py) takes time as an argument so it can replay the same choice on another machine. The [transcript](../src/always_on_agents/transcript.py) stores completed turns and the exact result of each review. The browser combines a Workflow Query with these records. Closing the tab has no effect on pending work.

## How the three references shaped the architecture

| Evidence in the supplied guides | Choice here | How to tell whether it works |
| --- | --- | --- |
| The Durable Execution behind always-on agents. Temporal can accept work now, retain a wait and dispatch work when due. | Use a Signal for asynchronous intake and an Update when the caller needs a decision. Use a delayed Standalone Activity for a one-off reminder in the Session lab. | Stop workers and send duplicate events. Inspect the Signals in Temporal before any transcript entry exists. Start a worker and verify one result. |
| The article separates scheduled checks, delivery, memory publication and workspace ownership. | Use separate Temporal Schedules for portfolio checks and reports. Deliver urgent alerts independently. Publish a saved memory proposal in its own Activity. | Fail delivery or publication after inference. Inspect the [recovery drills](reference.md#recovery-drills) to confirm which step repeats. |
| The article gives a choice of recovery boundaries. | Call an existing agent in one Activity. Give an expensive helper separate evidence, draft, verification and archive steps. | Fail verification. [Model routing](reference.md#model-routing) can switch the failed call to a backup on retry. The completed draft is reused. |
| DOTS, scheduled work and schedule changes. A pending timer can become obsolete. A run reads the schedule again when the timer fires. | Store the routine and its next occurrence separately. Edits wake the conversation. Verify the revision again before publishing a result. | Move the briefing, disconnect the samples or pause a goal during a turn. The old work produces no new notification or draft. |
| DOTS, turn resumption and workspace lifetime. A schedule, an interrupted task and a workspace can have different lifetimes. | Distinguish the next daily brief from a goal check. A separate lease owns the research files. | Let the worker miss a check-in. On return it handles the overdue work. The helper takes no lease until it has a result to archive. |
| Grokbot, conversation turns and helpers. The owner can interrupt a direct request. A separate helper can keep working. | Serialize short turns per owner. Bind Stop to one active owner message. Start a child Workflow for expensive research, then signal the result under a stable ID. | Stop a turn, send a correction and verify the old proposal has no effect. Hold a helper, ask another question, then release it. A lost completion acknowledgement gives one result in the conversation. |
| Grokbot, rooms and routines. An event can be filtered before the agent runs. | Accept only the configured owner DM and selected channels. Optionally require a phrase in channel posts. Keep channel content separate from owner instructions. | Try a different workspace, an unselected channel or a post missing the phrase. None should reach the agent. |

The guides describe separate production histories. The article also shows an experimental Agent Kit pattern for keeping messages and pending approvals with a session. This repository combines those ideas in one Python example. The [article map](reference.md#article-to-code) points to each implementation.

## Where the example makes its own choices

- One Workflow per owner holds the editable morning routine and goal checks. A single timer follows the earliest deadline. A follow-up reads current context and starts a fresh turn. Independent recurring jobs use Temporal Schedules.
- The agent SDK and provider routing stay inside Activities. A transient outage is recorded in a Temporal heartbeat. The operation log helps the reader inspect model use. The router works without that log.
- Local files simulate compute and object storage. SQLite stands in for application data and the email provider, so the local outbox and the reviewed draft can commit together. For a real provider, use a separate idempotent delivery Activity or reconcile an uncertain outcome. See [connect real tools](use-a-pattern.md#connect-real-tools).
- The optional [Slack adapter](slack.md) retains unforwarded Socket Mode envelopes and DM receipts locally. This lets it acknowledge Slack during a Temporal connection outage. A Temporal Signal transfers responsibility for the message to the conversation.

The public product references are [OpenAI dots](https://openai.com/index/introducing-dots/), [Grok Bot](https://docs.grok.com/grok-bot/overview), and [Claude Duet](https://claude.com/resources/articles/claude-duet). [Grok Bot's engineering talk](https://www.youtube.com/watch?v=L1OBRtfPS34&t=977s) discusses Temporal and [independent helpers](https://www.youtube.com/watch?v=L1OBRtfPS34&t=1410s).

## Acceptance checks

- Send two unrelated requests, inject a quiet and a time-sensitive event, and verify what the user sees after reconnecting.
- Stop the worker through a due time. Resume on a new worker and inspect the stored result, event ID and delivery count.
- Revoke permission, replay an old approval, repeat a source event, and supply misleading instructions in external content. None may expand authority.
- Keep a conversation active during delegated research. Fail a later step and verify recorded inference is reused. Inspect the saved workspace and released lease.
- [Connect an existing agent](use-a-pattern.md) in an independent project. Submit an owner message twice and check for one answer. Identify how a real event source and delivery provider would fit.
- Run the [recovery drills](../README.md#recovery-drills), [saved histories](../tests/histories/README.md) and [browser walkthrough](../README.md#one-conversation-three-ways-to-try-it). Distinguish live integrations from tests using simulated providers.
