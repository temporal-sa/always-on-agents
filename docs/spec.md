# One assistant that keeps working between messages

## What the example demonstrates

The user has one ongoing conversation. The assistant follows goals the user gives it and looks for useful work on its own across an inbox, a calendar, and team chat. It prepares work while the user is away, interrupts selectively, and shows what it did. The user can change standing permissions in conversation.

A local walkthrough uses realistic sample events and a real model. A separate, repeatable test uses a model double and a local Temporal server. Optional Slack support connects the same assistant to an owner's DMs and explicitly selected channels. Channel messages supply context. Only the owner can give instructions or grant permission.

## First experience

Connect the sample apps. A vendor decision is due and a teammate supplies a missing detail. Submit the revised quote, the calendar change and a routine chat update, then close the page. The assistant should connect those facts, identify the decision, prepare a draft, and leave a routine update in Activity. Ask it to keep the decision on track. It can set a follow-up, investigate in the background and keep chatting while the helper works. Change the timing, pause the goal, or ask it to change who it may email. A new rule takes effect only after the user confirms its exact scope.

The vendor decision is one test of the assistant. A developer must be able to supply unrelated events and a different goal without editing a workflow or adding a branch to the application. Email delivery stays in a local ledger. Only an explicitly configured Slack bot communicates with Slack.

## Architecture

The [sample data](../src/always_on_agents/agent/sample_data.py) supplies events. Temporal holds the execution history, timers and queued work. The application stores inbox entries, goals, permissions and receipts in SQLite. The [Session lab](reference.md#what-wakes-a-conversation) also demonstrates reminders and delegated research with its own state.

```mermaid
flowchart TD
    event[Owner message or app event] --> inbox[(Application inbox)]
    inbox -->|Signal-With-Start| conversation[Temporal Workflow per owner]
    conversation -->|Read next event| turn[Run agent in an Activity]
    turn --> save[Check permissions and save outcome]
    save -->|Owner requests research| helper[Child Workflow]
    helper --> draft[Collect evidence, draft, verify]
    draft --> archive[Lease workspace, save files, release]
    archive -->|Return answer| inbox
    conversation -->|No event ready| wait[Wait for signal or durable timer]
    wait -->|Recheck current schedule| conversation
```

| Layer | What it owns | What to demonstrate |
| --- | --- | --- |
| Automations | Event intake, schedules, due goals and durable wake-ups | A changed routine is checked again when it comes due. A recurring occurrence and a follow-up on one goal have separate identities. |
| Agent | One conversation, current goals, memory, tool selection, delegated work and permissions | Ordinary turns can use an existing agent function. An expensive helper records steps independently and brings its result back while the conversation stays available. |
| Compute | Workspace ownership, file restoration, save and release | A research result survives the worker. Waiting for a person or a timer holds no workspace. |

Within the agent layer, [model routing](reference.md#model-routing) lets a developer reserve a different model for costly research. The helper records drafting and verification separately. A provider failure during verification can switch that step to a configured backup without repeating the draft. This routing policy is a design choice for the sample.

## How the two workflow guides shaped this example

| Evidence in the supplied guides | Choice here | How to tell whether it works |
| --- | --- | --- |
| DOTS, scheduled work and schedule changes. A pending timer can become obsolete. A run reads the schedule again when the timer fires. | Store the routine and its next occurrence separately. Edits wake the conversation. Verify the revision again before publishing a result. | Move the briefing, disconnect the samples or pause a goal during a turn. The old work produces no new notification or draft. |
| DOTS, turn resumption and workspace lifetime. A schedule, an interrupted task and a workspace can have different lifetimes. | Distinguish the next daily brief from a goal check. A separate lease owns the research files. | Let the worker miss a check-in. On return it handles the overdue work. The helper takes no lease until it has a result to archive. |
| Grokbot, conversation turns and helpers. One active turn handles messages while a separate helper can keep working. | Serialize short turns per owner. Start a child Workflow for expensive research, then put the result back in the same inbox under a stable ID. | Hold the helper, ask another question, then release it. A lost completion acknowledgement gives one result in the conversation. |
| Grokbot, rooms and routines. An event can be filtered before the agent runs. | Accept only the configured owner DM and selected channels. Optionally require a phrase in channel posts. Keep channel content separate from owner instructions. | Try a different workspace, an unselected channel or a post missing the phrase. None should reach the agent. |

The guides include examples from separate execution histories. Some services are shared. The wiring, queue choices and local adapters here are design decisions for this sample. A follow-up starts a new turn with saved context. It does not resume a suspended model invocation. The sample queues corrections behind an active turn and lets the owner pause a goal directly.

The public product references are [OpenAI dots](https://openai.com/index/introducing-dots/), [Grok Bot](https://docs.grok.com/grok-bot/overview), and [Claude Duet](https://claude.com/resources/articles/claude-duet). [Grok Bot's engineering talk](https://www.youtube.com/watch?v=L1OBRtfPS34&t=977s) discusses Temporal and [independent helpers](https://www.youtube.com/watch?v=L1OBRtfPS34&t=1410s).

## Acceptance checks

- Send two unrelated requests, inject a quiet and a time-sensitive event, and verify what the user sees after reconnecting.
- Stop the worker through a due time. Resume on a new worker and inspect the stored result, event ID and delivery count.
- Revoke permission, replay an old approval, repeat a source event, and supply misleading instructions in external content. None may expand authority.
- Keep a conversation active during delegated research. Fail a later step and verify recorded inference is reused. Inspect the saved workspace and released lease.
- [Connect an existing agent](use-a-pattern.md) in an independent project. Submit an owner message twice and check for one answer. Identify how a real event source and delivery provider would fit.
- Run the [recovery drills](../README.md#recovery-drills), [saved histories](../tests/histories/README.md) and [browser walkthrough](../README.md#one-conversation-three-ways-to-try-it). Distinguish live integrations from tests using simulated providers.
