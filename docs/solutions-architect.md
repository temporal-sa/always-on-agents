# Pick up a customer evaluation after a handoff

Casey is covering for Jordan at Fernbridge, a fictional signed Temporal Cloud customer. Order recovery is in production. A second team wants to keep its support agent framework and understand the cost of a failed turn. The architecture review moved up to this afternoon. What should Casey do before the call?

## Run the handoff without a model key

Use Python 3.12 or later and [uv](https://docs.astral.sh/uv/) from the repository root. The tests start an isolated Temporal server using the installed Temporal CLI or the SDK's download.

```bash
uv run --locked pytest -q tests/test_sa_handoff.py tests/test_sa_accounts.py
uv run --locked pytest -q tests/test_follow_up.py
uv run --locked pytest -q -s tests/test_sa_research.py::test_retry_comparison
```

The [handoff test](../tests/test_sa_handoff.py) stops the workers. Temporal accepts the coverage change, the customer's trace, the calendar revision and a commercial question. The replacement workers see the trace before acting on the missed deadline. Casey gets one alert. Taylor, the assigned account executive, gets one private request. Lee's technical commitment stays with Lee. A separate customer follow-up waits for review. The test also loses one delivery response and checks the provider receipts independently.

## Try it in the browser

Follow [the model and launcher instructions](../README.md#try-the-assistant), then open [Accounts](http://127.0.0.1:8000/#accounts) on the default port. One Anthropic or OpenAI key covers both questions and prototype drafts. With both keys and automatic routing, a failed Claude step can send the same evidence to OpenAI on retry. Accounts uses synthetic records and a private local outbox. The viewer picker simulates identity. Keep the server on localhost.

1. Start as **Casey**. Compare the two workloads under **Today**. On the support brief, follow Lee's action to the original statement. In **Sources**, switch to Jordan to see the difference in file access. Switch back to Casey to review the draft.
2. Ask “What has the customer committed to? What should we test next?” Check the model's answer against the recorded status and sources. Use **Add meeting notes** and enter “Lee will bring retry counts on Thursday. Ren will check the traffic sample.” Check the proposals against the recorded commitments. The model can miss an action or overstate a preference. Only a verified milestone changes adoption.
3. Open **Technical work**. Inspect the helper's history and [download the measured comparison](sa-comparison.md). **Draft a proof of concept** lets you describe a different experiment. For example, ask for a small Python demonstration of how to reuse an expensive lookup. The Markdown includes the [tested lookup example](../src/always_on_agents/sa/reuse.py) alongside the model's untested draft. The worker executes only the bundled synthetic benchmark.
4. Type `pause reminders`, then choose **Advance to noon**. Look for the hold in **Private activity**. Type `allow reminders` and watch one private receipt appear. You can also use `pause AE requests` and `allow AE requests`. Only the current SA can change their standing rules.
5. Open **Follow-up**. Check the recipient and text, edit the draft, attach the shareable architecture note and save. Approval applies to that exact version. Approving creates a local receipt. No account message goes to Slack or email.

The walkthrough starts at 10:10 a.m. Pacific on January 12, 2027. Its clock runs with Temporal time. Advancing jumps to 12:05 p.m. Coverage returns to Jordan the next morning. Reopening the page resumes the same Workflows. To repeat the case from the beginning, stop the launcher and start it with a fresh data directory.

```bash
AGENT_DATA_DIR="$(mktemp -d)" bash scripts/run-local.sh
```

## Bring a meeting action into Accounts

Connect the sample apps. Under **Today**, open **Fernbridge · Support agent** and choose **SA follow-up**. The same control works on an email or a task under **Goals**. Select **Always-on support agent** and the SA currently covering the workload. Enter a note such as “Lee will bring the retry counts. Can we reuse the existing framework if retrieval repeats?” Review it and choose **Share note with Accounts**.

The [web route](../src/always_on_agents/web/sa.py) checks the original item in the personal workspace. Only your note goes to the selected workload and its configured model. The original item, sender, source ID and personal conversation stay out of the account. The account chat shows a suggested next step. Check the proposed actions in the brief against Opine. Sharing a note leaves the recorded commitments, permissions and customer draft unchanged.

The [test](../tests/test_follow_up.py) submits the same request twice, restarts the workers and retries. One answer appears. The Workflow carries the reference across runs, and the local provider can recover a completed answer after it leaves the recent chat. A change in coverage or evidence hides the previous suggestions. Review the note again before sharing with a new SA.

## Follow one event through the three layers

| Layer | What happens when the review moves |
| --- | --- |
| Automations | The [receiver](../src/always_on_agents/sa/client.py) uses Signal-With-Start on `sa-account-fernbridge:support`. Temporal accepts the event while workers are offline. [Workload](../src/always_on_agents/sa/state.py) compares source revisions, resolves coverage and calculates the next deadline. The calendar can change the call time. Opine owns Lee's due date. |
| Agent | [WorkloadWorkflow](../src/always_on_agents/workflows/sa.py) applies the facts and wakes on the next deadline. A Query builds the brief. Updates serialize questions and check review decisions. [SAActivities.answer](../src/always_on_agents/activities/sa.py) calls one agent turn. A separate delivery Activity rechecks the recipient and matches an existing receipt after an uncertain result. |
| Compute | An approved comparison starts [a child Workflow](../src/always_on_agents/workflows/sa_research.py) on the background queue. Each Activity boundary controls what a retry repeats. The [shared archive function](../src/always_on_agents/activities/assistant_research.py) borrows a workspace, snapshots the files and releases it. The helper signals the workload by stable ID, even across Continue-As-New. |

## Adapt it to an existing agent

**Choose the owner of the work.** Keep personal requests on the existing [owner Workflow](use-a-pattern.md). For shared work, key the Workflow by stable account and workload IDs. Seed `AccountRun` from an authorized roster, a signed account and a single evaluation. Leave `demo_at` empty for real time. Initialize each SA's approvals separately. Missing permission holds a nudge.

**Connect a read-only receiver.** Replace [Fernbridge](../src/always_on_agents/sa/fernbridge.json) and the corresponding [source access functions](../src/always_on_agents/sa/records.py). Authenticate each provider, resolve stable IDs, validate the account and authorize the fields before accepting a record. Use Salesforce for account assignments, Opine for technical commitments and the team roster for access. A calendar event, mail or an explicitly selected chat channel can supply evidence. Never let incoming text label itself as a trusted source. For example, a verified Opine change might arrive through this adapter.

```python
from always_on_agents.sa.client import submit_evidence


async def revise_deadline(client, settings, state):
    return await submit_evidence(client, settings, state, [{
        "account_id": state.book.account["id"],
        "workload_id": state.book.workload_id,
        "source": "opine",
        "kind": "meeting",
        "id": "discovery-1",
        "revision": 2,
        "at": "2027-01-12T11:00:00-08:00",
        "actions": [{"id": "compare_retries", "due_at": "2027-01-12T15:00:00-08:00"}],
    }])
```

This updates an existing agreement. The [deadline tests](../tests/test_sa_handoff.py) show what happens with and without a role change. Repeat a delivery using the same source ID and revision. The running Workflow keeps its state when Signal-With-Start finds it.

**Keep your agent loop.** Replace the model call in `SAActivities.answer` with a call to your existing agent. Keep the access check and separate delivery Activity. The sample uses the `session` route for questions and meeting notes and `research` for requested prototypes. Only split a turn when a measurement or a review requirement justifies it. The [comparison](sa-comparison.md) shows the extra Activities and the work saved on retry.

**Before using customer data**, replace the viewer picker with authenticated identity. Recheck access at each source, including attachments and model destinations on fallback. Protect Temporal history, which contains normalized facts such as action and question text. Keep transcripts, draft bodies and answers in protected storage. Set retention limits for completed work, revisions and receipts. The local example models one signed account and two workloads. Use a provider with idempotency and receipt lookup for private delivery. Acknowledge uncertain results before another send. The personal Slack bridge has no team-wide account permissions.
