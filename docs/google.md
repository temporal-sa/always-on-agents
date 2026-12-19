# Read Gmail and Google Calendar

Use a dedicated Google test account with sample messages and meetings. This optional [connector](../src/always_on_agents/google_sync.py) reads the inbox and primary calendar. Your edits, drafts and approvals stay in the local app. It cannot send mail, change Gmail labels or edit a meeting.

**Keep the demo on localhost.** Anyone who can open it can select the owner and see their data. The assistant can use synced content in later turns, even after the connector stops. This can share data with your [configured models and backups](reference.md#model-routing). Replies and decisions can enter Temporal history and the local transcript. A connected Slack bridge can send the owner a real DM. Use data you have permission to share with those services.

[Background research](../src/always_on_agents/activities/assistant_research.py) excludes the Google snapshot from its evidence. If a question or earlier message quotes a private detail, that detail can still appear in Temporal history and the research workspace’s `sources.json`.

## Connect a test account

1. Start the [local assistant](../README.md#try-the-assistant). Choose a fresh owner so old conversations and sample updates stay separate. The commands below use `alice`.
2. In one Google Cloud project, enable the [Gmail API](https://developers.google.com/workspace/gmail/api/quickstart/python) and [Calendar API](https://developers.google.com/workspace/calendar/api/quickstart/python). Configure the consent screen and add your test user if needed. Create a dedicated [Desktop app OAuth client](https://developers.google.com/identity/protocols/oauth2/native-app). Download its JSON file outside the repo.
3. Open another terminal in the repo root. Use the [same data directory and Temporal connection](../README.md#recovery-drills) as the launcher. Replace the example path with your downloaded file.

```bash
export AGENT_DATA_DIR=.data TEMPORAL_ADDRESS=127.0.0.1:7233 TEMPORAL_NAMESPACE=default
export TEMPORAL_PROFILE= TEMPORAL_TLS=false TEMPORAL_API_KEY=
uv run --locked --extra google agent-google --user alice --client-secret "$HOME/Downloads/desktop-client.json"
```

4. Sign in through the browser and grant `gmail.readonly` and `calendar.events.owned.readonly`. These grants allow broader reads than the connector uses. Check the counts in the terminal, then open **Today** in the assistant to find your messages and meetings. The first sync creates a baseline without waking the model.
5. For automatic updates, leave one watcher running per owner. Press Ctrl-C to stop. Omit `--watch` for a single refresh.

```bash
uv run --locked --extra google agent-google --user alice --watch
```

The Google and Slack connectors can run together in separate terminals. Each uses its own optional dependency. The standard [launcher](../scripts/run-local.sh) and [`uv run`](https://docs.astral.sh/uv/concepts/projects/sync/#handling-of-extraneous-packages) commands preserve both.

Each refresh replaces the previous snapshot. The watcher waits five minutes between refreshes. When unread mail appears or the upcoming calendar changes, the connector sends one Signal with a short summary and opaque references to changed items to `assistant-alice`. The worker reads the latest snapshot when it runs the turn. Add `--quiet` to refresh without signaling. This also drops any unconfirmed notification still on disk. Previously accepted Signals and scheduled work can still run.

## What the assistant can see

- Up to 20 [inbox messages](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages/list). Local read and archive choices apply to the 500 most recently marked items. The app keeps the sender, subject, time, unread flag and [Gmail snippet](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages). Check the original thread and attachments before relying on a draft.
- Up to 50 [primary calendar events](https://developers.google.com/workspace/calendar/api/v3/reference/events/list) across seven days, including recurring instances. The app skips cancellations and declined invitations. It keeps up to 20 attendee addresses and 1,000 description characters per event. The first sync uses the primary calendar's time zone for working hours until you set a briefing time zone. Suggestions reflect only the last sync. Check Google Calendar before making a commitment.
- A failed fetch leaves the last complete snapshot in place. Changes that come and go between polls can be missed. If a Signal loses its acknowledgement, the connector resends the same event ID before its next refresh. An outage can leave the snapshot stale until Temporal accepts the Signal. Temporal can accept it while the worker is offline. The conversation deduplicates that ID.

## Disconnect

Stop the watcher. Use the original owner and data directory.

```bash
uv run --locked --extra google agent-google --user alice --disconnect
```

This removes the owner's snapshot under `$AGENT_DATA_DIR/google/` and the matching token under `~/.config/always-on-agents/google/`. The files use owner-only permissions. Remove the app from [your Google Account connections](https://myaccount.google.com/connections) to revoke access. The original client JSON, existing conversation history, research files, tasks, drafts and any account follow-ups you shared remain. If a morning brief is enabled, stop it before disconnecting to avoid switching back to sample inputs. Use a fresh owner for a different Google account.

To test the adapter without a Google account, run the [adapter tests](../tests/test_google_sync.py). They simulate the Google APIs and use a local Temporal server to replay the recovery case.

```bash
uv run --locked --extra google pytest -q tests/test_google_sync.py
```
