# Use the same assistant from Slack

Send the bot a direct message, then open [the assistant](http://127.0.0.1:8000/#home) on the computer running the sample. Select the same local user to see the request and its result. You can also let the assistant watch a few channels for changes worth flagging.

**Connecting Slack opts this user into real messages.** The bridge sends final replies marked for notification to the configured owner's DM, including replies to work started on the web. Those replies can summarize private information. Review requests and task failures send only a short notice and a local link. Review the proposed action in the browser. Keep the unauthenticated web app on localhost.

## Connect one workspace

1. [Create a Slack app](https://api.slack.com/apps) in a workspace where you have permission to test. Follow [Slack's Socket Mode setup](https://docs.slack.dev/tools/python-slack-sdk/socket-mode/). Generate an app-level token with `connections:write`, enable Socket Mode, and allow users to send messages from the Messages tab under App Home. The connection is outbound. No public web server is needed.
2. In **OAuth & Permissions**, add the bot scopes `im:history`, `im:write` and `chat:write`. In **Event Subscriptions**, enable events and subscribe the bot to [`message.im`](https://docs.slack.dev/reference/events/message.im/). The bot [opens the owner's DM](https://docs.slack.dev/reference/methods/conversations.open/) and [posts there](https://docs.slack.dev/reference/methods/chat.postMessage/).
3. Optionally add [`message.channels`](https://docs.slack.dev/reference/events/message.channels/) with `channels:history` for public channels or [`message.groups`](https://docs.slack.dev/reference/events/message.groups/) with `groups:history` for private ones. Install or reinstall the app after changing scopes. Invite the bot only to the channels you intend to monitor.
4. Set these variables in the bridge's environment. Use the bot token from **OAuth & Permissions** and the app-level token from step 1. Keep both private. Copy your member ID from your Slack profile. The workspace ID is the `T…` part of a Slack web URL. Get each channel ID from its details.

```dotenv
SLACK_APP_TOKEN=xapp-…
SLACK_BOT_TOKEN=xoxb-…
SLACK_TEAM_ID=T01234567
SLACK_OWNER_ID=U01234567
SLACK_CHANNEL_IDS=
SLACK_WATCH_PHRASE=
```

Leave `SLACK_CHANNEL_IDS` empty for DMs only. To watch specific channels, supply their IDs separated by commas, for example `C01234567,C07654321`. To reduce noise, set `SLACK_WATCH_PHRASE` to a phrase such as `decision needed`. The bridge checks for that text, ignoring case, before storing a channel post or invoking the model. Leave it empty to consider every eligible post in the selected channels. Owner DMs bypass the phrase filter. Restart the bridge after changing either setting. Messages you allow through can reach the configured model provider, the local database and Temporal. Use a dedicated test channel and synthetic data first.

5. With Temporal, the worker and web app running, start one bridge from the repo root using the same data directory and Temporal connection. If you used the launcher, first copy the [local connection settings](../README.md#recovery-drills) into the bridge terminal. Match the launcher’s `AGENT_TEMPORAL_PORT` in `TEMPORAL_ADDRESS` and `AGENT_WEB_PORT` for review links (default `8000`).

```bash
uv run --locked --extra slack agent-slack --user alice
```

## Check the boundary

- DM the app as the configured owner. Ask it to summarize your day. Look for the same request in the web app.
- Post a meeting change in an allowed test channel. Even your own channel posts enter as untrusted context. Only your one-to-one DM can issue commands. The bridge never replies in a channel.
- An unrelated DM, a group DM, a bot message, an edit, a deletion or a channel outside the list should leave no new entry. The sample accepts plain message events with up to 4,000 characters. It skips oversized messages and logs their event IDs.

## Recovery and delivery limits

[The bridge](../src/always_on_agents/slack_bot.py) saves each eligible Socket Mode envelope in `slack.db` before acknowledging Slack. This covers a connection outage between the bridge and Temporal. It rechecks the channel filter, sends a Signal with the workspace and event ID, then clears the local message text as soon as Temporal accepts it. No assistant worker needs to be online. A restart can repeat the Signal with the same ID. Events Slack never delivered during a disconnection require separate history reconciliation.

The first connection skips completed history. Reconnects read the completed transcript from a saved position, even if the backlog exceeds the 100 recent events in the browser. Resolved email and rule reviews stay local. The bridge records each send as uncertain before making the request and marks it sent after confirmation. If Slack accepts a DM and the bridge loses the response, an automatic retry could post twice. Check the DM and local activity before manually following up on an unconfirmed delivery.

Run the adapter tests without Slack credentials or network access to Slack.

```bash
uv run --locked --extra slack pytest -q tests/test_slack_bot.py
```
