import {
  providers, state, fill, el, api, toast, every, onCleanup,
  fmtTime, wfLink, markdown,
} from "./ui.js";
import { Organizer } from "./organizer.js";

// One durable conversation per demo user. The server owns the work and its
// decisions. Browser state is limited to navigation, selection and drafts.
const suggestions = [
  ["focus", "Track a decision", "Keep the vendor decision on track. Check back in 30 minutes."],
  ["mail", "Draft an email", "Please draft an email to maya@example.com about the vendor deadline."],
  ["notes", "Research in the background", "Prepare a detailed brief on the vendor decision in the background."],
  ["shield", "Set a permission", "Always allow email to maya@example.com"],
];

const labels = {
  user: "You", mail: "Inbox", calendar: "Calendar", chat: "Chat", slack: "Slack",
  morning: "Morning briefing", follow_up: "Follow-up", research: "Research", start: "Getting started",
  prep: "Preparation", compose: "Compose",
};
const permissions = { ask: "Ask first", allow: "Always allow", block: "Always block" };
const purposes = {
  personal: "Personal assistant", session: "Accounts & Session", briefing: "Briefings",
  research: "Research & prototypes", memory: "Memory", portfolio: "Portfolio",
};

const paths = {
  mail: "M3 5h18v14H3z M3 6l9 7 9-7",
  calendar: "M4 5h16v16H4z M4 10h16 M8 3v4 M16 3v4 M8 14h2 M14 14h2 M8 17h2",
  chat: "M5 18l-2 3V6a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2v10a2 2 0 0 1-2 2z M8 9h8 M8 13h5",
  focus: "M13 4a8.5 8.5 0 1 0 7 7 M12 8a4.5 4.5 0 1 0 4 4 M12 12l8-8 M17 3v4h4",
  notes: "M4 3h12l4 4v14H4z M15 3v5h5 M8 12h8 M8 16h6",
  shield: "M12 2l8 3v6q0 7-8 11-8-4-8-11V5z M8.5 11.5l2.5 2.5 5-5",
  clock: "M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0 M12 7v5l3 2",
  sunrise: "M2 17h20 M4 20h16 M6 17a6 6 0 1 1 12 0 M12 3v4 M3 7l3 3 M21 7l-3 3",
  activity: "M2 12h5l3-8 4 16 3-8h5",
  models: "M12 3 2 8l10 5 10-5z M2 12l10 5 10-5 M2 16l10 5 10-5",
  grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
  arrow: "M12 20V4 M5 11l7-7 7 7",
  next: "M5 12h14m-6-6 6 6-6 6",
  down: "M6 9l6 6 6-6",
  close: "M6 6l12 12M6 18 18 6",
  add: "M5 12h14 M12 5v14",
  check: "M4 12l5 5 11-11",
  slack: "M9 3 6 21 M18 3l-3 18 M3 9h18 M3 15h18",
  tray: "M2 13 6 4h12l4 9v7H2z M2 13h6l2 3h4l2-3h6",
  accounts: "M3 21h18M5 21V4h9v17M14 9h5v12M8 8h3M8 12h3M8 16h3",
};

function icon(name, size = 18) {
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  for (const [key, value] of Object.entries({
    viewBox: "0 0 24 24", width: size, height: size, fill: "none", stroke: "currentColor",
    "stroke-width": 1.65, "stroke-linejoin": "round", "stroke-linecap": "round", "aria-hidden": "true",
  })) svg.setAttribute(key, value);
  const path = document.createElementNS(ns, "path");
  path.setAttribute("d", paths[name] || paths.activity);
  svg.append(path);
  return svg;
}

export function HomeView(root) {
  const user = state.user;
  const url = "/api/assistant/" + encodeURIComponent(user);
  const draftKey = "aoa.home.draft." + user;
  const draft = JSON.parse(sessionStorage.getItem(draftKey) || "{}");
  const localZone = Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  let data, disposed = false, sending = false, requestNo = 0, tab = "Today";
  const button = (cls, title, click, ...children) => el("button", {
    class: cls, type: "button", title, "aria-label": title, onclick: click,
  }, ...children);
  const muted = (text) => el("p", { class: "home-muted" }, text);
  const stamp = (iso) => el("time", { dateTime: iso || "", title: fmtTime(iso) }, iso ? fmtTime(iso) : "");
  const home = el("div", { class: "home" });
  const feed = el("div", { class: "home-feed", role: "log", "aria-label": "Conversation", "aria-live": "polite" });
  const log = el("div", { class: "home-scroll", tabindex: "0", "aria-label": "Conversation history" }, feed);
  const sideBody = el("div", { class: "home-sidebar-content" });
  const sideTabs = el("nav", { class: "home-tabs", "aria-label": "Assistant details" });
  const routine = el("div", { class: "home-routine" });
  const reviewJump = button("home-review-jump", "Review pending requests", jumpToReview);
  const status = el("span", { class: "home-status", role: "status" }, "Loading conversation…");
  const detailsToggle = button("home-plain home-mobile", "Show today", () => showDetails(!home.classList.contains("details")));
  const dialog = el("dialog", { class: "home-dialog", "aria-labelledby": "home-dialog-title" });
  const closeDialog = () => dialog.close();
  dialog.addEventListener("click", (e) => { if (e.target === dialog) closeDialog(); });
  const organizer = Organizer({ button, icon, muted, dialog, openDialog, post, setTab, showDetails, jumpToReview, localZone });

  function openDialog(title, ...children) {
    fill(dialog, el("div", { class: "home-dialog-body" },
      el("div", { class: "home-between" }, el("h2", { id: "home-dialog-title" }, title),
        button("home-plain", "Close", closeDialog, icon("close"))), children));
    if (!dialog.open) dialog.showModal();
    dialog.scrollTop = 0;
    dialog.querySelector("[autofocus]")?.focus();
  }

  function showDetails(open) {
    home.classList.toggle("details", open);
    updateToggle(open);
    if (!open && data) requestAnimationFrame(() => { log.scrollTop = feed.classList.contains("is-empty") ? 0 : log.scrollHeight; });
  }

  function updateToggle(open) {
    const text = open ? "Conversation" : tab;
    detailsToggle.setAttribute("aria-label", "Show " + text.toLowerCase());
    detailsToggle.setAttribute("aria-expanded", String(open));
    fill(detailsToggle, icon(open ? "chat" : "activity"), text);
  }

  function examples() {
    openDialog("Examples", muted("These examples have their own conversations and controls."),
      el("div", { class: "home-choices" },
        [...document.querySelectorAll(".nav a")].filter((a) => a.dataset.view !== "home").map((a) =>
          el("a", { href: a.hash, onclick: closeDialog }, a.lastChild.textContent.trim(), icon("next")))));
  }

  function modelName({ provider, model }) {
    return el("span", { class: "home-model-name" }, providers[provider] || provider, " · ",
      el("span", { class: "home-model-id" }, model));
  }

  function models() {
    const config = state.config;
    const routes = config?.model_routes;
    openDialog("Models",
      muted("The worker uses these routes for each task. After a temporary failure, the fallback can receive the same inputs on the next retry."),
      config?.model_provider && config.model && el("div", { class: "home-model-default" },
        icon("models", 18), el("strong", {}, "Default"), modelName({ provider: config.model_provider, model: config.model })),
      routes?.length ? el("dl", { class: "home-models" }, routes.map((route) =>
        el("div", {}, el("dt", {}, purposes[route.purpose] || route.purpose),
          el("dd", {}, modelName(route),
            route.fallback && el("div", { class: "home-fallback" }, "Fallback · ", modelName(route.fallback))))))
        : muted("Model choices by task are unavailable."),
      muted("Expand an event in Activity to see which models actually answered."));
  }

  function profile() {
    const field = el("input", { value: user, required: true, maxlength: 48, pattern: "[A-Za-z0-9_\\-]+", autocomplete: "off" });
    const config = state.config;
    openDialog("Demo user", muted("This local demo has no sign-in. Each user has a separate conversation."),
      el("form", { onsubmit: (e) => {
        e.preventDefault();
        closeDialog();
        const existing = document.getElementById("user");
        existing.value = field.value;
        existing.dispatchEvent(new Event("change"));
      } }, el("label", {}, "User ID", field), muted("Use letters, digits, underscores or hyphens."),
      el("button", { class: "home-primary" }, "Switch user")),
      config && el("p", { class: "home-muted" },
        "Configured default · ", modelName({ provider: config.model_provider, model: config.model }),
        el("br"), "Temporal namespace · ", config.namespace),
      data?.timeline.length > 0 && wfLink(data.workflow_id, "Inspect this assistant in Temporal"));
  }

  const header = el("header", { class: "home-header" },
    el("div", { class: "home-brand" }, el("span", { class: "home-mark" }, icon("sunrise", 23)),
      el("span", {}, "Always-on", el("span", { class: "home-brand-extra" }, " Assistant"))),
    el("div", { class: "home-controls" },
      detailsToggle,
      el("a", { href: "#accounts", class: "home-plain home-accounts" }, icon("accounts", 17), "Accounts"),
      button("home-plain home-model-button", "Models", models, icon("models", 17), "Models"),
      button("home-plain", "Examples", examples, icon("grid", 16), el("span", { class: "home-wide" }, "Examples")),
      button("home-profile", "Demo user " + user, profile,
        el("span", { class: "home-avatar" }, user.slice(0, 1).toUpperCase()),
        el("span", { class: "home-wide" }, user), icon("down", 14))));

  const input = el("textarea", {
    "aria-label": "Message your assistant", rows: 1, maxlength: 4000,
    placeholder: "What would you like me to do?",
    oninput: editDraft, onkeydown: (e) => {
      if (e.key === "Enter" && !e.shiftKey && !e.isComposing) {
        e.preventDefault();
        sendMessage();
      }
    },
  });
  input.value = draft.text || "";
  const send = button("home-send", "Send message", sendMessage, icon("arrow", 20));
  const sendControls = el("div", { class: "home-controls" }, send);
  const composer = el("div", { class: "home-compose-wrap" }, reviewJump,
    el("div", { class: "home-compose" }, input,
      el("div", { class: "home-between" },
        el("div", { class: "home-controls" },
          button("home-plain", "Sample events", () => sampleDialog(), icon("add", 16), "Sample events"),
          button("home-plain", "Suggestions", () => openDialog("Try a request", suggestionList()), icon("notes", 16), "Suggestions")),
        sendControls)),
    el("div", { class: "home-compose-note" }, status, el("span", {}, "Email stays in the local outbox.")));
  const side = el("aside", { class: "home-side", "aria-label": "Background work" }, routine, sideTabs, sideBody,
    el("div", { class: "home-side-foot" },
      el("a", { href: "/guide/google", target: "_blank", rel: "noopener" }, "Google setup ↗"),
      button("home-plain", "Slack setup", slackDialog, icon("slack", 16), "Slack setup"),
      el("span", { class: "home-workflow" })));
  home.append(header, el("section", { class: "home-conversation", "aria-label": "Personal assistant" }, log, composer), side, dialog);
  root.append(home);
  showDetails(false);
  reviewJump.hidden = true;
  onCleanup(() => { disposed = true; if (dialog.open) closeDialog(); });

  function resizeInput() {
    input.style.height = "auto";
    input.style.height = Math.min(input.scrollHeight + 2, 160) + "px";
    send.disabled = sending || !input.value.trim();
  }
  function editDraft() {
    draft.text = input.value;
    delete draft.eventId;
    sessionStorage.setItem(draftKey, JSON.stringify(draft));
    resizeInput();
  }
  function suggest(text) {
    if (dialog.open) closeDialog();
    showDetails(false);
    if (input.value.trim()) input.value += "\n";
    input.value += text;
    editDraft();
    input.focus();
    input.setSelectionRange(input.value.length, input.value.length);
  }

  // Retain the submission ID until acknowledged. A lost HTTP response must
  // not turn a second click on the same draft into a second agent event.
  async function sendMessage() {
    const text = input.value.trim();
    if (sending || !text) return;
    if (text.length > 4000) return toast("Please use 4,000 characters or fewer.", "bad");
    sending = true;
    draft.eventId ||= crypto.randomUUID();
    sessionStorage.setItem(draftKey, JSON.stringify(draft));
    const eventId = draft.eventId;
    resizeInput();
    const sent = await post("/events", { event_id: eventId, source: "user", sender: user, text }, send);
    if (disposed) return;
    sending = false;
    if (sent && eventId === draft.eventId) {
      input.value = "";
      editDraft();
      log.scrollTop = log.scrollHeight;
    }
    resizeInput();
  }

  async function post(path, body, control) {
    if (control.dataset.pending) return false;
    control.dataset.pending = "true";
    control.disabled = true;
    dialog.querySelector(".home-error")?.remove();
    try {
      const result = await api(url + path, { method: "POST", body });
      if (disposed) return false;
      if (result?.inserted === null) {
        toast("Temporal received the message. Waiting for a worker.");
      } else {
        refresh().catch(() => toast("Saved. Waiting for the latest activity.", "bad"));
      }
      return result;
    } catch (err) {
      if (dialog.open && dialog.contains(control)) {
        const alert = el("div", { class: "home-error", role: "alert" }, err.message);
        dialog.firstChild.append(alert);
        alert.scrollIntoView({ block: "nearest" });
      } else if (!disposed) toast(err.message, "bad");
      return false;
    } finally {
      delete control.dataset.pending;
      control.disabled = false;
    }
  }

  function suggestionList() {
    return el("div", { class: "home-suggestions" }, suggestions.map(([symbol, title, text]) =>
      button("home-suggestion", title, () => suggest(text), icon(symbol, 19),
        el("span", {}, title), icon("next", 16))));
  }

  function welcome() {
    const starting = data.timeline.some((e) => e.source === "start" && e.status === "queued");
    const synced = data.organizer?.synced_at;
    return el("div", { class: "home-welcome" },
      el("img", { src: "dawn.svg", alt: "", width: 190, height: 90 }),
      el("h1", {}, starting ? "Your first briefing is queued" : "What should I keep an eye on?"),
      el("p", {}, synced ? "Google is connected in read-only mode. Open Today to review messages, prepare for meetings and add tasks."
        : data.enabled ? "You can keep chatting while I review your sample inbox, calendar and team chat."
        : "Connect a sample inbox, calendar and team chat for a first briefing, or give me a task directly."),
      !data.enabled && (synced ? button("home-primary", "Morning briefing", setupDialog, "Set up morning briefing", icon("next", 16))
        : button("home-primary", "Connect sample apps", setupDialog, "Connect sample apps", icon("next", 16))),
      suggestionList());
  }

  function reviewCard(event) {
    const card = event.card;
    const rule = card.kind === "rule";
    const actions = el("div", { class: "home-controls" });
    async function decide(approve) {
      const [yes, no] = actions.children;
      for (const action of actions.children) action.disabled = true;
      const ok = await post("/review", { event_id: event.id, digest: card.digest, approve }, approve ? yes : no);
      if (ok) fill(actions, muted("Recording decision…"));
      else for (const action of actions.children) action.disabled = false;
    }
    if (card.status === "pending") {
      actions.append(button("home-primary", rule ? "Confirm permission" : "Approve", () => decide(true),
        icon("check", 16), rule ? "Confirm permission" : "Approve"),
      button("home-secondary", "Deny", () => decide(false), "Deny"));
      if (!rule) actions.append(button("home-secondary", "Edit draft", () => organizer.compose(event), "Edit draft"));
    }
    return el("section", { class: "home-decision", "data-review": card.status, tabindex: "-1" },
      el("div", { class: "home-between" },
        el("strong", {}, rule ? "Change email permission" : "Review email"),
        el("span", { class: "home-state" }, card.status === "pending" ? "Needs review" : card.status)),
      el("div", { class: "home-recipient" }, rule ? permissions[card.mode] + " · " : "To ", card.recipient),
      card.body && el("div", { class: "home-exact" }, card.body),
      card.status === "pending" && muted(rule && card.mode === "allow"
        ? "With one draft you requested, “Send the draft to " + card.recipient + "” puts that exact draft in the local outbox."
        : rule ? "This applies to future email for this recipient." : "Approval records this email in the local outbox."),
      card.status === "pending" && card.expires_at && muted("Review by " + fmtTime(card.expires_at)),
      actions);
  }

  function jumpToReview(id) {
    showDetails(false);
    requestAnimationFrame(() => {
      const item = [...feed.querySelectorAll('[data-review="pending"]')].find((node) =>
        typeof id !== "string" || node.closest("article").dataset.event === id);
      item?.focus({ preventScroll: true });
      item?.scrollIntoView({ block: "center" });
    });
  }

  function stopButton(eventId) {
    // Bind Stop to one request, even if a newer turn starts before the click arrives.
    const stop = button("home-secondary", "Stop this response", async () => {
      const result = await post("/interrupt", { event_id: eventId }, stop);
      if (!result) return;
      stop.disabled = true;
      stop.textContent = result.stopping ? "Stopping…" : "Too late to stop";
      toast(result.stopping ? "Stopping this response. You can send a correction now."
        : "It’s too late to stop that response. Check the result before sending a correction.");
      input.focus();
    }, "Stop");
    return stop;
  }

  function conversationItem(event) {
    const mine = event.source === "user";
    const showReply = mine || ["prep", "compose"].includes(event.source) || event.attention === "notify" || event.card;
    if (!showReply) return null;
    const userText = mine && el("div", { class: "home-request" }, el("div", {}, event.text), stamp(event.created_at));
    const reply = event.reply || (event.status === "failed" ? "This request failed. See Activity for details." : "");
    const source = mine ? "Assistant" : event.source === "compose" ? "Local draft" : event.source === "prep" ? event.sender
      : [...new Set([labels[event.source], event.sender].filter(Boolean))].join(" · ");
    return el("article", { class: "home-turn", "data-event": event.id }, userText,
      (reply || event.card || event.status === "queued") && el("div", { class: "home-answer" },
        el("span", { class: "home-mark" }, icon("sunrise", 18)),
        el("div", {}, el("div", { class: "home-origin" }, source, !mine && stamp(event.created_at)),
          event.source === "follow_up" && el("strong", {}, event.text),
          event.status === "queued" && !reply ? muted("Waiting for a response…") : null,
          reply && el("div", { class: "md", html: markdown(reply) }),
          event.source === "research" && event.status === "done" &&
            button("home-plain home-research-details", "Research details", () =>
              openDialog("Research details", el("div", { class: "md", html: markdown(event.text) }),
                eventModels(event), researchLink(event)),
            icon("models", 15), "Research details", icon("next", 14)),
          event.card && reviewCard(event))));
  }

  function renderConversation(previous) {
    const atEnd = log.scrollHeight - log.clientHeight - log.scrollTop < 90;
    // Keep unchanged messages in place so a new event doesn't restart a
    // screen reader or interrupt someone selecting text in an earlier reply.
    const before = new Map(previous?.timeline.map((e) => [e.id, e]));
    const visible = new Map([...feed.children].map((node) => [node.dataset.event, node]));
    let last = null;
    for (const event of data.timeline) {
      const existing = visible.get(event.id);
      if (existing && JSON.stringify(before.get(event.id)) === JSON.stringify(event)) {
        visible.delete(event.id);
        last = existing;
        continue;
      }
      const turn = conversationItem(event);
      if (!turn) continue;
      if (existing) existing.replaceWith(turn);
      else if (last) last.after(turn);
      else feed.prepend(turn);
      last = turn;
    }
    for (const node of visible.values()) node.remove();
    const reviews = data.timeline.filter((e) => e.card?.status === "pending").length;
    reviewJump.hidden = !reviews;
    fill(reviewJump, icon("shield", 16), reviews === 1 ? "Review 1 request" : "Review " + reviews + " requests", icon("next", 16));
    feed.classList.toggle("is-empty", !last);
    if (!last) { fill(feed, welcome()); log.scrollTop = 0; }
    else if (atEnd) log.scrollTop = log.scrollHeight;
    const queued = data.timeline.filter((e) => e.status === "queued").length;
    status.textContent = queued ? queued + (queued === 1 ? " event queued" : " events queued") : "";
  }

  function setupDialog() {
    const time = el("input", { type: "time", value: data.morning_at || "08:00", required: true });
    const zone = el("input", { value: data.enabled ? data.timezone : localZone, required: true });
    const save = el("button", { class: "home-primary" }, data.enabled ? "Save changes" : "Start morning briefing");
    async function saveRoutine(enabled, control) {
      const ok = await post("/setup", {
        enabled, timezone: enabled ? zone.value.trim() : data.timezone, morning_at: enabled ? time.value : data.morning_at,
      }, control);
      if (ok) closeDialog();
    }
    const synced = data.organizer?.synced_at;
    openDialog("Morning briefing", muted(synced
      ? "Prepare a brief from the latest read-only Google snapshot each morning, even when this tab is closed."
      : "Start with sample inbox, calendar and chat updates. The assistant can then prepare a briefing each morning, even when this tab is closed."),
      el("form", { onsubmit: (e) => { e.preventDefault(); saveRoutine(true, save); } },
        el("label", {}, "Daily at", time), el("label", {}, "Time zone", zone),
        data.enabled && muted(synced ? "Stopping the briefing leaves the Google connection running."
          : "Disconnecting the samples also stops the morning briefing. Your conversation stays here."),
        el("div", { class: "home-controls" }, save,
          data.enabled && button("home-secondary", synced ? "Stop briefing" : "Disconnect sample apps",
            (e) => saveRoutine(false, e.currentTarget), synced ? "Stop briefing" : "Disconnect samples"))));
  }

  function slackDialog() {
    openDialog("Connect Slack", muted("The optional Slack bridge sends real DMs to the owner, including notifications about work from this page. It can watch selected channels for context."),
      el("a", { href: "/guide/slack", target: "_blank", rel: "noopener" }, "Read the Slack setup guide ↗"),
      muted("Once configured, start the bridge from the project directory."),
      el("code", {}, "uv run --locked --extra slack agent-slack --user " + user));
  }

  function sampleDialog(source = "mail") {
    if (!data) return toast("Waiting for the assistant to load.", "bad");
    const choices = el("div", { class: "home-channels" });
    const samples = el("select", { "aria-label": "Sample event", onchange: loadSample });
    const sender = el("input", { required: true, "aria-label": "Sender", maxlength: 120 });
    const text = el("textarea", { required: true, rows: 5, maxlength: 4000, "aria-label": "Event text" });
    let retryId, matching;
    function selectSource(next) {
      source = next;
      matching = data.samples.filter((s) => s.source === source);
      fill(choices, channelButtons(selectSource, source));
      fill(samples, matching.map((s, i) => el("option", { value: String(i) }, s.title)),
        el("option", { value: "custom" }, "Write a custom event"));
      loadSample();
    }
    function loadSample() {
      const sample = matching[samples.value];
      sender.value = sample?.sender || "";
      text.value = sample?.text || "";
      retryId = null;
    }
    const submit = el("button", { class: "home-primary" }, "Send event");
    selectSource(source);
    openDialog("Sample events", muted("Simulate an incoming update. Edit the example or write your own."), choices,
      el("form", {
        oninput: () => { retryId = null; },
        onsubmit: async (e) => {
          e.preventDefault();
          if (!sender.value.trim() || !text.value.trim()) return;
          retryId ||= crypto.randomUUID();
          const ok = await post("/events", { event_id: retryId, source, sender: sender.value.trim(), text: text.value.trim() }, submit);
          if (ok) {
            closeDialog();
            setTab("Activity");
            if (ok.inserted !== null) toast("Event submitted.");
          }
        },
      }, samples, el("label", {}, "Sender", sender), el("label", {}, "Event text", text), submit));
  }

  function channelButtons(onSelect, selected) {
    return ["mail", "calendar", "chat"].map((key) =>
      button("home-channel source-" + key + (selected === key ? " selected" : ""), labels[key],
        () => onSelect(key), icon(key, 20), labels[key]));
  }

  function researchLink(event) {
    return event.research_workflow_id && wfLink(event.research_workflow_id, "Inspect this research in Temporal");
  }

  function eventModels(event) {
    const routes = [...(event.research_routes || []), event.model_route].filter(Boolean);
    if (!routes.length) return null;
    return el("div", { class: "home-event-models" }, routes.map((route) => {
      const purpose = route.purpose === "personal" ? "Assistant" : purposes[route.purpose] || route.purpose;
      const label = purpose + " " + (route.step?.toLowerCase() || "turn");
      return el("div", {}, el("strong", {}, label), route.fallback ? " · Fallback" : " · Primary",
        " · Attempt ", route.attempt, modelName(route));
    }));
  }

  function activityItem(event) {
    const summary = event.source === "user" ? "Your message" : labels[event.source] || event.source;
    const outcome = event.card?.status || (event.status !== "done" ? event.status : event.attention === "quiet" ? "Quiet" : "In chat");
    return el("details", { class: "home-row", "data-key": "event-" + event.id },
      el("summary", {},
        el("span", { class: "home-row-title" }, icon(event.source === "user" ? "chat" : event.source, 15), summary,
          el("span", { class: "home-state", "data-status": event.status }, outcome)),
        el("span", { class: "home-preview" }, event.reply || event.text), stamp(event.created_at)),
      eventModels(event),
      researchLink(event),
      event.sender && el("strong", {}, event.sender),
      event.source === "research" ? el("div", { class: "md", html: markdown(event.text) })
        : el("div", { class: "home-exact" }, event.text),
      event.reply && el("div", { class: "md", html: markdown(event.reply) }),
      event.card?.status === "pending" && button("home-secondary", "Review in chat", () => jumpToReview(event.id), "Review in chat"));
  }

  function activity() {
    const events = [...data.timeline].reverse();
    return [
      el("div", { class: "home-samples" }, el("h3", {}, "Try a sample event"),
        muted("See what deserves an interruption and what can wait."),
        el("div", { class: "home-channels" }, channelButtons(sampleDialog))),
      data.connected_apps?.length > 0 && el("details", { class: "home-ledger", "data-key": "sources" },
        el("summary", {}, icon("notes", 17), "Connected samples", el("span", {}, String(data.connected_apps.length)), icon("down", 15)),
        data.connected_apps.map((item) => el("div", { class: "home-delivery" },
          el("strong", {}, labels[item.source] + " · " + item.sender), el("div", { class: "home-exact" }, item.text)))),
      el("details", { class: "home-ledger", "data-key": "outbox" },
        el("summary", {}, icon("tray", 17), "Local outbox", el("span", {}, String(data.deliveries.length)), icon("down", 15)),
        data.deliveries.length ? data.deliveries.map((item) =>
          el("div", { class: "home-delivery" }, el("strong", {}, item.channel), stamp(item.created_at),
            el("div", { class: "home-exact" }, item.body))) : muted("Email you approve appears here.")),
      el("h3", {}, "Recent activity"),
      events.length ? events.map(activityItem) : muted("Nothing yet. Send a sample event or ask the assistant to follow up."),
    ];
  }

  function rules() {
    return [el("h3", {}, "Email permissions"),
      muted("The assistant asks before sending by default. Confirm changes in the conversation."),
      button("home-secondary", "Set a permission", () => suggest(suggestions[3][2]), icon("add", 16), "Set a permission"),
      data.rules.map((rule) => el("div", { class: "home-row" },
        el("div", { class: "home-between" }, el("strong", {}, rule.recipient), el("span", { class: "home-state" }, permissions[rule.mode])),
        el("div", { class: "home-controls" }, Object.keys(permissions).filter((m) => m !== rule.mode).map((mode) => {
          const verb = { ask: "Ask first before sending", allow: "Always allow", block: "Always block" }[mode];
          return button("home-secondary", permissions[mode] + " for " + rule.recipient,
            () => suggest(verb + " email to " + rule.recipient), permissions[mode]);
        })))),
      el("h3", { class: "home-preferences" }, "Saved preferences"),
      muted("Tell the assistant what to remember in chat. Removing a preference keeps your chat history."),
      data.preferences.map((value) => el("div", { class: "home-row" }, value,
        button("home-secondary", "Forget " + value, (e) =>
          post("/organize", { action: "forget", value }, e.currentTarget), "Forget")))];
  }

  function setTab(next) {
    const changed = tab !== next;
    const expanded = new Set([...sideBody.querySelectorAll("details[open]")].map((d) => d.dataset.key));
    tab = next;
    if (changed) updateToggle(home.classList.contains("details"));
    for (const child of sideTabs.children) child.setAttribute("aria-pressed", String(child.textContent === tab));
    if (!data) return;
    const oldScroll = sideBody.scrollTop;
    const searchFocused = sideBody.contains(document.activeElement) && document.activeElement.type === "search";
    fill(sideBody, { Today: organizer.today, Goals: organizer.goals, Activity: activity, Permissions: rules }[tab](data));
    if (searchFocused) sideBody.querySelector('input[type="search"]')?.focus({ preventScroll: true });
    for (const item of sideBody.querySelectorAll("details")) item.open = expanded.has(item.dataset.key);
    sideBody.scrollTop = changed ? 0 : oldScroll;
  }
  for (const label of ["Today", "Goals", "Activity", "Permissions"]) {
    sideTabs.append(button("home-tab", label, () => setTab(label), label));
  }

  async function refresh() {
    const seq = ++requestNo;
    const result = await api(url);
    if (disposed || seq !== requestNo) return;
    const previous = data;
    data = result;
    if (data.interruptible_id !== previous?.interruptible_id) {
      fill(sendControls, data.interruptible_id ? stopButton(data.interruptible_id) : null, send);
    }
    if (data.enabled !== previous?.enabled || Boolean(data.organizer?.synced_at) !== Boolean(previous?.organizer?.synced_at)
      || JSON.stringify(data.timeline) !== JSON.stringify(previous?.timeline)) renderConversation(previous);
    if (JSON.stringify(data) === JSON.stringify(previous)) return;
    fill(routine, button("home-routine-button", "Morning briefing", setupDialog, icon("sunrise", 22),
      el("span", {}, el("strong", {}, "Morning briefing"),
        el("span", {}, data.enabled ? data.morning_at + " · " + data.timezone : "Set up a daily check-in")),
      el("span", { class: "home-state" }, data.enabled ? "On" : "Set up"), icon("next", 15)));
    fill(home.querySelector(".home-workflow"), data.timeline.length && data.workflow_id
      ? wfLink(data.workflow_id, "Temporal")
      : state.config && el("a", { href: state.config.temporal_ui, target: "_blank", rel: "noopener" }, "Temporal ↗"));
    setTab(tab);
  }

  resizeInput();
  setTab(tab);
  every(2200, refresh);
}
