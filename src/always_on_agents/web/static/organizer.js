// Tasks use the goals already managed by the conversation. The browser only
// holds the current search, which items are expanded and unfinished edits.
import { el, fill, state } from "./ui.js";

const controls = (...items) => el("div", { class: "home-controls" }, items);
const label = (title, field) => el("label", {}, title, field);
const subject = (item) => item.subject && item.subject !== "(no subject)" ? item.subject : item.text.slice(0, 100) || item.sender;
const date = new Intl.DateTimeFormat([], { weekday: "short", month: "short", day: "numeric" });
const time = new Intl.DateTimeFormat([], { hour: "numeric", minute: "2-digit" });

function when({ start, end, all_day }) {
  const from = new Date(start), to = new Date(end);
  if (all_day) return date.format(from) + " · All day";
  if (from.toDateString() === to.toDateString()) return date.format(from) + " · " + time.formatRange(from, to);
  return date.format(from) + " " + time.format(from) + " – " + date.format(to) + " " + time.format(to);
}

// A datetime-local input represents the browser's wall clock, even if the
// owner's briefing is set to a different time zone.
function localTime(stamp) {
  const at = new Date(stamp);
  return new Date(at.getTime() - at.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
}

export function Organizer({ button, icon, muted, dialog, openDialog, post, setTab, showDetails, jumpToReview, localZone }) {
  const action = (text, click, style = "home-secondary") => button(style, text, click, text);
  const row = (title, click, ...body) => button("home-item", title, click, body, icon("next", 15));
  const heading = (symbol, title, control) => el("div", { class: "home-between" },
    el("h3", { class: "home-row-title" }, icon(symbol, 17), title), control);

  // Keep the request ID across an uncertain response. Editing the form starts
  // a different request. Never navigate away from an unrelated, newer dialog.
  function form(text, fields, path, payload, onSaved) {
    let id;
    const save = el("button", { class: "home-primary" }, text);
    return el("form", {
      oninput: () => { id = null; },
      onsubmit: async (e) => {
        e.preventDefault();
        const form = e.currentTarget;
        if (form.inert) return;
        form.inert = true;
        id ||= crypto.randomUUID();
        save.textContent = "Saving…";
        try {
          const result = await post(path, payload(id), save);
          if (result && dialog.open && dialog.contains(save)) {
            dialog.close();
            onSaved(result);
          }
        } finally {
          save.textContent = text;
          form.inert = false;
        }
      },
    }, fields, save);
  }

  function compose(event) {
    const card = event?.card;
    const recipient = el("input", { type: "email", required: true, maxlength: 254, value: card?.recipient || "", autofocus: !card });
    const body = el("textarea", { required: true, maxlength: 4000, rows: 8, autofocus: !!card }, card?.body || "");
    openDialog(card ? "Edit draft" : "Compose email",
      muted("Review the exact draft in chat. Approval adds it to the local outbox. The recipient gets no email."),
      form(card ? "Save changes" : "Save for review", [label("To", recipient), label("Message", body)],
        "/draft", (id) => ({
          event_id: event?.id || id, digest: card?.digest, recipient: recipient.value.trim(), body: body.value.trim(),
        }), () => card ? jumpToReview(event.id) : showDetails(false)));
  }

  function followUp(source) {
    const workload = el("select", {}, el("option", { value: "support" }, "Always-on support agent"),
      el("option", { value: "orders" }, "Order recovery"));
    const viewer = el("select", {}, el("option", { value: "casey" }, "Casey"), el("option", { value: "jordan" }, "Jordan"));
    const note = el("textarea", { required: true, maxlength: 3000, rows: 5,
      placeholder: "What was agreed, who owns it and what still needs an answer?" });
    openDialog("Follow up in Accounts",
      muted("The covering SA and the account model for Fernbridge receive only the note below. Nothing is sent to the customer."),
      el("details", { class: "home-more" }, el("summary", {}, "View private source", icon("down", 14)),
        el("strong", {}, source.title || source.subject || source.sender),
        el("div", { class: "home-exact home-description" }, source.text || source.notes || source.next_step)),
      form("Share note with Accounts", [label("Workload", workload), label("Covering SA", viewer), label("Note", note)],
        "/follow-up", (id) => ({
          event_id: id, source_id: source.id, workload: workload.value, viewer: viewer.value, note: note.value.trim(),
        }), (result) => {
          state.accountTarget = result;
          location.hash = "#accounts";
        }));
  }

  function taskEditor(goal, source) {
    const initial = source && "subject" in source ? subject(source) : goal?.title || source?.title;
    const title = el("input", { required: true, autofocus: true, maxlength: 180, value: initial?.slice(0, 180) || "" });
    const step = el("textarea", { rows: 3, maxlength: 600 }, goal?.next_step || "");
    const original = goal?.wake_at ? localTime(goal.wake_at) : "";
    const reminder = el("input", { type: "datetime-local", max: "9999-12-31T23:59", value: original });
    openDialog(goal ? "Edit task" : "Add task",
      form(!goal || goal.status === "active" ? "Save task" : "Save and resume", [
        label("Task", title), label("Next step (optional)", step), label("Reminder · " + localZone, reminder),
        muted("Leave the time blank to track the task without a reminder."),
      ], "/organize", (id) => ({
        action: "task", id: goal?.id || id, status: "active", title: title.value.trim(), next_step: step.value.trim(),
        source_id: goal?.source_id || source?.id,
        wake_at: !reminder.value ? "" : reminder.value === original ? goal.wake_at : new Date(reminder.value).toISOString(),
      }), () => setTab("Goals")));
  }

  function goals({ goals, organizer }) {
    const sources = organizer ? [...organizer.mail, ...organizer.meetings] : [];
    return [heading("focus", "Tasks & goals", action("Add task", () => taskEditor(), "home-primary")),
      muted("Ask in chat or add a task here. Reminders use " + localZone + "."),
      goals.map((goal) => {
        const source = sources.find((item) => item.id === goal.source_id);
        const change = (text, status) => action(text, (e) => post("/organize", {
          action: "task", id: goal.id, title: goal.title, next_step: goal.next_step, source_id: goal.source_id, status, wake_at: "",
        }, e.currentTarget));
        return el("article", { class: "home-row" },
          el("div", { class: "home-between" }, el("strong", {}, goal.title), el("span", { class: "home-state" }, goal.status)),
          goal.next_step && muted(goal.next_step),
          goal.wake_at && el("div", { class: "home-row-title" }, icon("clock", 15), whenTask(goal)),
          controls(goal.status !== "done" && change("Complete", "done"),
            action("Edit", () => taskEditor(goal)),
            goal.status === "active" ? change("Pause", "paused") : change("Resume", "active"),
            source && action("View source", () => inspect(source), "home-plain"),
            action("SA follow-up", () => followUp(goal), "home-plain")));
      })];
  }

  function whenTask(goal) {
    const at = new Date(goal.wake_at);
    return el("time", { dateTime: goal.wake_at, title: localZone }, date.format(at) + " · " + time.format(at));
  }

  function inspect(item) {
    const mail = "subject" in item;
    const google = item.id.startsWith("google:");
    const request = crypto.randomUUID();
    async function prepare(e) {
      const target = e.currentTarget;
      const ok = await post("/prepare", { event_id: request, source_id: item.id }, target);
      if (ok && dialog.open && dialog.contains(target)) {
        dialog.close();
        showDetails(false);
      }
    }
    const mark = (text, unread, archived) => action(text, async (e) => {
      const target = e.currentTarget;
      const ok = await post("/organize", { action: "mail", id: item.id, unread, archived }, target);
      if (ok && dialog.contains(target)) dialog.close();
    }, "home-plain");
    openDialog(mail ? item.subject || "Inbox message" : item.title || "Untitled meeting",
      mail ? muted(item.sender) : muted(when(item) + " · " + localZone),
      google && mail && muted("Gmail preview only. Check the original thread before using a draft."),
      !mail && item.attendees.length > 0 && muted(item.attendees.join(", ")),
      !mail && item.conflicts.length > 0 && el("div", { class: "home-warning" }, "Overlaps ", item.conflicts.join(", ")),
      el("div", { class: "home-exact home-description" }, mail ? item.text : item.notes),
      controls(action(mail ? "Draft reply" : "Prepare meeting", prepare, "home-primary"),
        action("Add task", () => taskEditor(null, item)), action("SA follow-up", () => followUp(item))),
      mail && controls(mark(item.unread ? "Mark read" : "Mark unread", !item.unread, item.archived),
        mark(item.archived ? "Restore to inbox" : "Archive", item.unread, !item.archived)),
      mail && muted("Read status, archive and drafts stay local."));
  }

  function preview(items, render, key, limit) {
    return [items.slice(0, limit).map(render), items.length > limit && el("details", { class: "home-more", "data-key": key },
      el("summary", {}, (items.length - limit) + " more", icon("down", 14)), items.slice(limit).map(render))];
  }

  // Reuse the search box so a new message doesn't clear the current filter.
  const search = el("input", { type: "search", "aria-label": "Search mail", placeholder: "Search mail and archive" });
  let archive = false;

  function inbox(mail, truncated) {
    const list = el("div");
    const toggle = action("View archive", () => { archive = !archive; draw(); }, "home-plain");
    function draw() {
      const query = search.value.trim().toLowerCase();
      const found = mail.filter((item) => query
        ? [item.subject, item.sender, item.text].some((v) => v.toLowerCase().includes(query))
        : item.archived === archive);
      toggle.title = toggle.textContent = archive ? "Back to inbox" : "View archive";
      toggle.setAttribute("aria-label", toggle.textContent);
      toggle.hidden = !!query || (!archive && !mail.some((m) => m.archived));
      fill(list, found.length ? preview(found, (item) => row(subject(item), () => inspect(item),
        el("span", { class: "home-item-meta" }, item.id.startsWith("google:") ? "Gmail" : "Sample",
          item.archived ? " · Archived" : item.unread ? " · Unread" : "",
          item.received_at && " · " + date.format(new Date(item.received_at))),
        el("strong", {}, subject(item)), el("span", {}, item.sender)), "more-mail", query ? found.length : 1)
        : muted(query ? "No matches." : "No messages here."));
    }
    search.oninput = draw;
    draw();
    return [heading("mail", "Inbox", controls(toggle, action("Compose", () => compose()))),
      truncated && muted("Only the latest messages are shown."), mail.length > 0 && search, list];
  }

  function meetingRow(item) {
    const title = item.title || "Untitled meeting";
    return row(title, () => inspect(item),
      el("span", { class: "home-item-meta" }, when(item)),
      el("strong", {}, title),
      el("span", {}, item.id.startsWith("google:") ? "Google Calendar" : "Sample"),
      item.conflicts.length > 0 && el("span", { class: "home-warning" }, "Overlaps ", item.conflicts.join(", ")));
  }

  function today({ goals, organizer, enabled }) {
    const { mail = [], meetings = [], slots = [], synced_at, mail_truncated, meetings_truncated } = organizer || {};
    const active = goals.filter((goal) => goal.status === "active")
      .sort((a, b) => (a.wake_at || "9999").localeCompare(b.wake_at || "9999"));
    return [
      synced_at && muted("Google · Read only · Synced " + new Date(synced_at).toLocaleString([], {
        month: "short", day: "numeric", hour: "numeric", minute: "2-digit",
      })),
      el("section", { class: "home-agenda" },
        heading("focus", "Tasks", action("Add task", () => taskEditor())),
        active.length ? active.slice(0, 1).map((goal) => row("Edit " + goal.title, () => taskEditor(goal),
          el("strong", {}, goal.title), goal.wake_at && whenTask(goal))) : muted("No open tasks."),
        active.length > 0 && action("View goals (" + active.length + " open)", () => setTab("Goals"), "home-plain")),
      el("section", { class: "home-agenda" }, inbox(mail, mail_truncated)),
      el("section", { class: "home-agenda" },
        heading("calendar", "Calendar", el("span", { class: "home-item-meta" }, localZone)),
        meetings_truncated && el("div", { class: "home-warning" }, "Partial calendar. Some conflicts may be missing."),
        meetings.length ? preview(meetings, meetingRow, "more-meetings", 3) : muted(synced_at || enabled
          ? "No upcoming meetings." : "Open Morning briefing for a sample inbox and calendar, or connect Google below."),
        slots.length > 0 && el("details", { class: "home-ledger", "data-key": "availability" },
          el("summary", {}, icon("clock", 16), "Free for 30 minutes", icon("down", 14)),
          slots.map((slot) => muted(when(slot))))),
    ];
  }

  return { today, goals, compose };
}
