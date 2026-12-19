// This synthetic account has its own viewer. Never use the personal chat identity
// to infer account access, and never retain a brief after switching viewers.
import { api, badge, el, every, fill, markdown, onCleanup, state, toast, wfLink } from "./ui.js";

const person = (value) => value ? value[0].toUpperCase() + value.slice(1) : "Unassigned";
const label = (value) => person(value?.replaceAll("_", " "));
const muted = (...children) => el("div", { class: "sa-muted" }, ...children);
const row = (...children) => el("div", { class: "sa-row" }, ...children);
const heading = (name) => el("h3", {}, name);
const button = (name, onclick, style = "") => el("button", { class: "btn " + style, type: "button", onclick }, name);
const date = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles", month: "short", day: "numeric",
  hour: "numeric", minute: "2-digit", timeZoneName: "short",
});
function stamp(at) {
  if (!at) return "No date agreed";
  if (!Number.isFinite(Date.parse(at))) return "Confirm the date";
  return el("time", { dateTime: at }, date.format(new Date(at)));
}

function sourceName(ref) {
  const [system, ...parts] = ref.split("/");
  const name = { opine: "Opine", mail: "Email", team_roster: "Coverage" }[system] || label(system);
  return [name, ...parts].join(" / ");
}

export function AccountsView(root) {
  let { viewer = "casey", workload = "support", answered = false } = state.accountTarget || {};
  delete state.accountTarget;
  let tab = "Brief";
  let data, loaded = false, disposed = false, revision = 0, advancing = false;
  const url = (path = "") => "/api/sa/" + viewer + path + "?workload=" + encodeURIComponent(workload);
  const isOwner = () => data.current_sa === viewer;
  const picker = el("select", { "aria-label": "Demo SA" },
    ["casey", "jordan"].map((id) => el("option", { value: id }, person(id))));
  const header = el("header", { class: "sa-header" },
    row(el("a", { href: "#home" }, "← Assistant"), muted("/"), el("strong", {}, "Accounts")),
    el("label", {}, "Demo SA", picker));
  const body = el("div", { class: "sa-sheet" });
  const title = el("div", { class: "sa-title" });
  const main = el("div", { class: "sa-main" });
  const tabs = el("nav", { class: "sa-tabs", "aria-label": "Account sections" });
  const warning = el("div", { role: "alert" });
  const panel = el("div", { class: "sa-panel" });
  const today = el("aside", { class: "sa-today" });
  const chat = el("section", { class: "sa-chat" });
  const notices = el("section", { class: "sa-notices" });
  const activity = el("aside", { class: "sa-activity" }, chat, notices);
  root.append(el("div", { class: "sa" }, header, body));
  onCleanup(() => { disposed = true; });

  function select(nextViewer, nextWorkload) {
    viewer = nextViewer;
    workload = nextWorkload;
    tab = "Brief";
    data = undefined;
    advancing = false;
    revision++;
    fill(body, muted("Loading the account brief…"));
    fill(chat);
    fill(warning);
    fill(panel);
    fill(notices);
    root.scrollTop = 0;
  }

  async function refresh() {
    const request = ++revision;
    try {
      if (!loaded) {
        await api("/api/sa/start", { method: "POST" });
        loaded = true;
      }
      if (disposed || request !== revision) return;
      const result = await api(url());
      if (disposed || request !== revision) return;
      if (JSON.stringify(result) === JSON.stringify(data)) return;
      const initial = !data;
      data = result;
      if (initial) {
        fill(body, title, today, main, activity);
        fill(main, tabs, warning, panel);
        initChat();
      }
      render();
      // On a narrow screen the account chat sits below the entire brief.
      if (answered && data.answers.at(-1)?.follow_up) answers.scrollIntoView({ block: "nearest" });
      answered = false;
    } catch (err) {
      if (disposed || request !== revision) return;
      if (!data || [401, 403, 404].includes(err.status)) {
        select(viewer, workload);
        fill(body, muted(err.message));
      }
      throw err;
    }
  }

  async function post(path, payload, control) {
    if (control.disabled) return;
    fill(warning);
    const endpoint = url(path);
    control.disabled = true;
    try {
      const result = await api(endpoint, { method: "POST", body: payload });
      if (disposed || endpoint !== url(path)) return;
      await refresh();
      return result || true;
    } catch (err) {
      if (disposed || endpoint !== url(path)) return false;
      if (err.status === 409 && (path === "/review" || path === "/draft")) {
        fill(warning, el("div", { class: "sa-hold" }, "Local follow-up on hold. ", err.message));
        warning.scrollIntoView({ block: "nearest" });
      } else toast(err.message, "bad");
      return false;
    } finally {
      control.disabled = false;
    }
  }

  function switchWorkload(id) {
    if (workload === id) return;
    select(viewer, id);
    refresh().catch((err) => toast(err.message, "bad"));
  }

  function showTab(next, ref, speaker) {
    if (next === tab && !ref) return;
    fill(warning);
    tab = next;
    renderPanel();
    const matches = [...panel.querySelectorAll("[data-source]")].filter((item) => item.dataset.source === ref);
    const target = matches.find((item) => item.dataset.speaker === speaker) || matches.at(-1);
    if (target) {
      target.classList.add("sa-highlight");
      target.focus({ preventScroll: true });
    } else tabs.querySelector('[aria-pressed="true"]').focus({ preventScroll: true });
    (target || tabs).scrollIntoView({ block: "nearest" });
  }

  function source(ref, speaker) {
    return ref && button(sourceName(ref), () => showTab("Sources", ref, speaker), "link sa-source");
  }

  function file(id, name) {
    return el("a", { href: url("/files/" + encodeURIComponent(id)), target: "_blank", rel: "noopener" }, name + " ↗");
  }

  function render() {
    const account = data.account;
    const coverage = data.current_sa && data.current_sa !== account.assigned_sa;
    const advance = button(advancing ? "Advancing…" : "Advance to noon", async () => {
      advancing = true;
      if (!await post("/advance", {}, advance)) advancing = false;
      advance.disabled = advancing;
    }, "small");
    advance.disabled = advancing;
    fill(title, el("div", {},
      row(el("h1", {}, account.name), badge("Signed customer", "ok")),
      row(muted("SA · ", person(account.assigned_sa)), muted("AE · ", person(account.ae))),
      coverage && muted(person(data.current_sa), " covering until ", stamp(data.coverage_until))),
    el("div", { class: "sa-clock" }, muted("Demo time · ", stamp(data.now)),
      data.can_advance && isOwner() && advance,
      data.workflow_id && wfLink(data.workflow_id, "Workflow")));
    fill(today, heading("Today"),
      data.today.map((item) => el("button", {
        type: "button", "aria-pressed": String(item.workload_id === workload),
        onclick: () => switchWorkload(item.workload_id),
      }, row(el("strong", {}, item.name), badge(label(item.state), item.state === "live" ? "ok" : "warn")),
      muted(item.next_step))));
    // Preserve an in-progress edit across polls unless the approval or access changed.
    const editKey = panel.querySelector("textarea")?.dataset.edit;
    if (!editKey || editKey !== draftKey() || !isOwner()) renderPanel();
    const effects = data.notifications.map((n) => el("div", { class: "sa-notice" },
      row(el("strong", {}, { sa_alert: "Alert", ae_request: "AE request", task_reminder: "Reminder" }[n.kind] || label(n.kind),
        " · ", person(n.recipient)), badge(label(n.status || (n.held ? "held" : "pending")), n.status === "sent" ? "ok" : "warn")),
      muted(n.reason), source(n.source)));
    fill(notices, heading("Private activity"), muted("All deliveries stay in the local demo."),
      effects.length ? effects : muted("No delivery activity yet."));
    renderChat();
  }

  function renderPanel() {
    const item = data.account.workloads.find((w) => w.id === workload);
    const pages = { Brief: brief, Sources: sources };
    if (data.research?.status && data.customer) pages["Technical work"] = research;
    if (data.draft) pages["Follow-up"] = followUp;
    if (!pages[tab]) tab = "Brief";
    fill(tabs, Object.keys(pages).map((name) => el("button", {
      type: "button", "aria-pressed": String(tab === name), onclick: () => showTab(name),
    }, name, name === "Follow-up" && data.draft.status === "pending" && badge("Review", "warn"))));
    fill(panel, row(el("h2", {}, item.name), badge(label(item.state), item.state === "live" ? "ok" : "warn")),
      pages[tab](item));
  }

  function brief(item) {
    const actions = [...data.actions].sort((a, b) => Number(b.state === "open") - Number(a.state === "open"));
    return [
      !data.current_sa && el("div", { class: "sa-hold" },
        "Actions are on hold until the active SA and their access are confirmed."),
      data.meeting_at && row(el("strong", {}, "Next review"), stamp(data.meeting_at), source(data.meeting_source)),
      data.notifications.filter((n) => n.kind === "sa_alert" && n.active && n.recipient === viewer && !n.held)
        .map((n) => el("div", { class: "sa-hold" }, n.reason, " ", n.source !== data.meeting_source && source(n.source))),
      data.summary && el("p", {}, data.summary, " ", source(item.evidence)),
      data.recommendation && el("div", { class: "sa-advice" }, heading("Recommendation"),
        el("p", {}, data.recommendation), data.question && el("p", {}, el("strong", {}, "Ask on the call. "), data.question)),
      heading("Meeting actions"),
      !actions.length && muted("No open commitments on file."),
      actions.map((task) => el("div", { class: "sa-task" },
        el("div", {}, el("strong", {}, label(task.action)), row(person(task.owner), muted(stamp(task.due_at)))),
        el("div", {}, badge(label(task.state), task.state === "open" ? "warn" : "ok"), source(task.evidence, task.owner)))),
      data.proposals.map((p) => el("div", { class: "sa-hold" }, heading("Needs confirmation"), p.reason,
        muted("Recorded · ", fields(p.current)), muted("Proposed · ", fields(p.proposed)),
        row(muted(p.source), p.at && muted(stamp(p.at))))),
      data.questions.length > 0 && heading("Technical questions"),
      data.questions.map((q) => el("div", { class: "sa-question" }, el("strong", {}, q.question),
        q.answer && el("p", {}, q.answer), row(person(q.owner), badge(label(q.state)), source(q.evidence, q.owner)))),
      row(data.draft && button(data.draft.status === "pending" ? "Review follow-up" : "View follow-up", () => showTab("Follow-up"), "primary"),
        data.research?.status && data.customer && button("Compare retry behavior", () => showTab("Technical work"))),
    ];
  }

  function fields(record) {
    if (!record || !Object.keys(record).length) return "No entry";
    return Object.entries(record).filter(([k]) => !["id", "revision", "evidence", "agreement"].includes(k))
      .map(([key, value], i) => [i > 0 && " · ", key === "due_at" ? stamp(value) : key === "owner" ? person(value) : label(value)]);
  }

  function sources(item) {
    return [
      heading("Working files"),
      row(data.files.map((f) => file(f.id, f.name)), !data.files.length && muted("No files available.")),
      heading("Account records"),
      muted("Account and team · ", sourceName(data.account.source)),
      el("article", { tabIndex: -1, "data-source": item.evidence }, muted("Technical evaluation · ", sourceName(item.evidence)),
        el("p", {}, data.summary)),
      heading("Account conversation"),
      !data.conversation.length && muted("No conversation on file for this workload."),
      data.conversation.map((entry) => el("article", {
        class: "sa-source-row", tabIndex: -1, "data-source": entry.source, "data-speaker": entry.speaker,
      },
        row(el("strong", {}, person(entry.speaker)), muted(sourceName(entry.source)), entry.at && muted(stamp(entry.at))),
        el("p", {}, entry.text))),
    ];
  }

  function research() {
    const job = data.research;
    const run = button({ failed: "Retry comparison", stale: "Rerun comparison" }[job.status] || "Run comparison",
      () => post("/research", {}, run), "primary");
    const modes = { turn: "Whole turn", selected: "Selected steps", inner: "Inner loop" };
    return [
      heading("Where should a retry start?"),
      el("p", {}, "Compare three ways to run the same synthetic support task. Each runs normally and with one late write failure."),
      row(job.status === "running" && badge("Running in the background", "info", { pulse: true }),
        job.status === "stale" && badge("Evidence changed", "warn"),
        job.status === "failed" && badge("Comparison failed", "bad"),
        !["running", "ready"].includes(job.status) && isOwner() && run,
        job.workflow_id && wfLink(job.workflow_id, "Research workflow")),
      job.status === "ready" && [
        el("p", {}, job.summary),
        el("div", { class: "sa-table" }, el("table", {},
          el("thead", {}, el("tr", {}, ["Boundary", "Run", "Calls", "Activities", "Attempts", "Time"].map((s) => el("th", {}, s)))),
          el("tbody", {}, job.results.map((result) => el("tr", {},
            el("th", { scope: "row" }, modes[result.mode]), el("td", {}, result.failure ? "Failure" : "Normal"),
            [result.calls, result.activities, result.attempts, result.elapsed_ms + " ms"].map((v) => el("td", {}, v))))))),
        muted("Calls count searches, rankings and renders. Attempts include the original Activity executions and retries."),
        heading("Reproduce the comparison"),
        row(el("a", { class: "btn primary", href: url("/package.zip"), download: true }, "Download package")),
        row(job.files.map((name) => file(name, name))),
      ],
    ];
  }

  function followUp() {
    const draft = data.draft;
    const pending = draft.status === "pending";
    const owner = isOwner() && pending;
    const review = (approve) => button(approve ? "Approve local delivery" : "Decline", async (event) => {
      await post("/review", { digest: draft.digest, approve }, event.currentTarget);
    }, approve ? "primary" : "");
    return [
      row(heading("Customer follow-up"), badge(pending ? "Awaiting review" : label(draft.status), pending ? "warn" : "")),
      muted("Account · ", data.account.name), muted("Recipient · ", person(draft.recipient)),
      muted("Channel · ", label(draft.channel)), muted("Attachments · ", draft.attachments.length
        ? draft.attachments.map((id) => file(id, data.files.find((f) => f.id === id)?.name || id)) : "None"),
      el("div", { class: "sa-letter" }, draft.body),
      muted("This demo records approved messages in the local outbox. No customer receives an email."),
      owner && row(review(true), review(false), button("Edit draft", () => edit(draft))),
      !isOwner() && pending && muted(data.current_sa ? person(data.current_sa) + " handles this review." : "Awaiting an active SA."),
    ];
  }

  function draftKey() {
    return JSON.stringify([data.draft?.digest, data.draft?.status, data.files]);
  }

  function edit(draft) {
    const text = el("textarea", { "aria-label": "Follow-up text", rows: 9, "data-edit": draftKey() });
    text.value = draft.body;
    const attachments = data.files.filter((f) => f.shareable).map((file) => el("label", {},
      el("input", { type: "checkbox", name: "attachment", value: file.id, checked: draft.attachments.includes(file.id) }),
      file.name));
    const save = button("Save for review", async () => {
      const selected = [...panel.querySelectorAll("input:checked")].map((e) => e.value);
      if (!text.value.trim()) return toast("Enter a message to review.", "bad");
      const updated = await post("/draft", {
        digest: draft.digest, body: text.value, recipient: draft.recipient, attachments: selected,
      }, save);
      if (updated && tab === "Follow-up") renderPanel();
    }, "primary");
    fill(panel, heading("Edit follow-up"), muted("To ", person(draft.recipient), " · ", data.account.name),
      text, attachments, muted("Saving creates a new draft for review."), row(save, button("Cancel", renderPanel)));
    text.focus();
  }

  const answers = el("div", { class: "sa-answers", role: "log", "aria-label": "Account questions" });
  let previousAnswers;
  const rules = el("div", { class: "sa-rules" });
  const input = el("textarea", { rows: 2, placeholder: "What do we still need to confirm?", required: true,
    "aria-label": "Ask about this workload" });
  function initChat() {
    previousAnswers = undefined;
    input.value = "";
    const send = el("button", { class: "btn primary", type: "submit" }, "Ask");
    const form = el("form", { onsubmit: async (event) => {
      event.preventDefault();
      const text = input.value.trim();
      if (!text || send.disabled) return;
      send.textContent = "Working…";
      const result = await post("/chat", { text }, send);
      send.textContent = "Ask";
      if (!result || !form.isConnected) return;
      if (input.value.trim() === text) input.value = "";
    } }, input, send);
    const notes = button("Add meeting notes", () => {
      if (!input.value.toLowerCase().startsWith("meeting notes:")) input.value = "Meeting notes: " + input.value;
      input.focus();
    }, "link");
    const prototype = button("Draft a proof of concept", () => {
      if (!input.value.toLowerCase().startsWith("proof of concept:")) input.value = "Proof of concept: " + input.value;
      input.focus();
    }, "link");
    fill(chat, heading("Ask about this workload"), answers, form,
      muted(notes, " to propose actions for review."), muted(prototype, " with the research model."), rules);
  }

  function renderChat() {
    if (JSON.stringify(data.answers) !== JSON.stringify(previousAnswers)) {
      previousAnswers = data.answers;
      const record = data.account.workloads.find((w) => w.id === workload);
      const entries = data.answers.map((a) => el("div", {},
        a.follow_up ? el("details", {}, el("summary", {}, "Reviewed note from Assistant"), a.question)
          : el("strong", {}, a.question),
        muted("Recorded status · ", label(record.state), " ", source(record.evidence)),
        a.prototype && muted("Untested draft for SA review. ",
          el("a", { href: url("/prototypes/" + a.ref), download: true }, "Download Markdown")),
        el("div", { html: markdown(a.reply || "Preparing an answer…") })));
      const latest = entries.pop();
      fill(answers, latest, entries.length > 0 && el("details", {}, el("summary", {}, "Earlier questions"), entries));
      answers.scrollTop = 0;
    }
    fill(rules, heading("Private permissions"),
      [["task_reminder", "reminders"], ["ae_request", "AE requests"]].map(([id, name]) => {
        const allowed = data.rules[id];
        const command = (allowed ? "Pause " : "Allow ") + name;
        return row(label(name), isOwner() ? button(command, (event) => post("/chat", { text: command }, event.currentTarget), "link")
          : muted(allowed ? "Allowed" : "Paused"));
      }), muted("Customer outreach always needs approval."));
  }

  picker.value = viewer;
  select(viewer, workload);
  picker.onchange = () => {
    select(picker.value, workload);
    refresh().catch((err) => toast(err.message, "bad"));
  };
  every(3500, refresh);
}
