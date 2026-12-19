import {
  state, fill, el, api, toast, every, onCleanup,
  uid, fmtTime, countdown, wfLink, badge, card, pageHead, markdown,
} from "./ui.js";

// The Session lab streams one Workflow over server-sent events.
const SUGGESTIONS = [
  "Check my portfolio now",
  "Check my portfolio every hour and send a report at 7am America/Los_Angeles",
  "Send my portfolio summary now",
  'Send me "hello" in 30 seconds',
  "Research competitor pricing in the background",
  "Prepare my briefing in 2 minutes",
  "Send me my briefing every Monday at 8am",
  "Share my latest report with dana@example.com",
  "Next time, lead with the decisions that need my attention.",
];

export function SessionView(root) {
  const user = state.user;
  const storageKey = `aoa.session.${user}`;
  let sessionId = localStorage.getItem(storageKey);
  let source = null;
  let lastSeq = 0;
  let connState = "off";
  let status = null;
  let sending = false;
  let disposed = false;
  const approvals = new Map();
  const pending = new Map();
  const accepted = new Set();
  const recentKey = storageKey + ".recent";
  const draftKey = (id) => storageKey + ".draft." + (id || "new");
  const readDraft = (id) => JSON.parse(sessionStorage.getItem(draftKey(id)) || "{}");
  const writeDraft = (id, draft) => sessionStorage.setItem(draftKey(id), JSON.stringify(draft));

  root.append(
    pageHead(
      "Session lab",
      "Try a separate conversation with the portfolio, briefing and memory examples. Report sharing requires approval. Deliveries stay in the local outbox.",
    ),
  );

  const typingText = el("span", {}, "Working…");
  const typing = el("div", { class: "typing", hidden: true }, el("span", { class: "dots" }, el("i"), el("i"), el("i")), typingText);
  const log = el("div", { class: "chat-log", role: "log", "aria-live": "polite" }, typing);
  const input = el("textarea", { placeholder: "Message the assistant…  (Enter to send, Shift+Enter for a new line)", rows: 2, "aria-label": "Message", "aria-describedby": "message-limit" });
  const mode = el(
    "select",
    { "aria-label": "How to deliver this message", title: "If a turn is already running, a message can join it or wait for the next turn" },
    el("option", { value: "auto" }, "Start or join a turn"),
    el("option", { value: "queue" }, "Queue for the next turn"),
  );
  const sendBtn = el("button", { class: "btn primary", onclick: send }, "Send");
  const messageHint = el("div", { class: "fine", id: "message-limit" });
  const conn = el("span", { class: "conn" });
  const suggestions = el(
    "select",
    { "aria-label": "Sample requests", onchange: () => {
      input.value = suggestions.value;
      suggestions.selectedIndex = 0;
      saveDraft();
      input.focus();
    } },
    el("option", { disabled: true, selected: true }, "Try a sample request…"),
    SUGGESTIONS.map((text) => el("option", {}, text)),
  );
  const side = el("aside", { class: "stack" });
  root.append(
    el(
      "div",
      { class: "chat-wrap" },
      el("section", { class: "chat" }, log, el("div", { class: "composer" }, suggestions, input, messageHint,
        el("div", { class: "bar" }, conn, el("div", { class: "row" }, mode, sendBtn)))),
      side,
    ),
  );

  input.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey && !e.isComposing) {
      e.preventDefault();
      send();
    }
  });
  input.addEventListener("input", saveDraft);
  mode.addEventListener("change", saveDraft);

  function saveDraft() {
    const old = readDraft(sessionId);
    const retryId = input.value.trim() === old.text?.trim() && mode.value === old.mode ? old.retryId : undefined;
    writeDraft(sessionId, { text: input.value, mode: mode.value, retryId });
  }

  function loadDraft() {
    const draft = readDraft(sessionId);
    input.value = draft.text || "";
    mode.value = draft.mode || "auto";
  }

  function renderComposer() {
    const locked = sending || status?.closed === true;
    input.disabled = mode.disabled = sendBtn.disabled = suggestions.disabled = locked;
    const limits = state.config?.message_limits;
    messageHint.textContent = status?.closed ? "Start a new session to send another message."
      : limits ? limits.characters.toLocaleString() + " characters · " + limits.encoded_bytes / 1024 + " KiB encoded limit" : "";
  }

  const add = (node) => {
    log.insertBefore(node, typing);
    log.scrollTop = log.scrollHeight;
  };
  const sys = (text, kind = "") => el("div", { class: `sys ${kind}` }, text);

  function emptyState(note = "") {
    fill(log,
      el(
        "div",
        { class: "sys", style: "margin:auto; flex-direction:column; text-align:center; gap:10px" },
        el("div", { style: "font-size:15px; color:var(--text); font-weight:600" }, "No session yet"),
        note ? el("div", {}, note) : null,
        el("div", {}, "Start one, or just send a message."),
        el("button", { class: "btn primary", onclick: newSession }, "Start a session"),
      ),
      typing,
    );
  }

  function resetLog() {
    fill(log, typing);
    lastSeq = 0;
    approvals.clear();
    pending.clear();
    accepted.clear();
  }

  const DISPOSITION = {
    started: ["started a turn", "info"],
    joined: ["joined the running turn", "accent"],
    queued: ["queued for the next turn", "warn"],
    duplicate: ["duplicate, ignored", ""],
  };

  function userMsg(text, disposition, isPending = false) {
    const [label, kind] = DISPOSITION[disposition] || ["sending…", ""];
    return el("div", { class: `msg user${isPending ? " pending" : ""}` }, el("div", { class: "bubble" }, text), el("div", { class: "meta" }, badge(label, kind)));
  }

  function assistantMsg(text) {
    return el("div", { class: "msg assistant" }, el("div", { class: "bubble md", html: markdown(text) }), el("div", { class: "meta" }, "Assistant"));
  }

  function approvalCard(event) {
    const d = event.data;
    const report = d.tool === "share_report" ? d.input?.report : null;
    const params = Object.entries(d.input || {}).filter(([key]) => key !== "report" || !report);
    const statusEl = badge("Waiting for you", "warn", { pulse: true });
    const timer = el("span", { class: "fine" });
    const error = el("span", { class: "fine", style: "color:var(--bad)" });
    const approveBtn = el("button", { class: "btn good small", onclick: () => decide(true) }, "Approve");
    const denyBtn = el("button", { class: "btn small", onclick: () => decide(false) }, "Deny");
    const node = el(
      "div",
      { class: "approval" },
      el("div", { class: "approval-head" }, el("span", { class: "approval-title" }, `Approve ${humanTool(d.tool)}?`), statusEl),
      el("div", { class: "fine" }, "Review the recipient, note, and report below. Approval covers this exact content. This sample records the share locally; no email is sent."),
      params.length
        ? el("dl", { class: "kv params" }, params.map(([k, v]) => [el("dt", {}, k), el("dd", {}, typeof v === "string" ? v : JSON.stringify(v))]))
        : null,
      report ? el("div", { class: "approval-report" },
        el("strong", {}, report.title),
        el("div", { class: "md", html: markdown(report.body) }),
      ) : null,
      el("div", { class: "actions" }, approveBtn, denyBtn, timer, error),
      el("div", { class: "fine mono" }, `approval ${d.approval_id} · digest ${d.digest}`),
    );
    const entry = { node, statusEl, timer, buttons: [approveBtn, denyBtn], expires: Date.parse(d.expires_at), state: "pending" };
    approvals.set(d.approval_id, entry);

    async function decide(approve) {
      entry.buttons.forEach((b) => (b.disabled = true));
      error.textContent = "";
      try {
        await api(`/api/sessions/${encodeURIComponent(sessionId)}/approvals`, {
          method: "POST",
          body: { approval_id: d.approval_id, digest: d.digest, approve },
        });
      } catch (err) {
        error.textContent = err.message;
        entry.buttons.forEach((b) => (b.disabled = false));
      }
    }
    return node;
  }

  function settleApproval(id, outcome) {
    const entry = approvals.get(id);
    if (!entry) return;
    entry.state = outcome;
    entry.node.className = `approval ${outcome}`;
    entry.buttons.forEach((b) => b.remove());
    entry.timer.textContent = outcome === "expired" ? "Nothing was done; you were notified." : "";
    const [text, kind] = { approved: ["Approved", "ok"], denied: ["Denied", ""], expired: ["Expired", "bad"] }[outcome];
    entry.statusEl.replaceWith((entry.statusEl = badge(text, kind)));
  }

  every(1000, () => {
    for (const entry of approvals.values()) {
      if (entry.state !== "pending") continue;
      const left = entry.expires - Date.now();
      entry.timer.textContent = left > 0 ? `Expires in ${countdown(left)}` : "Expiring…";
    }
  });

  function renderEvent(event) {
    switch (event.kind) {
      case "session_started":
        // Always first, even if the opening message's bubble was drawn before the stream connected.
        log.prepend(sys("Session started"));
        break;
      case "message_accepted": {
        const id = event.data.message_id;
        accepted.add(id);
        const node = userMsg(event.text, event.data.disposition);
        const waiting = pending.get(id);
        if (waiting) {
          waiting.replaceWith(node);
          pending.delete(id);
        } else add(node);
        break;
      }
      case "turn_started":
        break;
      case "assistant":
        add(assistantMsg(event.text));
        break;
      case "approval_requested":
        add(approvalCard(event));
        break;
      case "approval_approved":
      case "approval_denied":
      case "approval_expired":
        settleApproval(event.data.approval_id, event.kind.replace("approval_", ""));
        break;
      case "timer_set":
        add(sys(`⏰ Timer set for ${fmtTime(event.data.fires_at)}: ${event.text}`));
        break;
      case "timer_fired":
        add(sys(`⏰ Timer fired: ${event.text}`));
        break;
      case "timer_cancelled":
        add(sys(`Reminder cancelled: ${event.text}`));
        break;
      case "research_ready":
        add(sys("Research finished. The result is queued for this chat."));
        break;
      case "turn_failed":
        add(sys(`The turn failed: ${event.text}`, "error"));
        break;
      default:
        add(sys(event.text));
    }
  }

  function applyStatus() {
    if (!status) return;
    const waitingForYou = status.pending_approvals.length > 0;
    typing.hidden = !status.turn_running;
    typingText.textContent = waitingForYou ? "Waiting for your approval…" : "Working…";
    renderComposer();
    renderSide();
  }

  const CONN = {
    connecting: ["Connecting…", ""],
    live: ["Live", "live"],
    reconnecting: ["Reconnecting…", "off"],
    off: ["Disconnected (the session keeps running)", "off"],
    waiting: ["Waiting for a worker…", "off"],
    closed: ["Session closed", ""],
    none: ["No session", ""],
  };

  function setConn(value) {
    connState = value;
    const [text, kind] = CONN[value];
    conn.className = `conn ${kind}`;
    fill(conn, el("span", { class: `dot${value === "live" ? " pulse" : ""}` }), text);
    renderSide();
  }

  function connect(since = lastSeq) {
    if (!sessionId) return;
    source?.close();
    setConn("connecting");
    // Each SSE event id is the session's event number. If the connection
    // drops, the browser reconnects with Last-Event-ID and resumes there.
    const stream = new EventSource(`/api/sessions/${encodeURIComponent(sessionId)}/events?since=${since}`);
    source = stream;
    const listen = (event, fn) => stream.addEventListener(event, (e) => {
      if (!disposed && stream === source) fn(e);
    });
    listen("open", () => setConn("live"));
    listen("reset", () => {
      resetLog();
      add(sys("Reconnected from the beginning of the available conversation."));
    });
    listen("history_truncated", () => add(sys("Earlier events are outside the recent conversation window.")));
    listen("session", (e) => {
      const event = JSON.parse(e.data);
      if (event.seq <= lastSeq) return;
      lastSeq = event.seq;
      renderEvent(event);
    });
    listen("unavailable", () => setConn("waiting"));
    listen("status", (e) => {
      if (connState !== "live") setConn("live");
      status = JSON.parse(e.data);
      applyStatus();
      if (status.closed && !status.turn_running && !status.queued_messages && lastSeq >= status.last_seq) {
        stream.close();
        setConn("closed");
      }
    });
    listen("gone", () => {
      stream.close();
      localStorage.setItem(recentKey, JSON.stringify(recentSessions().filter((id) => id !== sessionId)));
      if (localStorage.getItem(storageKey) === sessionId) localStorage.removeItem(storageKey);
      sessionId = null;
      status = null;
      loadDraft();
      renderComposer();
      setConn("none");
      emptyState("The previous session no longer exists on this Temporal server.");
    });
    listen("error", () => {
      if (connState === "off" || connState === "closed") return;
      setConn(stream.readyState === EventSource.CLOSED ? "off" : "reconnecting");
    });
  }
  onCleanup(() => {
    disposed = true;
    source?.close();
  });

  function recentSessions() {
    return JSON.parse(localStorage.getItem(recentKey) || "[]");
  }

  function selectSession(id) {
    localStorage.setItem(recentKey, JSON.stringify([...new Set([id, ...recentSessions()])]));
    localStorage.setItem(storageKey, id);
    sessionId = id;
    status = null;
    if (!disposed) {
      resetLog();
      loadDraft();
      renderComposer();
      connect(0);
    }
  }

  async function createSession() {
    const result = await api("/api/sessions", { method: "POST", body: { user } });
    if (!sessionId) {
      writeDraft(result.session_id, readDraft(null));
      sessionStorage.removeItem(draftKey(null));
    }
    selectSession(result.session_id);
    return sessionId;
  }

  async function newSession() {
    if (sending) return;
    sending = true;
    renderComposer();
    try {
      await createSession();
    } catch (err) {
      if (!disposed) toast(err.message, "bad");
    } finally {
      sending = false;
      if (!disposed) renderComposer();
    }
  }

  async function send() {
    const text = input.value.trim();
    if (!text || sending || status?.closed) return;
    const limit = state.config?.message_limits?.characters;
    if (limit && [...text].length > limit) return toast("Shorten this message to " + limit.toLocaleString() + " characters.", "bad");
    const deliveryMode = mode.value;
    sending = true;
    renderComposer();
    let id = sessionId;
    let clientId;
    let node = null;
    try {
      id = id || await createSession();
      const draft = readDraft(id);
      const retry = draft.retryId && draft.text?.trim() === text && draft.mode === deliveryMode;
      // Keep the logical ID across an uncertain reply, including after navigation.
      clientId = retry ? draft.retryId : uid();
      writeDraft(id, { text, mode: deliveryMode, retryId: clientId });
      if (!disposed && sessionId === id) {
        if (!accepted.has(clientId)) {
          node = userMsg(text, null, true);
          pending.set(clientId, node);
          add(node);
        }
        input.value = "";
      }
      const receipt = await api(`/api/sessions/${encodeURIComponent(id)}/messages`, {
        method: "POST",
        body: { text, mode: deliveryMode, client_message_id: clientId },
      });
      if (readDraft(id).retryId === clientId) writeDraft(id, { text: "", mode: deliveryMode });
      if (!disposed && sessionId === id && receipt.disposition === "duplicate") {
        node?.remove();
        pending.delete(clientId);
        toast("This message was already accepted.");
      }
    } catch (err) {
      if (!disposed && sessionId === id) {
        node?.remove();
        pending.delete(clientId);
        input.value = text;
        toast(err.status != null ? err.message : "Could not confirm this send. Retry to send the same message.", "bad");
      }
    } finally {
      sending = false;
      if (!disposed) {
        renderComposer();
        input.focus();
      }
    }
  }

  function renderSide() {
    const s = status;
    const recent = [...new Set([sessionId, ...recentSessions()])].filter(Boolean);
    const picker = el("select", { "aria-label": "Recent sessions", onchange: (event) => {
      if (!sending) selectSession(event.target.value);
    } }, recent.map((id) => el("option", { value: id }, id)));
    picker.value = sessionId;
    const sessionCard = sessionId
      ? card(
          "Session",
          el(
            "dl",
            { class: "kv" },
            el("dt", {}, "Id"),
            el("dd", {}, el("code", {}, sessionId)),
            el("dt", {}, "State"),
            el(
              "dd",
              { class: "chips" },
              !s ? badge("…") : s.closed ? badge("Closed") : s.turn_running ? badge("Turn running", "info", { pulse: true }) : badge("Idle", "ok"),
              s && s.pending_approvals.length ? badge(`${s.pending_approvals.length} awaiting approval`, "warn") : null,
              s && s.queued_messages ? badge(`${s.queued_messages} queued`, "warn") : null,
              s?.pending_research?.length && !s.closed ? badge(`Research in progress (${s.pending_research.length})`, "info") : null,
              s && s.pending_timers.length ? badge(`${s.pending_timers.length} timer${s.pending_timers.length === 1 ? "" : "s"} pending`, "accent") : null,
            ),
            s && s.pending_timers.length ? el("dt", {}, "Timers") : null,
            s && s.pending_timers.length
              ? el("dd", {}, s.pending_timers.map((t) => el("div", { class: "fine" }, `${fmtTime(t.fires_at)} · ${t.note}`)))
              : null,
            el("dt", {}, "Stream"),
            el("dd", {}, CONN[connState][0]),
            el("dt", {}, "Last event"),
            el("dd", {}, `#${lastSeq}`),
          ),
          el("p", { class: "hint", style: "margin-top:10px" }, wfLink(`session-${sessionId}`)),
          recent.length > 1 ? el("label", { class: "field" }, "Recent sessions", picker) : null,
          el(
            "div",
            { class: "row" },
            connState === "off"
              ? el("button", { class: "btn small primary", onclick: () => (connect(lastSeq), toast(`Resuming from event #${lastSeq}`)) }, "Reconnect")
              : el(
                  "button",
                  {
                    class: "btn small",
                    disabled: connState === "closed",
                    onclick: () => {
                      source?.close();
                      setConn("off");
                    },
                  },
                  "Disconnect",
                ),
            el(
              "button",
              {
                class: "btn small",
                onclick: newSession,
              },
              "New session",
            ),
            el(
              "button",
              {
                class: "btn small danger",
                disabled: !s || s.closed,
                onclick: async () => {
                  try {
                    await api(`/api/sessions/${encodeURIComponent(sessionId)}/close`, { method: "POST" });
                    toast("Close requested. Queued messages still finish.");
                  } catch (err) {
                    toast(err.message, "bad");
                  }
                },
              },
              "Close",
            ),
          ),
        )
      : card("Session", el("p", { class: "hint" }, "No session for this user yet."), el("button", { class: "btn primary", onclick: newSession }, "Start a session"));

    fill(side,
      sessionCard,
      card(
        "Things to try",
        el(
          "ul",
          { class: "hint", style: "padding-left:18px; margin:0; display:flex; flex-direction:column; gap:6px" },
          el("li", {}, "Start research, then send a second request before the answer arrives."),
          el("li", {}, "Set a reminder, then ask to cancel it."),
          el("li", {}, "Disconnect while a report share awaits approval. Reconnect to pick up where you left off."),
          el("li", {}, "Set a weekly briefing and check its next run in ", el("a", { href: "#briefings" }, "Briefings"), "."),
        ),
      ),
    );
  }

  loadDraft();
  renderComposer();
  renderSide();
  if (sessionId) {
    localStorage.setItem(recentKey, JSON.stringify([...new Set([sessionId, ...recentSessions()])]));
    resetLog();
    connect(0);
  } else {
    setConn("none");
    emptyState();
  }
}

function humanTool(name) {
  return {
    share_report: "sharing your report",
    write_report: "writing a report",
    set_weekly_briefing: "setting your weekly briefing",
    get_weekly_briefing: "checking your weekly briefing",
    cancel_weekly_briefing: "cancelling your weekly briefing",
  }[name] || (name || "this action").replace(/_/g, " ");
}
