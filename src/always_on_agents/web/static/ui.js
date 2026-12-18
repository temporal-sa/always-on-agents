// Shared browser state and rendering helpers for the assistant and labs.
export const SAFE_ID = /^[A-Za-z0-9_-]{1,48}$/;
export const providers = { anthropic: "Anthropic", bedrock: "Amazon Bedrock", openai: "OpenAI", ollama: "Ollama" };

export const state = {
  user: localStorage.getItem("aoa.user") || "alice",
  config: null,
  cleanup: [],
  refreshErrors: new Map(),
};

export const $ = (sel, root = document) => root.querySelector(sel);

// Like node.replaceChildren(), but skips null/false (the DOM would print them as text).
export function fill(node, ...children) {
  node.replaceChildren(...children.flat(Infinity).filter((c) => c != null && c !== false));
}

export function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value == null || value === false) continue;
    if (key === "class") node.className = value;
    else if (key === "html") node.innerHTML = value; // only for markdown(), which escapes its input
    else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else if (key in node && typeof value !== "string") node[key] = value;
    else node.setAttribute(key, value === true ? "" : value);
  }
  for (const child of children.flat(Infinity)) {
    if (child == null || child === false) continue;
    node.append(child instanceof Node ? child : String(child));
  }
  return node;
}

const esc = (s) =>
  String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

export async function api(path, { method = "GET", body } = {}) {
  const res = await fetch(path, {
    method,
    headers: body ? { "Content-Type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { detail: text };
  }
  if (!res.ok) {
    const detail = data?.detail;
    const message = typeof detail === "string" ? detail : Array.isArray(detail)
      ? detail.map((item) => item.msg).join(". ") : res.statusText;
    throw Object.assign(new Error(message), { status: res.status });
  }
  return data;
}

export function toast(message, kind = "") {
  const node = el("div", { class: `toast ${kind}` }, message);
  $("#toasts").append(node);
  setTimeout(() => node.remove(), kind === "bad" ? 6000 : 3500);
}

export function every(ms, fn) {
  let stopped = false;
  let busy = false;
  const key = Symbol("refresh");
  function showErrors() {
    const root = $("#view");
    let warning = $(".refresh-warning", root);
    if (!state.refreshErrors.size) {
      warning?.remove();
      return;
    }
    if (!warning) {
      warning = el("div", { class: "refresh-warning", role: "status", "aria-live": "polite" });
      root.prepend(warning);
    }
    warning.textContent = `Some data could not refresh. Displayed values may be out of date. ${[...new Set(state.refreshErrors.values())].join(" ")}`;
  }
  const tick = async () => {
    if (stopped || busy) return;
    busy = true;
    try {
      await fn();
      if (!stopped && state.refreshErrors.delete(key)) showErrors();
    } catch (err) {
      if (!stopped) {
        state.refreshErrors.set(key, err.message || "The server is unavailable.");
        showErrors();
      }
    } finally {
      busy = false;
    }
  };
  tick();
  const id = setInterval(tick, ms);
  state.cleanup.push(() => {
    stopped = true;
    clearInterval(id);
    state.refreshErrors.delete(key);
  });
}

export const onCleanup = (fn) => state.cleanup.push(fn);
export const uid = () => (crypto.randomUUID ? crypto.randomUUID() : String(Math.random()).slice(2)).replace(/-/g, "").slice(0, 12);

export function fmtTime(iso) {
  if (!iso) return "–";
  const d = new Date(iso);
  const sameDay = d.toDateString() === new Date().toDateString();
  return sameDay
    ? d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit", second: "2-digit" })
    : d.toLocaleString([], { weekday: "short", month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
}

export function ago(iso) {
  if (!iso) return "";
  const s = Math.round((Date.now() - Date.parse(iso)) / 1000);
  if (s < 60) return `${Math.max(s, 0)}s ago`;
  if (s < 3600) return `${Math.round(s / 60)}m ago`;
  if (s < 86400) return `${Math.round(s / 3600)}h ago`;
  return `${Math.round(s / 86400)}d ago`;
}

export function countdown(ms) {
  if (ms <= 0) return "0:00";
  const total = Math.ceil(ms / 1000);
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = String(total % 60).padStart(2, "0");
  return h ? `${h}:${String(m).padStart(2, "0")}:${s}` : `${m}:${s}`;
}

export function wfLink(workflowId, label = "Open in Temporal UI") {
  const c = state.config;
  if (!c) return null;
  const href = `${c.temporal_ui}/namespaces/${encodeURIComponent(c.namespace)}/workflows/${encodeURIComponent(workflowId)}`;
  return el("a", { href, target: "_blank", rel: "noopener" }, `${label} ↗`);
}

export function badge(text, kind = "", { pulse = false } = {}) {
  return el("span", { class: `badge ${kind}` }, pulse ? el("span", { class: "dot pulse" }) : null, text);
}

export function statusBadge(status) {
  const map = {
    RUNNING: ["Running", "info", true],
    COMPLETED: ["Completed", "ok"],
    FAILED: ["Failed", "bad"],
    TERMINATED: ["Terminated", "bad"],
    CANCELED: ["Canceled", "warn"],
    TIMED_OUT: ["Timed out", "bad"],
    CONTINUED_AS_NEW: ["Continued", "accent"],
    UNKNOWN: ["Status unavailable", "warn"],
  };
  const [text, kind, pulse] = map[status] || [status || "–", ""];
  return badge(text, kind, { pulse });
}

export function executionDetail(execution) {
  if (execution.status === "UNKNOWN") return "The execution may not have started, or its history is no longer retained.";
  if (execution.status !== "RUNNING") return execution.status === "COMPLETED" ? "Completed; see the local ledger for delivery." : "Execution stopped. Open its history for the failure or cancellation details.";
  if (execution.starts_at) return "Scheduled to start at " + fmtTime(execution.starts_at) + ".";
  const steps = {
    claim_vm: "Waiting for a workspace",
    restore_workspace: "Restoring files",
    prepare_portfolio_check: "Preparing inputs",
    assess_portfolio: "Analyzing portfolio",
    save_portfolio_finding: "Saving finding",
    snapshot_workspace: "Saving files before releasing compute",
    deliver_portfolio: "Writing to the local delivery provider",
  };
  return execution.pending.length
    ? execution.pending.map((p) => `${steps[p.activity] || p.activity.replace(/_/g, " ")}${p.attempt > 1 ? ` · retry attempt ${p.attempt}` : ""}`).join("; ")
    : "Running or waiting for a worker.";
}

export function card(title, ...children) {
  const head = Array.isArray(title)
    ? el("div", { class: "card-head" }, el("h2", {}, title[0]), title[1])
    : el("div", { class: "card-head" }, el("h2", {}, title));
  return el("section", { class: "card" }, head, ...children);
}

export function pageHead(title, text, right = null) {
  return el("div", { class: "page-head" }, el("div", {}, el("h1", {}, title), el("p", {}, text)), right);
}

// Small, safe Markdown renderer for reports and replies: escapes first.
function inline(text) {
  return esc(text)
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>")
    .replace(/(^|[^*\w])\*([^*\s][^*]*?)\*(?!\*)/g, "$1<em>$2</em>");
}

export function markdown(src) {
  const lines = String(src ?? "").replace(/\r/g, "").split("\n");
  let html = "";
  let para = [];
  const lists = [];
  const flush = () => {
    if (para.length) html += `<p>${inline(para.join(" "))}</p>`;
    para = [];
  };
  const close = (indent = -1) => {
    while (lists.length && lists.at(-1).indent > indent) html += `</li></${lists.pop().type}>`;
  };
  for (const raw of lines) {
    if (!raw.trim()) {
      flush();
      close();
      continue;
    }
    const heading = raw.match(/^(#{1,6})\s+(.*)$/);
    if (heading) {
      flush();
      close();
      const level = Math.min(heading[1].length, 3);
      html += `<h${level}>${inline(heading[2])}</h${level}>`;
      continue;
    }
    const item = raw.match(/^(\s*)([-*]|\d+\.)\s+(.*)$/);
    if (item) {
      flush();
      const indent = item[1].replace(/\t/g, "  ").length;
      const type = /\d/.test(item[2]) ? "ol" : "ul";
      close(indent);
      if (lists.length && lists.at(-1).indent === indent) html += "</li><li>";
      else {
        html += `<${type}><li>`;
        lists.push({ type, indent });
      }
      html += inline(item[3]);
      continue;
    }
    if (lists.length) {
      html += " " + inline(raw.trim());
      continue;
    }
    para.push(raw.trim());
  }
  flush();
  close();
  return html;
}
