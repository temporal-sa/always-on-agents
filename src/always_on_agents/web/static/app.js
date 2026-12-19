// Each view registers cleanup for its own streams, timers and listeners.
// Keep the original #assistant deep link for the Session lab.
import { HomeView } from "./home.js";
import { AccountsView } from "./sa.js";
import { SessionView } from "./session.js";
import { PortfolioView, BriefingsView, MemoryView } from "./reports.js";
import { WorkspaceView, OperationsView } from "./operations.js";
import { SAFE_ID, providers, state, $, fill, el, api, toast, badge } from "./ui.js";

const VIEWS = {
  home: HomeView,
  accounts: AccountsView,
  assistant: SessionView,
  portfolio: PortfolioView,
  briefings: BriefingsView,
  memory: MemoryView,
  workspace: WorkspaceView,
  operations: OperationsView,
};

function route() {
  state.cleanup.splice(0).forEach((fn) => fn());
  state.refreshErrors.clear();
  const name = Object.hasOwn(VIEWS, location.hash.slice(1)) ? location.hash.slice(1) : "home";
  document.body.classList.toggle("at-home", name === "home");
  document.body.classList.toggle("at-accounts", name === "accounts");
  const title = { home: "Always-on Assistant", accounts: "Accounts · Always-on Assistant" };
  document.title = title[name] || "Examples · Always-on Assistant";
  document.querySelectorAll(".nav a").forEach((a) => {
    const current = a.dataset.view === name;
    a.classList.toggle("active", current);
    if (current) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
  const root = $("#view");
  fill(root);
  root.scrollTop = 0;
  VIEWS[name](root);
}

function renderEnv() {
  const c = state.config;
  const env = $("#env");
  if (!c) {
    fill(env, el("div", { class: "row" }, badge("Server unreachable", "bad")));
    return;
  }
  const provider = providers[c.model_provider] || c.model_provider;
  fill(env,
    el("div", { class: "row" }, "Configured default", badge(provider, "accent")),
    el("code", { style: "overflow-wrap:anywhere" }, c.model),
    el("div", { class: "row" }, "Namespace ", el("code", {}, c.namespace)),
    el(
      "div",
      { class: "row" },
      el("a", { href: `${c.temporal_ui}/namespaces/${encodeURIComponent(c.namespace)}/workflows`, target: "_blank", rel: "noopener" }, "Temporal UI ↗"),
    ),
  );
}

async function boot() {
  const userInput = $("#user");
  userInput.value = state.user;
  userInput.addEventListener("change", () => {
    const value = userInput.value.trim();
    if (!SAFE_ID.test(value)) {
      toast("User ids are letters, digits, '-' or '_'.", "bad");
      userInput.value = state.user;
      return;
    }
    state.user = value;
    localStorage.setItem("aoa.user", value);
    route();
  });
  try {
    state.config = await api("/api/config");
  } catch (err) {
    toast(`Cannot reach the server: ${err.message}`, "bad");
  }
  renderEnv();
  window.addEventListener("hashchange", route);
  route();
}

boot();
