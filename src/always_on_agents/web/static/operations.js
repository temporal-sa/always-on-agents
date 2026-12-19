import {
  SAFE_ID, state, $, fill, el, api, toast, every,
  fmtTime, wfLink, badge, card, pageHead,
} from "./ui.js";

// ---------------------------------------------------------------------------
// Workspace: hot pool + save-and-release lease
// ---------------------------------------------------------------------------

export function WorkspaceView(root) {
  const user = state.user;
  root.append(
    pageHead(
      "Workspace",
      "A controller Workflow keeps sandbox VMs warm. A workspace lease claims one, restores saved files, and when the workspace goes idle it saves the files, records that, and only then releases the VM. (VMs here are local folders.)",
    ),
  );

  const poolBody = el("div");
  const poolCard = card("VM pool", poolBody);
  async function refreshPool() {
    const p = await api("/api/pool");
    if (!p.running) {
      const target = el("input", { type: "number", min: 0, max: 10, value: 2 });
      const tick = el("input", { type: "number", min: 1, max: 600, value: 10 });
      fill(poolBody,
        el("p", { class: "hint" }, "The pool controller is not running."),
        el(
          "div",
          { class: "row" },
          el("label", { class: "field", style: "width:120px" }, "Keep ready", target),
          el("label", { class: "field", style: "width:140px" }, "Check every (s)", tick),
          el(
            "button",
            {
              class: "btn primary",
              onclick: async () => {
                await api("/api/pool", { method: "POST", body: { target_ready: Number(target.value), tick_seconds: Number(tick.value) } });
                refreshPool();
              },
            },
            "Start pool",
          ),
        ),
      );
      return;
    }
    const claimed = Object.entries(p.claimed || {});
    fill(poolBody,
      el("div", { class: "row", style: "margin-bottom:10px" }, badge(`${p.ready.length} ready`, "ok"), badge(`${claimed.length} claimed`, "accent"), p.waiting_claims ? badge(`${p.waiting_claims} waiting`, "warn") : null, badge(`${p.creates_in_window} created this minute`)),
      el(
        "div",
        { class: "vms" },
        p.ready.map((vm) => el("div", { class: "vm ready" }, el("code", {}, vm), el("div", { class: "src", style: "color:var(--ok)" }, "ready"))),
        claimed.map(([vm, ws]) => el("div", { class: "vm claimed" }, el("code", {}, vm), el("div", { style: "color:var(--accent)" }, `claimed by ${ws}`))),
      ),
      el("p", { class: "hint", style: "margin-top:10px" }, wfLink(state.config?.pool_workflow_id || "workspace-pool")),
    );
  }
  every(2000, refreshPool);

  const wsKey = `aoa.workspace.${user}`;
  const wsId = el("input", { value: localStorage.getItem(wsKey) || `${user}-ws`, "aria-label": "Workspace id" });
  const idle = el("input", { type: "number", min: 5, value: 60, "aria-label": "Idle seconds" });
  const leaseBody = el("div");
  const filesBody = el("div");
  const fileName = el("input", { value: "notes.md", "aria-label": "File name" });
  const fileText = el("textarea", { rows: 3, placeholder: "Write something the agent would keep between turns…", "aria-label": "File contents" });
  const drafts = new Map();
  let selectedId = wsId.value.trim();
  let selectionVersion = 0;
  let activeId = null;

  const leaseCard = card(
    "Workspace lease",
    el(
      "div",
      { class: "row" },
      el("label", { class: "field grow" }, "Workspace", wsId),
      el("label", { class: "field", style: "width:150px" }, "Release after idle (s)", idle),
      el(
        "button",
        {
          class: "btn primary",
          onclick: async () => {
            const id = wsId.value.trim();
            if (!SAFE_ID.test(id)) return toast("Workspace ids are letters, digits, '-' or '_'.", "bad");
            localStorage.setItem(wsKey, id);
            try {
              const result = await api(`/api/workspaces/${id}/open`, { method: "POST", body: { idle_seconds: Number(idle.value) } });
              toast(result.opened ? `Opening ${id}` : `${id} is already open with its original idle timeout.`);
              await refreshLease();
            } catch (err) {
              toast(err.message, "bad");
            }
          },
        },
        "Open",
      ),
    ),
    leaseBody,
    // The editor lives outside the refreshing body so polling never steals focus while you type.
    el(
      "div",
      { class: "lease-editor", hidden: true, style: "margin-top:12px" },
      el("div", { class: "row" }, el("label", { class: "field", style: "width:160px" }, "File", fileName), el("div", { class: "grow" })),
      fileText,
      el(
        "div",
        { class: "row", style: "margin-top:8px" },
        el(
          "button",
          {
            class: "btn small primary",
            onclick: async () => {
              const id = activeId;
              if (!id || id !== wsId.value.trim()) return;
              try {
                await api(`/api/workspaces/${id}/files`, { method: "POST", body: { name: fileName.value.trim(), text: fileText.value } });
                toast(`Saved ${fileName.value} (idle timer reset)`);
                await refreshLease();
              } catch (err) {
                toast(err.message, "bad");
              }
            },
          },
          "Write file",
        ),
        el(
          "button",
          {
            class: "btn small",
            onclick: async () => {
              const id = activeId;
              if (!id || id !== wsId.value.trim()) return;
              try {
                await api(`/api/workspaces/${id}/finish`, { method: "POST" });
                toast("Saving and releasing now");
              } catch (err) {
                toast(err.message, "bad");
              }
            },
          },
          "Save and release now",
        ),
      ),
    ),
    filesBody,
  );
  const editor = $(".lease-editor", leaseCard);
  wsId.addEventListener("input", () => {
    const id = wsId.value.trim();
    if (id === selectedId) return;
    drafts.set(selectedId, { name: fileName.value, text: fileText.value });
    selectedId = id;
    selectionVersion++;
    activeId = null;
    editor.hidden = true;
    const draft = drafts.get(id);
    fileName.value = draft?.name || "notes.md";
    fileText.value = draft?.text || "";
    fill(leaseBody, el("p", { class: "hint" }, SAFE_ID.test(id) ? "Checking workspace…" : "Enter a valid workspace ID."));
    fill(filesBody);
  });

  const STAGES = ["claiming", "restoring", "active", "saving", "releasing", "released"];
  async function refreshLease() {
    const id = wsId.value.trim();
    if (!SAFE_ID.test(id)) return;
    const version = selectionVersion;
    const w = await api(`/api/workspaces/${id}`);
    if (id !== wsId.value.trim() || version !== selectionVersion) return;
    const active = w.exists && w.status === "RUNNING" && w.stage === "active";
    activeId = active ? id : null;
    editor.hidden = !active;
    if (!w.exists) {
      fill(leaseBody, el("p", { class: "hint", style: "margin-top:12px" }, "Not opened yet.", w.latest_snapshot ? ` Last saved snapshot: ${w.latest_snapshot}.` : ""));
      fill(filesBody);
      return;
    }
    const idx = STAGES.indexOf(w.stage);
    fill(
      leaseBody,
      el("div", { class: "steps", style: "margin-top:12px" }, STAGES.map((s, i) => el("span", { class: `step ${i < idx || w.stage === "released" ? "done" : i === idx ? "now" : ""}` }, s))),
      el(
        "dl",
        { class: "kv", style: "margin-top:8px" },
        el("dt", {}, "VM"),
        el("dd", {}, el("code", {}, w.vm_id || "–")),
        el("dt", {}, "Last snapshot"),
        el("dd", {}, el("code", {}, w.latest_snapshot || "none yet")),
        el("dt", {}, "Workflow"),
        el("dd", {}, wfLink(w.workflow_id)),
      ),
      active ? null : el("p", { class: "hint", style: "margin-top:10px" }, w.stage === "released"
        ? "Saved and released. Open it again to restore the files on a fresh VM."
        : w.status === "RUNNING" ? "Working…" : "Lease " + w.stage.replaceAll("_", " ") + ". Open it again to restore the latest saved files."),
    );
    fill(
      filesBody,
      active
        ? w.files.length
          ? w.files.map((f) => el("div", { class: "file" }, el("code", {}, f.name), el("pre", {}, f.text),
            f.truncated ? el("p", { class: "fine" }, "Preview of the first 4,000 characters. The full file is retained in the workspace.") : null))
          : el("div", { class: "empty" }, "No files yet. Write one, let the workspace go idle, then open it again: the file comes back from the snapshot.")
        : null,
    );
  }
  every(1500, refreshLease);

  root.append(el("div", { class: "stack" }, poolCard, leaseCard));
}

// ---------------------------------------------------------------------------
// Operations: recovery drills
// ---------------------------------------------------------------------------

export function OperationsView(root) {
  root.append(
    pageHead(
      "Operations",
      "Break things on purpose, then check what woke, what repeated, and what reached the outside world. Faults apply to the next calls at that point, across all users.",
    ),
  );

  const faultPoints = state.config?.fault_points || [];
  const point = el("select", { "aria-label": "Fault point" }, faultPoints.map((p) => el("option", { value: p }, p)));
  const count = el("input", { type: "number", min: 1, max: 1000, value: 2, "aria-label": "Count" });
  const mode = el("select", { "aria-label": "Mode" }, el("option", { value: "error" }, "fail with an error (retryable)"), el("option", { value: "crash" }, "crash the worker process"));
  const faultsBody = el("div");
  const faultCard = card(
    "Inject a fault",
    el("p", { class: "hint" }, "Try write_report ×2, then ask the assistant for a briefing: it runs as one coarse Activity, so the whole turn repeats. Or publish_memory ×3, then send the assistant three messages: publication retries from the saved proposal (×8 exhausts the retries and raises an alert). Crash mode kills the worker; restart it to recover."),
    el(
      "div",
      { class: "row" },
      el("label", { class: "field grow" }, "Point", point),
      el("label", { class: "field", style: "width:80px" }, "Next", count),
      el("label", { class: "field grow" }, "Mode", mode),
      el(
        "button",
        {
          class: "btn primary",
          disabled: !faultPoints.length,
          onclick: async () => {
            const amount = Number(count.value);
            if (!Number.isInteger(amount) || amount < 1 || amount > 1000) {
              toast("Fault count must be a whole number from 1 to 1,000.", "bad");
              return;
            }
            if (mode.value === "crash" && !confirm("This will kill the worker process the next time that point runs. Continue?")) return;
            try {
              await api("/api/faults", { method: "POST", body: { point: point.value, count: amount, mode: mode.value } });
              await refreshFaults();
            } catch (err) {
              toast(err.message, "bad");
            }
          },
        },
        "Add",
      ),
    ),
    faultsBody,
  );

  async function refreshFaults() {
    const faults = await api("/api/faults");
    fill(faultsBody,
      faults.length
        ? el(
            "div",
            { class: "row", style: "margin-top:10px; align-items:center" },
            faults.map((f) => badge(`${f.name} × ${f.remaining} (${f.mode})`, f.mode === "crash" ? "bad" : "warn")),
            el(
              "button",
              {
                class: "btn small",
                onclick: async () => {
                  try {
                    await api("/api/faults", { method: "DELETE" });
                    await refreshFaults();
                  } catch (err) {
                    toast(err.message, "bad");
                  }
                },
              },
              "Clear all",
            ),
          )
        : el("div", { class: "empty" }, "No active faults."),
    );
  }
  every(2000, refreshFaults);

  const alertsBody = el("div");
  const alertsCard = card("Operator alerts", alertsBody);
  every(3000, async () => {
    const alerts = await api("/api/alerts");
    fill(alertsBody,
      alerts.length
        ? el(
            "div",
            { class: "stack", style: "gap:8px" },
            alerts.map((a) =>
              el(
                "div",
                { class: "approval" },
                el("div", { class: "approval-head" }, el("span", { class: "approval-title" }, a.kind), el("span", { class: "fine" }, fmtTime(a.created_at))),
                el("code", {}, a.subject),
                el("div", { class: "fine" }, a.detail),
                // Offered only while the run that raised the alert is still waiting.
                a.can_retry
                  ? el(
                      "div",
                      { class: "actions" },
                      el(
                        "button",
                        {
                          class: "btn small primary",
                          onclick: async (e) => {
                            e.target.disabled = true;
                            try {
                              await api(`/api/alerts/${a.id}/retry-publication`, { method: "POST" });
                              toast("Retry requested");
                            } catch (err) {
                              toast(err.message, "bad");
                              e.target.disabled = false;
                            }
                          },
                        },
                        "Retry publication",
                      ),
                    )
                  : null,
              ),
            ),
          )
        : el("div", { class: "empty" }, "No alerts."),
    );
  });

  const filter = el("input", { placeholder: "Filter, e.g. a turn id or model_call", "aria-label": "Filter operations" });
  const opsBody = el("div");
  const opsCard = card(
    ["Operation log", el("div", { style: "width:280px" }, filter)],
    el("p", { class: "hint" }, "Every model call, tool call, delivery, and provider call, with its attempt number. A repeated operation shows attempt 2 or more."),
    opsBody,
  );
  let ops = [];
  function renderOps() {
    const q = filter.value.trim().toLowerCase();
    const rows = ops.filter((o) => !q || `${o.op} ${o.key} ${o.detail}`.toLowerCase().includes(q)).reverse();
    fill(opsBody,
      rows.length
        ? el(
            "table",
            {},
            el("thead", {}, el("tr", {}, el("th", {}, "Time"), el("th", {}, "Operation"), el("th", {}, "Attempt"), el("th", {}, "Key"), el("th", {}, "Detail"))),
            el(
              "tbody",
              {},
              rows.map((o) =>
                el(
                  "tr",
                  {},
                  el("td", { style: "white-space:nowrap; color:var(--faint)" }, fmtTime(o.at)),
                  el("td", {}, el("code", {}, o.op)),
                  el("td", { class: o.attempt > 1 ? "attempt-repeat" : "" }, o.attempt),
                  el("td", { class: "mono" }, o.key),
                  el("td", { class: "mono", style: "color:var(--faint)" }, o.detail),
                ),
              ),
            ),
          )
        : el("div", { class: "empty" }, q && ops.length ? "No operations match this filter." : "No operations yet."),
    );
  }
  filter.addEventListener("input", renderOps);
  every(1500, async () => {
    ops = await api("/api/ops?limit=150");
    renderOps();
  });

  root.append(el("div", { class: "stack" }, el("div", { class: "grid two" }, faultCard, alertsCard), opsCard));
}
