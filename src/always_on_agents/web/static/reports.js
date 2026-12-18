import {
  state, fill, el, api, every, fmtTime, ago,
  countdown, wfLink, badge, statusBadge, executionDetail, card, pageHead, markdown,
} from "./ui.js";

// ---------------------------------------------------------------------------
// Portfolio (read-only): work, findings, and actual delivery are distinct.
// ---------------------------------------------------------------------------

export function PortfolioView(root) {
  const user = state.user;
  root.append(pageHead("Portfolio", "Hourly checks save findings. Morning reports collect them. Urgent alerts have their own delivery. Use the Session lab to check your portfolio or set a report time."));
  const sourceBody = el("div");
  const scheduleBody = el("div");
  const checksBody = el("div");
  const deliveryBody = el("div");
  root.append(el("div", { class: "stack" },
    el("div", { class: "grid two" }, card("Source data", sourceBody), card("Checks and morning report", scheduleBody)),
    card("Checks and saved findings", el("p", { class: "hint" }, "A saved finding and a completed check are separate: saving files can still be running. Deliveries below are entries in this sample's local provider."), checksBody),
    card("Local delivery ledger", deliveryBody),
  ));
  every(2500, async () => {
    const [data, outbox] = await Promise.all([api(`/api/users/${user}/portfolio`), api(`/api/users/${user}/outbox`)]);
    fill(sourceBody,
      el("p", {}, data.source.synthetic ? "Synthetic holdings and quotes" : "Imported portfolio snapshot"),
      el("p", { class: "hint" }, data.source.as_of || data.source.snapshot_id),
      el("div", { class: "row" }, data.source.positions.map((p) => badge(`${p.symbol}: ${p.quantity} × ${p.price}`))),
    );
    fill(scheduleBody, data.schedules.length ? data.schedules.map((s) => el("div", { style: "margin-bottom:12px" },
      el("strong", {}, s.kind === "check" ? "Portfolio checks" : "Morning report"),
      el("p", {}, `${s.when} · ${s.time_zone}${s.paused ? " · Paused" : ""}`),
      el("p", { class: "hint" }, `Next: ${fmtTime(s.next_runs[0])}`),
    )) : el("p", { class: "empty" }, "No recurring checks yet. In the Session lab, ask for hourly checks and set a morning report time."));
    fill(checksBody, data.checks.length ? data.checks.map((c) => el("div", { class: "outbox-item" },
      el("div", { class: "row" }, c.execution.starts_at ? badge("Scheduled", "warn") : statusBadge(c.execution.status), c.finding ? badge(c.finding.urgency === "urgent" ? "Urgent finding" : "Routine finding", c.finding.urgency === "urgent" ? "warn" : "") : null, el("span", { class: "hint" }, fmtTime(c.created_at))),
      el("p", { class: "hint" }, executionDetail(c.execution)),
      c.finding ? el("div", {}, el("h3", {}, c.finding.headline), el("p", {}, c.finding.summary)) : el("p", {}, c.execution.status === "RUNNING" ? "No finding has been saved yet." : "This check has no saved finding."),
      c.alert_delivery ? el("p", { class: "hint" }, "Independent alert delivery: ", statusBadge(c.alert_delivery.status), " ", executionDetail(c.alert_delivery), " ", wfLink(c.alert_delivery.workflow_id, "View delivery")) : null,
      wfLink(c.check_id, "View check"),
    )) : el("p", { class: "empty" }, "No checks yet. Try “Check my portfolio now” in the Session lab."));
    const deliveries = outbox.filter((m) => m.message_id.startsWith("portfolio-"));
    fill(deliveryBody, deliveries.length ? deliveries.map((m) => el("div", { class: "outbox-item" },
      el("p", { class: "hint" }, fmtTime(m.created_at)), el("div", { html: markdown(m.body) }),
    )) : el("p", { class: "empty" }, "No local deliveries yet. Routine findings wait for a report."));
  });
}

// ---------------------------------------------------------------------------
// Briefings (read-only): what was scheduled, what ran, what was delivered
// ---------------------------------------------------------------------------

export function BriefingsView(root) {
  const user = state.user;
  root.append(
    pageHead(
      "Briefings",
      "See scheduled work and local deliveries. In the Session lab, try “Prepare my briefing in 2 minutes.” No external email provider is connected.",
    ),
  );

  // -- scheduled jobs
  const jobsBody = el("div", {}, el("div", { class: "empty" }, "Loading…"));
  const jobsCard = card(
    [
      "Scheduled briefings",
      state.config
        ? el("a", { href: `${state.config.temporal_ui}/namespaces/${encodeURIComponent(state.config.namespace)}/activities`, target: "_blank", rel: "noopener" }, "Standalone Activities ↗")
        : null,
    ],
    el("p", { class: "hint" }, "Each is a Standalone Activity with a start delay. Temporal holds it through the wait, even if every worker is down, then runs the whole turn as one job."),
    jobsBody,
  );
  let jobs = [];
  async function refreshJobs() {
    jobs = await api(`/api/users/${user}/scheduled`);
    renderJobs();
  }
  function renderJobs() {
    if (!jobs.length) return fill(jobsBody, el("div", { class: "empty" }, "Nothing scheduled yet. Ask for a briefing in the Session lab."));
    fill(jobsBody,
      el(
        "table",
        {},
        el("thead", {}, el("tr", {}, el("th", {}, "Briefing"), el("th", {}, "Status"), el("th", {}, "Attempt"), el("th", {}, "Submitted"))),
        el(
          "tbody",
          {},
          jobs.map((j) => {
            const startsAt = Date.parse(j.scheduled) + j.start_delay_seconds * 1000;
            let st;
            if (j.status === "RUNNING" && j.run_state === "SCHEDULED") {
              const left = startsAt - Date.now();
              st = left > 0 ? badge(`Waiting · starts in ${countdown(left)}`, "warn", { pulse: true }) : badge("Waiting for a worker", "warn", { pulse: true });
            } else if (j.status === "RUNNING") st = badge("Running", "info", { pulse: true });
            else if (j.status === "COMPLETED") st = badge(j.result?.delivered ? "Delivered" : "Completed", "ok");
            else st = statusBadge(j.status);
            return el(
              "tr",
              {},
              el(
                "td",
                { class: "mono" },
                j.activity_id,
                j.result?.report_id ? el("div", {}, el("button", { class: "btn link small", onclick: () => openReport(j.result.report_id) }, "Open report")) : null,
              ),
              el("td", {}, st),
              el("td", { class: j.attempt > 1 ? "attempt-repeat" : "" }, j.attempt),
              el("td", {}, fmtTime(j.scheduled)),
            );
          }),
        ),
      ),
    );
  }
  every(2500, refreshJobs);
  every(1000, () => jobs.some((j) => j.run_state === "SCHEDULED") && renderJobs());

  // -- weekly schedule
  const weeklyBody = el("div");
  const weeklyCard = card("Weekly briefing", el("p", { class: "hint" }, "A Temporal Schedule starts one briefing Workflow per run. Delivery is its own Activity with its own retries."), weeklyBody);
  async function refreshWeekly() {
    const w = await api(`/api/users/${user}/weekly`);
    if (!w.exists) {
      return fill(weeklyBody, el("div", { class: "empty" }, "No weekly briefing. In the Session lab, try “Send me my briefing every Monday at 8am.”"));
    }
    fill(weeklyBody,
      el(
        "dl",
        { class: "kv" },
        el("dt", {}, "Schedule"),
        el("dd", {}, el("code", {}, w.schedule_id)),
        el("dt", {}, "Runs"),
        el("dd", {}, w.when || "–", ` (${w.time_zone})`, w.paused ? badge("paused", "warn") : null),
        el("dt", {}, "Next runs"),
        el("dd", {}, (w.next_runs || []).map(fmtTime).join(" · ") || "–"),
        el("dt", {}, "Runs so far"),
        el("dd", {}, String(w.runs_so_far)),
      ),
    );
  }
  every(10000, refreshWeekly);

  // -- recent runs
  const runsBody = el("div");
  const runsCard = card("Recent runs", runsBody);
  async function refreshRuns() {
    const runs = await api(`/api/users/${user}/turns`);
    if (!runs.length) return fill(runsBody, el("div", { class: "empty" }, "No briefing Workflows yet. The weekly Schedule starts one per run."));
    fill(runsBody,
      el(
        "table",
        {},
        el(
          "tbody",
          {},
          runs.map((r) =>
            el(
              "tr",
              {},
              el("td", { class: "mono" }, r.turn_id),
              el("td", {}, statusBadge(r.status)),
              el("td", { style: "white-space:nowrap; color:var(--faint)" }, ago(r.started)),
              el("td", { style: "white-space:nowrap" }, wfLink(r.turn_id, "Temporal")),
            ),
          ),
        ),
      ),
    );
  }
  every(3000, refreshRuns);

  // -- reports
  const reportList = el("div", { class: "list" });
  const reportView = el("div", { class: "report-body md" }, el("div", { class: "empty" }, "Select a report."));
  let selected = null;
  const reportsCard = card("Reports", el("div", { class: "report-layout" }, reportList, reportView));
  async function refreshReports() {
    const reports = await api(`/api/users/${user}/reports`);
    if (!reports.length) return fill(reportList, el("div", { class: "empty" }, "No reports yet."));
    fill(reportList,
      ...reports.map((r) =>
        el(
          "button",
          { class: r.report_id === selected ? "active" : "", onclick: () => openReport(r.report_id) },
          el("span", {}, r.title),
          el("span", { class: "sub mono" }, r.report_id),
          el("span", { class: "sub" }, fmtTime(r.updated_at)),
        ),
      ),
    );
    if (!selected) openReport(reports[0].report_id, false);
  }
  async function openReport(reportId, scroll = true) {
    selected = reportId;
    const r = await api(`/api/reports/${encodeURIComponent(reportId)}`);
    reportView.innerHTML = markdown(r.body);
    refreshReports();
    if (scroll) reportsCard.scrollIntoView({ behavior: "smooth", block: "start" });
  }
  every(5000, refreshReports);

  // -- outbox
  const outboxBody = el("div");
  const outboxCard = card("Local outbox", el("p", { class: "hint" }, "Messages recorded by the sample's local delivery provider; no email is sent. Stable message IDs prevent duplicate rows here. A real destination must also honor those IDs."), outboxBody);
  async function refreshOutbox() {
    const items = await api(`/api/users/${user}/outbox`);
    if (!items.length) return fill(outboxBody, el("div", { class: "empty" }, "Nothing delivered yet."));
    fill(outboxBody,
      ...items.map((m) =>
        el(
          "details",
          { class: "outbox-item" },
          el(
            "summary",
            {},
            badge(m.channel.startsWith("share:") ? `shared → ${m.channel.slice(6)}` : m.channel, m.channel.startsWith("share:") ? "accent" : "info"),
            el("code", {}, m.message_id),
            el("span", { style: "color:var(--faint)" }, fmtTime(m.created_at)),
          ),
          el("pre", {}, m.body),
        ),
      ),
    );
  }
  every(4000, refreshOutbox);

  root.append(el("div", { class: "stack" }, jobsCard, el("div", { class: "grid two" }, weeklyCard, runsCard), reportsCard, outboxCard));
}

// ---------------------------------------------------------------------------
// Memory (read-only): curated notes and the consolidation Workflow
// ---------------------------------------------------------------------------

export function MemoryView(root) {
  const user = state.user;
  root.append(
    pageHead(
      "Memory",
      "Chat messages feed a background Workflow that prepares a memory revision and publishes it in one transaction. Briefings use the latest published revision.",
    ),
  );

  const notesBody = el("div");
  const notesCard = card("What the assistant remembers", notesBody);

  const wfBody = el("div");
  const wfCard = card(
    "Consolidation",
    el("p", { class: "hint" }, "Each chat message notifies this Workflow (signal-with-start). It runs one model pass per batch, not one per message."),
    wfBody,
  );

  const STEPS = ["batching", "preparing", "publishing", "idle"];
  const STEP_LABEL = { batching: "Batching", preparing: "Preparing (model pass)", publishing: "Publishing", idle: "Published" };

  async function refresh() {
    const m = await api(`/api/users/${user}/memory`);
    fill(notesBody,
      el("div", { class: "row", style: "margin-bottom:10px" }, badge(`Revision ${m.revision}`, "accent"), badge(`${m.unprocessed} unprocessed`, m.unprocessed ? "warn" : "")),
      m.notes.length
        ? el(
            "ul",
            { class: "notes" },
            m.notes.map((n) => el("li", {}, n.text, el("div", { class: "src" }, "from ", n.sources.map((s) => el("code", {}, s)).flatMap((c, i) => (i ? [", ", c] : [c]))))),
          )
        : el("div", { class: "empty" }, "Nothing yet. Tell the assistant how you like your briefings; notes show up here once a batch is published."),
    );

    const wf = m.workflow;
    const st = wf?.state;
    const published = (wf?.published_revisions || []).length > 0;
    const current = wf?.status === "RUNNING" ? st?.status : published ? "idle" : null;
    const batching = current === "batching" && st.batch_size && st.batch_deadline;
    const stuck = current === "waiting_for_operator";
    const idx = STEPS.indexOf(stuck ? "publishing" : current);
    fill(wfBody,
      el("dl", { class: "kv" }, el("dt", {}, "Workflow"), el("dd", {}, el("code", {}, m.workflow_id), " ", wf ? statusBadge(wf.status) : badge("not started"))),
      wf?.details_unavailable ? el("p", { class: "hint", role: "status" },
        "Live consolidation details are unavailable. Saved memory is shown above.") : null,
      current
        ? el(
            "div",
            { class: "steps" },
            STEPS.map((s, i) =>
              el("span", { class: `step ${stuck && s === "publishing" ? "stuck" : i < idx || (s === "idle" && current === "idle") ? "done" : i === idx ? "now" : ""}` }, STEP_LABEL[s]),
            ),
          )
        : null,
      st
        ? el("p", { class: "hint", style: "margin-top:8px" }, `${st.pending} pending · ${st.batches} batch${st.batches === 1 ? "" : "es"} · published revisions: ${st.published_revisions.join(", ") || "none yet"}`)
        : null,
      batching
        ? el("p", { class: "hint" },
          `Preparation starts at ${st.batch_size} pending messages or at ${fmtTime(st.batch_deadline)}, whichever comes first.`,
          " Briefings use the previous revision until publication.")
        : null,
      wf && wf.status !== "RUNNING"
        ? el("p", { class: "hint" }, wf.status === "COMPLETED"
            ? published ? `This run published revision${wf.published_revisions.length === 1 ? "" : "s"} ${wf.published_revisions.join(", ")}.` : "This run completed without publishing a revision."
            : `This run ${wf.status.toLowerCase().replace(/_/g, " ")}. ${m.revision ? `Revision ${m.revision} remains available` : "No memory revision has been published"}; unprocessed interactions remain available for a later run.`)
        : null,
      stuck
        ? el(
            "div",
            { class: "approval", style: "margin-top:8px" },
            el("div", { class: "approval-title" }, "Waiting for an operator"),
            el(
              "div",
              { class: "fine" },
              "Publication ran out of retries. The saved proposal is kept and later briefings still read the previous revision. An operator fixes the dependency, then retries from ",
              el("a", { href: "#operations" }, "Operations"),
              ". No new model call is needed.",
            ),
          )
        : null,
      wf ? el("div", { class: "row", style: "margin-top:12px" }, wfLink(m.workflow_id)) : null,
    );
  }
  every(1500, refresh);

  root.append(el("div", { class: "grid side" }, notesCard, wfCard));
}
