(() => {
  "use strict";

  const csrfMeta = document.querySelector('meta[name="csrf-token"]');
  const csrfToken = csrfMeta ? csrfMeta.getAttribute("content") || "" : "";

  function activateSection(id) {
    document.querySelectorAll("[data-section-target]").forEach((btn) => {
      const active = btn.getAttribute("data-section-target") === id;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-current", active ? "step" : "false");
    });
    document.querySelectorAll("[data-section]").forEach((panel) => {
      const active = panel.getAttribute("data-section") === id;
      panel.classList.toggle("is-active", active);
      panel.hidden = !active;
    });
  }

  async function fetchJSON(url, options = {}) {
    const headers = new Headers(options.headers || {});
    const method = (options.method || "GET").toUpperCase();
    if (method !== "GET" && method !== "HEAD") {
      headers.set("X-CSRF-Token", csrfToken);
      if (options.body && !headers.has("Content-Type")) {
        headers.set("Content-Type", "application/json");
      }
    }
    const res = await fetch(url, { ...options, headers });
    const text = await res.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = { error: text };
      }
    }
    if (!res.ok) {
      const err = new Error((data && data.error) || `HTTP ${res.status}`);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  function showBanner(id, message, kind) {
    const el = document.getElementById(id);
    if (!el) return;
    if (!message) {
      el.hidden = true;
      el.textContent = "";
      el.className = "banner";
      return;
    }
    el.hidden = false;
    el.textContent = message;
    el.className = `banner is-${kind}`;
  }

  // Navigation
  document.querySelectorAll("[data-section-target]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const target = btn.getAttribute("data-section-target");
      if (target) activateSection(target);
    });
  });
  document.querySelectorAll("[data-next-section]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const target = btn.getAttribute("data-next-section");
      if (target) activateSection(target);
    });
  });

  const cfgOrg = document.getElementById("cfg-fly-org");
  const billingURL = document.getElementById("cfg-fly-billing-url");
  let suggestedBillingURL = "";

  function prefillBillingURL() {
    if (billingURL.value !== suggestedBillingURL) return;
    const slug = cfgOrg.value.trim();
    suggestedBillingURL = slug
      ? `https://fly.io/api/v1/organizations/${encodeURIComponent(slug)}/billing`
      : "";
    billingURL.value = suggestedBillingURL;
  }

  function setConfigOrg(slug) {
    if (cfgOrg.value === slug) return;
    cfgOrg.value = slug;
    cfgOrg.dispatchEvent(new Event("input", { bubbles: true }));
  }

  cfgOrg.addEventListener("input", prefillBillingURL);
  prefillBillingURL();

  // Authentication workflow
  function renderAuthStatus(status) {
    const srcEl = document.getElementById("auth-source-text");
    const emailEl = document.getElementById("auth-email-text");
    const select = document.getElementById("auth-org-select");

    if (status.authenticated) {
      showBanner("auth-banner", "", "");
      srcEl.textContent = `Source: ${status.source}${status.detail ? " (" + status.detail + ")" : ""}`;
      emailEl.textContent = status.email ? `Signed in as ${status.email}` : "Authenticated";
    } else {
      srcEl.textContent = `Not authenticated (source: ${status.source || "none"})`;
      emailEl.textContent = status.detail || "";
      if (status.error) {
        showBanner("auth-banner", status.error, "error");
      }
    }

    select.innerHTML = "";
    (status.organizations || []).forEach((org) => {
      const opt = document.createElement("option");
      opt.value = org.slug;
      opt.textContent = org.name ? `${org.name} (${org.slug})` : org.slug;
      if (org.slug === status.selected_org) opt.selected = true;
      select.appendChild(opt);
    });
    if (select.value && !cfgOrg.value) {
      setConfigOrg(select.value);
    }
  }

  async function loadAuthStatus() {
    try {
      const status = await fetchJSON("/api/auth/status");
      renderAuthStatus(status);
    } catch (err) {
      showBanner("auth-banner", err.message, "error");
    }
  }

  const manualTokenForm = document.getElementById("manual-token-form");
  if (manualTokenForm) {
    manualTokenForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      const input = document.getElementById("fly-token-input");
      try {
        const status = await fetchJSON("/api/auth/token", {
          method: "POST",
          body: JSON.stringify({ token: input.value }),
        });
        input.value = "";
        renderAuthStatus(status);
        showBanner("auth-banner", "Authenticated with Fly.io.", "success");
      } catch (err) {
        showBanner("auth-banner", err.message, "error");
      }
    });
  }

  const btnRefreshAuth = document.getElementById("btn-refresh-auth");
  if (btnRefreshAuth) btnRefreshAuth.addEventListener("click", loadAuthStatus);

  const authOrgSelect = document.getElementById("auth-org-select");
  if (authOrgSelect) {
    authOrgSelect.addEventListener("change", () => setConfigOrg(authOrgSelect.value));
  }

  const btnCheckOrg = document.getElementById("btn-check-org");
  if (btnCheckOrg) {
    btnCheckOrg.addEventListener("click", async () => {
      const org = authOrgSelect ? authOrgSelect.value : "";
      const out = document.getElementById("org-availability-text");
      if (!org) return;
      try {
        const res = await fetchJSON("/api/auth/check-org", {
          method: "POST",
          body: JSON.stringify({ organization: org }),
        });
        out.textContent = res.message || `Sprites 2 available for ${org}`;
      } catch (err) {
        out.textContent = `Check failed: ${err.message}`;
      }
    });
  }

  // Model catalog dynamic rows
  const modelsList = document.getElementById("models-list");
  const providerKeysList = document.getElementById("provider-keys-list");

  function syncProviderKeys() {
    if (!modelsList || !providerKeysList) return;
    const providers = new Set();
    modelsList.querySelectorAll('input[data-model-field="connector_provider"]').forEach((el) => {
      const v = el.value.trim();
      if (v) providers.add(v);
    });
    const existing = {};
    providerKeysList.querySelectorAll("input[data-provider-key]").forEach((el) => {
      existing[el.getAttribute("data-provider-key")] = el.value;
    });
    providerKeysList.innerHTML = "";
    Array.from(providers).sort().forEach((provider) => {
      const label = document.createElement("label");
      label.className = "field";
      const span = document.createElement("span");
      span.textContent = `${provider} API Key (write-only)`;
      const input = document.createElement("input");
      input.type = "password";
      input.autocomplete = "off";
      input.setAttribute("data-provider-key", provider);
      input.value = existing[provider] || "";
      const errSpan = document.createElement("span");
      errSpan.className = "field-error";
      errSpan.setAttribute("data-error-for", `provider_api_keys.${provider}`);
      label.append(span, input, errSpan);
      providerKeysList.appendChild(label);
    });
  }

  function addModelRow(entry = { alias: "", connector_provider: "", upstream_model: "" }) {
    if (!modelsList) return;
    const row = document.createElement("div");
    row.className = "model-row";

    const fields = [
      ["alias", "Alias", entry.alias || ""],
      ["connector_provider", "Provider", entry.connector_provider || ""],
      ["upstream_model", "Upstream Model", entry.upstream_model || ""],
    ];
    fields.forEach(([key, title, val]) => {
      const lbl = document.createElement("label");
      lbl.className = "field";
      const sp = document.createElement("span");
      sp.textContent = title;
      const inp = document.createElement("input");
      inp.type = "text";
      inp.value = val;
      inp.setAttribute("data-model-field", key);
      if (key === "connector_provider") {
        inp.addEventListener("input", syncProviderKeys);
      }
      lbl.append(sp, inp);
      row.appendChild(lbl);
    });

    const effortLabel = document.createElement("label");
    effortLabel.className = "field";
    const effortTitle = document.createElement("span");
    effortTitle.textContent = "Reasoning Effort";
    const effort = document.createElement("select");
    effort.setAttribute("data-model-field", "reasoning_effort");
    for (const level of ["none", "low", "medium", "high", "xhigh"]) {
      effort.add(new Option(level, level));
    }
    effort.value = entry.reasoning_effort || "medium";
    effortLabel.append(effortTitle, effort);
    row.appendChild(effortLabel);

    const alias = row.querySelector('[data-model-field="alias"]');
    const provider = row.querySelector('[data-model-field="connector_provider"]');
    const upstream = row.querySelector('[data-model-field="upstream_model"]');
    upstream.addEventListener("change", () => {
      if (provider.value.trim() !== "openrouter" || alias.value.trim()) return;
      const match = /^[^/\s]+\/([^/\s]+)$/.exec(upstream.value.trim());
      if (match) alias.value = match[1];
    });

    const rm = document.createElement("button");
    rm.type = "button";
    rm.className = "btn btn-secondary";
    rm.textContent = "Remove";
    rm.addEventListener("click", () => {
      row.remove();
      syncProviderKeys();
    });
    row.appendChild(rm);
    modelsList.appendChild(row);
    syncProviderKeys();
    return row;
  }

  const btnAddModel = document.getElementById("btn-add-model");
  if (btnAddModel) btnAddModel.addEventListener("click", () => addModelRow());
  const btnAddOpenRouter = document.getElementById("btn-add-openrouter");
  if (btnAddOpenRouter) {
    btnAddOpenRouter.addEventListener("click", () => {
      const row = addModelRow({ connector_provider: "openrouter" });
      row?.querySelector('[data-model-field="upstream_model"]').focus();
    });
  }

  const btnGenSecret = document.getElementById("btn-gen-secret");
  if (btnGenSecret) {
    btnGenSecret.addEventListener("click", async () => {
      try {
        const res = await fetchJSON("/api/config/webhook-secret", { method: "POST" });
        const input = document.getElementById("cfg-gh-webhook-secret");
        if (input && res.secret) input.value = res.secret;
      } catch (err) {
        showBanner("config-banner", err.message, "error");
      }
    });
  }

  const btnLookupOrg = document.getElementById("btn-lookup-org");
  if (btnLookupOrg) {
    const login = document.getElementById("cfg-gh-org-login");
    const id = document.getElementById("cfg-gh-org-id");
    const pat = document.getElementById("cfg-gh-pat");
    const loginError = document.querySelector('[data-error-for="github_org_login"]');
    const idError = document.querySelector('[data-error-for="github_org_id"]');
    btnLookupOrg.addEventListener("click", async () => {
      const requestedLogin = login.value.trim();
      if (!requestedLogin) {
        loginError.textContent = "Enter the GitHub organization login first.";
        login.focus();
        return;
      }
      const previousID = id.value;
      loginError.textContent = "";
      btnLookupOrg.disabled = true;
      try {
        const org = await fetchJSON("/api/config/github-org", {
          method: "POST",
          body: JSON.stringify({ github_org_login: requestedLogin, github_pat: pat.value }),
        });
        if (login.value.trim() !== requestedLogin || id.value !== previousID) return;
        login.value = org.github_org_login;
        id.value = org.github_org_id;
        idError.textContent = "";
      } catch (err) {
        if (login.value.trim() === requestedLogin) loginError.textContent = err.message;
      } finally {
        btnLookupOrg.disabled = false;
      }
    });
  }

  function collectConfig() {
    const form = document.getElementById("install-config-form");
    const fd = new FormData(form);
    const cfg = {};
    for (const [k, v] of fd.entries()) {
      cfg[k] = String(v);
    }
    cfg.models = [];
    if (modelsList) {
      modelsList.querySelectorAll(".model-row").forEach((row) => {
        cfg.models.push({
          alias: row.querySelector('[data-model-field="alias"]').value.trim(),
          connector_provider: row.querySelector('[data-model-field="connector_provider"]').value.trim(),
          upstream_model: row.querySelector('[data-model-field="upstream_model"]').value.trim(),
          reasoning_effort: row.querySelector('[data-model-field="reasoning_effort"]').value,
        });
      });
    }
    cfg.provider_api_keys = {};
    if (providerKeysList) {
      providerKeysList.querySelectorAll("input[data-provider-key]").forEach((el) => {
        cfg.provider_api_keys[el.getAttribute("data-provider-key")] = el.value;
      });
    }
    return cfg;
  }

  function renderFieldErrors(fieldErrors) {
    document.querySelectorAll("[data-error-for]").forEach((el) => {
      const key = el.getAttribute("data-error-for");
      el.textContent = (fieldErrors && fieldErrors[key]) || "";
    });
  }

  function auditConfig() {
    return { ...collectConfig(), github_operator_token: document.getElementById("cfg-gh-operator").value };
  }

  function renderChecks(id, checks) {
    const list = document.getElementById(id);
    list.replaceChildren();
    checks.forEach(({ name, status, guidance }) => {
      const row = document.createElement("div");
      row.className = "preflight-item";
      const left = document.createElement("div");
      const title = document.createElement("strong");
      title.textContent = name;
      const detail = document.createElement("div");
      detail.className = "muted";
      detail.textContent = guidance;
      left.append(title, detail);

      const badge = document.createElement("span");
      badge.className = `badge badge-${status.replaceAll(" ", "-")}`;
      badge.textContent = status;
      row.append(left, badge);
      list.appendChild(row);
    });
  }

  function renderPreflight(plan) {
    const startBtn = document.getElementById("btn-start-install");
    renderChecks("github-checks", plan.github.checks);
    renderChecks("preflight-items", plan.items.map((item) => ({
      name: `${item.kind}: ${item.name}`, status: item.action, guidance: item.detail,
    })));
    if (plan.has_conflicts) {
      showBanner("preflight-banner", "Resolve highlighted conflicts before starting installation.", "error");
      if (startBtn) startBtn.disabled = true;
    } else {
      const review = plan.github.checks.some((c) => c.status === "unverifiable");
      showBanner("preflight-banner", review
        ? "No blocking conflicts. GitHub settings still need manual review."
        : `Preflight passed for organization ${plan.organization}.`, review ? "warning" : "success");
      if (startBtn) startBtn.disabled = false;
    }
  }

  const btnValidate = document.getElementById("btn-validate-config");
  if (btnValidate) {
    btnValidate.addEventListener("click", async () => {
      window.scrollTo(0, 0);
      renderFieldErrors({});
      try {
        await fetchJSON("/api/config/validate", {
          method: "POST",
          body: JSON.stringify(collectConfig()),
        });
        showBanner("config-banner", "Configuration is valid.", "success");
      } catch (err) {
        if (err.data && err.data.field_errors) {
          renderFieldErrors(err.data.field_errors);
          showBanner("config-banner", "Fix the highlighted configuration errors.", "error");
        } else {
          showBanner("config-banner", err.message, "error");
        }
      }
    });
  }

  const btnStartInstall = document.getElementById("btn-start-install");
  const configForm = document.getElementById("install-config-form");
  if (configForm) {
    configForm.addEventListener("input", () => { btnStartInstall.disabled = true; });
    configForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      window.scrollTo(0, 0);
      renderFieldErrors({});
      const submit = document.getElementById("btn-run-preflight");
      submit.disabled = true;
      btnStartInstall.disabled = true;
      showBanner("config-banner", "Checking GitHub access, policies and Fly resources…", "warning");
      try {
        const res = await fetchJSON("/api/preflight", {
          method: "POST",
          body: JSON.stringify(auditConfig()),
        });
        showBanner("config-banner", "");
        renderPreflight(res.plan);
        activateSection("preflight");
      } catch (err) {
        if (err.data && err.data.field_errors) {
          renderFieldErrors(err.data.field_errors);
          showBanner("config-banner", "Fix the highlighted configuration errors.", "error");
        } else {
          showBanner("config-banner", err.message, "error");
        }
      } finally {
        submit.disabled = false;
      }
    });
  }

  // Live provisioning run & SSE streaming
  let activeRunID = null;
  let activeEventSource = null;
  let currentRunSnapshot = null;

  function renderRunSnapshot(snap) {
    currentRunSnapshot = snap;
    const statusLabel = document.getElementById("run-status-label");
    const fill = document.getElementById("run-progress-fill");
    const cancelBtn = document.getElementById("btn-cancel-run");
    const retryBtn = document.getElementById("btn-retry-run");
    const stepsEl = document.getElementById("progress-steps");

    if (statusLabel) statusLabel.textContent = `Run status: ${snap.status} (${snap.progress_percent}%)`;
    if (fill) fill.style.width = `${snap.progress_percent || 0}%`;
    if (cancelBtn) cancelBtn.hidden = snap.status !== "running";
    if (retryBtn) retryBtn.hidden = !(snap.status === "failed" || snap.status === "canceled");

    if (snap.error) {
      showBanner("progress-banner", snap.error, "error");
    } else if (snap.status === "succeeded") {
      showBanner("progress-banner", "Installation completed successfully.", "success");
    } else {
      showBanner("progress-banner", "", "");
    }

    if (!stepsEl) return;
    stepsEl.innerHTML = "";
    (snap.steps || []).forEach((step) => {
      const details = document.createElement("details");
      details.className = "step-card";
      if (step.status === "running" || step.status === "failed") {
        details.open = true;
      }
      const summary = document.createElement("summary");
      const titleWrap = document.createElement("div");
      const title = document.createElement("strong");
      title.textContent = step.title;
      const meta = document.createElement("div");
      meta.className = "muted";
      meta.textContent = step.duration_ms ? `${step.description} · ${step.duration_ms}ms` : step.description;
      titleWrap.append(title, meta);

      const badge = document.createElement("span");
      badge.className = `badge badge-${step.status}`;
      badge.textContent = step.status;
      summary.append(titleWrap, badge);

      const pre = document.createElement("pre");
      pre.className = "step-logs";
      const lines = (step.logs || []).map((l) => `[${l.level}] ${l.message}`);
      if (step.error) lines.push(`[error] ${step.error}`);
      pre.textContent = lines.length ? lines.join("\n") : "No logs yet.";
      details.append(summary, pre);
      stepsEl.appendChild(details);
    });
  }

  function connectRunStream(runID) {
    if (activeEventSource) {
      activeEventSource.close();
      activeEventSource = null;
    }
    const indicator = document.getElementById("sse-indicator");
    if (indicator) indicator.textContent = "Connecting…";

    const es = new EventSource(`/api/runs/${encodeURIComponent(runID)}/events`);
    activeEventSource = es;

    es.onopen = () => {
      if (indicator) indicator.textContent = "Live stream connected";
    };
    es.onerror = () => {
      if (indicator) indicator.textContent = "Stream closed";
    };

    const handleSnapshot = (ev) => {
      const parsed = JSON.parse(ev.data);
      if (parsed.snapshot) renderRunSnapshot(parsed.snapshot);
    };
    es.addEventListener("snapshot", handleSnapshot);
    es.addEventListener("run", (ev) => {
      handleSnapshot(ev);
      es.close();
      if (indicator) indicator.textContent = "Completed";
      const parsed = JSON.parse(ev.data);
      if (parsed.snapshot && parsed.snapshot.status === "succeeded") {
        renderVerificationSummary(parsed.snapshot);
        activateSection("verification");
      }
    });
    es.addEventListener("step", (ev) => {
      const parsed = JSON.parse(ev.data);
      if (!currentRunSnapshot || !parsed.step) return;
      const idx = currentRunSnapshot.steps.findIndex((s) => s.id === parsed.step.id);
      if (idx >= 0) {
        currentRunSnapshot.steps[idx] = parsed.step;
        const done = currentRunSnapshot.steps.filter((s) => s.status === "succeeded" || s.status === "failed" || s.status === "skipped").length;
        currentRunSnapshot.progress_percent = Math.floor((done * 100) / currentRunSnapshot.steps.length);
        renderRunSnapshot(currentRunSnapshot);
      }
    });
    es.addEventListener("log", (ev) => {
      const parsed = JSON.parse(ev.data);
      if (!currentRunSnapshot || !parsed.log) return;
      const step = currentRunSnapshot.steps.find((s) => s.id === parsed.log.step_id);
      if (step) {
        step.logs = step.logs || [];
        step.logs.push(parsed.log);
        renderRunSnapshot(currentRunSnapshot);
      }
    });
  }

  if (btnStartInstall) {
    btnStartInstall.addEventListener("click", async () => {
      window.scrollTo(0, 0);
      btnStartInstall.disabled = true;
      showBanner("preflight-banner", "Rechecking GitHub readiness…", "warning");
      try {
        const snap = await fetchJSON("/api/runs", {
          method: "POST",
          body: JSON.stringify(auditConfig()),
        });
        document.getElementById("cfg-gh-operator").value = "";
        showBanner("preflight-banner", "");
        activeRunID = snap.id;
        renderRunSnapshot(snap);
        activateSection("progress");
        connectRunStream(snap.id);
      } catch (err) {
        if (err.data?.github) renderChecks("github-checks", err.data.github.checks);
        else btnStartInstall.disabled = false;
        showBanner("preflight-banner", err.message, "error");
      }
    });
  }

  const btnCancelRun = document.getElementById("btn-cancel-run");
  if (btnCancelRun) {
    btnCancelRun.addEventListener("click", async () => {
      if (!activeRunID) return;
      try {
        await fetchJSON(`/api/runs/${encodeURIComponent(activeRunID)}/cancel`, { method: "POST" });
      } catch (err) {
        showBanner("progress-banner", err.message, "error");
      }
    });
  }

  const btnRetryRun = document.getElementById("btn-retry-run");
  if (btnRetryRun) {
    btnRetryRun.addEventListener("click", async () => {
      if (!activeRunID) return;
      try {
        const snap = await fetchJSON(`/api/runs/${encodeURIComponent(activeRunID)}/retry`, { method: "POST" });
        renderRunSnapshot(snap);
        connectRunStream(activeRunID);
      } catch (err) {
        showBanner("progress-banner", err.message, "error");
      }
    });
  }

  function renderVerificationSummary(snap) {
    const emptyEl = document.getElementById("verification-empty");
    const contentEl = document.getElementById("verification-content");
    const webhookEl = document.getElementById("handoff-webhook-url");
    const checksEl = document.getElementById("handoff-checks");
    const manifestEl = document.getElementById("handoff-manifest");
    if (!contentEl || !snap || !snap.artifacts) return;

    if (emptyEl) emptyEl.hidden = true;
    contentEl.hidden = false;
    if (webhookEl) webhookEl.textContent = snap.artifacts.webhook_url || "";
    document.getElementById("handoff-github-checks").replaceChildren();
    if (checksEl) {
      checksEl.innerHTML = "";
      (snap.artifacts.verification_checks || []).forEach((chk) => {
        const li = document.createElement("li");
        li.textContent = chk;
        checksEl.appendChild(li);
      });
    }
    if (manifestEl) {
      manifestEl.textContent = JSON.stringify(snap.artifacts, null, 2);
    }
  }

  const refreshGitHub = document.getElementById("btn-refresh-github");
  refreshGitHub.addEventListener("click", async () => {
    const run = activeRunID;
    const input = document.getElementById("handoff-gh-operator");
    const list = document.getElementById("handoff-github-checks");
    refreshGitHub.disabled = true;
    list.textContent = "Checking GitHub…";
    try {
      const report = await fetchJSON(`/api/runs/${encodeURIComponent(run)}/github-readiness`, {
        method: "POST", body: JSON.stringify({ github_operator_token: input.value }),
      });
      if (activeRunID === run) renderChecks(list.id, report.checks);
    } catch (err) {
      list.textContent = err.message;
    } finally {
      input.value = "";
      refreshGitHub.disabled = false;
    }
  });

  const btnCopyManifest = document.getElementById("btn-copy-manifest");
  if (btnCopyManifest) {
    btnCopyManifest.addEventListener("click", async () => {
      const manifestEl = document.getElementById("handoff-manifest");
      if (manifestEl && navigator.clipboard) {
        await navigator.clipboard.writeText(manifestEl.textContent || "");
      }
    });
  }

  // Bootstrap defaults on load
  fetchJSON("/api/config/defaults")
    .then((def) => {
      (def.models || []).forEach((m) => addModelRow(m));
    })
    .catch(() => {});
  loadAuthStatus();

  window.mylcaInstaller = {
    activateSection,
    csrfToken: () => csrfToken,
    fetchJSON,
    collectConfig,
  };
})();
