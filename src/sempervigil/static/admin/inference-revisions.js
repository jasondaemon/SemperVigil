(() => {
  "use strict";

  const byId = (name) => document.getElementById(`inference-${name}`);
  const stage = byId("stage");
  const revisions = byId("revision");
  const article = byId("article");
  const status = byId("status");
  const draftForm = byId("draft-form");
  const supportedModel = "gpt-6-luna";
  const typedFields = ["name", "model", "output-limit", "input-limit", "system-prompt", "user-prompt"];
  const lockedSelectors = "#inference-search-form input, #inference-search-form button, #inference-evaluation-form textarea, #inference-reason";
  const messages = {
    inference_article_not_found: "This article is no longer available. Search for another article.",
    inference_article_input_empty: "This article has no stored text. Choose another article.",
    inference_article_input_changed: "The article changed. Select it again to evaluate the updated text.",
    inference_config_auth_unavailable: "AI Configuration requires admin authentication on this server.",
    inference_config_budget_exhausted: "The evaluation budget has been reached.",
    inference_config_current_changed: "The active revision changed. Reload current settings before trying again.",
    inference_config_evaluation_failed: "The evaluation could not finish. Check the model, input limits, and expected results.",
    inference_config_evaluation_not_found: "This revision has no saved evaluations yet.",
    inference_config_evaluation_required: "This revision needs passing evaluations before it can be activated.",
    inference_config_execution_disabled: "Revision activation and rollback are disabled on this server.",
    inference_config_invalid_transition: "This revision cannot be used for that change. Choose a previously active revision for rollback.",
    inference_config_legacy_route_unavailable: "This stage has no existing profile. Set up stage routing to start a draft.",
    inference_config_revision_not_found: "This revision is no longer available. Reload current settings.",
    inference_config_starter_unavailable: "A draft needs an enabled OpenAI provider and a configured prompt and schema for this stage.",
    invalid_inference_config_draft: "The draft configuration is invalid. Check the prompt, model options, and any advanced changes.",
  };
  let currentSettings;
  let history;
  let audit = [];
  let snapshot;
  let loadedFields;
  let loadedRevision = "";
  let advancedApplied = false;
  let advancedText = "";
  let busy = false;
  let pinnedArticle;
  let articleSearchLoaded = false;

  const extraction = () => /_enrich_/.test(stage.value);
  const routePath = () => `/api/v1/inference-config/routes/${stage.value}`;
  const revisionPath = () => `${routePath()}/revisions/${encodeURIComponent(revisions.value)}`;
  const fieldValues = () => Object.fromEntries(typedFields.map((key) => [key, byId(key).value]));
  const dirty = () => advancedApplied || byId("snapshot").value !== advancedText
    || typedFields.some((key) => byId(key).value !== loadedFields?.[key]);

  async function request(url, body) {
    const response = await fetch(url, body === undefined ? {cache: "no-store"} : {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(body),
    });
    if (response.ok) return response.json();
    const {detail} = await response.json().catch(() => ({}));
    const code = typeof detail === "string" ? detail : detail?.code;
    const error = new Error(messages[code] || detail?.message || (
      response.status === 401 ? "Your session has expired. Sign in again."
        : `The server could not complete the request (HTTP ${response.status}).`
    ));
    error.code = code;
    throw error;
  }

  function updateControls() {
    const active = history?.current.revision_id;
    const selected = revisions.value;
    const saved = Boolean(selected) && !dirty();
    const install = saved && selected !== active;
    const canRollback = install && (audit.length === 50 || audit.some((entry) => entry.to_revision_id === selected));
    const fixture = byId("fixture-options").open && byId("fixture").value.trim();
    const hasInput = extraction() ? fixture : pinnedArticle || (!article.value && fixture);
    const canEdit = Boolean(snapshot);

    for (const key of ["stage", "reload", "revision", "snapshot", "apply", "article", "add-item"]) {
      byId(key).disabled = busy;
    }
    document.querySelectorAll(lockedSelectors).forEach((control) => { control.disabled = busy; });
    for (const key of typedFields) byId(key).disabled = busy || !canEdit;
    byId("expected-items").querySelectorAll("input, button").forEach((control) => { control.disabled = busy; });
    byId("save").disabled = busy || !canEdit;
    byId("evaluate").disabled = busy || !saved || !hasInput;
    byId("saved-evaluation").disabled = busy || !saved;
    byId("activate").disabled = busy || !install;
    byId("rollback").disabled = busy || !canRollback;
    byId("legacy").disabled = busy || !active;
    byId("evaluation-help").textContent = saved
      ? (extraction() ? "Enter a sample and the results you expect." : "Choose a stored article to compare its saved output with the candidate.")
      : "Save the configuration as a draft or select a saved revision to evaluate.";
    byId("transition-help").textContent = install
      ? "Activation requires a passing evaluation. Rollback is available for previously active revisions."
      : "Select a saved revision other than the active revision to change routing.";
  }

  async function perform(action) {
    if (busy) return;
    busy = true;
    updateControls();
    status.textContent = "Working…";
    try {
      status.textContent = await action() ?? "";
    } catch (error) {
      status.textContent = error.message;
    } finally {
      busy = false;
      updateControls();
    }
  }

  function clearComparison() {
    byId("comparison").hidden = true;
    byId("result").textContent = "";
  }

  function populate(config, existing) {
    snapshot = config;
    advancedApplied = false;
    const profile = config?.profile;
    const model = config?.route.attempts[0].model;
    const params = {...model?.default_params, ...profile?.params};
    for (const option of Array.from(byId("model").options).slice(1)) option.remove();
    if (model?.model_name && model.model_name !== supportedModel) {
      byId("model").add(new Option(model.model_name, model.model_name));
    }
    byId("model").value = model?.model_name ?? supportedModel;
    byId("name").value = profile?.name ?? existing?.profile_name ?? "";
    byId("output-limit").value = params.max_completion_tokens ?? params.max_tokens ?? "";
    byId("input-limit").value = params.max_input_chars ?? "";
    byId("system-prompt").value = (config?.prompt ?? existing?.prompt)?.system_template ?? "";
    byId("user-prompt").value = (config?.prompt ?? existing?.prompt)?.user_template ?? "";
    advancedText = config ? JSON.stringify(config, null, 2) : "";
    byId("snapshot").value = advancedText;
    loadedFields = fieldValues();
  }

  function editedSnapshot() {
    const next = structuredClone(snapshot);
    const fields = fieldValues();
    if (fields.name !== loadedFields.name) next.profile.name = fields.name.trim();
    if (fields["system-prompt"] !== loadedFields["system-prompt"] || fields["user-prompt"] !== loadedFields["user-prompt"]) {
      next.prompt = {...next.prompt, system_template: fields["system-prompt"], user_template: fields["user-prompt"]};
      delete next.prompt.id;
      delete next.prompt.version;
    }
    const attempt = next.route.attempts[0];
    if (fields.model !== loadedFields.model) attempt.model = {model_name: fields.model};
    const params = next.profile.params;
    const defaults = attempt.model.default_params ?? {};
    if (fields["output-limit"] !== loadedFields["output-limit"]) {
      const key = ("max_tokens" in params || "max_tokens" in defaults) && !("max_completion_tokens" in params)
        ? "max_tokens" : "max_completion_tokens";
      if (fields["output-limit"]) params[key] = Number(fields["output-limit"]);
      else {
        delete params.max_tokens;
        delete params.max_completion_tokens;
        delete defaults.max_tokens;
        delete defaults.max_completion_tokens;
      }
    }
    if (fields["input-limit"] !== loadedFields["input-limit"]) {
      if (fields["input-limit"]) params.max_input_chars = Number(fields["input-limit"]);
      else {
        delete params.max_input_chars;
        delete defaults.max_input_chars;
      }
    }
    return next;
  }

  function revisionLabel(revision) {
    const date = new Date(revision.created_at);
    return `${revision.snapshot.profile.name || "Unnamed revision"} · ${date.toLocaleString()}`;
  }

  async function loadSelection() {
    loadedRevision = revisions.value;
    clearComparison();
    populate();
    const saved = history?.revisions.find((entry) => entry.revision_id === revisions.value);
    if (saved) {
      populate(saved.snapshot);
      byId("selection").textContent = `Editing ${revisionLabel(saved)}. Saving creates a new draft.`;
      return;
    }
    if (currentSettings.origin === "revision") {
      populate(currentSettings.snapshot);
      byId("selection").textContent = "Editing a copy of the active revision.";
      return;
    }
    byId("selection").textContent = "Loading draft settings…";
    try {
      const starter = await request(`${routePath()}/starter`);
      populate(starter);
      byId("selection").textContent = currentSettings.origin === "existing"
        ? "Editing a candidate based on the stage’s existing prompt." : "Editing a starter draft.";
    } catch (error) {
      populate(undefined, currentSettings.origin === "existing" ? currentSettings : undefined);
      byId("selection").textContent = "A starter configuration is unavailable for this stage.";
      return error.message;
    }
  }

  async function refresh(selected = "") {
    [history, {audit}, currentSettings] = await Promise.all([
      request(`${routePath()}/revisions`),
      request(`${routePath()}/audit`),
      request(`${routePath()}/current-settings`),
    ]);
    const active = history.current.revision_id;
    if (currentSettings.current.generation !== history.current.generation) {
      history = undefined;
      throw new Error("The active configuration changed while loading. Reload current settings.");
    }
    const activeModel = currentSettings.snapshot?.route.attempts[0]?.model.model_name;
    if (currentSettings.origin === "revision") {
      byId("current").textContent = `Active revision: ${currentSettings.snapshot.profile.name || active} · ${activeModel}`;
    } else if (currentSettings.origin === "existing") {
      byId("current").textContent = `Existing routing: ${[currentSettings.profile_name, currentSettings.model_name].filter(Boolean).join(" · ")}`;
    } else {
      byId("current").textContent = "This stage has no active configuration.";
    }
    revisions.replaceChildren(new Option("Current settings", ""), ...history.revisions.map((revision) =>
      new Option(revisionLabel(revision) + (revision.revision_id === active ? " · Active" : ""), revision.revision_id)
    ));
    revisions.value = history.revisions.some((revision) => revision.revision_id === selected) ? selected : "";
    byId("audit-empty").textContent = audit.length ? "" : "No routing changes have been recorded.";
    byId("audit").replaceChildren(...audit.map((entry) => {
      const row = document.createElement("li");
      const target = history.revisions.find((revision) => revision.revision_id === entry.to_revision_id);
      row.textContent = [
        new Date(entry.created_at).toLocaleString(), entry.action === "rollback" ? "Rolled back" : "Activated",
        target?.snapshot.profile.name || entry.to_revision_id || "Existing routing", entry.reason,
      ].join(" · ");
      return row;
    }));
    return loadSelection();
  }

  async function searchArticles() {
    clearComparison();
    pinnedArticle = undefined;
    article.replaceChildren(new Option("Choose an article", ""));
    byId("article-status").textContent = "Searching stored articles…";
    const query = new URLSearchParams({query: byId("query").value.trim()});
    try {
      const {articles} = await request(`/api/v1/inference-config/articles?${query}`);
      for (const item of articles) {
        article.add(new Option([item.title || `Article ${item.id}`, item.source_id].filter(Boolean).join(" · "), item.id));
      }
      byId("article-status").textContent = articles.length
        ? "Select an article from the results." : "No stored articles matched your search.";
      articleSearchLoaded = true;
    } catch (error) {
      byId("article-status").textContent = "Could not load stored articles. Try searching again.";
      throw error;
    }
  }

  async function changeStage() {
    history = undefined;
    audit = [];
    populate();
    revisions.replaceChildren(new Option("Current settings", ""));
    pinnedArticle = undefined;
    article.value = "";
    if (articleSearchLoaded) byId("article-status").textContent = "Choose an article to evaluate.";
    clearComparison();
    byId("current").textContent = "Loading current settings…";
    byId("selection").textContent = "";
    byId("audit").replaceChildren();
    byId("audit-empty").textContent = "";
    byId("reason").value = "";
    byId("fixture").value = "";
    byId("expected-items").replaceChildren();
    byId("search-form").hidden = extraction();
    byId("extraction-fields").hidden = !extraction();
    byId("fixture-options").open = extraction();
    byId("fixture-label").textContent = extraction() ? "Evaluation sample and expected results" : "Use a text sample";
    try {
      const message = await refresh();
      if (!extraction() && !articleSearchLoaded) await searchArticles();
      return message;
    } catch (error) {
      if (!history) byId("current").textContent = "Current settings could not be loaded.";
      throw error;
    }
  }

  function addExpectedItem() {
    const items = byId("expected-items");
    if (items.children.length >= 100) return;
    const group = document.createElement("fieldset");
    group.className = "form-grid";
    const products = stage.value.endsWith("_products");
    const fields = products
      ? [["vendor", "Vendor", true], ["product", "Product", true]]
      : [["name", "Threat actor name", true], ["type", "Type"], ["country", "Country"],
        ["aliases", "Aliases (comma-separated)"], ["confidence", "Confidence"]];
    if (stage.value === "cve_enrich_products") fields.push(["versions", "Versions (comma-separated)"]);
    for (const [key, title, required] of fields) {
      const label = document.createElement("label");
      label.textContent = title;
      const input = document.createElement("input");
      input.name = key;
      input.type = key === "confidence" ? "number" : "text";
      input.required = Boolean(required);
      if (key === "confidence") {
        input.min = 0;
        input.max = 1;
        input.step = "any";
      }
      label.append(input);
      group.append(label);
    }
    const remove = document.createElement("button");
    remove.type = "button";
    remove.className = "btn secondary";
    remove.textContent = "Remove expected result";
    remove.addEventListener("click", () => group.remove());
    group.append(remove);
    items.append(group);
    group.querySelector("input").focus();
  }

  function expectedItems() {
    if (Array.from(byId("expected-items").querySelectorAll("input:required")).some((input) => !input.value.trim())) {
      throw new Error("Fill in the required fields for each expected result.");
    }
    return Array.from(byId("expected-items").children, (group) =>
      Object.fromEntries(Array.from(group.querySelectorAll("input"))
        .filter((input) => input.value.trim())
        .map((input) => {
          const value = input.value.trim();
          if (["aliases", "versions"].includes(input.name)) {
            return [input.name, value.split(",").map((item) => item.trim()).filter(Boolean)];
          }
          return [input.name, input.type === "number" ? Number(value) : value];
        }))
    );
  }

  function renderOutput(container, value, empty) {
    container.replaceChildren();
    if (typeof value === "string") {
      try { value = JSON.parse(value); } catch { /* Plain-text output. */ }
    }
    function render(item) {
      if (Array.isArray(item)) {
        if (!item.length) return document.createTextNode("None");
        const list = document.createElement("ul");
        for (const entry of item) {
          const row = document.createElement("li");
          row.append(render(entry));
          list.append(row);
        }
        return list;
      }
      if (item && typeof item === "object") {
        const list = document.createElement("dl");
        for (const [key, entry] of Object.entries(item)) {
          const term = document.createElement("dt");
          const definition = document.createElement("dd");
          term.textContent = key.replaceAll("_", " ");
          definition.append(render(entry));
          list.append(term, definition);
        }
        return list;
      }
      const text = document.createElement("span");
      text.style.whiteSpace = "pre-wrap";
      text.textContent = typeof item === "boolean" ? (item ? "Yes" : "No") : String(item ?? "None");
      return text;
    }
    container.append(render(value ?? empty));
  }

  function showEvaluation(result) {
    const baseline = result.baseline;
    byId("baseline-model").textContent = [baseline?.model, baseline?.generated_at && new Date(baseline.generated_at).toLocaleString()]
      .filter(Boolean).join(" · ");
    renderOutput(byId("baseline"), baseline?.output || null, "No stored baseline for this evaluation.");
    renderOutput(byId("output"), result.parsed ?? (result.raw || null), "No candidate output was returned.");
    byId("comparison").hidden = false;
    const outcome = typeof result.qualification_passed === "boolean"
      ? (result.qualification_passed ? "Output matched the expected results." : "Output did not match the expected results.")
      : (result.schema_valid ? "Output passed schema validation. Review the comparison before activation." : "Output failed schema validation.");
    byId("result").textContent = result.article_id ? `Article ${result.article_id} · ${outcome}` : outcome;
  }

  let loadedStage = stage.value;
  stage.addEventListener("change", () => {
    if (dirty() && !window.confirm("Discard unsaved configuration changes?")) {
      stage.value = loadedStage;
      return;
    }
    loadedStage = stage.value;
    perform(changeStage);
  });
  revisions.addEventListener("change", () => {
    if (dirty() && !window.confirm("Discard unsaved configuration changes?")) {
      revisions.value = loadedRevision;
      return;
    }
    perform(loadSelection);
  });
  byId("reload").addEventListener("click", () => {
    if (!dirty() || window.confirm("Discard unsaved configuration changes?")) perform(changeStage);
  });
  function syncAdvanced() {
    if (snapshot && byId("snapshot").value === advancedText) {
      advancedText = JSON.stringify(editedSnapshot(), null, 2);
      byId("snapshot").value = advancedText;
    }
  }
  byId("advanced").addEventListener("toggle", syncAdvanced);
  byId("apply").addEventListener("click", () => perform(() => {
    let config;
    try { config = JSON.parse(byId("snapshot").value); }
    catch { throw new Error("The snapshot must contain valid JSON."); }
    if (!config?.prompt || !config?.profile?.params || !config?.route?.attempts?.[0]?.model
        || !Object.hasOwn(config, "schema")) {
      throw new Error("The snapshot needs a prompt, schema, profile options, and model routing.");
    }
    populate(config);
    advancedApplied = true;
    clearComparison();
    return "Advanced snapshot applied. Save it as a new draft to evaluate it.";
  }));
  draftForm.addEventListener("input", (event) => {
    if (event.target !== byId("snapshot")) syncAdvanced();
    if (dirty()) clearComparison();
    updateControls();
  });
  draftForm.addEventListener("submit", (event) => {
    event.preventDefault();
    perform(async () => {
      if (!snapshot) throw new Error("Load a configuration to start a draft.");
      if (byId("snapshot").value !== advancedText) throw new Error("Apply the JSON changes before saving.");
      const config = editedSnapshot();
      if (!config.profile.name?.trim()) config.profile.name = byId("name").value.trim();
      if (!config.profile.name) throw new Error("Enter a draft name.");
      const revision = await request(`${routePath()}/revisions`, {snapshot: config});
      await refresh(revision.revision_id);
      return "Draft saved.";
    });
  });
  byId("search-form").addEventListener("submit", (event) => {
    event.preventDefault();
    perform(searchArticles);
  });
  article.addEventListener("change", () => perform(async () => {
    clearComparison();
    pinnedArticle = undefined;
    byId("article-status").textContent = "";
    if (!article.value) return;
    try {
      pinnedArticle = await request(`/api/v1/inference-config/articles/${encodeURIComponent(article.value)}/input`);
      byId("article-status").textContent = `${pinnedArticle.title || "Selected article"} · ${pinnedArticle.characters} characters ready to evaluate.`;
    } catch (error) {
      byId("article-status").textContent = error.message;
      throw error;
    }
  }));
  byId("fixture").addEventListener("input", updateControls);
  byId("fixture-options").addEventListener("toggle", updateControls);
  byId("add-item").addEventListener("click", addExpectedItem);
  byId("saved-evaluation").addEventListener("click", () => perform(async () => {
    if (!revisions.value || dirty()) return;
    clearComparison();
    showEvaluation(await request(`${revisionPath()}/evaluation`));
  }));
  byId("evaluation-form").addEventListener("submit", (event) => {
    event.preventDefault();
    perform(async () => {
      if (!revisions.value || dirty()) throw new Error("Save your changes or select a saved revision first.");
      const text = byId("fixture-options").open ? byId("fixture").value.trim() : "";
      const input = pinnedArticle && !extraction()
        ? {article_id: pinnedArticle.article_id, expected_input_sha256: pinnedArticle.input_sha256}
        : {text};
      if ((!extraction() && article.value && !pinnedArticle) || (!input.article_id && !text)) throw new Error("Choose a stored article or enter sample text.");
      if (extraction()) input.expected_items = expectedItems();
      clearComparison();
      try {
        showEvaluation(await request(`${revisionPath()}/evaluate`, input));
      } catch (error) {
        if (error.code === "inference_article_input_changed") {
          pinnedArticle = undefined;
          article.value = "";
          byId("article-status").textContent = error.message;
        }
        throw error;
      }
    });
  });
  byId("transition-form").addEventListener("submit", (event) => {
    event.preventDefault();
    const action = event.submitter?.value;
    if (!action) return;
    perform(async () => {
      if (!history || (action !== "legacy" && (!revisions.value || dirty()))) return;
      const reason = byId("reason").value.trim();
      if (!reason) throw new Error("Enter a reason for changing the active revision.");
      const id = action === "legacy" ? null : revisions.value;
      await request(`${routePath()}/${action === "activate" ? "activate" : "rollback"}`, {
        revision_id: id, expected_revision_id: history.current.revision_id,
        expected_generation: history.current.generation, reason,
      });
      byId("reason").value = "";
      const message = await refresh(id);
      return message ? `Routing updated. ${message}` : "Routing updated.";
    });
  });

  perform(changeStage);
})();
