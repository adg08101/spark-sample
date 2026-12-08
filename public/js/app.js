const state = {
  datasets: [],
  selectedDatasetId: null,
  selectedDatasetSummary: null,
  operations: [],
  selectedOperationId: null,
  selectedOperation: null,
  params: {},
  operationResult: null,
  history: [],
};

const el = {
  datasetSelect: document.querySelector("#datasetSelect"),
  operationList: document.querySelector("#operationList"),
  datasetMeta: document.querySelector("#datasetMeta"),
  datasetPreviewTable: document.querySelector("#datasetPreviewTable"),
  operationInfo: document.querySelector("#operationInfo"),
  operationForm: document.querySelector("#operationForm"),
  executeBtn: document.querySelector("#executeBtn"),
  resetBtn: document.querySelector("#resetBtn"),
  pysparkCode: document.querySelector("#pysparkCode"),
  sqlCode: document.querySelector("#sqlCode"),
  copyCodeBtn: document.querySelector("#copyCodeBtn"),
  copyMessage: document.querySelector("#copyMessage"),
  resultStats: document.querySelector("#resultStats"),
  resultsTable: document.querySelector("#resultsTable"),
  clearResultsBtn: document.querySelector("#clearResultsBtn"),
  educationContent: document.querySelector("#educationContent"),
  mockUpload: document.querySelector("#mockUpload"),
};

const badges = {
  mode: document.querySelector(".header-badges .badge.mock"),
  spark: document.querySelector(".header-badges .badge.danger"),
};

const API_BASE = "";

async function apiRequest(path, options = {}) {
  const response = await fetch(`${API_BASE}${path}`, {
    headers: {
      "Content-Type": "application/json",
      ...(options.headers || {}),
    },
    ...options,
  });

  const data = await response.json();
  if (!response.ok || data.success === false) {
    throw new Error(data.error || `Request failed: ${response.status}`);
  }
  return data;
}

function sanitizeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

const renderTable = (tableEl, rows) => {
  if (!rows.length) {
    tableEl.innerHTML = "<caption class='subtle'>No rows to display.</caption>";
    return;
  }

  const columns = Object.keys(rows[0]);
  const header = `<thead><tr>${columns.map((col) => `<th>${sanitizeHtml(col)}</th>`).join("")}</tr></thead>`;
  const body = `<tbody>${rows
    .map(
      (row) =>
        `<tr>${columns.map((col) => `<td>${sanitizeHtml(row[col] ?? "")}</td>`).join("")}</tr>`,
    )
    .join("")}</tbody>`;
  tableEl.innerHTML = header + body;
};

function findDataset(datasetId) {
  return state.datasets.find((dataset) => dataset.id === datasetId) || null;
}

function datasetColumns(datasetId) {
  const dataset = findDataset(datasetId);
  if (!dataset || !dataset.schema) {
    return [];
  }
  return Object.keys(dataset.schema);
}

function renderDatasetSelect() {
  const options = state.datasets
    .map((dataset) => {
      const selected = dataset.id === state.selectedDatasetId ? "selected" : "";
      const label = `${dataset.name} (${dataset.format}, ${dataset.source})`;
      return `<option value="${dataset.id}" ${selected}>${sanitizeHtml(label)}</option>`;
    })
    .join("");

  el.datasetSelect.innerHTML = options;
}

function renderDatasetMeta() {
  if (!state.selectedDatasetSummary) {
    el.datasetMeta.innerHTML =
      "<div class='empty-state'>Select and load a dataset.</div>";
    el.datasetPreviewTable.innerHTML = "";
    return;
  }

  const summary = state.selectedDatasetSummary;
  const schemaLines = Object.entries(summary.schema || {})
    .map(([column, dtype]) => `${sanitizeHtml(column)}: ${sanitizeHtml(dtype)}`)
    .join("<br />");

  el.datasetMeta.innerHTML = `
    <div class="meta-card"><strong>Dataset ID</strong><br />${sanitizeHtml(summary.dataset.id)}</div>
    <div class="meta-card"><strong>Records</strong><br />${summary.recordCount}</div>
    <div class="meta-card"><strong>Columns</strong><br />${summary.columnCount}</div>
    <div class="meta-card"><strong>Schema</strong><br />${schemaLines}</div>
  `;

  renderTable(el.datasetPreviewTable, summary.records || []);
}

function groupOperationsByLevel(operations) {
  return operations.reduce((accumulator, operation) => {
    const level = operation.level || "other";
    if (!accumulator[level]) {
      accumulator[level] = [];
    }
    accumulator[level].push(operation);
    return accumulator;
  }, {});
}

function renderOperationList() {
  const grouped = groupOperationsByLevel(state.operations);
  const levelOrder = ["basic", "intermediate", "advanced", "other"];

  el.operationList.innerHTML = levelOrder
    .filter((level) => grouped[level]?.length)
    .map((level) => {
      const items = grouped[level]
        .map((operation) => {
          const active =
            operation.id === state.selectedOperationId ? "active" : "";
          const implemented = operation.implemented ? "" : "planned";
          const plannedTag = operation.implemented
            ? ""
            : "<span class='planned-tag'>Planned</span>";
          return `<button class="operation-btn ${active} ${implemented}" data-op="${operation.id}" type="button">${sanitizeHtml(operation.name)}${plannedTag}</button>`;
        })
        .join("");

      return `<div class="operation-category"><h3>${sanitizeHtml(level)}</h3>${items}</div>`;
    })
    .join("");

  el.operationList.querySelectorAll("button[data-op]").forEach((button) => {
    button.addEventListener("click", async () => {
      state.selectedOperationId = button.dataset.op;
      state.params = {};
      await loadOperationDetail(state.selectedOperationId);
      renderOperationList();
      renderOperationConfig();
      renderCode();
      renderEducation();
    });
  });
}

function parameterLabel(name) {
  return name
    .replaceAll(/([A-Z])/g, " $1")
    .replaceAll("_", " ")
    .replace(/^./, (match) => match.toUpperCase());
}

function datasetOptions(selectedId) {
  return state.datasets
    .map((dataset) => {
      const selected = dataset.id === selectedId ? "selected" : "";
      return `<option value="${dataset.id}" ${selected}>${sanitizeHtml(`${dataset.name} (${dataset.id})`)}</option>`;
    })
    .join("");
}

function columnOptions(columns, selectedValue = "") {
  return columns
    .map(
      (column) =>
        `<option value="${column}" ${column === selectedValue ? "selected" : ""}>${sanitizeHtml(column)}</option>`,
    )
    .join("");
}

function renderGenericParamField(name) {
  const id = `param_${name}`;
  const value = state.params[name] ?? "";
  const selectedColumns = Array.isArray(value) ? value : [];

  if (
    [
      "column",
      "oldName",
      "newName",
      "leftColumn",
      "rightColumn",
      "dateColumn",
      "aggColumn",
      "pivotColumn",
      "groupColumn",
      "conditionColumn",
      "valueColumn",
      "orderColumn",
      "partitionColumn",
      "targetType",
    ].includes(name)
  ) {
    const operationId = state.selectedOperationId;
    if (name === "rightColumn") {
      const rightDatasetId = state.params.rightDatasetId;
      const columns = datasetColumns(rightDatasetId);
      return `
        <div class="control-row">
          <label for="${id}">${parameterLabel(name)}</label>
          <select id="${id}" name="${name}">
            <option value="">-- Select --</option>
            ${columnOptions(columns, value)}
          </select>
        </div>
      `;
    }

    if (
      name === "leftColumn" &&
      ["join", "union_by_name"].includes(operationId)
    ) {
      const columns = datasetColumns(
        state.params.leftDatasetId || state.selectedDatasetId,
      );
      return `
        <div class="control-row">
          <label for="${id}">${parameterLabel(name)}</label>
          <select id="${id}" name="${name}">
            <option value="">-- Select --</option>
            ${columnOptions(columns, value)}
          </select>
        </div>
      `;
    }

    const columns = datasetColumns(state.selectedDatasetId);
    if (name === "targetType") {
      const types = ["string", "int", "double", "boolean", "date", "timestamp"];
      return `
        <div class="control-row">
          <label for="${id}">${parameterLabel(name)}</label>
          <select id="${id}" name="${name}">
            <option value="">-- Select --</option>
            ${types.map((dtype) => `<option value="${dtype}" ${value === dtype ? "selected" : ""}>${dtype}</option>`).join("")}
          </select>
        </div>
      `;
    }
    return `
      <div class="control-row">
        <label for="${id}">${parameterLabel(name)}</label>
        <select id="${id}" name="${name}">
          <option value="">-- Select --</option>
          ${columnOptions(columns, value)}
        </select>
      </div>
    `;
  }

  if (["columns", "subset"].includes(name)) {
    const columns = datasetColumns(state.selectedDatasetId);
    return `
      <div class="control-row">
        <label for="${id}">${parameterLabel(name)}</label>
        <select id="${id}" name="${name}" multiple size="6">
          ${columns.map((column) => `<option value="${column}" ${selectedColumns.includes(column) ? "selected" : ""}>${sanitizeHtml(column)}</option>`).join("")}
        </select>
      </div>
    `;
  }

  if (name === "operator") {
    const operators = ["==", "!=", ">", "<", ">=", "<=", "contains"];
    return `
      <div class="control-row">
        <label for="${id}">Operator</label>
        <select id="${id}" name="${name}">
          ${operators.map((operator) => `<option value="${operator}" ${value === operator ? "selected" : ""}>${operator}</option>`).join("")}
        </select>
      </div>
    `;
  }

  if (name === "direction") {
    return `
      <div class="control-row">
        <label for="${id}">Direction</label>
        <select id="${id}" name="${name}">
          <option value="asc" ${value === "asc" ? "selected" : ""}>asc</option>
          <option value="desc" ${value === "desc" ? "selected" : ""}>desc</option>
        </select>
      </div>
    `;
  }

  if (name === "joinType") {
    const joinTypes = ["inner", "left", "right", "full", "left_anti"];
    return `
      <div class="control-row">
        <label for="${id}">Join Type</label>
        <select id="${id}" name="${name}">
          ${joinTypes.map((joinType) => `<option value="${joinType}" ${value === joinType ? "selected" : ""}>${joinType}</option>`).join("")}
        </select>
      </div>
    `;
  }

  if (name === "how") {
    const modes = ["any", "all"];
    return `
      <div class="control-row">
        <label for="${id}">Null Handling</label>
        <select id="${id}" name="${name}">
          ${modes.map((mode) => `<option value="${mode}" ${value === mode ? "selected" : ""}>${mode}</option>`).join("")}
        </select>
      </div>
    `;
  }

  if (name === "aggFunction") {
    const functions = ["sum", "avg", "count"];
    return `
      <div class="control-row">
        <label for="${id}">Pivot Aggregation</label>
        <select id="${id}" name="${name}">
          ${functions.map((func) => `<option value="${func}" ${value === func ? "selected" : ""}>${func}</option>`).join("")}
        </select>
      </div>
    `;
  }

  if (name === "function") {
    const operationId = state.selectedOperationId;
    if (operationId === "date_functions") {
      const functions = ["month", "year", "dayofmonth"];
      return `
        <div class="control-row">
          <label for="${id}">Date Function</label>
          <select id="${id}" name="${name}">
            ${functions.map((func) => `<option value="${func}" ${value === func ? "selected" : ""}>${func}</option>`).join("")}
          </select>
        </div>
      `;
    }
    const groupFunctions = ["count", "sum", "avg", "min", "max"];
    return `
      <div class="control-row">
        <label for="${id}">Aggregation Function</label>
        <select id="${id}" name="${name}">
          ${groupFunctions.map((func) => `<option value="${func}" ${value === func ? "selected" : ""}>${func}</option>`).join("")}
        </select>
      </div>
    `;
  }

  if (name === "leftDatasetId" || name === "rightDatasetId") {
    const selected = state.params[name] || "";
    return `
      <div class="control-row">
        <label for="${id}">${parameterLabel(name)}</label>
        <select id="${id}" name="${name}">
          <option value="">-- Select --</option>
          ${datasetOptions(selected)}
        </select>
      </div>
    `;
  }

  if (name === "sql") {
    return `
      <div class="control-row">
        <label for="${id}">SQL Query (SELECT only)</label>
        <textarea id="${id}" name="${name}" rows="4" placeholder="SELECT * FROM input_dataset LIMIT 10">${sanitizeHtml(value)}</textarea>
      </div>
    `;
  }

  const inputType = ["limit", "conditionValue"].includes(name)
    ? "number"
    : "text";
  return `
    <div class="control-row">
      <label for="${id}">${parameterLabel(name)}</label>
      <input id="${id}" name="${name}" type="${inputType}" value="${sanitizeHtml(value)}" />
    </div>
  `;
}

function renderOperationConfig() {
  if (!state.selectedOperation) {
    el.operationInfo.innerHTML = "Select an operation from the sidebar.";
    el.operationForm.innerHTML = "";
    return;
  }

  const op = state.selectedOperation;
  el.operationInfo.innerHTML = `
    <strong>${sanitizeHtml(op.name)}</strong><br />
    Level: ${sanitizeHtml(op.level)} · Category: ${sanitizeHtml(op.category)}<br />
    ${sanitizeHtml(op.description)}
    <p class="note">Execution Mode: Real Spark via Spark Connect.</p>
  `;

  const fields = (op.parameters || [])
    .filter((parameter) => parameter !== "datasetId")
    .map((parameter) => renderGenericParamField(parameter))
    .join("");

  if (!fields) {
    el.operationForm.innerHTML =
      "<div class='subtle'>No additional parameters required.</div>";
  } else {
    el.operationForm.innerHTML = fields;
  }

  Array.from(el.operationForm.elements).forEach((input) => {
    input.addEventListener("change", async () => {
      if (input.multiple) {
        state.params[input.name] = Array.from(input.selectedOptions).map(
          (option) => option.value,
        );
      } else {
        state.params[input.name] = input.value;
      }

      if (input.name === "rightDatasetId" || input.name === "leftDatasetId") {
        renderOperationConfig();
      }
      renderCode();
      renderEducation();
    });
  });
}

function renderCode() {
  if (!state.operationResult) {
    el.pysparkCode.textContent =
      "# Execute an operation to view generated PySpark code.";
    el.sqlCode.textContent =
      "-- Execute an operation to view generated SQL code.";
    return;
  }

  el.pysparkCode.textContent =
    state.operationResult.pysparkCode || "# No PySpark code returned.";
  el.sqlCode.textContent =
    state.operationResult.sqlCode || "-- No SQL code returned.";
}

function renderResults(result) {
  if (!result) {
    el.resultStats.innerHTML = "Run an operation to see real Spark output.";
    el.resultStats.classList.add("empty-state");
    el.resultsTable.innerHTML = "";
    return;
  }

  el.resultStats.classList.remove("empty-state");
  el.resultStats.innerHTML = `
    <div class="stat"><span class="label">Status</span><span class="value">Success</span></div>
    <div class="stat"><span class="label">Execution Mode</span><span class="value">${sanitizeHtml(result.executionMode || "spark")}</span></div>
    <div class="stat"><span class="label">Input Rows</span><span class="value">${result.inputRows ?? "n/a"}</span></div>
    <div class="stat"><span class="label">Output Rows</span><span class="value">${result.outputRows ?? "n/a"}</span></div>
    <div class="stat"><span class="label">Execution Time</span><span class="value">${result.executionTimeMs ?? 0} ms</span></div>
    <div class="stat"><span class="label">Result Dataset</span><span class="value">${sanitizeHtml(result.resultDatasetId || "n/a")}</span></div>
  `;

  renderTable(el.resultsTable, result.records || []);
}

function renderEducation() {
  if (!state.selectedOperation) {
    el.educationContent.innerHTML =
      "Choose an operation to see conceptual and interview guidance.";
    return;
  }

  const operation = state.selectedOperation;
  const result = state.operationResult;

  el.educationContent.innerHTML = `
    <p><strong>Operation:</strong> ${sanitizeHtml(operation.name)}</p>
    <p><strong>Level:</strong> ${sanitizeHtml(operation.level)}</p>
    <p><strong>Category:</strong> ${sanitizeHtml(operation.category)}</p>
    <p><strong>Description:</strong> ${sanitizeHtml(operation.description)}</p>
    <p><strong>Financial Use Case:</strong> ${sanitizeHtml(operation.financialUseCase || "n/a")}</p>
    <p><strong>Spark Notes:</strong> ${sanitizeHtml(result?.explanation || "Execute to generate Spark execution notes.")}</p>
    <p><strong>Shuffle Impact:</strong> ${operation.requiresShuffle ? "Likely shuffle required" : "Typically no shuffle"}</p>
  `;
}

async function refreshHistory() {
  const payload = await apiRequest("/api/history");
  state.history = payload.history || [];
}

async function loadOperationDetail(operationId) {
  if (!operationId) {
    state.selectedOperation = null;
    return;
  }
  const payload = await apiRequest(`/api/operations/${operationId}`);
  state.selectedOperation = payload.operation;
}

async function loadDatasets() {
  const payload = await apiRequest("/api/datasets");
  state.datasets = payload.datasets || [];
  if (!state.selectedDatasetId && state.datasets.length) {
    state.selectedDatasetId = state.datasets[0].id;
  }
  if (
    state.selectedDatasetId &&
    !state.datasets.some((dataset) => dataset.id === state.selectedDatasetId)
  ) {
    state.selectedDatasetId = state.datasets.length
      ? state.datasets[0].id
      : null;
  }
}

async function loadSelectedDatasetSummary() {
  if (!state.selectedDatasetId) {
    state.selectedDatasetSummary = null;
    renderDatasetMeta();
    return;
  }

  const summary = await apiRequest("/api/datasets/load", {
    method: "POST",
    body: JSON.stringify({
      datasetId: state.selectedDatasetId,
      previewSize: 20,
    }),
  });
  state.selectedDatasetSummary = summary;
  renderDatasetMeta();
}

function buildOperationPayload() {
  if (!state.selectedOperation) {
    throw new Error("Please select an operation first.");
  }
  if (!state.selectedDatasetId && !state.params.leftDatasetId) {
    throw new Error("Please select a dataset first.");
  }

  const operationId = state.selectedOperation.id;
  const raw = { ...state.params };

  if (operationId === "groupby") {
    const groupColumn = raw.groupColumns || raw.groupColumn;
    const functionName = raw.function || "count";
    const column = raw.column || raw.aggColumn;
    raw.groupColumns = groupColumn ? [groupColumn] : [];
    raw.aggregations = [
      {
        function: functionName,
        column: functionName === "count" ? column || "*" : column,
        alias: `${functionName}_${column || "all"}`,
      },
    ];
    delete raw.groupColumn;
    delete raw.column;
    delete raw.function;
  }

  if (operationId === "with_column") {
    raw.expression = {
      type: raw.expressionType || "multiply",
      sourceColumn: raw.sourceColumn,
      value: raw.expressionValue,
    };
    delete raw.expressionType;
    delete raw.sourceColumn;
    delete raw.expressionValue;
  }

  if (operationId === "spark_sql") {
    return {
      endpoint: "/api/sql/execute",
      body: {
        datasetId: state.selectedDatasetId,
        sql: raw.sql,
        previewSize: 25,
      },
    };
  }

  return {
    endpoint: "/api/operations/execute",
    body: {
      operation: operationId,
      datasetId: state.selectedDatasetId,
      leftDatasetId: raw.leftDatasetId || state.selectedDatasetId,
      rightDatasetId: raw.rightDatasetId || null,
      params: raw,
      previewSize: 25,
    },
  };
}

async function execute() {
  try {
    const payload = buildOperationPayload();
    const result = await apiRequest(payload.endpoint, {
      method: "POST",
      body: JSON.stringify(payload.body),
    });

    state.operationResult = result;
    renderResults(result);
    renderCode();
    renderEducation();
    await refreshHistory();
  } catch (error) {
    state.operationResult = null;
    renderResults({
      executionMode: "spark",
      inputRows: 0,
      outputRows: 0,
      executionTimeMs: 0,
      resultDatasetId: "n/a",
      records: [{ error: error.message }],
    });
    el.resultStats.innerHTML = `<div class='stat'><span class='label'>Status</span><span class='value'>Error: ${sanitizeHtml(error.message)}</span></div>`;
  }
}

function resetOperation() {
  state.params = {};
  state.operationResult = null;
  renderOperationConfig();
  renderCode();
  renderEducation();
  renderResults(null);
}

function clearResults() {
  state.operationResult = null;
  renderResults(null);
  renderCode();
}

async function uploadDataset(file) {
  const formData = new FormData();
  formData.append("dataset", file);
  formData.append("header", "true");
  formData.append("inferSchema", "true");

  const response = await fetch("/api/datasets/upload", {
    method: "POST",
    body: formData,
  });

  const data = await response.json();
  if (!response.ok || data.success === false) {
    throw new Error(data.error || "Upload failed");
  }
  return data;
}

async function updateHealthBadges() {
  try {
    const health = await apiRequest("/api/health");
    if (badges.mode) {
      badges.mode.textContent = "Live Mode";
      badges.mode.classList.remove("mock");
    }
    if (badges.spark) {
      badges.spark.textContent = `Spark: ${health.sparkConnection}`;
      badges.spark.classList.remove("danger");
    }
  } catch (error) {
    if (badges.spark) {
      badges.spark.textContent = "Spark: Not connected";
      badges.spark.classList.add("danger");
    }
  }
}

function attachEvents() {
  el.datasetSelect.addEventListener("change", async (event) => {
    state.selectedDatasetId = event.target.value;
    state.params = {};
    state.operationResult = null;
    await loadSelectedDatasetSummary();
    renderOperationConfig();
    renderResults(null);
    renderCode();
  });

  el.executeBtn.addEventListener("click", execute);
  el.resetBtn.addEventListener("click", resetOperation);
  el.clearResultsBtn.addEventListener("click", clearResults);

  el.copyCodeBtn.addEventListener("click", async () => {
    const payload = `${el.pysparkCode.textContent}\n\n${el.sqlCode.textContent}`;
    try {
      await navigator.clipboard.writeText(payload);
      el.copyMessage.textContent = "Code copied to clipboard.";
    } catch (error) {
      el.copyMessage.textContent = "Copy failed. Select and copy manually.";
    }
  });

  el.mockUpload.addEventListener("change", async () => {
    if (!el.mockUpload.files?.length) {
      return;
    }
    const file = el.mockUpload.files[0];
    el.copyMessage.textContent = `Uploading ${file.name}...`;
    try {
      const result = await uploadDataset(file);
      el.copyMessage.textContent = `Upload succeeded: ${result.dataset.name}`;
      await loadDatasets();
      state.selectedDatasetId = result.dataset.id;
      renderDatasetSelect();
      await loadSelectedDatasetSummary();
    } catch (error) {
      el.copyMessage.textContent = `Upload failed: ${error.message}`;
    }
  });
}

async function loadOperations() {
  const payload = await apiRequest("/api/operations");
  state.operations = payload.operations || [];
}

async function init() {
  try {
    await updateHealthBadges();
    await Promise.all([loadDatasets(), loadOperations(), refreshHistory()]);
    if (state.operations.length) {
      state.selectedOperationId = state.operations[0].id;
      await loadOperationDetail(state.selectedOperationId);
    }
    renderDatasetSelect();
    await loadSelectedDatasetSummary();
    renderOperationList();
    renderOperationConfig();
    renderResults(null);
    renderCode();
    renderEducation();
    attachEvents();
  } catch (error) {
    el.resultStats.classList.remove("empty-state");
    el.resultStats.textContent = `Initialization failed: ${error.message}`;
  }
}

init();
