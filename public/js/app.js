import {
  datasets,
  operationCatalog,
  operationDefinitions,
} from "./mock-data.js";
import {
  generateCode,
  getDatasetMeta,
  getEducation,
  runOperation,
} from "./operations.js";

const state = {
  datasetName: "Transactions",
  operationKey: null,
  params: {},
  lastResult: null,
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

const toTitle = (value) => value[0].toUpperCase() + value.slice(1);

const renderTable = (tableEl, rows) => {
  if (!rows.length) {
    tableEl.innerHTML = "<caption class='subtle'>No rows to display.</caption>";
    return;
  }

  const columns = Object.keys(rows[0]);
  const header = `<thead><tr>${columns.map((col) => `<th>${col}</th>`).join("")}</tr></thead>`;
  const body = `<tbody>${rows
    .map(
      (row) =>
        `<tr>${columns.map((col) => `<td>${row[col] ?? ""}</td>`).join("")}</tr>`,
    )
    .join("")}</tbody>`;
  tableEl.innerHTML = header + body;
};

const renderDatasetSelect = () => {
  const options = Object.keys(datasets)
    .map(
      (name) =>
        `<option value="${name}" ${name === state.datasetName ? "selected" : ""}>${name}</option>`,
    )
    .join("");
  el.datasetSelect.innerHTML = options;
};

const renderDatasetMeta = () => {
  const meta = getDatasetMeta(state.datasetName);
  const schemaLines = Object.entries(meta.schema)
    .map(([k, v]) => `${k}: ${v}`)
    .join("<br />");

  el.datasetMeta.innerHTML = `
    <div class="meta-card"><strong>Columns</strong><br />${meta.columns.join(", ")}</div>
    <div class="meta-card"><strong>Record Count</strong><br />${meta.count}</div>
    <div class="meta-card"><strong>Data Types</strong><br />${Object.values(meta.schema).join(", ")}</div>
    <div class="meta-card"><strong>Schema</strong><br />${schemaLines}</div>
  `;

  renderTable(
    el.datasetPreviewTable,
    datasets[state.datasetName].rows.slice(0, 10),
  );
};

const renderOperationList = () => {
  el.operationList.innerHTML = Object.entries(operationCatalog)
    .map(([category, items]) => {
      const buttons = items
        .map((item) => {
          const active = item.key === state.operationKey ? "active" : "";
          const planned = item.implemented ? "" : "planned";
          const plannedTag = item.implemented
            ? ""
            : "<span class='planned-tag'>Planned</span>";
          return `<button class="operation-btn ${active} ${planned}" data-op="${item.key}" type="button">${item.label}${plannedTag}</button>`;
        })
        .join("");

      return `<div class="operation-category"><h3>${category}</h3>${buttons}</div>`;
    })
    .join("");

  el.operationList.querySelectorAll("button[data-op]").forEach((button) => {
    button.addEventListener("click", () => {
      state.operationKey = button.dataset.op;
      state.params = {};
      renderOperationList();
      renderOperationConfig();
      renderCode();
      renderEducation();
    });
  });
};

const getSourceOptions = (source) => {
  const meta = getDatasetMeta(state.datasetName);

  if (source === "datasetColumns") return meta.columns;
  if (source === "numericColumns") return meta.numericColumns;
  if (source === "datasetNames") return Object.keys(datasets);
  if (source === "rightDatasetColumns") {
    const right = state.params.rightDataset;
    if (!right || !datasets[right]) return [];
    return Object.keys(datasets[right].schema);
  }
  return [];
};

const renderField = (field) => {
  const id = `param_${field.name}`;
  const value = state.params[field.name] ?? "";

  if (field.control === "select") {
    const options = field.options || getSourceOptions(field.source);
    return `
      <div class="control-row">
        <label for="${id}">${field.label}</label>
        <select id="${id}" name="${field.name}">
          <option value="">-- Select --</option>
          ${options.map((opt) => `<option value="${opt}" ${String(value) === String(opt) ? "selected" : ""}>${opt}</option>`).join("")}
        </select>
      </div>
    `;
  }

  if (field.control === "multiselect") {
    const options = getSourceOptions(field.source);
    const selected = Array.isArray(value) ? value : [];
    return `
      <div class="control-row">
        <label for="${id}">${field.label}</label>
        <select id="${id}" name="${field.name}" multiple size="6">
          ${options
            .map(
              (opt) =>
                `<option value="${opt}" ${selected.includes(opt) ? "selected" : ""}>${opt}</option>`,
            )
            .join("")}
        </select>
      </div>
    `;
  }

  const type = field.control === "number" ? "number" : "text";
  return `
    <div class="control-row">
      <label for="${id}">${field.label}</label>
      <input id="${id}" name="${field.name}" type="${type}" value="${value}" />
    </div>
  `;
};

const renderOperationConfig = () => {
  const op = operationDefinitions[state.operationKey];
  if (!op) {
    el.operationInfo.innerHTML = "Select an operation from the sidebar.";
    el.operationForm.innerHTML = "";
    return;
  }

  el.operationInfo.innerHTML = `
    <strong>${op.label}</strong><br />
    Level: ${op.level} · Type: ${op.type}<br />
    ${op.description}
    <p class="note">Simulated processing only: no Spark, PySpark, Spark Connect, or Docker execution in this UI iteration.</p>
  `;

  const fields = op.params.map(renderField).join("");
  el.operationForm.innerHTML =
    fields || "<div class='subtle'>No parameters required.</div>";

  Array.from(el.operationForm.elements).forEach((input) => {
    input.addEventListener("change", () => {
      if (input.multiple) {
        state.params[input.name] = Array.from(input.selectedOptions).map(
          (o) => o.value,
        );
      } else {
        state.params[input.name] = input.value;
      }

      if (input.name === "rightDataset") {
        state.params.rightKey = "";
        renderOperationConfig();
      }

      renderCode();
    });
  });
};

const renderCode = () => {
  if (!state.operationKey || !operationDefinitions[state.operationKey]) {
    el.pysparkCode.textContent = "# Select an operation to generate code.";
    el.sqlCode.textContent = "-- SQL shown when applicable.";
    return;
  }

  const code = generateCode({
    datasetName: state.datasetName,
    operationKey: state.operationKey,
    params: state.params,
  });

  el.pysparkCode.textContent = code.pyspark;
  el.sqlCode.textContent = code.sql;
};

const renderResults = (result) => {
  if (!result) {
    el.resultStats.innerHTML = "Run an operation to see simulated output.";
    el.resultStats.classList.add("empty-state");
    el.resultsTable.innerHTML = "";
    return;
  }

  el.resultStats.classList.remove("empty-state");
  el.resultStats.innerHTML = `
    <div class="stat"><span class="label">Status</span><span class="value">${result.status}</span></div>
    <div class="stat"><span class="label">Input Records</span><span class="value">${result.inputRecordCount}</span></div>
    <div class="stat"><span class="label">Output Records</span><span class="value">${result.outputRecordCount}</span></div>
    <div class="stat"><span class="label">Input Columns</span><span class="value">${result.inputColumnCount}</span></div>
    <div class="stat"><span class="label">Output Columns</span><span class="value">${result.outputColumnCount}</span></div>
    <div class="stat"><span class="label">Execution</span><span class="value">Simulated</span></div>
  `;

  renderTable(el.resultsTable, result.rows.slice(0, 25));
};

const renderEducation = () => {
  const info = getEducation(state.operationKey);
  if (!info) {
    el.educationContent.innerHTML =
      "Choose an operation to see conceptual and interview guidance.";
    return;
  }

  el.educationContent.innerHTML = `
    <p><strong>Operation:</strong> ${info.operation}</p>
    <p><strong>Difficulty:</strong> ${info.level}</p>
    <p><strong>Transformation or Action:</strong> ${info.type}</p>
    <p><strong>What it does:</strong> ${info.what}</p>
    <p><strong>How Spark handles it:</strong> ${info.how}</p>
    <p><strong>Financial use case:</strong> ${info.useCase}</p>
    <p><strong>Expected behavior:</strong> ${info.expected}</p>
    <p><strong>Common mistakes:</strong> ${info.mistakes}</p>
    <p><strong>Interview prep:</strong> ${info.interviewQ}</p>
  `;
};

const validateImplemented = () => {
  const implementedKeys = Object.keys(operationDefinitions);
  return implementedKeys.includes(state.operationKey);
};

const execute = () => {
  if (!state.operationKey) {
    renderResults({
      status: "error",
      inputRecordCount: 0,
      outputRecordCount: 0,
      inputColumnCount: 0,
      outputColumnCount: 0,
      rows: [{ error: "Please select an operation first." }],
    });
    return;
  }

  if (!validateImplemented()) {
    renderResults({
      status: "planned_not_implemented",
      inputRecordCount: datasets[state.datasetName].rows.length,
      outputRecordCount: 0,
      inputColumnCount: Object.keys(datasets[state.datasetName].schema).length,
      outputColumnCount: 0,
      rows: [
        {
          message:
            "Operation is planned and not implemented in this iteration.",
        },
      ],
    });
    return;
  }

  try {
    const result = runOperation({
      datasetName: state.datasetName,
      operationKey: state.operationKey,
      params: state.params,
    });
    state.lastResult = result;
    renderResults(result);
  } catch (error) {
    renderResults({
      status: "error",
      inputRecordCount: datasets[state.datasetName].rows.length,
      outputRecordCount: 0,
      inputColumnCount: Object.keys(datasets[state.datasetName].schema).length,
      outputColumnCount: 0,
      rows: [{ error: error.message }],
    });
  }
};

const resetOperation = () => {
  state.params = {};
  renderOperationConfig();
  renderCode();
};

const clearResults = () => {
  state.lastResult = null;
  renderResults(null);
};

const attachEvents = () => {
  el.datasetSelect.addEventListener("change", (event) => {
    state.datasetName = event.target.value;
    state.params = {};
    renderDatasetMeta();
    renderOperationConfig();
    renderCode();
    renderResults(null);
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

  el.mockUpload.addEventListener("change", () => {
    if (el.mockUpload.files?.length) {
      el.copyMessage.textContent = `Mock upload selected: ${el.mockUpload.files[0].name} (no processing performed).`;
    }
  });
};

const init = () => {
  renderDatasetSelect();
  renderDatasetMeta();
  renderOperationList();
  renderOperationConfig();
  renderCode();
  renderResults(null);
  renderEducation();
  attachEvents();
};

init();
