import { datasets, operationDefinitions } from "./mock-data.js";

const cloneRows = (rows) => rows.map((row) => ({ ...row }));

const inferType = (value) => {
  if (typeof value === "number") return "number";
  if (typeof value === "boolean") return "boolean";
  if (value === null || value === undefined) return "null";
  return "string";
};

const isNumeric = (value) =>
  typeof value === "number" && Number.isFinite(value);

const parseByType = (value, typeHint) => {
  if (typeHint === "number") {
    const parsed = Number(value);
    return Number.isNaN(parsed) ? null : parsed;
  }
  return String(value);
};

const compareValues = (left, op, right) => {
  if (left === null || left === undefined) return false;
  switch (op) {
    case "==":
      return left == right;
    case "!=":
      return left != right;
    case ">":
      return left > right;
    case "<":
      return left < right;
    case ">=":
      return left >= right;
    case "<=":
      return left <= right;
    case "contains":
      return String(left).toLowerCase().includes(String(right).toLowerCase());
    default:
      return false;
  }
};

export const getDatasetMeta = (datasetName) => {
  const dataset = datasets[datasetName];
  const columns = Object.keys(dataset.schema);
  return {
    name: dataset.name,
    count: dataset.rows.length,
    columns,
    schema: dataset.schema,
    numericColumns: columns.filter((col) => dataset.schema[col] === "number"),
  };
};

const toSchema = (rows) => {
  if (!rows.length) return {};
  const first = rows[0];
  return Object.fromEntries(
    Object.keys(first).map((key) => [key, inferType(first[key])]),
  );
};

const selectColumns = (rows, columns) =>
  rows.map((row) => Object.fromEntries(columns.map((col) => [col, row[col]])));

const distinctRows = (rows, columns) => {
  const keys = columns?.length ? columns : Object.keys(rows[0] || {});
  const seen = new Set();
  return rows.filter((row) => {
    const marker = JSON.stringify(keys.map((k) => row[k]));
    if (seen.has(marker)) return false;
    seen.add(marker);
    return true;
  });
};

const aggregateByGroup = (rows, groupColumn, aggregation, targetColumn) => {
  const grouped = new Map();
  rows.forEach((row) => {
    const key = row[groupColumn];
    if (!grouped.has(key)) grouped.set(key, []);
    grouped.get(key).push(row);
  });

  const out = [];
  for (const [key, group] of grouped.entries()) {
    if (aggregation === "count") {
      out.push({ [groupColumn]: key, count: group.length });
    }
    if (aggregation === "sum") {
      const total = group.reduce(
        (acc, r) => acc + (Number(r[targetColumn]) || 0),
        0,
      );
      out.push({ [groupColumn]: key, sum: Number(total.toFixed(2)) });
    }
    if (aggregation === "avg") {
      const nums = group
        .map((r) => Number(r[targetColumn]))
        .filter((n) => !Number.isNaN(n));
      const average = nums.length
        ? nums.reduce((a, b) => a + b, 0) / nums.length
        : 0;
      out.push({ [groupColumn]: key, avg: Number(average.toFixed(2)) });
    }
  }
  return out;
};

const innerJoin = (leftRows, rightRows, leftKey, rightKey) => {
  const map = new Map();
  rightRows.forEach((row) => {
    const key = row[rightKey];
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(row);
  });

  const output = [];
  leftRows.forEach((left) => {
    const matches = map.get(left[leftKey]) || [];
    matches.forEach((right) => {
      output.push({
        ...left,
        ...Object.fromEntries(
          Object.entries(right).map(([k, v]) =>
            left.hasOwnProperty(k) ? [`right_${k}`, v] : [k, v],
          ),
        ),
      });
    });
  });
  return output;
};

export const runOperation = ({ datasetName, operationKey, params }) => {
  const source = datasets[datasetName];
  const inputRows = cloneRows(source.rows);
  const inputColumns = Object.keys(source.schema).length;

  let outputRows = cloneRows(inputRows);

  switch (operationKey) {
    case "select": {
      const cols = params.columns || [];
      if (!cols.length) throw new Error("Select requires at least one column.");
      outputRows = selectColumns(outputRows, cols);
      break;
    }
    case "filter": {
      const { column, operator, value } = params;
      const typeHint = source.schema[column];
      const parsed = parseByType(value, typeHint);
      outputRows = outputRows.filter((row) =>
        compareValues(row[column], operator, parsed),
      );
      break;
    }
    case "withcolumn": {
      const { newColumn, sourceColumn, mode, value } = params;
      outputRows = outputRows.map((row) => {
        const sourceValue = row[sourceColumn];
        let computed = sourceValue;
        if (mode === "uppercase") computed = String(sourceValue).toUpperCase();
        if (mode === "lowercase") computed = String(sourceValue).toLowerCase();
        if (mode === "multiply")
          computed = Number(sourceValue) * Number(value || 1);
        if (mode === "add") computed = Number(sourceValue) + Number(value || 0);
        if (mode === "year") computed = String(sourceValue).slice(0, 4);
        return { ...row, [newColumn]: computed };
      });
      break;
    }
    case "count": {
      outputRows = [{ count: inputRows.length }];
      break;
    }
    case "distinct": {
      outputRows = distinctRows(outputRows, params.columns || []);
      break;
    }
    case "orderby": {
      const { column, direction } = params;
      outputRows.sort((a, b) => {
        const x = a[column];
        const y = b[column];
        if (x === y) return 0;
        if (direction === "desc") return x > y ? -1 : 1;
        return x > y ? 1 : -1;
      });
      break;
    }
    case "limit": {
      const n = Math.max(0, Number(params.limit || 0));
      outputRows = outputRows.slice(0, n);
      break;
    }
    case "groupby": {
      const { groupColumn, aggregation, targetColumn } = params;
      outputRows = aggregateByGroup(
        outputRows,
        groupColumn,
        aggregation,
        targetColumn,
      );
      break;
    }
    case "sum": {
      const col = params.targetColumn;
      const total = outputRows.reduce(
        (acc, row) => acc + (Number(row[col]) || 0),
        0,
      );
      outputRows = [{ [`sum_${col}`]: Number(total.toFixed(2)) }];
      break;
    }
    case "average": {
      const col = params.targetColumn;
      const nums = outputRows
        .map((row) => Number(row[col]))
        .filter((n) => !Number.isNaN(n));
      const avg = nums.length
        ? nums.reduce((acc, n) => acc + n, 0) / nums.length
        : 0;
      outputRows = [{ [`avg_${col}`]: Number(avg.toFixed(2)) }];
      break;
    }
    case "inner-join": {
      const rightDataset = datasets[params.rightDataset];
      if (!rightDataset) throw new Error("Right dataset not found.");
      outputRows = innerJoin(
        outputRows,
        rightDataset.rows,
        params.leftKey,
        params.rightKey,
      );
      break;
    }
    default:
      throw new Error("Operation is planned and not implemented yet.");
  }

  const outputSchema = toSchema(outputRows);

  return {
    status: "simulated_success",
    simulated: true,
    inputRecordCount: inputRows.length,
    outputRecordCount: outputRows.length,
    inputColumnCount: inputColumns,
    outputColumnCount: Object.keys(outputSchema).length,
    outputSchema,
    rows: outputRows,
  };
};

const formatLiteral = (value) => {
  if (value === undefined || value === null || value === "") return "";
  if (isNumeric(Number(value))) return Number(value);
  return `'${String(value)}'`;
};

export const generateCode = ({ datasetName, operationKey, params }) => {
  const dfName = datasetName.toLowerCase().replace(/\s+/g, "_");

  let pyspark = `df = spark.read.table(\"${dfName}\")`;
  let sql = "-- SQL not applicable for this operation.";

  switch (operationKey) {
    case "select":
      pyspark += `\nresult_df = df.select(${(params.columns || []).map((c) => `\"${c}\"`).join(", ")})`;
      sql = `SELECT ${(params.columns || []).join(", ")}\nFROM ${dfName};`;
      break;
    case "filter":
      pyspark += `\nresult_df = df.filter(df[\"${params.column}\"] ${params.operator} ${formatLiteral(params.value)})`;
      sql = `SELECT *\nFROM ${dfName}\nWHERE ${params.column} ${params.operator === "==" ? "=" : params.operator} ${formatLiteral(params.value)};`;
      break;
    case "withcolumn":
      pyspark += `\nresult_df = df.withColumn(\"${params.newColumn}\", <expression>)`;
      sql = `SELECT *, <expression> AS ${params.newColumn}\nFROM ${dfName};`;
      break;
    case "count":
      pyspark += `\nrow_count = df.count()`;
      sql = `SELECT COUNT(*) AS row_count\nFROM ${dfName};`;
      break;
    case "distinct":
      if (params.columns?.length) {
        pyspark += `\nresult_df = df.select(${params.columns.map((c) => `\"${c}\"`).join(", ")}).distinct()`;
        sql = `SELECT DISTINCT ${params.columns.join(", ")}\nFROM ${dfName};`;
      } else {
        pyspark += "\nresult_df = df.distinct()";
        sql = `SELECT DISTINCT *\nFROM ${dfName};`;
      }
      break;
    case "orderby":
      pyspark += `\nresult_df = df.orderBy(df[\"${params.column}\"], ascending=${params.direction !== "desc"})`;
      sql = `SELECT *\nFROM ${dfName}\nORDER BY ${params.column} ${params.direction?.toUpperCase()};`;
      break;
    case "limit":
      pyspark += `\nresult_df = df.limit(${Number(params.limit || 0)})`;
      sql = `SELECT *\nFROM ${dfName}\nLIMIT ${Number(params.limit || 0)};`;
      break;
    case "groupby":
      if (params.aggregation === "count") {
        pyspark += `\nresult_df = df.groupBy(\"${params.groupColumn}\").count()`;
        sql = `SELECT ${params.groupColumn}, COUNT(*) AS count\nFROM ${dfName}\nGROUP BY ${params.groupColumn};`;
      } else {
        pyspark += `\nresult_df = df.groupBy(\"${params.groupColumn}\").${params.aggregation}(\"${params.targetColumn}\")`;
        sql = `SELECT ${params.groupColumn}, ${params.aggregation.toUpperCase()}(${params.targetColumn}) AS ${params.aggregation}\nFROM ${dfName}\nGROUP BY ${params.groupColumn};`;
      }
      break;
    case "sum":
      pyspark += `\nresult_df = df.agg(F.sum(\"${params.targetColumn}\").alias(\"sum_${params.targetColumn}\"))`;
      sql = `SELECT SUM(${params.targetColumn}) AS sum_${params.targetColumn}\nFROM ${dfName};`;
      break;
    case "average":
      pyspark += `\nresult_df = df.agg(F.avg(\"${params.targetColumn}\").alias(\"avg_${params.targetColumn}\"))`;
      sql = `SELECT AVG(${params.targetColumn}) AS avg_${params.targetColumn}\nFROM ${dfName};`;
      break;
    case "inner-join": {
      const right = params.rightDataset?.toLowerCase().replace(/\s+/g, "_");
      pyspark += `\nright_df = spark.read.table(\"${right}\")\nresult_df = df.join(right_df, df[\"${params.leftKey}\"] == right_df[\"${params.rightKey}\"], \"inner\")`;
      sql = `SELECT *\nFROM ${dfName} l\nINNER JOIN ${right} r ON l.${params.leftKey} = r.${params.rightKey};`;
      break;
    }
    default:
      pyspark += "\n# Planned operation: implementation pending";
  }

  pyspark +=
    "\n# NOTE: This is mock-generated code for learning; no Spark execution in this UI iteration.";
  sql += "\n-- NOTE: This SQL is illustrative only in mock mode.";

  return { pyspark, sql };
};

export const getEducation = (operationKey) => {
  const op = operationDefinitions[operationKey];
  if (!op) return null;
  return {
    operation: op.label,
    level: op.level,
    type: op.type,
    ...op.education,
  };
};
