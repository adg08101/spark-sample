const express = require("express");
const path = require("path");
const fs = require("fs");
const { spawn } = require("child_process");
const multer = require("multer");

const app = express();
const PORT = 3000;
const HOST = "127.0.0.1";

const ROOT_DIR = __dirname;
const DATA_DIR = path.join(ROOT_DIR, "data");
const UPLOADS_DIR = path.join(DATA_DIR, "uploads");
const PYTHON_EXECUTOR = path.join(ROOT_DIR, "python", "executor.py");
const PYTHON_BIN = path.join(ROOT_DIR, ".venv", "Scripts", "python.exe");

if (!fs.existsSync(UPLOADS_DIR)) {
  fs.mkdirSync(UPLOADS_DIR, { recursive: true });
}

app.use(express.json({ limit: "1mb" }));
app.use(express.static(path.join(__dirname, "public")));

const upload = multer({
  dest: UPLOADS_DIR,
  limits: { fileSize: 50 * 1024 * 1024 },
  fileFilter: (req, file, callback) => {
    const ext = path.extname(file.originalname).toLowerCase();
    if ([".csv", ".json", ".parquet"].includes(ext)) {
      callback(null, true);
      return;
    }
    callback(new Error("Unsupported file format. Use CSV, JSON, or Parquet."));
  },
});

function runExecutor(payload, timeoutMs = 180000) {
  return new Promise((resolve, reject) => {
    const py = spawn(PYTHON_BIN, [PYTHON_EXECUTOR, JSON.stringify(payload)], {
      cwd: ROOT_DIR,
      env: {
        ...process.env,
        SPARK_CONNECT_URL:
          process.env.SPARK_CONNECT_URL || "sc://localhost:15002",
      },
    });

    let stdout = "";
    let stderr = "";
    const killTimer = setTimeout(() => {
      py.kill("SIGTERM");
      reject(new Error("Python execution timeout"));
    }, timeoutMs);

    py.stdout.on("data", (chunk) => {
      stdout += chunk.toString();
    });

    py.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });

    py.on("close", (code) => {
      clearTimeout(killTimer);
      if (!stdout) {
        reject(new Error(stderr || `Python exited with code ${code}`));
        return;
      }

      let parsed;
      try {
        parsed = JSON.parse(stdout);
      } catch (error) {
        reject(new Error(`Invalid Python JSON response: ${stdout}\n${stderr}`));
        return;
      }

      if (code !== 0 || !parsed.success) {
        reject(
          new Error(
            parsed.error || stderr || `Python exited with code ${code}`,
          ),
        );
        return;
      }

      resolve(parsed);
    });

    py.on("error", (error) => {
      clearTimeout(killTimer);
      reject(error);
    });
  });
}

function safeResponse(handler) {
  return async (req, res) => {
    try {
      await handler(req, res);
    } catch (error) {
      res.status(500).json({
        success: false,
        error: error.message,
      });
    }
  };
}

app.get(
  "/api/health",
  safeResponse(async (req, res) => {
    const spark = await runExecutor({ command: "spark_health" }, 30000);
    res.status(200).json({
      success: true,
      status: "ok",
      app: "Spark Academy - Financial Data Playground",
      mode: "real_spark",
      sparkConnection: spark.connected ? "connected" : "not_connected",
      sparkVersion: spark.sparkVersion,
      connectUrl: spark.connectUrl,
      timestamp: new Date().toISOString(),
    });
  }),
);

app.get(
  "/api/spark/health",
  safeResponse(async (req, res) => {
    const spark = await runExecutor({ command: "spark_health" }, 30000);
    res.json(spark);
  }),
);

app.get(
  "/api/datasets",
  safeResponse(async (req, res) => {
    const data = await runExecutor({ command: "list_datasets" }, 60000);
    res.json(data);
  }),
);

app.post(
  "/api/datasets/upload",
  upload.single("dataset"),
  safeResponse(async (req, res) => {
    if (!req.file) {
      res.status(400).json({ success: false, error: "File is required" });
      return;
    }

    const ext = path.extname(req.file.originalname).toLowerCase();
    const format = ext.replace(".", "");
    const options = {
      header: String(req.body.header ?? "true").toLowerCase() === "true",
      inferSchema:
        String(req.body.inferSchema ?? "true").toLowerCase() === "true",
      delimiter: req.body.delimiter || ",",
      encoding: req.body.encoding || "UTF-8",
      multiLine: String(req.body.multiLine ?? "false").toLowerCase() === "true",
    };

    const payload = {
      command: "register_dataset",
      fileName: req.file.originalname,
      hostPath: req.file.path,
      format,
      options,
      source: "uploads",
    };

    const result = await runExecutor(payload, 60000);
    res.status(201).json(result);
  }),
);

app.post(
  "/api/datasets/load",
  safeResponse(async (req, res) => {
    const { datasetId, previewSize = 100 } = req.body;
    if (!datasetId) {
      res.status(400).json({ success: false, error: "datasetId is required" });
      return;
    }
    const result = await runExecutor(
      { command: "load_dataset", datasetId, previewSize },
      180000,
    );
    res.json(result);
  }),
);

app.get(
  "/api/datasets/:id/schema",
  safeResponse(async (req, res) => {
    const result = await runExecutor(
      { command: "dataset_schema", datasetId: req.params.id },
      120000,
    );
    res.json(result);
  }),
);

app.get(
  "/api/datasets/:id/preview",
  safeResponse(async (req, res) => {
    const previewSize = Number(req.query.previewSize || 100);
    const result = await runExecutor(
      { command: "dataset_preview", datasetId: req.params.id, previewSize },
      120000,
    );
    res.json(result);
  }),
);

app.get(
  "/api/operations",
  safeResponse(async (req, res) => {
    const result = await runExecutor({ command: "operations" }, 30000);
    res.json(result);
  }),
);

app.get(
  "/api/operations/:id",
  safeResponse(async (req, res) => {
    const result = await runExecutor(
      { command: "operation_detail", operation: req.params.id },
      30000,
    );
    res.json(result);
  }),
);

app.post(
  "/api/operations/execute",
  safeResponse(async (req, res) => {
    const payload = {
      command: "execute_operation",
      operation: req.body.operation,
      datasetId: req.body.datasetId,
      leftDatasetId: req.body.leftDatasetId,
      rightDatasetId: req.body.rightDatasetId,
      params: req.body.params || {},
      previewSize: Number(req.body.previewSize || 100),
    };
    const result = await runExecutor(payload, 300000);
    res.json(result);
  }),
);

app.post(
  "/api/sql/execute",
  safeResponse(async (req, res) => {
    const { datasetId, sql, previewSize = 100 } = req.body;
    if (!datasetId || !sql) {
      res
        .status(400)
        .json({ success: false, error: "datasetId and sql are required" });
      return;
    }
    const result = await runExecutor(
      { command: "execute_sql", datasetId, sql, previewSize },
      300000,
    );
    res.json(result);
  }),
);

app.get(
  "/api/history",
  safeResponse(async (req, res) => {
    const result = await runExecutor({ command: "history" }, 30000);
    res.json(result);
  }),
);

app.delete(
  "/api/history",
  safeResponse(async (req, res) => {
    const result = await runExecutor({ command: "history_clear" }, 30000);
    res.json(result);
  }),
);

app.post(
  "/api/results/export",
  safeResponse(async (req, res) => {
    const { datasetId, format = "parquet" } = req.body;
    if (!datasetId) {
      res.status(400).json({ success: false, error: "datasetId is required" });
      return;
    }
    const result = await runExecutor(
      { command: "export_result", datasetId, format },
      180000,
    );
    res.json(result);
  }),
);

app.use((error, req, res, next) => {
  if (error instanceof multer.MulterError) {
    res.status(400).json({ success: false, error: error.message });
    return;
  }
  if (error) {
    res.status(400).json({ success: false, error: error.message });
    return;
  }
  next();
});

app.listen(PORT, HOST, () => {
  console.log("Spark Academy server started successfully.");
  console.log(`Application URL: http://${HOST}:${PORT}`);
  console.log(`Health check URL: http://${HOST}:${PORT}/api/health`);
});
