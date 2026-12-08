const express = require("express");
const path = require("path");

const app = express();
const PORT = 3000;
const HOST = "127.0.0.1";

app.use(express.static(path.join(__dirname, "public")));

app.get("/api/health", (req, res) => {
  res.status(200).json({
    status: "ok",
    app: "Spark Academy - Financial Data Playground",
    mode: "mock",
    sparkConnection: "not_connected",
    timestamp: new Date().toISOString(),
  });
});

app.listen(PORT, HOST, () => {
  console.log("Spark Academy server started successfully.");
  console.log(`Application URL: http://${HOST}:${PORT}`);
  console.log(`Health check URL: http://${HOST}:${PORT}/api/health`);
});
