const express = require("express");
const WebSocket = require("ws");
require("dotenv").config();
const http = require("http");
const { handleClientConnection } = require("./transcribe");

// Configuration
const PORT = 3000;

// Create Express app and HTTP server
const app = express();
const server = http.createServer(app);

// Create WebSocket server
const wss = new WebSocket.Server({ server });

// Basic HTTP endpoint for health check
app.get("/", (req, res) => {
  res.send("AWS Transcribe Streaming Backend Ready");
});
// WebSocket connection handler
wss.on("connection", handleClientConnection);

// Handle server errors
wss.on("error", (err) => {
  console.error("WebSocket server error:", err);
});

// Start the server
server.listen(PORT, () => {
  console.log(`Server listening on http://localhost:${PORT}`);
  console.log(`WebSocket endpoint: ws://localhost:${PORT}`);
});
