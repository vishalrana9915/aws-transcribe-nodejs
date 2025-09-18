const express = require("express");
const WebSocket = require("ws");
require("dotenv").config();
const {
  TranscribeStreamingClient,
  StartStreamTranscriptionCommand,
} = require("@aws-sdk/client-transcribe-streaming");
const http = require("http");

// Configuration
const PORT = 3000;
const REGION = "us-east-1"; // Change to your AWS region
const SAMPLE_RATE = 16000; // 16kHz for PCM input
const LANGUAGE_CODE = "en-US";

// Create AWS Transcribe Streaming Client
const transcribeClient = new TranscribeStreamingClient({
  region: REGION,
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID,
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
  },
});

// Create Express app and HTTP server
const app = express();
const server = http.createServer(app);

// Create WebSocket server
const wss = new WebSocket.Server({ server });

// Basic HTTP endpoint for health check
app.get("/", (req, res) => {
  res.send("AWS Transcribe Streaming Backend Ready");
});
// Function to check if a Uint8Array chunk is silent (all zeros)
function isSilent(uint8Arr) {
  if (
    !uint8Arr ||
    !(uint8Arr instanceof Uint8Array) ||
    uint8Arr?.length === 0
  ) {
    return true; // treat invalid or empty as silent
  }

  for (let i = 0; i < uint8Arr.length; i++) {
    if (uint8Arr?.[i] !== 0) return false;
  }
  return true;
}

// Whenever you get a new chunk:
function pushAudioChunk(uint8Arr) {
  if (!(uint8Arr instanceof Uint8Array)) {
    console.error("Invalid chunk: not a Uint8Array");
    return;
  }

  if (!isSilent(uint8Arr)) {
    audioStream.push(Buffer.from(uint8Arr));
  } else {
    console.log("Skipped silent chunk");
  }
}

// Queue for audio chunks
const audioQueue = [];
let pushResolve;
let transcriptionActive = false;

// Function to push PCM chunks into the queue
function pushAudioChunk(uint8Arr) {
  if (!uint8Arr || uint8Arr.length === 0) return;

  audioQueue.push(uint8Arr);
  if (pushResolve) {
    pushResolve();
    pushResolve = null;
  }
}

// Async generator that yields AWS AudioEvents
async function* getAudioStream() {
  while (true) {
    if (audioQueue.length === 0) {
      await new Promise((resolve) => (pushResolve = resolve));
    }

    const chunk = audioQueue.shift();
    if (chunk === null) {
      return; // end of stream
    }

    yield {
      AudioEvent: { AudioChunk: Buffer.from(chunk) }, // AWS expects AudioEvent wrapper
    };
  }
}

// WebSocket connection handler
wss.on("connection", async (ws) => {
  console.log("Client connected");

  try {
    // Prepare the command for starting the transcription stream
    const command = new StartStreamTranscriptionCommand({
      LanguageCode: LANGUAGE_CODE,
      MediaSampleRateHertz: SAMPLE_RATE,
      MediaEncoding: "pcm", // PCM-encoded audio (lowercase as per SDK)
      AudioStream: getAudioStream(), // Pass the Readable stream
    });

    // Start the streaming transcription
    const response = await transcribeClient.send(command);

    // Handle incoming transcription events from AWS
    (async () => {
      try {
        for await (const event of response.TranscriptResultStream) {
          if (!transcriptionActive) break; // Exit if connection closed
          if (event.TranscriptEvent && event.TranscriptEvent.Transcript) {
            const results = event.TranscriptEvent.Transcript.Results || [];
            results.forEach((result) => {
              const alternatives = result.Alternatives || [];
              alternatives.forEach((alt) => {
                const transcript = alt.Transcript;
                const isPartial = result.IsPartial;
                const type = isPartial ? "partial" : "final";
                console.log(`${type}: ${transcript}`);
                // Send transcript back to client as JSON
                if (ws.readyState === WebSocket.OPEN) {
                  ws.send(
                    JSON.stringify({
                      type,
                      transcript,
                      startTime: result.StartTime,
                      endTime: result.EndTime,
                    })
                  );
                }
              });
            });
          }
        }
        console.log("Transcription stream ended");
      } catch (err) {
        console.error("Error processing transcription stream:", err);
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ error: err.message }));
        }
        audioQueue.push(null); // End the audio stream
        transcriptionActive = false;
      }
    })();

    // Handle incoming audio data from WebSocket client
    ws.on("message", (data) => {
      try {
        // Validate that data is a Buffer (PCM audio chunk)
        if (!Buffer.isBuffer(data) || data.length === 0) {
          console.warn("Received invalid audio chunk");
          ws.send(
            JSON.stringify({ error: "Invalid audio chunk, must be PCM Buffer" })
          );
          return;
        }

        const chunk = new Uint8Array(
          data.buffer,
          data.byteOffset,
          data.byteLength
        );
        pushAudioChunk(chunk);
        transcriptionActive = true;
        // pushAudioChunk(new Uint8Array(data));

        // Push the audio chunk to the Readable stream as an AudioEvent
      } catch (err) {
        console.error("Error processing audio chunk:", err);
        ws.send(JSON.stringify({ error: "Failed to process audio chunk" }));
      }
    });

    // Handle WebSocket close
    ws.on("close", () => {
      console.log("Client disconnected");
      audioQueue.push(null); // End the audio stream
      transcribeClient.destroy(); // Clean up client
    });

    // Handle WebSocket errors
    ws.on("error", (err) => {
      console.error("WebSocket error:", err);
      audioQueue.push(null);
      ws.close();
    });

    // Send confirmation to client
    ws.send(
      JSON.stringify({
        status: "connected",
        message: "Send PCM audio chunks now",
      })
    );
  } catch (error) {
    console.error("Failed to start transcription:", error);
    ws.send(JSON.stringify({ error: error.message }));
    audioQueue.push(null);
    ws.close();
  }
});

// Handle server errors
wss.on("error", (err) => {
  console.error("WebSocket server error:", err);
});

// Start the server
server.listen(PORT, () => {
  console.log(`Server listening on http://localhost:${PORT}`);
  console.log(`WebSocket endpoint: ws://localhost:${PORT}`);
});
