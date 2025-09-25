const {
  TranscribeStreamingClient,
  StartStreamTranscriptionCommand,
} = require("@aws-sdk/client-transcribe-streaming");
const WebSocket = require("ws");
const { PassThrough } = require("stream");
const REGION = "us-east-1"; // Change to your AWS region
const SAMPLE_RATE = 16000; // 16kHz for PCM input
const LANGUAGE_CODE = "en-US";

const handleClientConnection = (ws) => {
  console.log("Client connected");
  let transcriptionStreamClient;
  let audioSteam;

  const startTranscriptionSession = async () => {
    // Initialize transcription stream client and audio stream here
    try {
      transcriptionStreamClient = new TranscribeStreamingClient({
        region: "us-east-1",
        credentials: {
          accessKeyId: process.env.AWS_ACCESS_KEY_ID,
          secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
        },
      });

      // audio stream passthrough
      audioSteam = new PassThrough();

      // Prepare the command for starting the transcription stream
      const command = new StartStreamTranscriptionCommand({
        LanguageCode: LANGUAGE_CODE,
        MediaSampleRateHertz: SAMPLE_RATE,
        MediaEncoding: "pcm", // PCM-encoded audio (lowercase as per SDK)
        AudioStream: (async function* () {
          for await (const chunk of audioSteam) {
            yield { AudioEvent: { AudioChunk: chunk } };
          }
        })(),
      });

      // Start the streaming transcription
      const response = await transcriptionStreamClient.send(command);

      (async () => {
        try {
          for await (const event of response.TranscriptResultStream) {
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
        } catch (e) {
          console.error("Error processing transcription stream:", e);
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ error: e?.message }));
          }
        }
      })();
    } catch (err) {
      console.error("Failed to start transcription session:", err);
      ws.send(
        JSON.stringify({ error: "Failed to start transcription session" })
      );
    }
  };

  ws.on("message", (message) => {
    const msgString = Buffer.from(message).toString("utf-8");
    if (typeof msgString === "string" && msgString === "start_transcription") {
      startTranscriptionSession();
    } else if (message instanceof Buffer && audioSteam) {
      // Audio data received
      audioSteam.write(message);
    }
  });

  ws.on("close", () => {
    console.log("Client disconnected");
    if (audioSteam) {
      audioSteam.end();
    }
    if (transcriptionStreamClient) {
      transcriptionStreamClient.destroy();
    }
  });

  ws.on("error", (err) => {
    console.error("WebSocket error:", err);
  });
};

module.exports = { handleClientConnection };
