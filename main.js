// pubsub-to-webhook-service.js
// A simple Node.js service that connects to a Google Pub/Sub subscription,
// forwards each message to a local webhook, then acks or nacks the message
// depending on the webhook response.
//
// Requirements:
//   - Node.js 18+ (uses global fetch and AbortController)
//
// Environment variables:
//   - PROJECT_ID (required)
//   - SUBSCRIPTION_NAME (required)
//   - WEBHOOK_URL (required)
//   - MAX_CONCURRENT_MESSAGES (default: 1)
//   - WEBHOOK_TIMEOUT_MS (default: 30_000)
//   - LOG_LEVEL (default: info)

const { PubSub } = require("@google-cloud/pubsub");
require("dotenv").config();

const PROJECT_ID = process.env.PROJECT_ID || undefined;
const SUBSCRIPTION_NAME = process.env.SUBSCRIPTION_NAME;
const WEBHOOK_URL = process.env.WEBHOOK_URL;
const MAX_CONCURRENT_MESSAGES = parseInt(
  process.env.MAX_CONCURRENT_MESSAGES || "1",
  10
);
const WEBHOOK_TIMEOUT_MS = parseInt(
  process.env.WEBHOOK_TIMEOUT_MS || "30000",
  10
);
const LOG_LEVEL = process.env.LOG_LEVEL || "info";

if (!SUBSCRIPTION_NAME) {
  console.error("Missing required env var SUBSCRIPTION_NAME");
  process.exit(1);
}

if (!WEBHOOK_URL) {
  console.error("Missing required env var WEBHOOK_URL");
  process.exit(1);
}

if (!PROJECT_ID) {
  console.error("Missing required env var PROJECT_ID");
  process.exit(1);
}

function log(level, ...args) {
  const levels = { error: 0, warn: 1, info: 2, debug: 3 };
  if (levels[level] <= levels[LOG_LEVEL]) {
    console[level](...args);
  }
}

const pubsub = new PubSub({ projectId: PROJECT_ID });
const subscription = pubsub.subscription(SUBSCRIPTION_NAME, {
  flowControl: { maxMessages: MAX_CONCURRENT_MESSAGES },
});

// Keep track of inflight messages so we can gracefully shutdown
const inflight = new Set();
let shuttingDown = false;

subscription.on("error", (err) => {
  log("error", "Subscription error:", err);
});

subscription.on("close", () => {
  log("info", "Subscription closed");
});

subscription.on("message", (message) => {
  // handle but don't block the subscriber loop
  handleMessage(message).catch((err) => {
    // handleMessage already nacks on failure; this is a safety net
    log("error", "Unexpected error handling message", err);
    try {
      message.nack();
    } catch (e) {
      log("error", "Failed to nack message after error", e);
    }
  });
});

async function handleMessage(message) {
  if (shuttingDown) {
    // If shutting down, nack so the message is redelivered later
    log(
      "info",
      `Shutting down - nacking message ${message.id || message.messageId}`
    );
    message.nack();
    return;
  }

  const id = message.id || message.messageId || "<no-id>";
  inflight.add(id);
  log("info", `Received message ${id}`);
  log("debug", "Attributes:", message.attributes);

  const payload = message.data ? message.data.toString() : null;

  const body = {
    messageId: id,
    data: payload,
    attributes: message.attributes || {},
    publishTime: message.publishTime || new Date().toISOString(),
  };

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), WEBHOOK_TIMEOUT_MS);

  try {
    const res = await fetch(WEBHOOK_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: controller.signal,
    });

    log(
      "info",
      `Webhook responded for message ${id} with status ${res.status}`
    );

    if (res.ok) {
      message.ack();
      log("info", `Acked message ${id}`);
    } else {
      // Non-2xx from webhook -> nack for redelivery
      message.nack();
      log(
        "warn",
        `Nacked message ${id} due to non-2xx response (${res.status})`
      );
    }
  } catch (err) {
    if (err.name === "AbortError") {
      log("warn", `Webhook request timed out for message ${id}`);
    } else {
      log("error", `Error forwarding message ${id} to webhook:`, err);
    }
    // Network / timeout / other error -> nack for retry/redelivery
    try {
      message.nack();
      log("warn", `Nacked message ${id} due to forwarding error`);
    } catch (e) {
      log("error", "Failed to nack message after forwarding error", e);
    }
  } finally {
    clearTimeout(timeout);
    inflight.delete(id);
    // If we're shutting down and no more inflight, exit
    if (shuttingDown && inflight.size === 0) {
      log("info", "No inflight messages remain, exiting");
      process.exit(0);
    }
  }
}

// Graceful shutdown: stop receiving new messages and wait for inflight to complete
async function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  log(
    "info",
    "Shutdown requested: closing subscription and waiting for inflight messages"
  );

  try {
    // Stop the subscription from pulling more messages
    await subscription.close();
  } catch (err) {
    log("error", "Error closing subscription:", err);
  }

  const checkInterval = 500;
  const maxWaitMs = 30_000; // wait up to 30s for inflight messages to finish
  const start = Date.now();

  while (inflight.size > 0 && Date.now() - start < maxWaitMs) {
    log("info", `Waiting for ${inflight.size} inflight messages to finish...`);
    await new Promise((r) => setTimeout(r, checkInterval));
  }

  if (inflight.size > 0) {
    log(
      "warn",
      `Shutdown timeout reached with ${inflight.size} inflight messages; exiting anyway.`
    );
  } else {
    log("info", "All inflight messages finished");
  }

  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

log(
  "info",
  `Service started. Subscription=${SUBSCRIPTION_NAME} -> Webhook=${WEBHOOK_URL}`
);
log(
  "info",
  `Max concurrent messages: ${MAX_CONCURRENT_MESSAGES}, webhook timeout: ${WEBHOOK_TIMEOUT_MS}ms`
);
