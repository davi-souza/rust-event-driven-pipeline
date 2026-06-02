import { spawn } from "node:child_process";
import { once } from "node:events";

const snapshot = {
  generated_at: "2026-05-31T00:00:00Z",
  lambda: emptyMetrics(),
  standalone: emptyMetrics(),
  recent_events: []
};

const child = spawn("node", ["dist/render.mjs"], {
  cwd: new URL("..", import.meta.url),
  stdio: ["pipe", "pipe", "pipe"]
});

let stdout = "";
child.stdout.on("data", (chunk) => {
  stdout += chunk;
});
child.stdin.end(JSON.stringify(snapshot));

const [code] = await once(child, "exit");
if (code !== 0 || !stdout.includes("Message Processing Dashboard")) {
  throw new Error("SSR smoke test failed");
}

function emptyMetrics() {
  return {
    acknowledged: 0,
    average_processing_ms: 0,
    average_wait_ms: 0,
    duplicate_skipped: 0,
    failed: 0,
    failure_percentage: 0,
    processing_now: 0,
    received: 0,
    succeeded: 0,
    throughput_per_minute: 0
  };
}
