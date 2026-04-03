import { createClient } from 'redis';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** A handler function receives the job payload (all fields except `type`). */
type HandlerFn = (payload: Record<string, string>) => Promise<void>;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const STREAM_KEY = 'jobs';
const GROUP_NAME = 'workers';
const CONSUMER_NAME = `worker_${process.pid}`;  // unique per process
const MAX_RETRIES = 3
const BASE_DELAY = 1000
const MAX_DELAY = 10000

// ---------------------------------------------------------------------------
// Redis client
// ---------------------------------------------------------------------------

const redis = createClient({
  url: 'redis://127.0.0.1:6379',
});

redis.on('error', (err: Error) => console.error('Redis Client Error', err));

// ---------------------------------------------------------------------------
// Graceful shutdown
//
// How this works:
//   1. We register listeners for SIGINT (Ctrl+C) and SIGTERM (docker stop).
//   2. When triggered, we flip `isShuttingDown` to true.
//   3. The while-loop condition checks this flag every iteration.
//   4. Because BLOCK is 5000ms (not infinite), xReadGroup will return within
//      5 seconds even if no jobs arrive — letting the loop see the flag.
//   5. If a job IS being processed when the signal fires, the handler runs
//      to completion before the loop re-checks the flag and exits.
//   6. After the loop exits, we cleanly disconnect from Redis.
// ---------------------------------------------------------------------------

let isShuttingDown = false;

function setupGracefulShutdown() {
  const shutdown = async (signal: string) => {
    if (isShuttingDown) return; // prevent double-fire
    isShuttingDown = true;
    console.log(`\n🛑 Received ${signal}. Shutting down gracefully...`);
    console.log('   Finishing current job (if any) before exiting...');
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

// ---------------------------------------------------------------------------
// Handler registry
//
// Each handler should focus ONLY on business logic and throw on failure.
// The worker loop is responsible for catching errors, ACKing, retrying,
// and moving to the dead-letter queue.
// ---------------------------------------------------------------------------

const handlers: Record<string, HandlerFn> = {
  send_email: async (payload) => {
    console.log(`  📧 Sending email to ${payload.to ?? 'unknown'}...`);
    await new Promise((r) => setTimeout(r, 500));
    console.log('  📧 Email sent.');
  },

  generate_report: async (payload) => {
    console.log(`  📊 Generating report ${payload.report_id ?? ''}...`);
    await new Promise((r) => setTimeout(r, 800));
    console.log('  📊 Report generated.');
  },

  upload_image: async (payload) => {
    console.log(`  🖼️  Uploading image ${payload.image_id ?? ''}...`);
    await new Promise((r) => setTimeout(r, 600));
    console.log('  🖼️  Image uploaded.');
  },

  resize_image: async (payload) => {
    console.log(`  🔄 Resizing image ${payload.image_id ?? ''}...`);
    await new Promise((r) => setTimeout(r, 700));
    console.log('  🔄 Image resized.');
  },
  flaky_job: async (payload) => {
    if (Math.random() < 0.7) throw new Error('Random failure!');
    console.log('Flaky job succeeded!');
  },
};

// ---------------------------------------------------------------------------
// Worker loop
// ---------------------------------------------------------------------------

async function main() {
  console.log(`Worker [${CONSUMER_NAME}] is starting...`);
  setupGracefulShutdown();

  // --- Connect to Redis ---------------------------------------------------
  try {
    await redis.connect();
    const pong = await redis.ping();
    console.log(`Redis connected: ${pong}`);
  } catch (error) {
    console.error('Failed to connect to Redis — exiting.', error);
    process.exit(1);
  }

  // --- Ensure the consumer group exists ------------------------------------
  try {
    await redis.xGroupCreate(STREAM_KEY, GROUP_NAME, '0', { MKSTREAM: true });
    console.log(`Consumer group "${GROUP_NAME}" created.`);
  } catch (err: any) {
    if (!err.message.includes('BUSYGROUP')) {
      throw err;
    }
  }

  console.log('Waiting for jobs...\n');

  // --- Main processing loop -----------------------------------------------
  while (!isShuttingDown) {
    try {
      const res = await redis.xReadGroup(
        GROUP_NAME,
        CONSUMER_NAME,
        { key: STREAM_KEY, id: '>' },
        { COUNT: 1, BLOCK: 5000 },
      );

      if (!res || res.length === 0) continue;

      const stream = res[0];
      if (!stream.messages || stream.messages.length === 0) continue;

      const message = stream.messages[0];
      const { type, retry_count, last_error, ...payload } = message.message;
      const attempt = parseInt(retry_count || '0', 10);

      const retryLabel = attempt > 0 ? ` (retry ${attempt}/${MAX_RETRIES})` : '';
      console.log(`\n⏳ Received job [${type}] id=${message.id}${retryLabel}`);

      // -- Look up the handler ----------------------------------------------
      const handler = handlers[type];

      if (!handler) {
        console.warn(`  ⚠️  No handler registered for job type: "${type}". Skipping.`);
        await redis.xAck(STREAM_KEY, GROUP_NAME, message.id);
        continue;
      }

      // -- Execute the handler ----------------------------------------------
      try {
        await handler(payload);
        await redis.xAck(STREAM_KEY, GROUP_NAME, message.id);
        console.log(`  ✅ ACKED [${type}]: ${message.id}`);
      }
      catch (e: any) {
        const errorMsg = e?.message ?? String(e);
        const nextAttempt = attempt + 1;

        console.error(`  ❌ Handler failed for [${type}]: ${errorMsg}`);

        if (nextAttempt >= MAX_RETRIES) {
          // Exhausted all retries — move to dead-letter queue
          console.log(`  💀 Moving [${type}] to DLQ after ${MAX_RETRIES} failures.`);
          await redis.xAdd('jobs:dlq', '*', {
            ...payload,
            type,
            error: errorMsg,
            failed_at: new Date().toISOString(),
            retry_count: String(nextAttempt),
          });
        } else {
          // Re-enqueue with incremented retry count after backoff delay
          const delay = Math.min(BASE_DELAY * Math.pow(2, nextAttempt) + Math.floor(Math.random() * 1000), MAX_DELAY);
          console.log(`  🔁 Retry ${nextAttempt}/${MAX_RETRIES} for [${type}] in ${delay}ms`);
          await new Promise(r => setTimeout(r, delay));

          await redis.xAdd(STREAM_KEY, '*', {
            ...payload,
            type,
            retry_count: String(nextAttempt),
            last_error: errorMsg,
          });
        }

        // ACK the original message in both cases so it doesn't stay pending
        await redis.xAck(STREAM_KEY, GROUP_NAME, message.id);
      }

    } catch (e: any) {
      console.error('❌ Worker error:', e?.message ?? e);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }

  // --- Cleanup after graceful shutdown ------------------------------------
  console.log('🧹 Cleaning up...');
  await redis.quit();
  console.log('👋 Worker shut down cleanly.');
  process.exit(0);
}

main();
