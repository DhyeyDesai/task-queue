import { redis } from './redis';
import { processJob } from './processor';
import { STREAM_KEY, GROUP_NAME, CONSUMER_NAME, CONCURRENCY, BLOCK_TIMEOUT } from './config';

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
const activeJobs: Set<Promise<void>> = new Set();

function setupGracefulShutdown() {
  const shutdown = async (signal: string) => {
    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(`\n🛑 Received ${signal}. Shutting down gracefully...`);
    console.log('   Finishing current job(s) before exiting...');
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

// ---------------------------------------------------------------------------
// Main worker loop
// ---------------------------------------------------------------------------

export async function startWorker() {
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
      // Wait for a slot before claiming new work from Redis
      if (activeJobs.size >= CONCURRENCY) {
        await Promise.race(activeJobs);
      }

      const res = await redis.xReadGroup(
        GROUP_NAME,
        CONSUMER_NAME,
        { key: STREAM_KEY, id: '>' },
        { COUNT: 1, BLOCK: BLOCK_TIMEOUT },
      );

      if (!res || res.length === 0) continue;

      const stream = res[0];
      if (!stream.messages || stream.messages.length === 0) continue;

      const message = stream.messages[0];
      const jobPromise = processJob(message);
      activeJobs.add(jobPromise);
      jobPromise
        .catch((err) => console.error('❌ Unhandled processJob error:', err))
        .finally(() => activeJobs.delete(jobPromise));

    } catch (e: any) {
      console.error('❌ Worker error:', e?.message ?? e);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }

  // --- Cleanup after graceful shutdown ------------------------------------
  console.log('🧹 Cleaning up...');
  if (activeJobs.size > 0) {
    console.log(`Waiting for ${activeJobs.size} in-flight jobs...`);
    await Promise.allSettled(activeJobs);
  }
  await redis.quit();
  console.log('👋 Worker shut down cleanly.');
  process.exit(0);
}
