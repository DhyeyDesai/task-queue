import { redis } from './redis';
import { StreamMessage } from './types';
import { STREAM_KEY, DLQ_KEY, GROUP_NAME, MAX_RETRIES, BASE_DELAY, MAX_DELAY } from './config';
import handlers from './handlers';

/**
 * Process a single job: look up handler, execute, ACK on success,
 * retry with backoff or move to DLQ on failure.
 */
export async function processJob(message: StreamMessage): Promise<void> {
  const { type, retry_count, last_error, ...payload } = message.message;
  const attempt = parseInt(retry_count || '0', 10);

  const retryLabel = attempt > 0 ? ` (retry ${attempt}/${MAX_RETRIES})` : '';
  console.log(`\n⏳ Received job [${type}] id=${message.id}${retryLabel}`);

  // -- Look up the handler --------------------------------------------------
  const handler = handlers[type];

  if (!handler) {
    console.warn(`  ⚠️  No handler registered for job type: "${type}". Skipping.`);
    await redis.xAck(STREAM_KEY, GROUP_NAME, message.id);
    return;
  }

  // -- Execute the handler --------------------------------------------------
  try {
    await handler(payload);
    await redis.xAck(STREAM_KEY, GROUP_NAME, message.id);
    console.log(`  ✅ ACKED [${type}]: ${message.id}`);
  } catch (e: any) {
    const errorMsg = e?.message ?? String(e);
    const nextAttempt = attempt + 1;

    console.error(`  ❌ Handler failed for [${type}]: ${errorMsg}`);

    if (nextAttempt >= MAX_RETRIES) {
      console.log(`  💀 Moving [${type}] to DLQ after ${MAX_RETRIES} failures.`);
      await redis.xAdd(DLQ_KEY, '*', {
        ...payload,
        type,
        error: errorMsg,
        failed_at: new Date().toISOString(),
        retry_count: String(nextAttempt),
      });
    } else {
      const delay = Math.min(
        BASE_DELAY * Math.pow(2, nextAttempt) + Math.floor(Math.random() * 1000),
        MAX_DELAY,
      );
      console.log(`  🔁 Retry ${nextAttempt}/${MAX_RETRIES} for [${type}] in ${delay}ms`);
      await new Promise((r) => setTimeout(r, delay));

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
}
