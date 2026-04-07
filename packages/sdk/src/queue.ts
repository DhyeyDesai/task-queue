import { createClient, RedisClientType } from 'redis';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export interface QueueOptions {
  /** Redis connection URL. Defaults to 'redis://127.0.0.1:6379'. */
  redisUrl?: string;
}

export interface DispatchOptions {
  /** Max retry attempts before moving to DLQ. Stored as metadata in the message. */
  maxRetries?: number;
  /** Delay in ms before the job should be processed (stored as `not_before` timestamp). */
  delay?: number;
}

// ---------------------------------------------------------------------------
// Queue class
// ---------------------------------------------------------------------------

export class Queue {
  private redis: RedisClientType;
  private connected = false;
  private streamKey = 'jobs';

  constructor(options: QueueOptions = {}) {
    const url = options.redisUrl ?? 'redis://127.0.0.1:6379';
    this.redis = createClient({ url }) as RedisClientType;
    this.redis.on('error', (err) => console.error('SDK Redis error:', err));
  }

  /**
   * Ensure the Redis client is connected. Called lazily on first dispatch.
   * This way the user doesn't need to manually call connect().
   */
  private async ensureConnected(): Promise<void> {
    if (!this.connected) {
      await this.redis.connect();
      this.connected = true;
    }
  }

  /**
   * Dispatch a job to the queue.
   *
   * @param type    - The job type (must match a registered handler in the worker)
   * @param payload - Key-value data passed to the handler
   * @param options - Optional: maxRetries, delay
   * @returns       - The Redis stream entry ID (e.g. "1775240293665-0")
   */
  async dispatch(
    type: string,
    payload: Record<string, string> = {},
    options: DispatchOptions = {},
  ): Promise<string> {
    await this.ensureConnected();

    // Build the message fields
    const message: Record<string, string> = {
      ...payload,
      type,
    };

    // Embed max_retries if overridden
    if (options.maxRetries !== undefined) {
      message.max_retries = String(options.maxRetries);
    }

    // Embed not_before timestamp for delayed jobs
    if (options.delay !== undefined && options.delay > 0) {
      message.not_before = String(Date.now() + options.delay);
    }

    const id = await this.redis.xAdd(this.streamKey, '*', message);
    return id;
  }

  /**
   * Disconnect from Redis. Call this when you're done dispatching.
   */
  async close(): Promise<void> {
    if (this.connected) {
      await this.redis.quit();
      this.connected = false;
    }
  }
}
