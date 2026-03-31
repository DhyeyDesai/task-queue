import { createClient } from 'redis';

// Connect to the local Redis instance defined in our docker-compose.yml
const redis = createClient({
  url: 'redis://127.0.0.1:6379'
});

redis.on('error', (err: Error) => console.error('Redis Client Error', err));

async function main() {
  console.log('Worker is starting...');

  try {
    await redis.connect();
    const pingResponse = await redis.ping();
    console.log(`Redis connected: ${pingResponse}`); // Should print "PONG"
  } catch (error) {
    console.error('Failed to connect to Redis', error);
  }
  // -------------------------------------------------------------
  // TODO: Write your worker loop here!
  // 1. Consider using XREADGROUP to pull jobs from a stream
  // 2. Loop indefinitely
  // 3. Process events, then XACK them on success
  // -------------------------------------------------------------
  try {
    await redis.xGroupCreate("jobs", "workers", "0");
  } catch (err: any) {
    if (!err.message.includes("BUSYGROUP")) {
      throw err;
    }
  }
  try {


    while (true) {
      const res = await redis.xReadGroup(
        'workers',
        'worker_max', {
        key: 'jobs',
        id: '>'
      }, {
        COUNT: 1, BLOCK: 0
      }
      );
      if (!res || res.length === 0) continue;
      console.log(res)

      const stream = res[0];

      if (!stream.messages || stream.messages.length === 0) continue;

      const message = stream.messages[0];
      console.log('Processing...', message.message)

      // Simulate work
      await new Promise(r => setTimeout(r, 1000));

      await redis.xAck('jobs', 'workers', message.id)

      console.log('ACKED:', message.id)
    }
  }
  catch (e) {
    console.log('worker error', e)
  }

}

main();
