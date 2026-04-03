import { createClient } from 'redis';

const redis = createClient({ url: 'redis://127.0.0.1:6379' });

async function main() {
  await redis.connect();
  console.log('Producer connected to Redis.\n');

  const jobs: Record<string, string>[] = [
    // 6 fast jobs — should fill the concurrency pool quickly
    { type: 'send_email', to: 'alice@example.com', subject: 'Welcome' },
    { type: 'send_email', to: 'bob@example.com', subject: 'Hello' },
    { type: 'send_email', to: 'charlie@example.com', subject: 'Hi' },
    { type: 'generate_report', report_id: '1' },
    { type: 'generate_report', report_id: '2' },
    { type: 'upload_image', image_id: '10', size: '1024x768' },

    // 5 slow flaky jobs — tests concurrency + retry + DLQ
    { type: 'flaky_job', data: 'flaky-1' },
    { type: 'flaky_job', data: 'flaky-2' },
    { type: 'flaky_job', data: 'flaky-3' },
    { type: 'flaky_job', data: 'flaky-4' },
    { type: 'flaky_job', data: 'flaky-5' },

    // 2 more fast jobs — queued behind the flaky batch
    { type: 'resize_image', image_id: '10', width: '400', height: '300' },
    { type: 'upload_image', image_id: '20', size: '1920x1080' },

    // 1 unknown type — should skip cleanly
    { type: 'unknown_task', foo: 'bar' },
  ];

  for (const job of jobs) {
    const id = await redis.xAdd('jobs', '*', job);
    console.log(`📤 Dispatched [${job.type}] → ${id}`);
  }

  console.log(`\nDone — dispatched ${jobs.length} jobs.`);
  await redis.quit();
}

main().catch((err) => {
  console.error('Producer error:', err);
  process.exit(1);
});
