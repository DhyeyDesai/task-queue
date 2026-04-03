import { createClient } from 'redis';

const redis = createClient({ url: 'redis://127.0.0.1:6379' });

async function main() {
  await redis.connect();
  console.log('Producer connected to Redis.\n');

  // Define a batch of test jobs — includes one unknown type to test the guard.
  const jobs: Record<string, string>[] = [
    { type: 'send_email', to: 'alice@example.com', subject: 'Welcome!' },
    { type: 'generate_report', report_id: '42' },
    { type: 'upload_image', image_id: '99', size: '1920x1080' },
    { type: 'resize_image', image_id: '99', width: '800', height: '600' },
    { type: 'flaky_job', data: 'test-1' },
    { type: 'flaky_job', data: 'test-2' },
    { type: 'unknown_task', foo: 'bar' }, // worker should skip this cleanly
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
