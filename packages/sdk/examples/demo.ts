/**
 * Example: shows how an external app would use the @task-queue/sdk.
 *
 * Run:  npx ts-node examples/demo.ts
 */

import { Queue } from '../src';

async function main() {
  const queue = new Queue(); // defaults to redis://127.0.0.1:6379

  console.log('=== Task Queue SDK Demo ===\n');

  // --- Simple dispatch ---------------------------------------------------
  const id1 = await queue.dispatch('send_email', {
    to: 'alice@example.com',
    subject: 'Welcome!',
  });
  console.log(`📤 Dispatched send_email → ${id1}`);

  // --- Batch dispatch ----------------------------------------------------
  const types = ['generate_report', 'upload_image', 'resize_image'];
  for (const type of types) {
    const id = await queue.dispatch(type, { item_id: '42' });
    console.log(`📤 Dispatched ${type} → ${id}`);
  }

  // --- Dispatch with custom max retries ----------------------------------
  const id2 = await queue.dispatch(
    'flaky_job',
    { data: 'important-task' },
    { maxRetries: 5 },
  );
  console.log(`📤 Dispatched flaky_job (maxRetries=5) → ${id2}`);

  // --- Dispatch with delay -----------------------------------------------
  const id3 = await queue.dispatch(
    'send_email',
    { to: 'bob@example.com', subject: 'Delayed hello' },
    { delay: 10000 }, // 10 seconds from now
  );
  console.log(`📤 Dispatched send_email (delay=10s) → ${id3}`);

  // --- Dispatch an unknown type (worker will skip it) --------------------
  const id4 = await queue.dispatch('nonexistent_job', { foo: 'bar' });
  console.log(`📤 Dispatched nonexistent_job → ${id4}`);

  // --- Multiple flaky jobs to test concurrency + retries -----------------
  for (let i = 1; i <= 8; i++) {
    const id = await queue.dispatch('flaky_job', { data: `batch-${i}` });
    console.log(`📤 Dispatched flaky_job batch-${i} → ${id}`);
  }

  console.log(`\n✅ Done — dispatched 14 jobs total.`);
  await queue.close();
}

main().catch((err) => {
  console.error('Demo error:', err);
  process.exit(1);
});
