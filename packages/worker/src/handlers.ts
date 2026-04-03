import { HandlerFn } from './types';

/**
 * Handler registry.
 *
 * Each handler should focus ONLY on business logic and throw on failure.
 * The worker loop is responsible for catching errors, ACKing, retrying,
 * and moving to the dead-letter queue.
 */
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
    await new Promise((r) => setTimeout(r, 3000));
    if (Math.random() < 0.7) throw new Error('Random failure!');
    console.log(`  Flaky job ${payload.data} succeeded!`);
  },
};

export default handlers;
