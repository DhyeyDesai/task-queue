export const STREAM_KEY = 'jobs';
export const DLQ_KEY = 'jobs:dlq';
export const GROUP_NAME = 'workers';
export const CONSUMER_NAME = `worker_${process.pid}`;

export const MAX_RETRIES = 3;
export const BASE_DELAY = 1000;    // 1 second
export const MAX_DELAY = 10_000;   // 10 seconds
export const CONCURRENCY = 5;
export const BLOCK_TIMEOUT = 5000; // ms to block on xReadGroup
