import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import { prisma } from '@task-queue/db';
import { createClient } from 'redis';

const app = express();
app.use(cors());
app.use(express.json());

const PORT = 4000;

// --- Setup Redis Client for PubSub (SSE) ---
const redisSubscriber = createClient({ url: process.env.REDIS_URL || 'redis://127.0.0.1:6379' });
redisSubscriber.on('error', (err) => console.error('Redis Subscribe Error:', err));
redisSubscriber.connect().catch(console.error);

// ---------------------------------------------------------------------------
// REST API
// ---------------------------------------------------------------------------

// 1. Get paginated jobs list
app.get('/jobs', async (req, res) => {
  try {
    const page = parseInt(req.query.page as string) || 1;
    const limit = parseInt(req.query.limit as string) || 50;
    const skip = (page - 1) * limit;

    const [jobs, total] = await Promise.all([
      prisma.job.findMany({
        skip,
        take: limit,
        orderBy: { createdAt: 'desc' },
      }),
      prisma.job.count(),
    ]);

    res.json({
      data: jobs,
      meta: { total, page, limit, totalPages: Math.ceil(total / limit) }
    });
  } catch (error) {
    console.error('API Error:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
});

// 2. Get details for a specific job, including logs
app.get('/jobs/:id', async (req, res) => {
  try {
    const job = await prisma.job.findUnique({
      where: { id: req.params.id },
      include: {
        logs: { orderBy: { createdAt: 'desc' } }
      }
    });

    if (!job) {
      return res.status(404).json({ error: 'Job not found' });
    }

    res.json(job);
  } catch (error) {
    console.error('API Error:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
});

// 3. System Stats
app.get('/stats', async (req, res) => {
  try {
    const statusCounts = await prisma.job.groupBy({
      by: ['status'],
      _count: { id: true },
    });

    const activeCount = statusCounts.find((s: any) => s.status === 'RUNNING')?._count.id || 0;
    const pendingCount = statusCounts.find((s: any) => s.status === 'PENDING')?._count.id || 0;
    const completedCount = statusCounts.find((s: any) => s.status === 'COMPLETED')?._count.id || 0;
    const failedCount = statusCounts.find((s: any) => s.status === 'FAILED')?._count.id || 0;
    const dlqCount = statusCounts.find((s: any) => s.status === 'DLQ')?._count.id || 0;

    res.json({
      active: activeCount,
      pending: pendingCount,
      completed: completedCount,
      failed: failedCount,
      dlq: dlqCount
    });
  } catch (error) {
    console.error('API Error:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
});

// ---------------------------------------------------------------------------
// Server-Sent Events (SSE) Stream
// ---------------------------------------------------------------------------
app.get('/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');

  // Immediately send a ping to establish the connection
  res.write(': ping\n\n');

  // The listener callback
  const listener = (message: string, channel: string) => {
    // Send the raw message (assumed to be a JSON string from Redis worker) to the client
    res.write(`data: ${message}\n\n`);
  };

  // Subscribe to 'job_events' Redis channel
  redisSubscriber.subscribe('job_events', listener);

  // Cleanup on client disconnect
  req.on('close', () => {
    redisSubscriber.unsubscribe('job_events', listener);
  });
});

// ---------------------------------------------------------------------------
// Boot
// ---------------------------------------------------------------------------
app.listen(PORT, () => {
  console.log(`🚀 API Server running on http://localhost:${PORT}`);
});
