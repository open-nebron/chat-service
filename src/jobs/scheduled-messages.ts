import type { FastifyInstance } from 'fastify';
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { checkUserBanned } from '../lib/ban-check.js';
import { AppError, ForbiddenError } from '../lib/errors.js';
import { isValidUuid } from '../lib/conversation-id.js';

const due = 'chat:scheduled:due';
const userQueue = (id: string) => 'chat:scheduled:user:' + id;
const day = 86400000;
export const scheduleInput = z.object({
  body: z.string().trim().min(1).max(4000),
  silent: z.boolean().default(false),
  at: z.number().int().refine(at => at > Date.now() && at <= Date.now() + 30 * day),
}).strict();
type Job = z.infer<typeof scheduleInput> & { id: string; userId: string; conversationId: string; failed?: boolean };

export function registerSchedules(app: FastifyInstance, deliver: (job: Job) => Promise<void>) {
  const options = { preHandler: app.authenticate };
  const url = '/conversations/:id/scheduled';
  app.post<{ Params: { id: string } }>(url, options, async (req, reply) => {
    const input = scheduleInput.safeParse(req.body);
    const conversationId = req.params.id;
    if (!input.success || !isValidUuid(conversationId)) throw new AppError('invalid_schedule', 'Choose a time in the next 30 days');
    const userId = req.user!.userId;
    const conv = await app.repos.conversations.getById(conversationId);
    if (!conv || !['group','direct'].includes(conv.kind) || !conv.memberIds.includes(userId) ||
        conv.encryptionLocked || (conv.requestState && conv.requestState !== 'active')) {
      throw new ForbiddenError('cannot_schedule', 'Scheduling requires an accepted, unlocked conversation');
    }
    const job: Job = { ...input.data, conversationId, userId, id: randomUUID() };
    const added = await app.redis.eval(
      "if redis.call('HLEN',KEYS[1]) >= 50 then return 0 end; redis.call('HSET',KEYS[1],ARGV[1],ARGV[2]); redis.call('EXPIRE',KEYS[1],2764800); redis.call('ZADD',KEYS[2],ARGV[3],ARGV[4]); return 1",
      2, userQueue(userId), due, job.id, JSON.stringify(job), job.at, userId + '/' + job.id);
    if (!added) throw new AppError('queue_full', 'Limit of 50 scheduled messages reached', 429);
    return reply.code(201).send({ id: job.id });
  });
  app.get<{ Params: { id: string } }>(url, options, async req => {
    const jobs = await app.redis.hvals(userQueue(req.user!.userId));
    return jobs.map(raw => JSON.parse(raw) as Job).map(j => j.at < Date.now() - 300000 ? { ...j, delayed: true } : j).filter(j => j.conversationId === req.params.id)
      .sort((a,b) => a.at - b.at);
  });
  app.delete<{ Params: { id: string; jobId: string } }>(url+'/:jobId', options, async (req, reply) => {
    const user = req.user!.userId;
    const key = userQueue(user);
    const raw = await app.redis.hget(key,req.params.jobId);
    if (!raw || JSON.parse(raw).conversationId !== req.params.id) throw new AppError('not_found','Schedule not found',404);
    if (!(await app.redis.zrem(due,user+'/'+req.params.jobId)) && !JSON.parse(raw).failed && JSON.parse(raw).at > Date.now()-300000)
      throw new AppError('already_sending','Delivery has already started',409);
    await app.redis.hdel(key,req.params.jobId);
    return reply.code(204).send();
  });

  let running = false;
  async function processDue() {
    if (running) return;
    running = true;
    try {
      const batch = await app.redis.zrangebyscore(due, '-inf', Date.now(), 'LIMIT', 0, 25);
      for (const ticket of batch) {
        const [user, id] = ticket.split('/');
        if (!user || !id) continue;
        const key = userQueue(user);
        const raw = await app.redis.hget(key, id);
        // Only one worker or cancellation can win. Never replay an ambiguous send.
        if (!await app.redis.zrem(due, ticket) || !raw) continue;
        const job: Job = JSON.parse(raw);
        try {
          const status = await checkUserBanned(app.redis, app.config.CORE_URL, app.config.INTERNAL_TOKEN, user);
          if (status.banned) throw new ForbiddenError();
          await deliver(job);
          await app.redis.hdel(key,id);
        } catch {
          await app.redis.hset(key,id,JSON.stringify({ ...job, failed: true }));
          app.log.warn({ id }, 'Scheduled delivery did not complete');
        }
      }
    } finally { running = false; }
  }
  const timer = setInterval(() => void processDue().catch(() => app.log.warn('Scheduled queue unavailable')), 5000);
  timer.unref();
  app.addHook('onClose', async () => { clearInterval(timer); });
}
