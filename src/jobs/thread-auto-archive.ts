import type { FastifyInstance } from 'fastify';

export interface ThreadAutoArchiveResult {
  archivedCount: number;
  archivedIds: string[];
}

export async function processInactiveThreads(
  fastify: FastifyInstance,
  nowMs: number = Date.now()
): Promise<ThreadAutoArchiveResult> {
  const activeThreads = await fastify.repos.threads.listAllActive();
  const archivedIds: string[] = [];
  const archiveTimestamp = new Date(nowMs);

  for (const thread of activeThreads) {
    const maxIdleMs = Math.max(1, thread.autoArchiveMinutes) * 60_000;
    if (nowMs - thread.lastMessageAt.getTime() >= maxIdleMs) {
      await fastify.repos.threads.setArchived(thread.threadConversationId, archiveTimestamp);
      archivedIds.push(thread.threadConversationId);
    }
  }

  return {
    archivedCount: archivedIds.length,
    archivedIds,
  };
}

export function startThreadAutoArchiveJob(
  fastify: FastifyInstance,
  intervalMs: number = 15 * 60 * 1000
): NodeJS.Timeout {
  const timer = setInterval(async () => {
    try {
      const res = await processInactiveThreads(fastify);
      if (res.archivedCount > 0) {
        fastify.log.info({ count: res.archivedCount }, 'Auto-archived inactive threads');
      }
    } catch (err: unknown) {
      const errMsg = err instanceof Error ? err.message : String(err);
      fastify.log.error({ err: errMsg }, 'Error during thread auto-archive job');
    }
  }, intervalMs);

  return timer;
}
