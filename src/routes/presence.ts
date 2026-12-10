import type { FastifyPluginAsync } from 'fastify';
import { z } from 'zod';
import { AppError } from '../lib/errors.js';
import type { PresenceOverrideState } from '../ws/presence.js';

const overrideBodySchema = z.object({
  state: z.enum(['active', 'away', 'focus', 'hidden']).nullable(),
});

export const presenceRoutes: FastifyPluginAsync = async (fastify) => {
  /**
   * PUT /presence/override — Set or clear the authenticated user's manual presence override.
   */
  fastify.put(
    '/presence/override',
    {
      preHandler: [fastify.authenticate],
      schema: {
        description: 'Set or clear manual presence override (active, away, focus, hidden, or null)',
        tags: ['Presence'],
        security: [{ bearerAuth: [] }],
      },
    },
    async (request, reply) => {
      const userId = request.user?.userId;
      if (!userId) {
        throw new AppError('unauthorized', 'Authentication required', 401);
      }

      const parsed = overrideBodySchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        throw new AppError('validation_error', 'Invalid presence override state', 400);
      }

      const overrideState: PresenceOverrideState | null = parsed.data.state;
      const resolved = await fastify.presenceManager.setOverride(userId, overrideState);

      // Fan out presence.update to conversations with <= 20 members
      try {
        const convs = await fastify.repos.userConversations.listForUser(userId, 100);
        const convIds = convs.map((c) => c.conversationId);
        const convObjects = (
          await Promise.all(convIds.map((cid) => fastify.repos.conversations.getById(cid)))
        ).filter((c): c is NonNullable<typeof c> => Boolean(c));

        const presenceConvIds = convObjects
          .filter((c) => (c.memberCount ?? c.memberIds.length) <= 20)
          .map((c) => c.id);

        if (presenceConvIds.length > 0) {
          await fastify.presenceManager.publishPresenceUpdate(
            presenceConvIds,
            userId,
            resolved.publicState !== 'offline',
            resolved.publicState === 'offline' ? new Date().toISOString() : undefined,
            resolved.publicState
          );
        }
      } catch (err: any) {
        fastify.log.warn({ err: err?.message }, 'Failed broadcasting presence override');
      }

      return reply.status(200).send({
        userId,
        state: resolved.state,
        publicState: resolved.publicState,
        override: resolved.override,
        forcedHidden: resolved.forcedHidden,
      });
    }
  );

  /**
   * GET /presence/:userId — Return effective presence state (respecting hidden & privacy settings).
   */
  fastify.get<{ Params: { userId: string } }>(
    '/presence/:userId',
    {
      preHandler: [fastify.authenticate],
      schema: {
        description: 'Get presence state for a user (respects hidden override and showOnlineStatus privacy)',
        tags: ['Presence'],
        security: [{ bearerAuth: [] }],
      },
    },
    async (request, reply) => {
      const targetUserId = request.params.userId?.trim();
      if (!targetUserId) {
        throw new AppError('validation_error', 'userId is required', 400);
      }
      const requesterId = request.user?.userId;
      const resolved = await fastify.presenceManager.resolveState(targetUserId);

      if (requesterId === targetUserId) {
        return reply.status(200).send({
          userId: targetUserId,
          state: resolved.state,
          publicState: resolved.publicState,
          override: resolved.override,
          online: resolved.publicState !== 'offline',
        });
      }

      return reply.status(200).send({
        userId: targetUserId,
        state: resolved.publicState,
        online: resolved.publicState !== 'offline',
      });
    }
  );

  /**
   * GET /internal/presence/:userId — Internal service lookup for effective presence state.
   */
  fastify.get<{ Params: { userId: string } }>(
    '/internal/presence/:userId',
    {
      schema: {
        description: 'Internal presence lookup for service-to-service checks',
        tags: ['Internal'],
      },
    },
    async (request, reply) => {
      const internalToken = request.headers['x-internal-token'];
      if (
        !fastify.config?.INTERNAL_TOKEN ||
        internalToken !== fastify.config.INTERNAL_TOKEN
      ) {
        throw new AppError('unauthorized', 'Invalid internal token', 401);
      }
      const targetUserId = request.params.userId?.trim();
      if (!targetUserId) {
        throw new AppError('validation_error', 'userId is required', 400);
      }
      const resolved = await fastify.presenceManager.resolveState(targetUserId);
      return reply.status(200).send({
        userId: targetUserId,
        state: resolved.state,
        publicState: resolved.publicState,
        override: resolved.override,
        forcedHidden: resolved.forcedHidden,
      });
    }
  );
};
