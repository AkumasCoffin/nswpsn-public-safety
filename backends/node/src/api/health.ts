/**
 * GET /api/health — public liveness probe.
 *
 * Bug-for-bug compatible with the Python implementation at
 * external_api_proxy.py:11007-11014. Same response shape so existing
 * monitors and the frontend never see a difference during cutover:
 *
 *   {
 *     "status": "ok",
 *     "mode": "dev" | "production",
 *     "cache_keys": string[],
 *     "active_viewers": number
 *   }
 *
 * Also served at /api/v1/health (server.ts mirrors it), wrapped in `data`
 * there (api/v1/respond.ts). The unversioned path stays for good: monitors
 * point at it.
 */
import { Hono } from 'hono';
import { z } from 'zod';
import { describeRoute } from 'hono-openapi';
import { modeLabel } from '../config.js';
import { liveStore } from '../store/live.js';
import { activeViewerCount } from '../services/activityMode.js';
import { migrationState } from '../db/migrate.js';
import { ok } from './v1/respond.js';
import { envelope, okJson } from './v1/schemas.js';

export const healthRouter = new Hono();

const Health = z.object({
  status: z.enum(['ok', 'degraded']).describe('degraded (with HTTP 503) when the last database migration failed'),
  mode: z.enum(['dev', 'production']),
  cache_keys: z.array(z.string()).describe('Live sources holding data right now'),
  active_viewers: z.number().int().describe('Pages open on the site right now'),
  migrations: z
    .object({
      ok: z.boolean(),
      failed: z.string().nullable().describe('The migration file that failed, when one did'),
    })
    .describe('Whether the database schema is fully migrated'),
}).meta({ id: 'Health' });

healthRouter.get(
  '/api/health',
  describeRoute({
    operationId: 'getHealth',
    tags: ['Service'],
    summary: 'Liveness',
    description: 'Answers whenever the API process is up. For whether the data behind it is flowing, see the service status.',
    responses: {
      ...okJson(envelope(Health), 'The API is up'),
      503: okJson(envelope(Health), 'The API is up but DEGRADED: the last database migration failed (same body, status "degraded")')[200]!,
    },
  }),
  (c) => {
    const m = migrationState();
    return ok(
      c,
      {
        status: m.ok ? 'ok' : 'degraded',
        mode: modeLabel(),
        // Real LiveStore keys — same shape Python returns via cache.keys()
        // (list of source names currently holding a snapshot in memory).
        cache_keys: liveStore.keys(),
        // Real heartbeat-driven viewer count from the activityMode service.
        active_viewers: activeViewerCount(),
        migrations: { ok: m.ok, failed: m.ok ? null : m.failed },
      } satisfies z.infer<typeof Health>,
      m.ok ? 200 : 503,
    );
  },
);
