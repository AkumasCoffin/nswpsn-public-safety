/**
 * GET /api/breaches — IronSights' Australian Data Breach Tracker.
 *
 * Served out of the LiveStore snapshot sources/breaches.ts keeps (polled
 * every 30 minutes). The live page reads it.
 *
 * This site's route, like /api/news/rss: not on /api/v1/ and no scope, so no
 * API key reaches it. The summaries are IronSights' own writing.
 */
import { Hono } from 'hono';
import { z } from 'zod';
import { describeRoute } from 'hono-openapi';
import { breachesSnapshot, type BreachesSnapshot } from '../sources/breaches.js';
import { ok } from './v1/respond.js';
import {
  assertShape,
  envelope,
  GATED_ERRORS,
  okJson,
  queryValidator,
  type SameShape,
} from './v1/schemas.js';

export const breachesRouter = new Hono();

const DataBreaches = z
  .object({
    items: z
      .array(
        z.object({
          id: z.string().describe("IronSights' id for the breach"),
          organisation: z.string(),
          status: z
            .string()
            .describe('confirmed, investigating or claimed (a threat actor says so; not confirmed), lower case, as IronSights gives it'),
          sector: z.string(),
          threat_actor: z.string().describe('Empty when not given'),
          type: z.string().describe('What happened, in a few words'),
          affected: z.string().describe('Who or how many were affected, as written; empty when not given'),
          sources: z.string().describe('Who IronSights cites'),
          summary: z.string(),
          link: z.string().describe("IronSights' page for it, or the tracker itself"),
          published: z.string().describe('ISO 8601 (UTC), a date only; empty when unreadable'),
          published_unix: z.number().int().describe('The same, unix seconds; 0 when unreadable'),
        }),
      )
      .describe('Newest first'),
    count: z.number().int(),
    status_counts: z.record(z.string(), z.number().int()).describe('Items per status, before the status filter'),
    feed_updated: z.string().describe("The feed's own last build time, ISO 8601; empty when it has none"),
    fetched_at: z.string().describe('When the feed was last read, ISO 8601 (the epoch before the first read)'),
  })
  .meta({ id: 'DataBreaches' });
assertShape<SameShape<z.infer<typeof DataBreaches>, BreachesSnapshot>>();

const DataBreachesQuery = z.object({
  status: z
    .string()
    .optional()
    .catch(undefined)
    .describe('Only these statuses, comma-separated, in any case (e.g. confirmed,claimed). Absent or empty: all.'),
});

breachesRouter.get(
  '/api/breaches',
  describeRoute({
    operationId: 'getDataBreaches',
    tags: ['Data breaches'],
    summary: 'Australian data breaches',
    description:
      "Data breaches, ransomware and extortion cases affecting Australian organisations, from IronSights' Australian Data Breach Tracker, newest first. AusAware is not affiliated with IronSights. The feed is read every 30 minutes and holds about the last six weeks.",
    responses: { ...okJson(envelope(DataBreaches), 'The breaches, with a count per status'), ...GATED_ERRORS },
  }),
  queryValidator(DataBreachesQuery),
  (c) => {
    const snap = breachesSnapshot();
    const wanted = new Set(
      (new URL(c.req.url).searchParams.get('status') ?? '')
        .split(',')
        .map((s) => s.trim().toLowerCase())
        .filter(Boolean),
    );
    if (!wanted.size) return ok(c, snap);
    const items = snap.items.filter((b) => wanted.has(b.status));
    return ok(c, { ...snap, items, count: items.length } satisfies z.infer<typeof DataBreaches>);
  },
);
