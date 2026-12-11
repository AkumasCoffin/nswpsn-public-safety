/**
 * GET /api/breaches — IronSights' Australian Data Breach Tracker.
 *
 * Served out of the LiveStore snapshot sources/breaches.ts keeps (polled
 * every 30 minutes). The live page reads it with ?hours=48. Every listing,
 * and each edit to it, is also archived as source `breach` for /logs.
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
    status_counts: z
      .record(z.string(), z.number().int())
      .describe('Items per status, within `hours` but before the status filter'),
    feed_updated: z.string().describe("The feed's own last build time, ISO 8601; empty when it has none"),
    fetched_at: z.string().describe('When the feed was last read, ISO 8601 (the epoch before the first read)'),
  })
  .meta({ id: 'DataBreaches' });
assertShape<SameShape<z.infer<typeof DataBreaches>, BreachesSnapshot>>();

/** The feed holds about six weeks; there is nothing to serve past that. */
const MAX_HOURS = 24 * 60;

const DataBreachesQuery = z.object({
  hours: z.coerce
    .number()
    .optional()
    .catch(undefined)
    .describe(
      `Only breaches listed in the last this many hours, at most ${MAX_HOURS}. IronSights dates a listing by day (midnight UTC), so this compares that date. Absent, or not a positive number: everything the feed holds.`,
    ),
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
    const params = new URL(c.req.url).searchParams;
    const hours = Number(params.get('hours'));
    const wanted = new Set(
      (params.get('status') ?? '')
        .split(',')
        .map((s) => s.trim().toLowerCase())
        .filter(Boolean),
    );
    let inWindow = snap.items;
    if (Number.isFinite(hours) && hours > 0) {
      const cutoff = Math.floor(Date.now() / 1000) - Math.min(hours, MAX_HOURS) * 3600;
      inWindow = inWindow.filter((b) => b.published_unix >= cutoff);
    }
    const status_counts: Record<string, number> = {};
    for (const b of inWindow) status_counts[b.status] = (status_counts[b.status] ?? 0) + 1;
    const items = wanted.size ? inWindow.filter((b) => wanted.has(b.status)) : inWindow;
    return ok(c, { ...snap, items, count: items.length, status_counts } satisfies z.infer<typeof DataBreaches>);
  },
);
