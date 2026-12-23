/**
 * GET /api/bom/warnings — BOM warnings for every state (land + marine).
 *
 * Mirrors python's `/api/bom/warnings` route at
 * external_api_proxy.py:5602. Reads the LiveStore snapshot the poller
 * fills; if nothing's there yet, returns the same empty shape Python
 * returns on cache miss + fetch failure.
 *
 * Also served at /api/v1/ (server.ts mirrors it), where the body is
 * wrapped in `data` (api/v1/respond.ts).
 */
import { Hono } from 'hono';
import { z } from 'zod';
import { describeRoute } from 'hono-openapi';
import { AU_STATES, type AuState } from '../lib/stateMask.js';
import { bomSnapshot, type BomSnapshot } from '../sources/bom.js';
import { scoped } from '../services/auth/apiKeyScopes.js';
import { ok } from './v1/respond.js';
import { assertShape, envelope, GATED_ERRORS, okJson, type SameShape } from './v1/schemas.js';

export const bomRouter = new Hono();

// What a scoped API key needs to read these routes (services/auth/apiKeyScopes.ts).
const SCOPE_WARNINGS = scoped({ feed: 'warnings', window: 'live' });

const State = z.enum(AU_STATES as unknown as [AuState, ...AuState[]]);

// What /api/v1/ documents (api/v1/openapi.ts).
const BomWarnings = z.object({
  warnings: z.array(
    z.object({
      title: z.string(),
      type: z.string(),
      category: z.enum(['land', 'marine']),
      state: State.describe('The state it was issued for'),
      states: z.array(State).describe('Every state it was issued for: more than one only when NSW and the ACT share it'),
      warningType: z.string().describe('The kind of warning, from the title: Flood, Severe Weather, Wind, …'),
      severity: z.enum(['severe', 'warning', 'watch', 'advice', 'info']).describe('Read from the title'),
      description: z.string(),
      area: z.string(),
      issued: z.string().describe('As the Bureau writes it'),
      expiry: z.string().describe('As the Bureau writes it'),
      link: z.string(),
      source: z.literal('bom'),
    }),
  ),
  count: z.number().int(),
  counts: z.object({ land: z.number().int(), marine: z.number().int() }),
  feeds: z
    .array(
      z.object({
        state: State,
        category: z.enum(['land', 'marine']),
        updatedAt: z.string().nullable().describe('When it was last read, ISO 8601; null if not yet'),
      }),
    )
    .describe("The Bureau's feeds these came from"),
}).meta({ id: 'BomWarnings' });
assertShape<SameShape<z.infer<typeof BomWarnings>, BomSnapshot>>();

bomRouter.get(
  '/api/bom/warnings',
  SCOPE_WARNINGS,
  describeRoute({
    operationId: 'getBomWarnings',
    tags: ['Weather warnings'],
    summary: 'Bureau of Meteorology warnings',
    description: 'Current Bureau of Meteorology land and marine warnings for every state and territory.',
    responses: { ...okJson(envelope(BomWarnings), 'Current warnings, with counts'), ...GATED_ERRORS },
  }),
  (c) => ok(c, bomSnapshot()),
);
