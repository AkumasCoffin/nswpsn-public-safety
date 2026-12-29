/**
 * GET /api/vic-emergency/events      — live Victorian emergency events.
 *
 * One feed covering CFA, SES, DEECA and the EMV warning layer, in the
 * same property shape as /api/rfs/incidents. Each record carries a
 * `layer` of fire / flood / hazard so the map can route it — Victoria
 * publishes fires, floods and hazmat through one endpoint.
 *
 * GET /api/vic-emergency/fire-danger — fire danger ratings and total fire bans
 * by district, today and tomorrow (sources/vicFireDanger.ts).
 *
 * This site's routes, for the map and the Discord bot; neither is on /api/v1/.
 * API keys read Victoria alongside every other fire service at
 * /api/v1/fires (api/fires.ts).
 */
import { Hono } from 'hono';
import { z } from 'zod';
import { describeRoute } from 'hono-openapi';
import { vicSnapshot, type VicSnapshot } from '../sources/vicEmergency.js';
import { vicFireDanger, type VicFireDanger } from '../sources/vicFireDanger.js';
import { log } from '../lib/log.js';
import { fail, geo, ok } from './v1/respond.js';
import {
  assertShape,
  feature,
  featureCollection,
  GATED_ERRORS,
  incidentProperties,
  Layer,
  okJson,
  PointGeometry,
  Rings,
  type SameShape,
  UNAVAILABLE_ERROR,
} from './v1/schemas.js';

export const vicEmergencyRouter = new Hono();

// No scope: API keys read the fire services together, through /api/v1/fires (api/fires.ts).

// The answer's shape, for describeRoute() below. The route is not on /api/v1/,
// so the API description (api/v1/openapi.ts) leaves it out.
const VicEvents = featureCollection(
  feature(
    PointGeometry,
    incidentProperties({
      layer: Layer(['fire', 'flood', 'hazard']),
      agency: z.string().describe("The publishing organisation: CFA, SES, DEECA, EMV or ESTA, else the feed's own name for it"),
      polygons: Rings.describe('Warning areas, as polygon outer rings of [longitude, latitude]'),
      capEvent: z.string().describe('Warnings: the CAP event'),
      capSeverity: z.string(),
      capUrgency: z.string(),
      capCertainty: z.string(),
      capResponseType: z.string(),
      capSender: z.string(),
      text: z.string().describe('Plain-text advice'),
      action: z.string(),
      resources: z.string(),
      sizeFmt: z.string().describe('Size as the feed formats it'),
      url: z.string(),
      is_active: z.boolean(),
      source: z.literal('vic_emergency'),
    }),
  ),
).meta({ id: 'VicEmergencyEvents' });
assertShape<SameShape<z.infer<typeof VicEvents>, VicSnapshot>>();

vicEmergencyRouter.get(
  '/api/vic-emergency/events',
  describeRoute({
    operationId: 'getVicEmergencyEvents',
    tags: ['Incidents'],
    summary: 'VIC Emergency incidents and warnings',
    description:
      'Current incidents and warnings from the emergency.vic.gov.au feed (CFA, SES, DEECA, EMV and others). Each record says which map layer it belongs on — fire, flood or hazard.',
    responses: { ...okJson(VicEvents, 'A GeoJSON FeatureCollection of events'), ...GATED_ERRORS },
  }),
  (c) => geo(c, vicSnapshot()),
);

const FireDangerRatings = z
  .object({
    ratings: z.array(
      z.object({
        district: z.string(),
        state: z.literal('VIC'),
        danger_today: z.string().describe('NONE (no rating), MODERATE, HIGH, EXTREME or CATASTROPHIC'),
        danger_tomorrow: z.string(),
        fire_ban_today: z.boolean().nullable().describe('A total fire ban is in force; null when the source does not say'),
        fire_ban_tomorrow: z.boolean().nullable(),
      }),
    ),
    source: z.enum(['cfa', 'vic_emergency']).describe('The CFA feed, or VicEmergency when that cannot be read'),
    fetched_at: z.string().describe('When that source was last read, ISO 8601'),
  })
  .meta({ id: 'VicFireDanger' });
assertShape<SameShape<z.infer<typeof FireDangerRatings>, VicFireDanger>>();

vicEmergencyRouter.get(
  '/api/vic-emergency/fire-danger',
  describeRoute({
    operationId: 'getVicFireDanger',
    tags: ['Fires'],
    summary: 'VIC fire danger ratings and total fire bans',
    description:
      "Today's and tomorrow's fire danger rating and total fire ban for each of Victoria's nine fire weather districts, from the CFA. Read at most every ten minutes.",
    responses: {
      ...okJson(FireDangerRatings, 'One record per district'),
      ...GATED_ERRORS,
      ...UNAVAILABLE_ERROR,
    },
  }),
  async (c) => {
    try {
      return ok(c, await vicFireDanger());
    } catch (err) {
      log.warn({ err: (err as Error).message }, 'vic fire danger unavailable');
      return fail(c, 503, 'service_unavailable', 'The Victorian fire danger ratings could not be read just now.');
    }
  },
);
