/**
 * GET /api/tas-alert/incidents    — TasALERT's live incidents
 * GET /api/tas-alert/warnings     — its public warnings
 * GET /api/tas-alert/fire-bans    — council areas under a fire ban or permits
 * GET /api/tas-alert/safer-places — nearby safer places
 *
 * All serve out of LiveStore (sources/tasAlert.ts). The first two take the
 * property shape of /api/rfs/incidents, so the map draws them through the
 * same path as every other agency.
 *
 * These are this site's routes, for the map and the Discord bot, and none is
 * on /api/v1/: API keys read Tasmania's incidents and warnings with every
 * other service's at /api/v1/fires (api/fires.ts), and its road closures at
 * /api/v1/traffic/incidents. None declares a scope, so no scoped key reaches
 * them.
 */
import { Hono } from 'hono';
import { z } from 'zod';
import { describeRoute } from 'hono-openapi';
import {
  tasFireBansSnapshot,
  tasIncidentsSnapshot,
  tasSaferPlacesSnapshot,
  tasWarningsSnapshot,
  type TasFireBanSnapshot,
  type TasSaferPlaceSnapshot,
  type TasSnapshot,
} from '../sources/tasAlert.js';
import { geo } from './v1/respond.js';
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
} from './v1/schemas.js';

export const tasAlertRouter = new Hono();

// Incidents and warnings share one record shape; the fields that belong to
// only one are empty in the other.
const TasRecords = featureCollection(
  feature(
    PointGeometry,
    incidentProperties({
      layer: Layer(['fire', 'flood', 'hazard']),
      polygons: Rings.describe(
        "An incident's burnt area (simplified) or a warning's area, as polygon outer rings of [longitude, latitude]",
      ),
      eventRef: z.string().describe('The incident the record is, or is about; an incident can have several warnings'),
      incidentRef: z.string().describe('Warnings: the eventRef of the incident it is attached to; empty when none'),
      action: z.string().describe('Warnings: what to do, e.g. "Not safe to return"'),
      text: z.string().describe('The published text, as plain prose'),
      evacuationCentre: z.string().describe('Warnings: the evacuation centre named, if any'),
      saferPlace: z.string().describe('Warnings: the nearby safer place named, if any'),
      incidentNumber: z.string().describe('Incidents only'),
      size: z.string().describe('Incidents: the burnt area, e.g. "149.7 ha"; empty when not given'),
      callTime: z.string().describe('Incidents: when it was first reported, ISO 8601'),
      link: z.string().describe("The record on TasALERT's own site"),
      is_active: z.boolean(),
      agency: z.literal('TasALERT'),
      source: z.enum(['tas_incident', 'tas_warning']),
    }),
  ),
).meta({ id: 'TasAlertRecords' });
assertShape<SameShape<z.infer<typeof TasRecords>, TasSnapshot>>();

const FireBans = featureCollection(
  feature(
    z.union([
      z.object({ type: z.literal('Polygon'), coordinates: Rings }),
      z.object({ type: z.literal('MultiPolygon'), coordinates: z.array(Rings) }),
    ]),
    z.object({
      id: z.string(),
      title: z.string().describe('The council area'),
      kind: z.string().describe('tfb (Total Fire Ban) or permits_required, as TasALERT publishes it'),
      label: z.string().describe('The same in words'),
      start: z.string().describe('ISO 8601'),
      end: z.string().describe('ISO 8601; empty when it runs until further notice'),
      state: z.literal('TAS'),
      agency: z.literal('TasALERT'),
    }),
  ),
).meta({ id: 'TasAlertFireBans' });
assertShape<SameShape<z.infer<typeof FireBans>, TasFireBanSnapshot>>();

const SaferPlaces = featureCollection(
  feature(
    PointGeometry,
    z.object({
      id: z.string(),
      title: z.string(),
      address: z.string().describe('Empty when not given'),
      state: z.literal('TAS'),
      agency: z.literal('TasALERT'),
    }),
  ),
).meta({ id: 'TasAlertSaferPlaces' });
assertShape<SameShape<z.infer<typeof SaferPlaces>, TasSaferPlaceSnapshot>>();

tasAlertRouter.get(
  '/api/tas-alert/incidents',
  describeRoute({
    operationId: 'getTasAlertIncidents',
    tags: ['Incidents'],
    summary: 'Tasmanian incidents',
    description: 'Current incidents from TasALERT, with the burnt area where it is mapped.',
    responses: { ...okJson(TasRecords, 'A GeoJSON FeatureCollection of incidents'), ...GATED_ERRORS },
  }),
  (c) => geo(c, tasIncidentsSnapshot()),
);
tasAlertRouter.get(
  '/api/tas-alert/warnings',
  describeRoute({
    operationId: 'getTasAlertWarnings',
    tags: ['Fires'],
    summary: 'Tasmanian warnings',
    description:
      'Current public warnings from TasALERT with their warning areas. Several can be attached to one incident, at different levels.',
    responses: { ...okJson(TasRecords, 'A GeoJSON FeatureCollection of warnings'), ...GATED_ERRORS },
  }),
  (c) => geo(c, tasWarningsSnapshot()),
);
tasAlertRouter.get(
  '/api/tas-alert/fire-bans',
  describeRoute({
    operationId: 'getTasAlertFireBans',
    tags: ['Fires'],
    summary: 'Tasmanian fire bans and permit areas',
    description: 'Council areas under a Total Fire Ban or where a fire permit is required, from TasALERT. Outlines are simplified.',
    responses: { ...okJson(FireBans, 'A GeoJSON FeatureCollection of council areas'), ...GATED_ERRORS },
  }),
  (c) => geo(c, tasFireBansSnapshot()),
);
tasAlertRouter.get(
  '/api/tas-alert/safer-places',
  describeRoute({
    operationId: 'getTasAlertSaferPlaces',
    tags: ['Fires'],
    summary: 'Tasmanian nearby safer places',
    description: 'Nearby safer places (places of last resort) listed by TasALERT.',
    responses: { ...okJson(SaferPlaces, 'A GeoJSON FeatureCollection of places'), ...GATED_ERRORS },
  }),
  (c) => geo(c, tasSaferPlacesSnapshot()),
);
