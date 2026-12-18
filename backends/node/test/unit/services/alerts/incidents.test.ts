/**
 * AI-checked alerts: a keyword match becomes an incident, the model checks
 * it with context from the same talkgroup or radio id, and only a confirmed
 * keyword is sent. The model being down sends nothing. The model itself is mocked; aiCheck.test.ts covers its parsing.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { AiResult } from '../../../../src/services/alerts/aiCheck.js';

const runAiCheck = vi.fn();
const publish = vi.fn(async (..._a: unknown[]) => true);
const createJob = vi.fn(async (_n: unknown) => 55);
const addJobNote = vi.fn(async (..._a: unknown[]) => undefined);
const insertDelivery = vi.fn(async (_d: unknown) => 900);
let nextIncident = 1;

vi.mock('../../../../src/config.js', () => ({
  config: {
    ALERTS_AI_URL: 'http://ai.test:11434',
    ALERTS_AI_MODEL: 'm',
    ALERTS_AI_TIMEOUT_SECS: 30,
    ALERTS_INCIDENT_OPEN_MIN: 30,
    SUMMARY_TZ: 'Australia/Sydney',
    PUBLIC_BASE_URL: 'https://api.example',
  },
}));
vi.mock('../../../../src/lib/log.js', () => ({ log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() } }));
vi.mock('../../../../src/services/talkgroupCatalog.js', () => ({
  talkgroupCatalog: vi.fn(async () => ({ labels: new Map([[100, 'Sydney Traffic']]), shortLabels: new Map() })),
}));
vi.mock('../../../../src/services/alerts/aiCheck.js', async (orig) => ({
  ...(await orig<typeof import('../../../../src/services/alerts/aiCheck.js')>()),
  runAiCheck,
  isAiConfigured: () => true,
}));
vi.mock('../../../../src/services/alerts/aiStore.js', () => ({
  insertIncident: vi.fn(async () => nextIncident++),
  updateIncident: vi.fn(async () => undefined),
  closeIncident: vi.fn(async () => undefined),
  closeAllOpenIncidents: vi.fn(async () => undefined),
  recordCheck: vi.fn(async () => undefined),
  insertDelivery,
  bumpDeliveryUpdates: vi.fn(async () => undefined),
  pruneOld: vi.fn(async () => undefined),
}));
vi.mock('../../../../src/services/alerts/fleets.js', () => ({
  createJob,
  addJobNote,
  hashToken: (t: string) => `h-${t}`,
  newToken: () => 'tok',
}));
vi.mock('../../../../src/services/alerts/ntfy.js', () => ({ publish, actionUrl: (u: string) => u }));
vi.mock('../../../../src/services/alerts/store.js', () => ({ markSent: vi.fn(async () => undefined) }));

const inc = await import('../../../../src/services/alerts/incidents.js');

const T0 = Math.floor(Date.now() / 1000);
const rx = (id: number, text: string, o: Partial<{ tg: number; rid: number | null; ts: number }> = {}) => ({
  id, ts: o.ts ?? T0 + id, talkgroup: o.tg ?? 100, rid: o.rid === undefined ? 5000 + (id % 3) : o.rid, transcript: text,
});
const result = (status: string, over: Partial<AiResult> = {}): AiResult => ({
  verdicts: [{ keyword: 'MVA', status: status as AiResult['verdicts'][0]['status'], reason: '' }],
  incident_type: 'MVA',
  headline: 'Crash',
  overview: 'Two cars collided, one person trapped.',
  relevant: [],
  control_name: '',
  location: { street: 'Kings Road', cross_street: '', suburb: 'Blacktown', landmark: '' },
  update_worthy: false,
  update_text: '',
  update_from: [],
  ...over,
});
const ok = (r: AiResult) => ({ ok: true, result: r, error: '', latencyMs: 1000, unreachable: false });
const down = { ok: false, result: null, error: 'connect ECONNREFUSED', latencyMs: 5, unreachable: true };
const opts = { vocab: [], contextEitherSide: 20 };

const HIT = rx(50, 'Blacktown Firecom, Seven Hills 1, MVA at Kings Road, one person trapped');
const match = (over: Partial<Parameters<typeof inc.ingestMatches>[0][0]> = {}) => ({
  userId: 'u1', topic: 'at-u1', talkgroup: 100, labels: ['MVA'], hits: [HIT], ...over,
});

async function run(nowMs = Date.now()): Promise<void> {
  await inc.tickIncidents(nowMs, opts);
  await inc.drain();
}

beforeEach(() => {
  inc._resetIncidentsForTests();
  runAiCheck.mockReset();
  publish.mockClear();
  createJob.mockClear();
  addJobNote.mockClear();
  insertDelivery.mockClear();
  const ctx = [];
  for (let i = 20; i < 80; i++) if (i !== 50) ctx.push(rx(i, `context ${i}`));
  inc.rememberReceptions([...ctx, rx(200, 'other talkgroup, other radio', { tg: 300, rid: 9 }), HIT], T0 + 100);
});

describe('pickContext', () => {
  const all = Array.from({ length: 50 }, (_, i) => rx(i + 1, `r${i + 1}`));
  it('takes n either side of the first match, plus every match', () => {
    const out = inc.pickContext(all, new Set([20, 48]), 3, false);
    expect(out.map((r) => r.id)).toEqual([17, 18, 19, 20, 21, 22, 23, 48]);
  });
  it('takes the latest 2n for a re-check', () => {
    expect(inc.pickContext(all, new Set([2]), 3, true).map((r) => r.id)).toEqual([2, 45, 46, 47, 48, 49, 50]);
  });
});

describe('AI-checked alerts', () => {
  it('sends only once the model confirms, with no score and the callsign suburb dropped', async () => {
    runAiCheck.mockResolvedValue(ok(result('confirmed')));
    inc.ingestMatches([match()], Date.now());
    await run();
    expect(runAiCheck).toHaveBeenCalledTimes(1);
    const sent = runAiCheck.mock.calls[0]![0] as { receptions: Array<{ id: number; matched: boolean }> };
    // Same talkgroup only (the TG 300 / RID 9 reception is left out), 20 either side.
    expect(sent.receptions.map((r) => r.id)).toEqual(Array.from({ length: 41 }, (_, i) => 30 + i));
    expect(sent.receptions.find((r) => r.id === 50)!.matched).toBe(true);
    expect(publish).toHaveBeenCalledTimes(1);
    const [topic, push, actions] = publish.mock.calls[0] as [string, { title: string; body: string }, string];
    expect(topic).toBe('at-u1');
    expect(push.title).toBe('MVA · Kings Road');
    expect(push.body).toContain('**Detected possible address:** Kings Road');
    expect(push.body).not.toMatch(/score|verified|confirmed/i);
    expect(actions).toContain('View incident');
    expect(actions).toContain('Report false detection');
  });

  it('sends nothing when the model finds no incident', async () => {
    runAiCheck.mockResolvedValue(ok(result('not_incident')));
    inc.ingestMatches([match()], Date.now());
    await run();
    expect(publish).not.toHaveBeenCalled();
    expect(inc._openIncidentsForTests()[0]!.state).toBe('rejected');
  });

  it('holds a possible incident and sends when a re-check confirms it', async () => {
    runAiCheck.mockResolvedValueOnce(ok(result('possible'))).mockResolvedValueOnce(ok(result('confirmed')));
    inc.ingestMatches([match()], Date.now());
    await run();
    expect(publish).not.toHaveBeenCalled();
    inc.rememberReceptions([rx(81, 'crews on scene, one trapped')], T0 + 120);
    await run(Date.now() + 61_000);
    expect(runAiCheck).toHaveBeenCalledTimes(2);
    expect(publish).toHaveBeenCalledTimes(1);
  });

  it('never sends a reported or possible keyword however long it waits', async () => {
    runAiCheck.mockResolvedValue(ok(result('reported')));
    inc.ingestMatches([match()], Date.now());
    await run();
    await run(Date.now() + 10 * 60_000);
    expect(publish).not.toHaveBeenCalled();
  });

  it('sends nothing while the model stays down', async () => {
    runAiCheck.mockResolvedValue(down);
    const now = Date.now();
    inc.ingestMatches([match()], now);
    await run(now);
    await run(now + 121_000);
    await run(now + 10 * 60_000);
    expect(publish).not.toHaveBeenCalled();
  });

  it('turns a fleet match into a job carrying the AI type and overview', async () => {
    runAiCheck.mockResolvedValue(ok(result('confirmed')));
    inc.ingestMatches([match({ userId: 'fleet:7', topic: '', fleet: { fleetId: 3, presetId: 7, name: 'North' } })], Date.now());
    await run();
    expect(publish).not.toHaveBeenCalled();
    expect(createJob).toHaveBeenCalledTimes(1);
    expect(createJob.mock.calls[0]![0]).toMatchObject({
      fleetId: 3,
      presetId: 7,
      labels: ['MVA'],
      ai: { type: 'MVA', overview: 'Two cars collided, one person trapped.' },
      location: { address: 'Kings Road' },
    });
  });

  it('links a later match on the same talkgroup, but not one on another talkgroup with the same radio id', async () => {
    runAiCheck.mockResolvedValue(ok(result('possible')));
    inc.ingestMatches([match()], Date.now());
    inc.ingestMatches([match({ userId: 'u2', topic: 'at-u2', hits: [rx(70, 'MVA, more units')] })], Date.now());
    inc.ingestMatches([match({ userId: 'u3', topic: 'at-u3', talkgroup: 400, hits: [rx(90, 'MVA update', { tg: 400, rid: HIT.rid })] })], Date.now());
    const open = inc._openIncidentsForTests();
    expect(open).toHaveLength(2);
    expect(open[0]!.recipients.size).toBe(2);
  });

  it('starts a new incident for a match long after the last one on that talkgroup', async () => {
    runAiCheck.mockResolvedValue(ok(result('confirmed')));
    inc.ingestMatches([match()], Date.now());
    await run();
    const later = rx(300, 'another MVA, different job', { ts: HIT.ts + 15 * 60 });
    inc.rememberReceptions([later], later.ts);
    inc.ingestMatches([match({ hits: [later] })], Date.now());
    await run();
    expect(inc._openIncidentsForTests()).toHaveLength(2);
    expect(publish).toHaveBeenCalledTimes(2);
  });

  it('never asks the model for updates on personal alerts', async () => {
    runAiCheck.mockResolvedValue(ok(result('confirmed', { update_worthy: true })));
    inc.ingestMatches([match()], Date.now());
    await run();
    expect(runAiCheck).toHaveBeenCalledTimes(1);
    inc.rememberReceptions([rx(82, 'driver freed')], T0 + 130);
    await run(Date.now() + 4 * 60_000);
    expect(runAiCheck).toHaveBeenCalledTimes(1);
    expect(publish).toHaveBeenCalledTimes(1);
  });

  it('asks for fleet job updates only while the fleet wants them', async () => {
    const fleet = { fleetId: 3, presetId: 7, name: 'North' };
    runAiCheck.mockResolvedValue(ok(result('confirmed', { update_worthy: true })));
    inc.ingestMatches([match({ userId: 'fleet:7', topic: '', fleet, updates: false })], Date.now());
    await run();
    inc.rememberReceptions([rx(82, 'driver freed')], T0 + 130);
    await run(Date.now() + 4 * 60_000);
    expect(runAiCheck).toHaveBeenCalledTimes(1);

    inc._resetIncidentsForTests();
    runAiCheck.mockClear();
    inc.rememberReceptions([HIT, ...Array.from({ length: 10 }, (_, i) => rx(40 + i, `context ${i}`))], T0 + 100);
    inc.ingestMatches([match({ userId: 'fleet:7', topic: '', fleet })], Date.now());
    await run();
    inc.rememberReceptions([rx(83, 'driver freed')], T0 + 130);
    runAiCheck.mockImplementation(async (input: { receptions: Array<{ n: number; id: number }> }) =>
      ok(result('confirmed', { update_worthy: true, update_text: 'Driver freed, one to hospital.', update_from: input.receptions.filter((r) => r.id === 83).map((r) => r.n) })));
    await run(Date.now() + 4 * 60_000);
    expect(runAiCheck).toHaveBeenCalledTimes(2);
    expect(addJobNote).toHaveBeenCalledWith(55, 3, null, 'Update: Driver freed, one to hospital.');
  });

  it('drops a fleet update that cites old receptions or none (another job on the channel)', async () => {
    const fleet = { fleetId: 3, presetId: 7, name: 'North' };
    runAiCheck.mockResolvedValue(ok(result('confirmed')));
    inc.ingestMatches([match({ userId: 'fleet:7', topic: '', fleet })], Date.now());
    await run();
    inc.rememberReceptions([rx(84, 'second crash on another road, persons trapped')], T0 + 130);
    runAiCheck.mockImplementation(async (input: { receptions: Array<{ n: number; id: number }> }) =>
      ok(result('confirmed', { update_worthy: true, update_text: 'Persons now trapped.', update_from: input.receptions.filter((r) => r.id === HIT.id).map((r) => r.n) })));
    await run(Date.now() + 4 * 60_000);
    expect(runAiCheck).toHaveBeenCalledTimes(2);
    expect(addJobNote).not.toHaveBeenCalled();
  });

  it('skips an update that only restates what was sent', () => {
    const sent = 'A single vehicle crashed into a guardrail on Potts Point Road, near the Dalla intersection. Oil is leaking onto the road, and the vehicle is currently blocking one lane. Emergency units are responding.';
    expect(inc.restates('A single vehicle crashed into a guardrail on Potts Point Road near the Dalla intersection. Oil is leaking onto the road and the vehicle is blocking one lane. Emergency units are on scene and responding to the incident.', sent)).toBe(true);
    expect(inc.restates('Tow truck requested, driver taken to hospital.', sent)).toBe(false);
  });

  it('sends no fleet update when the update text adds nothing new', async () => {
    const fleet = { fleetId: 3, presetId: 7, name: 'North' };
    runAiCheck.mockResolvedValue(ok(result('confirmed', { overview: 'Two cars collided, one person trapped.' })));
    inc.ingestMatches([match({ userId: 'fleet:7', topic: '', fleet })], Date.now());
    await run();
    inc.rememberReceptions([rx(83, 'still working')], T0 + 130);
    runAiCheck.mockResolvedValue(ok(result('confirmed', { update_worthy: true, update_text: 'Two cars collided and one person is trapped.' })));
    await run(Date.now() + 4 * 60_000);
    expect(runAiCheck).toHaveBeenCalledTimes(2);
    expect(addJobNote).not.toHaveBeenCalled();
  });

  it('sends each person one alert per incident', async () => {
    runAiCheck.mockResolvedValue(ok(result('confirmed')));
    inc.ingestMatches([match()], Date.now());
    await run();
    inc.ingestMatches([match({ hits: [rx(60, 'another MVA mention')] })], Date.now());
    await run();
    expect(publish).toHaveBeenCalledTimes(1);
  });
  it('alerts someone who matches an incident that is already confirmed', async () => {
    runAiCheck.mockResolvedValue(ok(result('confirmed')));
    inc.ingestMatches([match()], Date.now());
    await run();
    expect(publish).toHaveBeenCalledTimes(1);
    inc.ingestMatches([match({ userId: 'u2', topic: 'at-u2', hits: [rx(60, 'MVA, second mention')] })], Date.now());
    await new Promise((r) => setTimeout(r, 0));
    await run();
    expect(runAiCheck).toHaveBeenCalledTimes(1);
    expect(publish).toHaveBeenCalledTimes(2);
    expect(publish.mock.calls[1]![0]).toBe('at-u2');
  });

  it('a model outage does not use up the checks: the incident still alerts once it is back', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      runAiCheck.mockResolvedValue(down);
      const now = Date.now();
      inc.ingestMatches([match()], now);
      for (let m = 0; m <= 20; m++) {
        vi.setSystemTime(now + m * 61_000);
        await run(now + m * 61_000);
      }
      expect(publish).not.toHaveBeenCalled();
      expect(runAiCheck.mock.calls.length).toBeGreaterThan(12);
      runAiCheck.mockResolvedValue(ok(result('confirmed')));
      vi.setSystemTime(now + 22 * 61_000);
      await run(now + 22 * 61_000);
      expect(publish).toHaveBeenCalledTimes(1);
      // The retry is still a first check, around the match.
      const sent = runAiCheck.mock.calls.at(-1)![0] as { receptions: Array<{ id: number }> };
      expect(sent.receptions.map((r) => r.id)).toContain(30);
    } finally {
      vi.useRealTimers();
    }
  });

  it('stops retrying an incident whose answers the model keeps getting wrong', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      runAiCheck.mockResolvedValue({ ok: false, result: null, error: 'unreadable reply', latencyMs: 5, unreachable: false });
      const now = Date.now();
      inc.ingestMatches([match()], now);
      for (let m = 0; m <= 20; m++) {
        vi.setSystemTime(now + m * 61_000);
        await run(now + m * 61_000);
      }
      expect(runAiCheck).toHaveBeenCalledTimes(12);
    } finally {
      vi.useRealTimers();
    }
  });

  it('a failed update check does not make old receptions look new', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    try {
      const now = Date.now();
      const fleet = { fleetId: 3, presetId: 7, name: 'North' };
      runAiCheck.mockResolvedValue(ok(result('confirmed')));
      inc.ingestMatches([match({ userId: 'fleet:7', topic: '', fleet })], now);
      await run(now);
      inc.rememberReceptions([rx(85, 'still working')], T0 + 130);
      runAiCheck.mockResolvedValueOnce(down);
      vi.setSystemTime(now + 4 * 60_000);
      await run(now + 4 * 60_000);
      // The retry cites the match (already sent) as if it were new.
      runAiCheck.mockImplementation(async (input: { receptions: Array<{ n: number; id: number }> }) =>
        ok(result('confirmed', { update_worthy: true, update_text: 'Persons now trapped.', update_from: input.receptions.filter((r) => r.id === HIT.id).map((r) => r.n) })));
      vi.setSystemTime(now + 6 * 60_000);
      await run(now + 6 * 60_000);
      expect(runAiCheck).toHaveBeenCalledTimes(3);
      expect(addJobNote).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('uses a matched radio id on other talkgroups only near the match', async () => {
    runAiCheck.mockResolvedValue(ok(result('possible')));
    const near = rx(400, 'unit on the fireground channel', { tg: 500, rid: HIT.rid, ts: HIT.ts + 60 });
    const far = rx(401, 'same unit, unrelated alarm job', { tg: 500, rid: HIT.rid, ts: HIT.ts + 30 * 60 });
    inc.rememberReceptions([near, far], HIT.ts + 30 * 60);
    inc.ingestMatches([match()], Date.now());
    await run();
    inc.rememberReceptions([rx(86, 'more')], T0 + 130);
    await run(Date.now() + 61_000);
    const recheck = runAiCheck.mock.calls[1]![0] as { receptions: Array<{ id: number }> };
    const ids = recheck.receptions.map((r) => r.id);
    expect(ids).toContain(400);
    expect(ids).not.toContain(401);
  });

  it('keeps the triggering reception after the shared buffer has dropped it', async () => {
    const fleet = { fleetId: 3, presetId: 7, name: 'North' };
    runAiCheck.mockResolvedValue(ok(result('reported')));
    inc.ingestMatches([match({ userId: 'fleet:7', topic: '', fleet })], Date.now());
    await run();
    // 80 minutes on, the buffer has evicted the match and its context.
    inc.rememberReceptions([rx(87, 'confirmed, one trapped', { ts: T0 + 80 * 60 })], T0 + 80 * 60);
    runAiCheck.mockResolvedValue(ok(result('confirmed')));
    await run(Date.now() + 61_000);
    expect(createJob).toHaveBeenCalledTimes(1);
    const job = createJob.mock.calls[0]![0] as { receptions: Array<{ id: number }> };
    expect(job.receptions.map((r) => r.id)).toContain(HIT.id);
  });
});
