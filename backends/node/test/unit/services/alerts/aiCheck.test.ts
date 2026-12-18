/**
 * The AI check's pure parts: reading the model's reply (it doesn't always
 * follow the shape), the prompt, and the rule-based location filter that
 * drops callsign suburbs and filler places.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const fetchMock = vi.fn();
vi.mock('undici', () => ({ fetch: fetchMock }));
vi.mock('../../../../src/config.js', () => ({
  config: { ALERTS_AI_URL: 'http://ai.test:11434', ALERTS_AI_MODEL: 'm', ALERTS_AI_TIMEOUT_SECS: 30 },
}));

const ai = await import('../../../../src/services/alerts/aiCheck.js');

const loc = (o: Partial<{ street: string; cross_street: string; suburb: string; landmark: string }> = {}) => ({
  street: '', cross_street: '', suburb: '', landmark: '', ...o,
});

describe('parseReply', () => {
  it('reads the full shape', () => {
    const r = ai.parseReply(
      JSON.stringify({
        verdicts: [{ keyword: 'MVA', status: 'confirmed', reason: 'crew on scene' }],
        incident_type: 'MVA',
        headline: 'Two car crash',
        overview: 'Two cars, one person trapped.',
        relevant: [2, '#3', 'x'],
        control_name: '',
        location: { street: 'Kings Road', suburb: 'Seven Hills' },
        update_worthy: false,
      }),
      ['MVA'],
    );
    expect(r).not.toBeNull();
    expect(r!.verdicts).toEqual([{ keyword: 'MVA', status: 'confirmed', reason: 'crew on scene' }]);
    expect(r!.incident_type).toBe('MVA');
    expect(r!.relevant).toEqual([2, 3]);
    expect(r!.location.street).toBe('Kings Road');
  });

  it('copes with text and fences around the JSON', () => {
    const r = ai.parseReply('Sure:\n```json\n{"verdicts":[{"keyword":"afa","status":"not_incident"}]}\n```', ['AFA']);
    expect(r!.verdicts[0]).toMatchObject({ keyword: 'AFA', status: 'not_incident' });
  });

  it('accepts a flat answer for a single keyword', () => {
    expect(ai.parseReply('{"status":"possible"}', ['fire'])!.verdicts[0]!.status).toBe('possible');
    expect(ai.parseReply('{"is_real": true}', ['fire'])!.verdicts[0]!.status).toBe('confirmed');
  });

  it('maps an unknown incident type to other, and none to empty', () => {
    expect(ai.parseReply('{"status":"confirmed","incident_type":"tree down"}', ['x'])!.incident_type).toBe('other');
    expect(ai.parseReply('{"status":"confirmed"}', ['x'])!.incident_type).toBe('');
  });

  it('matches a verdict under a close spelling of the keyword', () => {
    const r = ai.parseReply('{"verdicts":[{"keyword":"MVA","status":"confirmed"},{"keyword":"road closed","status":"possible"}]}', [
      'Crash / MVA',
      'Road closed / lanes blocked',
    ]);
    expect(r!.verdicts.map((v) => [v.keyword, v.status])).toEqual([
      ['Crash / MVA', 'confirmed'],
      ['Road closed / lanes blocked', 'possible'],
    ]);
  });

  it('accepts an update reply with no verdicts', () => {
    const t = '{"overview":"Crews have freed the driver.","update_worthy":true}';
    expect(ai.parseReply(t, ['MVA'])).toBeNull();
    expect(ai.parseReply(t, ['MVA', 'fire'], { allowNoVerdicts: true })!.update_worthy).toBe(true);
  });

  it('returns null when it says nothing about the keywords', () => {
    expect(ai.parseReply('no json here', ['x'])).toBeNull();
    expect(ai.parseReply('{"verdicts":[{"keyword":"other","status":"confirmed"}]}', ['a', 'b'])).toBeNull();
  });
});

describe('buildMessages', () => {
  it('numbers the receptions and marks the matched ones', () => {
    const m = ai.buildMessages({
      keywords: ['MVA'],
      vocab: [['mva', 'motor vehicle accident']],
      receptions: [
        { n: 1, id: 10, ts: 0, tgName: 'Sydney Traffic', rid: 123, text: 'Firecom copy', matched: false },
        { n: 2, id: 11, ts: 0, tgName: 'Sydney Traffic', rid: null, text: 'MVA on the M4', matched: true },
      ],
    });
    expect(m[0]!.role).toBe('system');
    const user = m[m.length - 1]!.content;
    expect(user).toContain('#1');
    expect(user).toContain('#2');
    expect(user).toContain('RID 123');
    expect(user).toContain('MVA on the M4');
  });

  it('includes the previous overview for an update', () => {
    const m = ai.buildMessages({ keywords: ['x'], vocab: [], receptions: [], previousOverview: 'Old overview here' });
    expect(m.map((x) => x.content).join('\n')).toContain('Old overview here');
  });

  it('pins an update check to its own incident', () => {
    const m = ai.buildMessages({
      keywords: ['x'], vocab: [], receptions: [], previousOverview: 'Old',
      incidentAddress: 'Potts Point Road', firstReport: 'MVA Potts Point Road', newFrom: 7,
    });
    const t = m.map((x) => x.content).join('\n');
    expect(t).toContain('Its location: Potts Point Road');
    expect(t).toContain('The report that started it: "MVA Potts Point Road"');
    expect(t).toContain('Receptions #7 and later are new');
    expect(t).toContain('Other incidents are on this channel too');
  });

  it('reads update_from', () => {
    const r = ai.parseReply('{"update_worthy":true,"update_text":"Driver freed.","update_from":[3,"#4"]}', ['x'], { allowNoVerdicts: true })!;
    expect(r.update_from).toEqual([3, 4]);
  });
});

describe('location rules', () => {
  const said = [
    'Blacktown Firecom, Seven Hills 1, on scene at 15 Kings Road, two car MVA',
    'Firecom Parramatta, copy',
  ];

  it('finds callsign places either side of Firecom and brigade numbers', () => {
    const c = ai.callsignNames(said);
    expect(c.has('blacktown')).toBe(true);
    expect(c.has('parramatta')).toBe(true);
    expect(c.has('seven hills')).toBe(true);
  });

  it('drops a suburb that is only a callsign', () => {
    const out = ai.filterLocation(loc({ street: 'Kings Road', suburb: 'Blacktown' }), [said[0]!], said, '');
    expect(out.street).toBe('Kings Road');
    expect(out.suburb).toBe('');
  });

  it('keeps a callsign suburb said right after the street', () => {
    const t = ['Seven Hills 1, on scene 15 Kings Road Seven Hills'];
    const out = ai.filterLocation(loc({ street: 'Kings Road', suburb: 'Seven Hills' }), t, t, '');
    expect(out.suburb).toBe('Seven Hills');
  });

  it('drops places that were never said', () => {
    const out = ai.filterLocation(loc({ street: 'George Street', suburb: 'Sydney' }), said, said, '');
    expect(ai.locationText(out)).toBe('');
  });

  it('uses the Control name as the street clue when nothing else is left', () => {
    const t = ['Huskisson 1, this incident will be known as Jervis Bay Control'];
    expect(ai.saidControlName('Jervis Bay Control', t)).toBe('jervis bay');
    expect(ai.saidControlName('Nowra Control', t)).toBe('');
    const out = ai.filterLocation(loc({ suburb: 'Huskisson' }), t, t, 'jervis bay');
    expect(out.suburb).toBe('');
    expect(out.street).toBe('Jervis Bay');
  });

  it('writes one line and drops repeats', () => {
    expect(ai.locationText(loc({ street: 'Kings Road', cross_street: 'Main St', suburb: 'Seven Hills' }))).toBe(
      'Kings Road near Main St, Seven Hills',
    );
    expect(ai.locationText(loc({ suburb: 'Huskisson', landmark: 'Huskisson' }))).toBe('Huskisson');
    expect(ai.locationText(loc({ street: 'M4 westbound', cross_street: 'near Silverwater Road' }))).toBe(
      'M4 westbound near Silverwater Road',
    );
  });
});

describe('runAiCheck', () => {
  beforeEach(() => fetchMock.mockReset());
  const input = { keywords: ['MVA'], vocab: [], receptions: [] };

  it('asks Ollama without thinking and reads the reply', async () => {
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: async () => ({ message: { content: '{"status":"confirmed"}' } }) });
    const out = await ai.runAiCheck(input);
    expect(out.ok).toBe(true);
    expect(out.result!.verdicts[0]!.status).toBe('confirmed');
    const [url, init] = fetchMock.mock.calls[0] as [string, { body: string }];
    expect(url).toBe('http://ai.test:11434/api/chat');
    expect(JSON.parse(init.body)).toMatchObject({ model: 'm', stream: false, think: false });
  });

  it('flags a model that is down', async () => {
    fetchMock.mockResolvedValue({ ok: false, status: 503, json: async () => ({}) });
    expect(await ai.runAiCheck(input)).toMatchObject({ ok: false, unreachable: true, error: 'HTTP 503' });
  });

  it('treats an unreadable reply as a failure but not as down', async () => {
    fetchMock.mockResolvedValue({ ok: true, status: 200, json: async () => ({ message: { content: 'hmm' } }) });
    expect(await ai.runAiCheck(input)).toMatchObject({ ok: false, unreachable: false, error: expect.stringMatching(/^unreadable reply: hmm/) });
  });
});
