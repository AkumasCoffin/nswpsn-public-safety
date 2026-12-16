import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';

const sent: Array<{ nodeId: string; t: string; data: unknown; id?: string }> = [];
const online = new Set<string>();
let sendOk = true;

vi.mock('../../../src/services/nodes/hub.js', () => ({
  hub: {
    isOnline: (id: string) => online.has(id),
    sendToAgent: (nodeId: string, t: string, data?: unknown, id?: string) => {
      sent.push({ nodeId, t, data, id });
      return sendOk;
    },
  },
}));

import {
  notePollNodeState,
  notePollNodeOffline,
  pollNodesAvailable,
  requestPoll,
  resolvePoll,
  pollNodeFetchJson,
  _resetPollNodesForTests,
} from '../../../src/services/nodes/pollNodes.js';

const URL = 'https://opendata.adsb.fi/api/v3/lat/-33.9/lon/151.2/dist/250';

beforeEach(() => {
  _resetPollNodesForTests();
  sent.length = 0;
  online.clear();
  sendOk = true;
});
afterEach(() => {
  vi.useRealTimers();
});

describe('poll nodes', () => {
  it('lists only nodes that are switched on and connected, in a stable order', () => {
    notePollNodeState('b', true);
    notePollNodeState('a', true);
    notePollNodeState('c', false);
    notePollNodeState('d', true);
    online.add('a').add('b').add('c');
    expect(pollNodesAvailable()).toEqual(['a', 'b']);
  });

  it('sends a poll frame and resolves with the asked node’s answer', async () => {
    const p = requestPoll('a', URL, 8000);
    expect(sent).toHaveLength(1);
    expect(sent[0]).toMatchObject({ nodeId: 'a', t: 'poll', data: { url: URL, timeoutMs: 8000 } });
    resolvePoll('a', sent[0]!.id, { status: 200, body: '{"ac":[]}', fetchMs: 120 });
    await expect(p).resolves.toEqual({ status: 200, body: '{"ac":[]}', fetchMs: 120 });
  });

  it('ignores an answer from a node that was not asked', async () => {
    vi.useFakeTimers();
    const p = requestPoll('a', URL, 1000);
    resolvePoll('b', sent[0]!.id, { status: 200, body: '{"ac":[{"hex":"evil"}]}' });
    vi.advanceTimersByTime(1000 + 4000 + 1);
    const r = await p;
    expect(r.status).toBe(0);
    expect(r.error).toMatch(/no answer/);
  });

  it('fails waiting polls when the node disconnects', async () => {
    notePollNodeState('a', true);
    online.add('a');
    const p = requestPoll('a', URL, 8000);
    notePollNodeOffline('a');
    expect((await p).error).toMatch(/disconnected/);
    expect(pollNodesAvailable()).toEqual([]);
  });

  it('fails at once when the frame cannot be sent', async () => {
    sendOk = false;
    expect((await requestPoll('a', URL, 8000)).error).toMatch(/not connected/);
  });

  it('drops reply fields of the wrong type', async () => {
    const p = requestPoll('a', URL, 8000);
    resolvePoll('a', sent[0]!.id, { status: '200', body: 5, error: 'x'.repeat(1000), refused: 'yes' });
    const r = await p;
    expect(r.status).toBe(0);
    expect(r.body).toBeUndefined();
    expect(r.error).toHaveLength(300);
    expect(r.refused).toBeUndefined();
  });
});

describe('pollNodeFetchJson', () => {
  function answerNext(reply: unknown): void {
    queueMicrotask(() => resolvePoll('a', sent[sent.length - 1]!.id, reply));
  }

  it('parses the raw body on the server', async () => {
    answerNext({ status: 200, body: JSON.stringify({ now: Date.now(), ac: [{ hex: 'abc123' }] }) });
    const body = await pollNodeFetchJson<{ ac: unknown[] }>('a', URL, 8000);
    expect(body.ac).toHaveLength(1);
  });

  it('turns a 429 into an error carrying status and the reset wait', async () => {
    answerNext({ status: 429, rateLimitReset: '120' });
    await expect(pollNodeFetchJson('a', URL, 8000)).rejects.toMatchObject({ status: 429, retryAfterMs: 120_000 });
  });

  it('keeps a 403 as a status so the node gets paused like an IP would', async () => {
    answerNext({ status: 403 });
    await expect(pollNodeFetchJson('a', URL, 8000)).rejects.toMatchObject({ status: 403 });
  });

  it('rejects a body that is not JSON', async () => {
    answerNext({ status: 200, body: '<html>' });
    await expect(pollNodeFetchJson('a', URL, 8000)).rejects.toThrow(/not JSON/);
  });

  it('rejects an answer whose own clock is far from ours (seconds or ms)', async () => {
    answerNext({ status: 200, body: JSON.stringify({ now: Date.now() / 1000 - 120, ac: [] }) });
    await expect(pollNodeFetchJson('a', URL, 8000)).rejects.toThrow(/off our clock/);
    answerNext({ status: 200, body: JSON.stringify({ now: Date.now() + 120_000, ac: [] }) });
    await expect(pollNodeFetchJson('a', URL, 8000)).rejects.toThrow(/off our clock/);
  });

  it('reports a refusal by the agent as an error without a status', async () => {
    answerNext({ status: 0, refused: true, error: 'host not allowed' });
    const err = await pollNodeFetchJson('a', URL, 8000).catch((e: unknown) => e as Error & { status?: number });
    expect(err.message).toMatch(/refused: host not allowed/);
    expect(err.status).toBeUndefined();
  });
});
