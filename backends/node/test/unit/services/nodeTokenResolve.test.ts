// resolveNodeToken sits behind every public node route (agent socket, ingest,
// update manifest), so what it does with a token that is NOT good matters as
// much as what it does with one that is: each made-up token used to be one
// Postgres query, with nothing to stop anyone sending them as fast as they
// liked. These pin the guards that now come before the lookup.

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { createHash } from 'node:crypto';

interface Row {
  id: string;
  user_id: string;
  kind: string;
  enabled: boolean;
  feed_enabled: boolean;
  install_id: string | null;
  token_hash: string | null;
  token_prefix: string;
  delete_pending: boolean;
}
let rows: Row[] = [];
let queries = 0;

vi.mock('../../../src/db/pool.js', () => ({
  getPool: async () => ({
    async query(_sql: string, params: unknown[]) {
      queries += 1;
      const r = rows.find((x) => x.token_prefix === params[0]);
      return { rowCount: r ? 1 : 0, rows: r ? [{ ...r }] : [] };
    },
  }),
}));

vi.mock('../../../src/services/auth/roles.js', () => ({
  hasRole: vi.fn(async () => true),
}));

const { mintNodeToken, resolveNodeToken, _clearNodeTokenCache, _resetNodeAuthFailures } = await import(
  '../../../src/services/auth/nodeToken.js'
);

const sha = (s: string) => createHash('sha256').update(s).digest('hex');
const GOOD = 'npsn_' + 'a'.repeat(40);
/** A well-formed token whose prefix matches no node. */
const fake = (i: number) => 'npsn_' + i.toString(16).padStart(16, '0') + 'b'.repeat(24);

beforeEach(() => {
  _clearNodeTokenCache();
  _resetNodeAuthFailures();
  queries = 0;
  rows = [
    {
      id: 'node-1', user_id: 'u1', kind: 'radio', enabled: true, feed_enabled: true,
      install_id: 'm1', token_hash: sha(GOOD), token_prefix: GOOD.slice(0, 21),
      delete_pending: false,
    },
  ];
});

describe('resolveNodeToken guards', () => {
  it('accepts a real token', async () => {
    const r = await resolveNodeToken(GOOD, '1.2.3.4');
    expect(r.ok).toBe(true);
  });

  it('refuses a malformed token without a lookup', async () => {
    for (const t of ['npsn_', 'npsn_zz', 'npsn_' + 'A'.repeat(40), GOOD + 'x', 'nope']) {
      expect((await resolveNodeToken(t, '1.2.3.4')).ok).toBe(false);
    }
    expect(queries).toBe(0);
  });

  it('looks an unknown prefix up once, then answers from memory', async () => {
    const t = fake(1);
    expect(await resolveNodeToken(t)).toEqual({ ok: false, reason: 'unknown_node' });
    expect(await resolveNodeToken(t)).toEqual({ ok: false, reason: 'unknown_node' });
    expect(queries).toBe(1);
  });

  it('stops looking anything up for an address that keeps failing', async () => {
    for (let i = 0; i < 60; i += 1) await resolveNodeToken(fake(100 + i), '9.9.9.9');
    expect(queries).toBe(60);
    const r = await resolveNodeToken(fake(999), '9.9.9.9');
    // Retryable, so a real node on the same address keeps its queue.
    expect(r).toEqual({ ok: false, reason: 'unavailable' });
    expect(queries).toBe(60);
    // Another address is unaffected.
    await resolveNodeToken(fake(1000), '8.8.8.8');
    expect(queries).toBe(61);
  });

  it('still accepts a cached real token from a blocked address', async () => {
    expect((await resolveNodeToken(GOOD, '9.9.9.9')).ok).toBe(true); // now cached
    for (let i = 0; i < 61; i += 1) await resolveNodeToken(fake(200 + i), '9.9.9.9');
    expect((await resolveNodeToken(GOOD, '9.9.9.9')).ok).toBe(true);
  });

  it('keeps a working node going from a blocked address after its cache entry expires', async () => {
    vi.useFakeTimers();
    try {
      await resolveNodeToken(GOOD, '9.9.9.9');
      for (let i = 0; i < 61; i += 1) await resolveNodeToken(fake(300 + i), '9.9.9.9');
      vi.advanceTimersByTime(16_000);
      expect((await resolveNodeToken(GOOD, '9.9.9.9')).ok).toBe(true);
      _clearNodeTokenCache(); // any node being minted, rotated or deleted
      expect((await resolveNodeToken(GOOD, '9.9.9.9')).ok).toBe(true);
      // Once refused it is a stranger again.
      rows[0]!.token_hash = sha('rotated');
      _clearNodeTokenCache();
      expect(await resolveNodeToken(GOOD, '9.9.9.9')).toEqual({ ok: false, reason: 'invalid_token' });
      expect(await resolveNodeToken(GOOD, '9.9.9.9')).toEqual({ ok: false, reason: 'unavailable' });
    } finally {
      vi.useRealTimers();
    }
  });

  it('lets a token minted here through from a blocked address', async () => {
    for (let i = 0; i < 61; i += 1) await resolveNodeToken(fake(400 + i), '9.9.9.9');
    const t = mintNodeToken();
    rows[0]!.token_hash = t.tokenHash;
    rows[0]!.token_prefix = t.tokenPrefix;
    expect((await resolveNodeToken(t.token, '9.9.9.9')).ok).toBe(true);
  });

  it('treats a node that is being deleted as gone', async () => {
    rows[0]!.delete_pending = true;
    expect(await resolveNodeToken(GOOD)).toEqual({ ok: false, reason: 'unknown_node' });
  });
});
