/**
 * Which key the full Pagermon capcode sync sends. /api/capcodes needs a key
 * from Pagermon's auth.keys; the ingest key may stand in only for the same
 * Pagermon host, so it is never sent to another server.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { config } from '../../../src/config.js';
import {
  capcodeListApiKey,
  capcodeListUrl,
  capcodeSyncDue,
  CAPCODE_SYNC_MAX_AGE_MS,
} from '../../../src/services/capcodeAliasSync.js';

const cfg = config as Record<string, unknown>;
const KEYS = ['PAGERMON_URL', 'PAGERMON_API_KEY', 'PAGERMON_INGEST_URL', 'PAGERMON_INGEST_API_KEY'] as const;
const saved = Object.fromEntries(KEYS.map((k) => [k, cfg[k]]));

function set(v: Partial<Record<(typeof KEYS)[number], string | undefined>>): void {
  for (const k of KEYS) cfg[k] = v[k];
}

afterEach(() => {
  for (const k of KEYS) cfg[k] = saved[k];
});

describe('capcodeListApiKey', () => {
  it('prefers PAGERMON_API_KEY', () => {
    set({
      PAGERMON_URL: 'http://pm.local:3000/api/messages',
      PAGERMON_API_KEY: 'read-key',
      PAGERMON_INGEST_URL: 'http://pm.local:3000/api/messages',
      PAGERMON_INGEST_API_KEY: 'ingest-key',
    });
    expect(capcodeListApiKey()).toBe('read-key');
  });

  it('falls back to the ingest key for the same Pagermon host', () => {
    set({
      PAGERMON_URL: 'https://PM.local/api/messages',
      PAGERMON_INGEST_URL: 'http://pm.local:3000/api/messages',
      PAGERMON_INGEST_API_KEY: 'ingest-key',
    });
    expect(capcodeListApiKey()).toBe('ingest-key');
  });

  it('never sends the ingest key to another host', () => {
    set({
      PAGERMON_URL: 'https://other.example/api/messages',
      PAGERMON_INGEST_URL: 'http://pm.local:3000/api/messages',
      PAGERMON_INGEST_API_KEY: 'ingest-key',
    });
    expect(capcodeListApiKey()).toBe('');
  });

  it('is empty with no keys or unparsable URLs', () => {
    set({ PAGERMON_URL: 'http://pm.local/api/messages' });
    expect(capcodeListApiKey()).toBe('');
    set({ PAGERMON_URL: 'not a url', PAGERMON_INGEST_URL: 'x', PAGERMON_INGEST_API_KEY: 'k' });
    expect(capcodeListApiKey()).toBe('');
  });
});

describe('capcodeListUrl', () => {
  it('rewrites the messages URL to /api/capcodes without a query', () => {
    set({ PAGERMON_URL: 'http://pm.local:3000/api/messages?limit=5' });
    expect(capcodeListUrl()).toBe('http://pm.local:3000/api/capcodes');
  });
});

describe('normaliseAgency (Pagermon capcode agencies)', () => {
  it('maps the names Pagermon uses to the feed codes', async () => {
    const { normaliseAgency } = await import('../../../src/lib/pagerAgency.js');
    expect(normaliseAgency('RFS')).toBe('NSWRFS');
    expect(normaliseAgency('FRNSW')).toBe('FRNSW');
    expect(normaliseAgency('SES')).toBe('SES');
    expect(normaliseAgency('Volunteer Rescue Association')).toBe('VRA');
    expect(normaliseAgency('Faulconbridge Brigade')).toBe('Faulconbridge Brigade');
  });
});

describe('capcodeSyncDue (about once a day)', () => {
  const now = Date.parse('2026-12-12T12:00:00Z');
  const at = (msAgo: number) => new Date(now - msAgo).toISOString();
  const base = { fetched: 1418, written: 0, trigger: 'scheduled' as const };

  it('runs when nothing has been recorded', () => {
    expect(capcodeSyncDue(null, now)).toBe(true);
  });
  it('waits a day after a successful sync', () => {
    expect(capcodeSyncDue({ ...base, ok: true, at: at(23 * 3600_000) }, now)).toBe(false);
    expect(capcodeSyncDue({ ...base, ok: true, at: at(CAPCODE_SYNC_MAX_AGE_MS) }, now)).toBe(true);
  });
  it('retries an hour after a failure', () => {
    expect(capcodeSyncDue({ ...base, ok: false, at: at(30 * 60_000) }, now)).toBe(false);
    expect(capcodeSyncDue({ ...base, ok: false, at: at(61 * 60_000) }, now)).toBe(true);
  });
  it('runs when the recorded time is unreadable', () => {
    expect(capcodeSyncDue({ ...base, ok: true, at: 'garbage' }, now)).toBe(true);
  });
});
