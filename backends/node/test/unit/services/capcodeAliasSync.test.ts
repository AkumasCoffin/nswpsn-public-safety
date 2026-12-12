/**
 * Which key the full Pagermon capcode sync sends. /api/capcodes needs a key
 * from Pagermon's auth.keys; the ingest key may stand in only for the same
 * Pagermon host, so it is never sent to another server.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { config } from '../../../src/config.js';
import { capcodeListApiKey, capcodeListUrl } from '../../../src/services/capcodeAliasSync.js';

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
