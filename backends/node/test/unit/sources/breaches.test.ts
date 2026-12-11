/**
 * IronSights data breach tracker: the feed parser and the route's filter.
 * The fixture is three items copied in shape from the live feed (2026-12-12).
 */
import { describe, it, expect, vi } from 'vitest';

const { fetchText } = vi.hoisted(() => ({ fetchText: vi.fn() }));
vi.mock('../../../src/sources/shared/http.js', () => ({
  fetchText,
  fetchJson: vi.fn(),
  fetchRaw: vi.fn(),
  HttpError: class HttpError extends Error {},
}));

import { Hono } from 'hono';
import { breachArchiveItems, fetchBreaches, parseDescription, parseFeed } from '../../../src/sources/breaches.js';
import { breachesRouter } from '../../../src/api/breaches.js';
import { liveStore } from '../../../src/store/live.js';

const FEED = `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom">
<channel>
  <title>Australian Data Breach Tracker — IronSights</title>
  <link>https://ironsights.com.au/australian-data-breach-tracker</link>
  <lastBuildDate>Fri, 11 Dec 2026 22:40:20 GMT</lastBuildDate>
  <item>
    <title>Example Retail — Confirmed</title>
    <link>https://ironsights.com.au/resources/insights/example-what-to-do</link>
    <guid isPermaLink="false">breach:11111111-1111-1111-1111-111111111111</guid>
    <pubDate>Fri, 11 Dec 2026 00:00:00 GMT</pubDate>
    <description><![CDATA[Example Retail says customer names and emails were accessed.

Sector: Retail & consumer · Threat actor: Unknown · Type: Unauthorised access · Affected: About 10,000 customers · Source: ABC News; company statement]]></description>
    <category>Retail &amp; consumer</category>
    <category>confirmed</category>
  </item>
  <item>
    <title>Example Clinic — Claimed</title>
    <link>https://ironsights.com.au/australian-data-breach-tracker</link>
    <guid isPermaLink="false">breach:22222222-2222-2222-2222-222222222222</guid>
    <pubDate>Mon, 07 Dec 2026 00:00:00 GMT</pubDate>
    <description><![CDATA[A group lists the clinic on its leak site.

Sector: Healthcare · Threat actor: Some Group · Type: Data theft & extortion (leak-site listing) · Source: ransomware.live]]></description>
    <category>Healthcare</category>
    <category>claimed</category>
  </item>
  <item>
    <title>Example Grocer — Investigating</title>
    <link>https://ironsights.com.au/australian-data-breach-tracker</link>
    <guid isPermaLink="false">breach:33333333-3333-3333-3333-333333333333</guid>
    <pubDate>Wed, 09 Dec 2026 00:00:00 GMT</pubDate>
    <description><![CDATA[The grocer is looking into gift card transactions.

Sector: Retail & consumer · Type: Unauthorised gift card transactions · Source: ABC News]]></description>
    <category>Retail &amp; consumer</category>
    <category>investigating</category>
  </item>
</channel>
</rss>`;

describe('breaches.parseFeed', () => {
  it('reads each item, newest first, with its status and fields', () => {
    const snap = parseFeed(FEED, Date.UTC(2026, 11, 12));
    expect(snap.count).toBe(3);
    expect(snap.items.map((b) => b.organisation)).toEqual(['Example Retail', 'Example Grocer', 'Example Clinic']);
    expect(snap.status_counts).toEqual({ confirmed: 1, investigating: 1, claimed: 1 });
    expect(snap.feed_updated).toBe('2026-12-11T22:40:20.000Z');
    const [first] = snap.items;
    expect(first).toMatchObject({
      id: '11111111-1111-1111-1111-111111111111',
      status: 'confirmed',
      sector: 'Retail & consumer',
      threat_actor: 'Unknown',
      type: 'Unauthorised access',
      affected: 'About 10,000 customers',
      sources: 'ABC News; company statement',
      summary: 'Example Retail says customer names and emails were accessed.',
      link: 'https://ironsights.com.au/resources/insights/example-what-to-do',
      published: '2026-12-11T00:00:00.000Z',
    });
    // Threat actor and Affected are optional.
    expect(snap.items[1]).toMatchObject({ threat_actor: '', affected: '', status: 'investigating' });
  });

  it('refuses a document that is not RSS', () => {
    expect(() => parseFeed('<html><body>blocked</body></html>')).toThrow();
  });
});

describe('breaches.parseDescription', () => {
  it('keeps a description with no field line whole, as the summary', () => {
    expect(parseDescription('Just a paragraph.')).toEqual({ summary: 'Just a paragraph.', fields: {} });
  });
});

describe('breaches.fetchBreaches', () => {
  it('fetches the feed and parses it', async () => {
    fetchText.mockResolvedValueOnce(FEED);
    const snap = await fetchBreaches();
    expect(fetchText).toHaveBeenCalledWith('https://ironsights.com.au/australian-data-breach-tracker/feed.xml', expect.anything());
    expect(snap.count).toBe(3);
  });
});

describe('breaches.breachArchiveItems', () => {
  it('writes one row per breach, keyed by its id, titled by the organisation', () => {
    const rows = breachArchiveItems(parseFeed(FEED), 1_800_000_000, 'breach');
    expect(rows).toHaveLength(3);
    expect(rows[0]).toMatchObject({
      source: 'breach',
      source_id: '11111111-1111-1111-1111-111111111111',
      fetched_at: 1_800_000_000,
      category: 'confirmed',
      subcategory: 'Retail & consumer',
      lat: null,
      lng: null,
      data: { title: 'Example Retail', status: 'confirmed', affected: 'About 10,000 customers' },
    });
    expect(rows[0]?.source_timestamp_unix).toBe(Date.UTC(2026, 11, 11) / 1000);
  });
});

describe('GET /api/breaches', () => {
  it('?hours= keeps only recent listings and counts statuses within the window', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(Date.UTC(2026, 11, 10, 12));
    try {
      liveStore.set('data_breaches', parseFeed(FEED));
      const app = new Hono().route('/', breachesRouter);
      const all = await (await app.request('/api/breaches')).json();
      expect(all.count).toBe(3);
      const recent = await (await app.request('/api/breaches?hours=48')).json();
      // Cutoff 8 Dec 12:00 UTC: 11 Dec and 9 Dec are in, 7 Dec is not.
      expect(recent.items.map((b: { organisation: string }) => b.organisation)).toEqual(['Example Retail', 'Example Grocer']);
      expect(recent.status_counts).toEqual({ confirmed: 1, investigating: 1 });
      const claimed = await (await app.request('/api/breaches?status=claimed')).json();
      expect(claimed.count).toBe(1);
    } finally {
      liveStore.delete('data_breaches');
      vi.useRealTimers();
    }
  });
});
