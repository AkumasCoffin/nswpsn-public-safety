import { describe, it, expect, beforeEach } from 'vitest';
import { allowHit, cleanKeywords, _resetAlertThrottles, _alertThrottleKeys } from '../../../src/api/alerts.js';

describe('cleanKeywords', () => {
  it('trims, de-duplicates by normalised form and keeps the first spelling', () => {
    const r = cleanKeywords(
      [
        { keyword: '  AFA ', exact: false },
        { keyword: 'a.f.a.', exact: true },
        { keyword: 'persons   trapped', exact: false },
      ],
      20,
    );
    expect(r).toEqual({
      keywords: [
        { keyword: 'AFA', exact: false },
        { keyword: 'persons trapped', exact: false },
      ],
    });
  });
  it('rejects words that are too short or too common', () => {
    expect(cleanKeywords([{ keyword: 'ab', exact: false }], 20)).toHaveProperty('error');
    expect(cleanKeywords([{ keyword: 'copy', exact: false }], 20)).toHaveProperty('error');
    // A phrase containing a common word is fine.
    expect(cleanKeywords([{ keyword: 'car fire', exact: false }], 20)).toHaveProperty('keywords');
  });
  it('allows two characters when one is a number (M5)', () => {
    expect(cleanKeywords([{ keyword: 'M5', exact: true }], 20)).toEqual({ keywords: [{ keyword: 'M5', exact: true }] });
  });
  it('enforces the maximum', () => {
    const many = Array.from({ length: 3 }, (_, i) => ({ keyword: `keyword${i}`, exact: false }));
    expect(cleanKeywords(many, 2)).toHaveProperty('error');
  });
});

describe('allowHit', () => {
  beforeEach(() => _resetAlertThrottles());
  it('allows max hits per window, then refuses until it slides', () => {
    expect(allowHit('k', 2, 1000, 0)).toBe(true);
    expect(allowHit('k', 2, 1000, 10)).toBe(true);
    expect(allowHit('k', 2, 1000, 20)).toBe(false);
    expect(allowHit('k', 2, 1000, 1500)).toBe(true);
  });
  it('forgets keys idle for over an hour (per-IP keys come from a public route)', () => {
    for (let i = 0; i < 100; i++) allowHit(`fleet-respond:10.0.0.${i}`, 60, 60_000, 1_000);
    expect(_alertThrottleKeys()).toBe(100);
    allowHit('later', 1, 60_000, 1_000 + 61 * 60_000);
    expect(_alertThrottleKeys()).toBe(1);
  });
});
