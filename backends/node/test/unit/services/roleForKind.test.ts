/**
 * roleForKind is the one place that says which role a node kind needs, and
 * the create gate, node-token gate and WS revalidation sweep all ask it.
 * Since migration 155 every receiver kind is an RF node, and a poll node
 * (no radio) has its own role.
 */
import { describe, it, expect } from 'vitest';
import { roleForKind, FEEDER_ROLES } from '../../../src/services/nodes/registry.js';

describe('roleForKind', () => {
  it('maps every receiver kind to feeder:rf', () => {
    expect(roleForKind('radio')).toBe('feeder:rf');
    expect(roleForKind('pager')).toBe('feeder:rf');
    expect(roleForKind('adsb')).toBe('feeder:rf');
  });

  it('gives poll nodes their own role', () => {
    expect(roleForKind('poll')).toBe('feeder:poller');
  });

  it('lets either role into the feeder area', () => {
    expect([...FEEDER_ROLES].sort()).toEqual(['feeder:poller', 'feeder:rf']);
  });
});
