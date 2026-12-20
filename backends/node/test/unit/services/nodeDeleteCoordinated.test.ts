// The one delete both the staff and the owner route now use. The owner route
// used to drop the row outright, leaving the token on the machine and the raw
// message captures on disk; and a node marked for deletion kept working on a
// cached token until the row went.

import { describe, it, expect, vi, beforeEach } from 'vitest';

vi.mock('../../../src/lib/log.js', () => ({
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

let marked = true;
const queries: string[] = [];
vi.mock('../../../src/db/pool.js', () => ({
  getPool: async () => ({
    async query(sql: string) {
      queries.push(sql.replace(/\s+/g, ' ').trim());
      return { rowCount: marked ? 1 : 0, rows: [] };
    },
  }),
}));

const hubMock = {
  clearNode: vi.fn(),
  sendToAgent: vi.fn(() => false),
  forceDisconnectAgent: vi.fn(),
};
vi.mock('../../../src/services/nodes/hub.js', () => ({ hub: hubMock }));
const deleteNode = vi.fn(async () => true);
vi.mock('../../../src/services/nodes/registry.js', () => ({ deleteNode: (...a: unknown[]) => deleteNode(...(a as [])) }));
vi.mock('../../../src/services/nodeCallWindow.js', () => ({ liveCallWindow: { dropNode: vi.fn() } }));
vi.mock('../../../src/services/nodes/adsbNodeStore.js', () => ({ clearAdsbNodeState: vi.fn() }));
vi.mock('../../../src/sources/adsb.js', () => ({ _resetNodeClock: vi.fn() }));
const clearCache = vi.fn();
vi.mock('../../../src/services/auth/nodeToken.js', () => ({ _clearNodeTokenCache: () => clearCache() }));
const clearRawLogs = vi.fn(async () => 0);
vi.mock('../../../src/services/nodes/rawLogs.js', () => ({ clearRawLogs: (...a: unknown[]) => clearRawLogs(...(a as [])) }));

const { deleteNodeCoordinated, markNodeDeletePending } = await import(
  '../../../src/services/nodes/nodeDelete.js'
);

beforeEach(() => {
  vi.clearAllMocks();
  marked = true;
  queries.length = 0;
  hubMock.sendToAgent.mockReturnValue(false);
});

describe('deleteNodeCoordinated', () => {
  it('asks an online agent to wipe itself and waits for its ack', async () => {
    hubMock.sendToAgent.mockReturnValue(true);
    expect(await deleteNodeCoordinated('n1')).toBe('pending');
    expect(hubMock.sendToAgent).toHaveBeenCalledWith('n1', 'nodeDelete');
    expect(deleteNode).not.toHaveBeenCalled();
  });

  it('deletes an offline node at once, raw logs included', async () => {
    expect(await deleteNodeCoordinated('n1')).toBe('deleted');
    expect(deleteNode).toHaveBeenCalledWith('n1');
    expect(clearRawLogs).toHaveBeenCalledWith('n1');
  });

  it('answers not_found for a row that is not there', async () => {
    marked = false;
    expect(await deleteNodeCoordinated('n1')).toBe('not_found');
    expect(hubMock.sendToAgent).not.toHaveBeenCalled();
  });

  it('marking a node for deletion drops cached token resolves', async () => {
    await markNodeDeletePending('n1');
    expect(clearCache).toHaveBeenCalled();
  });
});
