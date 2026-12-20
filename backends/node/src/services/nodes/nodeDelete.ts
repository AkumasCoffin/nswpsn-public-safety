// Coordinated node-delete protocol. Imported by the DELETE /api/nodes/:id
// handler, by the nodeDeleteAck WS handler, and by the sweeper. See
// migration 143_node_delete_pending.sql for the schema side and
// feeder-nodes/*/internal/protocol/protocol.go for the agent side.
//
// The flow:
//
//   1. Staff DELETEs a node.
//   2. Backend asks hub.sendToAgent(id, 'nodeDelete').
//      - If the agent is online and the send succeeds: mark delete_pending=
//        true + delete_pending_at=NOW() and return 202 Accepted. The row
//        stays until the agent acks (or the sweeper timeout fires).
//      - If the agent is offline (send returns false): fall through to the
//        immediate delete path — nothing to coordinate with.
//   3. On nodeDeleteAck: the agent has wiped its credentials, so we
//      finaliseNodeDelete() — same row-and-state cleanup the immediate
//      path would have done.
//   4. If step 3 never happens (process killed, network partition, stuck
//      WS), sweepStaleNodeDeletes() finalises after PENDING_TIMEOUT_MS.
//
// Finalisation is idempotent: a row that's already been deleted is a no-op,
// so the ack/sweeper race (both finalise the same row in the same tick) is
// safe.
import { log } from '../../lib/log.js';
import { hub } from './hub.js';
import { deleteNode } from './registry.js';
import { liveCallWindow } from '../nodeCallWindow.js';
import { clearAdsbNodeState } from './adsbNodeStore.js';
import { _resetNodeClock } from '../../sources/adsb.js';
import { _clearNodeTokenCache } from '../auth/nodeToken.js';
import { getPool } from '../../db/pool.js';
import { clearRawLogs } from './rawLogs.js';

/**
 * How long we wait for an agent to ack a nodeDelete before the sweeper
 * force-finalises the row. Long enough that an agent restarting through a
 * self-update still has time to reconnect and ack; short enough that staff
 * don't see "pending deletion" stuck forever on an agent that will never
 * come back. 10 minutes picks the gap.
 */
export const PENDING_TIMEOUT_MS = 10 * 60 * 1000;

/**
 * Tears down every piece of per-node state the DELETE handler cares about
 * and removes the row. Shared by the immediate (agent-offline) path, the
 * nodeDeleteAck handler, and the sweeper. Idempotent: deleteNode returns
 * false for an already-gone row, which we treat as "nothing to do".
 *
 * trigger is diagnostic only — logged so a grep on the fleet log can tell
 * an operator-driven immediate delete apart from an ack-driven finalise
 * from a sweeper timeout.
 */
export async function finaliseNodeDelete(
  id: string,
  trigger: 'immediate' | 'ack' | 'sweeper',
): Promise<boolean> {
  hub.clearNode(id);
  liveCallWindow.dropNode(id);
  clearAdsbNodeState(id);
  _resetNodeClock(id);
  const removed = await deleteNode(id);
  _clearNodeTokenCache();
  // Raw message captures live on disk, not in a row the delete cascades to:
  // up to 2 GB per radio node was left behind. Best effort; the row is gone.
  await clearRawLogs(id).catch((err) => log.warn({ err, id }, 'node delete: raw log cleanup failed'));
  log.info({ id, trigger, removed }, 'node delete finalised');
  return removed;
}

/**
 * Returns true iff this node is currently in the delete_pending state.
 * Used by the WS nodeDeleteAck handler to reject unsolicited acks — an
 * ack from an agent whose row was NEVER marked pending is either a
 * buggy build or a tampered one, and acting on it would delete a row
 * the operator never asked to remove.
 *
 * On DB unavailability we return false (ignore the ack) rather than true;
 * dropping a legitimate ack just means the sweeper finalises after the
 * timeout, which is fine. Treating it as true would mean acting on an
 * untrusted frame during an outage.
 */
export async function isNodeDeletePending(id: string): Promise<boolean> {
  const pool = await getPool();
  if (!pool) return false;
  const res = await pool.query<{ delete_pending: boolean }>(
    `SELECT delete_pending FROM nodes WHERE id = $1`,
    [id],
  );
  return res.rows[0]?.delete_pending === true;
}

/**
 * Marks a node as pending-delete without removing the row — used when the
 * agent is online and we've just sent it a nodeDelete. The row sticks
 * around (so the ack handler can still look up the id → kind → cleanup
 * needs) until the agent acks.
 *
 * Returns false if the row didn't exist. A pre-existing delete_pending=true
 * is just refreshed (timestamp updated) so a redelivered DELETE pushes the
 * timeout out instead of expiring early.
 */
export async function markNodeDeletePending(id: string): Promise<boolean> {
  const pool = await getPool();
  if (!pool) return false;
  const res = await pool.query(
    `UPDATE nodes
        SET delete_pending = true,
            delete_pending_at = NOW()
      WHERE id = $1`,
    [id],
  );
  // A cached resolve would keep accepting the token for up to its TTL; the
  // next request must see delete_pending and be refused.
  _clearNodeTokenCache();
  return (res.rowCount ?? 0) > 0;
}

export type CoordinatedDeleteResult = 'not_found' | 'pending' | 'deleted';

/**
 * The whole delete, for both the staff and the owner route: mark pending
 * (which is also the existence check), then tell an online agent to wipe its
 * credentials and wait for its ack; an offline node is finalised at once.
 * The owner route used to delete the row outright, so the token stayed on the
 * machine and the agent only stopped when a 401 made it self-disable.
 */
export async function deleteNodeCoordinated(id: string): Promise<CoordinatedDeleteResult> {
  const marked = await markNodeDeletePending(id);
  if (!marked) {
    // A stale hub entry for a row that is already gone: clean it up so the
    // next request for this id starts clean.
    hub.clearNode(id);
    return 'not_found';
  }
  if (hub.sendToAgent(id, 'nodeDelete')) {
    log.info({ id }, 'node delete sent to online agent; awaiting ack');
    return 'pending';
  }
  hub.forceDisconnectAgent(id);
  await finaliseNodeDelete(id, 'immediate');
  return 'deleted';
}

/**
 * Finalises any delete that's been pending longer than PENDING_TIMEOUT_MS.
 * Called periodically by the backend. The partial index on
 * (delete_pending_at) WHERE delete_pending keeps this cheap even on a big
 * nodes table — typically zero rows match.
 */
export async function sweepStaleNodeDeletes(): Promise<void> {
  const pool = await getPool();
  if (!pool) return;
  const cutoff = new Date(Date.now() - PENDING_TIMEOUT_MS);
  const res = await pool.query<{ id: string }>(
    `SELECT id FROM nodes
      WHERE delete_pending = true
        AND delete_pending_at IS NOT NULL
        AND delete_pending_at < $1`,
    [cutoff],
  );
  for (const row of res.rows) {
    try {
      await finaliseNodeDelete(row.id, 'sweeper');
    } catch (err) {
      log.error({ err, id: row.id }, 'sweeper finaliseNodeDelete failed');
    }
  }
}

// ── loop ────────────────────────────────────────────────────────────────

let sweepTimer: ReturnType<typeof setInterval> | null = null;

/**
 * How often sweepStaleNodeDeletes runs. 60s is a good balance: the query
 * is cheap (partial index + typically empty), and it means a stuck
 * delete waits at most PENDING_TIMEOUT_MS + 60s before cleanup.
 */
const SWEEP_INTERVAL_MS = 60 * 1000;

/** Start the pending-delete sweeper. Idempotent — safe to call twice. */
export function startNodeDeleteSweeper(): void {
  if (sweepTimer) return;
  // First sweep happens on the normal cadence, not immediately, so boot
  // doesn't race with the ensureNodeEventPartitions / migration path that
  // runs just before the sweeper is started.
  sweepTimer = setInterval(() => {
    void sweepStaleNodeDeletes().catch((err) => {
      log.error({ err }, 'sweepStaleNodeDeletes threw');
    });
  }, SWEEP_INTERVAL_MS);
  sweepTimer.unref?.();
}

export function stopNodeDeleteSweeper(): void {
  if (sweepTimer) {
    clearInterval(sweepTimer);
    sweepTimer = null;
  }
}
