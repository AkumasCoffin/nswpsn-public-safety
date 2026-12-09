-- Two-phase node delete, so a connected agent can be told its row is being
-- removed and shut itself down cleanly instead of being surprised by 401s on
-- its next reconnect. See api/nodes.ts (DELETE handler) + api/node-ws.ts +
-- services/nodes/hub.ts: a staff DELETE on an online node now sets these two
-- columns and pushes a `nodeDelete` WS message; the agent wipes its token,
-- sends `nodeDeleteAck`, and exits; the backend only then performs the real
-- row delete. If the agent is offline the DELETE is still immediate (nothing
-- to coordinate with). A background sweeper force-finalises any pending
-- deletion whose agent never acked within the timeout, falling back to
-- today's behaviour.

ALTER TABLE nodes
  ADD COLUMN IF NOT EXISTS delete_pending      BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS delete_pending_at   TIMESTAMPTZ;

-- Partial index so the sweeper's "find pending deletions ready to force-finalise"
-- query stays cheap even as the table grows. Only indexes rows that are actually
-- pending — typically zero to a handful at any one time.
CREATE INDEX IF NOT EXISTS nodes_delete_pending_idx
  ON nodes (delete_pending_at)
  WHERE delete_pending = true;
