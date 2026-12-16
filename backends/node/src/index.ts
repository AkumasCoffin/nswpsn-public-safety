/**
 * Entry point.
 *
 * Starts the HTTP server, wires up graceful shutdown for SIGTERM/SIGINT,
 * and logs a banner so it's obvious in pm2 logs that the Node backend
 * came up.
 */
import { setDefaultResultOrder } from 'node:dns';
import { Agent, setGlobalDispatcher } from 'undici';
// Prefer IPv4 DNS results. Node 17+ defaults to 'verbatim' (IPv6 first
// when the OS returns it), but several upstream sources are US-hosted
// (RainViewer, NASA FIRMS) and the IPv6 route from this AU host has
// been timing out at the SYN stage — every poll dies with ETIMEDOUT.
// Forcing IPv4 makes those endpoints reachable. Has no effect on
// IPv4-only or AU-local upstreams.
setDefaultResultOrder('ipv4first');
// setDefaultResultOrder only reorders dns.lookup() results — undici's fetch()
// connector does its OWN address handling and STILL probed the (dead) IPv6
// address first, hanging to ETIMEDOUT on every US-host poll (confirmed: curl -6
// to firms.modaps.eosdis.nasa.gov fails instantly, curl -4 returns in ~1.8s,
// yet undici fetch timed out). Force the global undici dispatcher to resolve
// IPv4-only so every outbound fetch (FIRMS, RainViewer, LLM, rdio alerts) skips
// the broken IPv6 path entirely. This host has no working IPv6 route at all, so
// there is no downside to pinning the family.
setGlobalDispatcher(new Agent({ connect: { family: 4 } }));

import { serve } from '@hono/node-server';
import { config } from './config.js';
import { log } from './lib/log.js';
import { startWhisperHealth, stopWhisperHealth } from './services/whisperRouter.js';
import { closePool } from './db/pool.js';
import { runMigrations } from './db/migrate.js';
import { createApp } from './server.js';
import type { Server } from 'node:http';
import { attachNodeWebSockets, closeNodeWebSockets } from './api/node-ws.js';
import { liveStore } from './store/live.js';
import { archiveWriter } from './store/archive.js';
import {
  startFilterCacheRefresh,
  stopFilterCacheRefresh,
} from './store/filterCache.js';
import { closeRdioPool, ensureUnitLabelsLoaded } from './services/rdio.js';
import {
  startRdioSummaryScheduler,
  stopRdioSummaryScheduler,
} from './services/llm.js';
import { ensureSessionTables } from './services/dashboardSession.js';
import { seedAgencyDataIfEmpty } from './services/agencyData.js';
import { seedGrnSitesIfEmpty } from './api/radio-public.js';
import { closeBotDbPool } from './services/botDb.js';
import { centralwatchBrowser } from './services/centralwatchBrowser.js';
import { essentialBrowser } from './services/essentialBrowser.js';
import { marinetrafficBrowser } from './services/marinetrafficBrowser.js';
import {
  startCentralwatchRefreshLoop,
  stopCentralwatchRefreshLoop,
} from './sources/centralwatch.js';
import {
  startCentralwatchImageBatchLoop,
  stopCentralwatchImageBatchLoop,
} from './services/centralwatchImageCache.js';
import { prewarmAll, startPolling, stopPolling } from './services/poller.js';
import {
  startStatsArchiver,
  stopStatsArchiver,
} from './services/statsArchiver.js';
import { ensurePerfIndexes } from './services/indexBuilder.js';
import { startCleanupLoop, stopCleanupLoop, ensureArchivePartitions } from './services/cleanup.js';
import { scheduleArchiveLatestBackfill } from './services/archiveLatestBackfill.js';
import { scheduleArchiveLatestDimsBackfill } from './services/archiveLatestDimsBackfill.js';
import { scheduleArchiveLatestRecompute } from './services/archiveLatestRecompute.js';
import {
  start as startActivityMode,
  stop as stopActivityMode,
} from './services/activityMode.js';
import { registerAllSources } from './sources/registerAll.js';
import { registerAllPowerSources } from './sources/registerPower.js';
import {
  startTranscriptAlertLoop,
  stopTranscriptAlertLoop,
} from './services/alerts/transcriptAlerts.js';
import {
  ensureNodeEventPartitions,
  startNodeEventsPruner,
  stopNodeEventsPruner,
} from './services/nodeEventsPruner.js';
import {
  startNodeHourlyRollup,
  stopNodeHourlyRollup,
} from './services/nodeHourlyRollup.js';
import {
  startVideoProcessor,
  stopVideoProcessor,
} from './services/videoProcessor.js';
import { startWirePurge } from './services/wirePurge.js';
import { startMemoryWatch, stopMemoryWatch } from './services/memoryWatch.js';
import { startNodeDeleteSweeper } from './services/nodes/nodeDelete.js';
import { startCapcodeAliasSync } from './services/capcodeAliasSync.js';
import {
  startAdsbDailyFlush,
  stopAdsbDailyFlush,
} from './services/nodes/adsbNodeStore.js';
import { stopAdsbTrackArchive } from './services/adsbTrackArchive.js';
import { stopNodeTrackArchive } from './services/nodes/nodeTrackArchive.js';
import { startAdsbGlobeHistory, stopAdsbGlobeHistory } from './services/adsbGlobeHistory.js';
import {
  startNodeUptimeFlush,
  stopNodeUptimeFlush,
} from './services/nodes/nodeUptime.js';
import {
  startApiKeyUsageFlush,
  stopApiKeyUsageFlush,
} from './services/auth/apiKeyUsage.js';

// Pre-flight: hydrate the live store, run migrations, register every
// source, and start the persist + flush + poll + activity-mode loops
// before binding the port. Each step is best-effort and logged — a
// missing DATABASE_URL or empty STATE_DIR shouldn't block startup.
async function preflight(): Promise<void> {
  try {
    await liveStore.hydrateFromDisk();
  } catch (err) {
    log.error({ err }, 'liveStore hydrate failed');
  }
  try {
    await runMigrations();
  } catch (err) {
    // Migration failure is more serious — log but still start the
    // server so /api/health stays observable. Subsequent boot will
    // retry; persistent failure shows up loudly in logs.
    // /api/health now answers 503 "degraded" naming the file (db/migrate.ts
    // migrationState), so a monitor sees it rather than only this log line.
    log.fatal({ err }, 'migration failed — serving DEGRADED; /api/health reports 503 until a clean boot');
  }

  // Register every source with the source registry. The poller walks
  // the registry; nothing happens until startPolling() fires.
  registerAllSources(); // rfs, bom, traffic, beach, weather, pager
  registerAllPowerSources(); // NSW's three distributors and the other states' nine

  liveStore.startPersistLoop();
  // Ensure this month's (and next month's) archive partitions exist
  // before the writer starts flushing — otherwise the first flush after
  // a month rollover fails with "no partition found for row" (23514).
  // Best-effort: the hourly cleanup loop also re-runs this.
  try {
    await ensureArchivePartitions();
  } catch (err) {
    log.error({ err }, 'boot: ensureArchivePartitions failed');
  }
  // Same for the radio detail table's day partitions (migration 135), before
  // the port binds and the node ingest routes take traffic. Never throws.
  await ensureNodeEventPartitions();
  archiveWriter.startFlushLoop();
  startActivityMode(); // sweeper for stale heartbeats; toggles polling cadence
  startFilterCacheRefresh(); // 5-min archive-backed facet refresh for /api/data/history/filters
  startStatsArchiver(); // 5-min snapshots into stats_snapshots for /api/stats/history
  startCleanupLoop(); // hourly partition-drop + stats-snapshot prune
  scheduleArchiveLatestBackfill(); // one-shot backfill of archive_*_latest sidecars (migration 017)
  scheduleArchiveLatestDimsBackfill(); // one-shot backfill of category/subcategory on sidecars (migration 021)
  scheduleArchiveLatestRecompute(); // one-shot recompute of latest_fetched_at to reflect actual change times
  startTranscriptAlertLoop(); // per-user transcript keyword alerts → ntfy (gated by TRANSCRIPT_ALERTS_ENABLED)
  startNodeEventsPruner(); // hourly 30-day prune of node_radio_events / node_pager_events
  startNodeHourlyRollup(); // hourly rebuild of node_radio_hourly* from the detail table
  startAdsbDailyFlush(); // 1-min flush of ADS-B per-node daily counters
  startAdsbGlobeHistory(); // daily gap-fill of aircraft history from adsb.lol's archive
  startNodeUptimeFlush(); // 1-min flush of per-node presence (all kinds)
  startApiKeyUsageFlush(); // 1-min flush of per-key request counts (api_key_usage_hourly)
  startWhisperHealth();   // probe the faster-whisper backends rdio transcribes through
  startVideoProcessor(); // ffmpeg pass over newly uploaded Wire videos
  startWirePurge(); // purges deleted Wire posts past their 5-day recovery window
  startMemoryWatch(); // heap gauge — see services/memoryWatch.ts (post-OOM telemetry)
  startNodeDeleteSweeper(); // 60s sweep for coordinated-delete timeouts (migration 143)
  startCapcodeAliasSync(); // full Pagermon capcode list -> pager_capcode_aliases, about daily (checked hourly; staff page can force)

  // Prewarm: fire every source's first poll in parallel and await with
  // a bounded timeout. Mirrors python's `prewarm_loop` initial pass —
  // without this, the first request after a restart can serve an empty
  // LiveStore for whatever interval the slowest source takes to fetch
  // for the first time. 30s cap means a hung upstream can't block boot
  // beyond that — its first tick keeps running in the background.
  try {
    await prewarmAll(30_000);
  } catch (err) {
    log.warn({ err }, 'prewarm failed (non-fatal — pollers will still arm)');
  }
  startPolling(); // walks the registry, schedules each source's setInterval

  // Background perf-index build. Runs on its own connection with
  // statement_timeout=0 so each CREATE INDEX can take as long as it
  // needs without blocking startup. Idempotent — re-runs are cheap
  // (pg_indexes lookup, then IF NOT EXISTS).
  setTimeout(() => void ensurePerfIndexes(), 5_000).unref?.();

  // Best-effort warm of the rdio unit-label CSV. Routes call
  // ensureUnitLabelsLoaded() lazily but doing it here means the first
  // /api/rdio/calls/:id request doesn't pay the disk read.
  try {
    await ensureUnitLabelsLoaded();
  } catch (err) {
    log.warn({ err }, 'rdio unit-labels preload failed (non-fatal)');
  }

  // Optional in-process hourly summary scheduler. Default OFF so a Node
  // restart on a host that already runs python's scheduler doesn't
  // double-spend Gemini quota. Flip NODE_RDIO_SCHEDULER=true once the
  // python scheduler thread is stopped.
  startRdioSummaryScheduler();

  // Dashboard session table hydration — best effort. The router calls
  // this lazily too, but doing it here means the first OAuth callback
  // doesn't pay the CREATE TABLE / row-load.
  try {
    await ensureSessionTables();
  } catch (err) {
    log.warn({ err }, 'dashboard session table hydrate failed (non-fatal)');
  }

  // One-time import of the agency reference tables (data/agencies-extended CSVs) into
  // Postgres. No-op once agency_extended is populated; the DB is authoritative
  // thereafter.
  try {
    await seedAgencyDataIfEmpty();
    await seedGrnSitesIfEmpty();
  } catch (err) {
    log.warn({ err }, 'agency data seed failed (non-fatal)');
  }

  // Centralwatch: kick the Playwright worker init off (non-blocking;
  // the loops below no-op until it reports ready) then start the
  // refresh + image batch loops. Honour CENTRALWATCH_DISABLED so a
  // deploy without chromium can still serve the last-good JSON via
  // /api/centralwatch/cameras.
  if (!config.CENTRALWATCH_DISABLED) {
    void centralwatchBrowser.init();
    startCentralwatchRefreshLoop();
    startCentralwatchImageBatchLoop();
  } else {
    log.info('centralwatch disabled (CENTRALWATCH_DISABLED=true)');
  }

  // MarineTraffic: separate Playwright tab parked on their AIS map page so
  // /api/marinetraffic/vessels can run JSON fetches with valid session
  // cookies. Honours MARINETRAFFIC_DISABLED=true for boxes without chromium.
  if (process.env['MARINETRAFFIC_DISABLED'] !== 'true') {
    void marinetrafficBrowser.init();
  } else {
    log.info('marinetraffic disabled (MARINETRAFFIC_DISABLED=true)');
  }
}

await preflight();
const app = createApp();

const server = serve(
  {
    fetch: app.fetch,
    port: config.PORT,
    hostname: '0.0.0.0',
  },
  (info) => {
    log.info(
      { port: info.port, mode: config.NODE_ENV },
      `nswpsn-api-node listening on :${info.port}`,
    );
  },
);

// Attach the node-agent + staff WebSocket endpoints to the underlying
// http.Server. serve() (no http2 option) returns a Node http.Server at
// runtime; its declared type is the ServerType union, so narrow it here.
const httpServer = server as Server;
attachNodeWebSockets(httpServer);

/**
 * How long in-flight HTTP requests get to finish before we stop waiting.
 *
 * pm2's kill-timeout is 30s and everything that matters — the ADS-B and
 * uptime counters, the LiveStore snapshot, the archive queue — is drained
 * AFTER this wait. So it has to be a wait we are certain ends.
 */
const SHUTDOWN_HTTP_GRACE_MS = 5_000;

// Drain in-flight requests, close DB pool, exit cleanly. PM2 sends
// SIGINT first (graceful) then SIGKILL after a timeout.
async function shutdown(signal: string) {
  log.info({ signal }, 'shutdown requested');
  try {
    // Pollers first. They must not enqueue more archive rows while we drain,
    // and this used to sit after the await below — which, in production,
    // never returned, so they kept polling until SIGKILL.
    stopPolling();
    // An upgraded WebSocket is an accepted connection, so server.close() waits
    // for it: with an agent always connected, the await never completed and
    // every drain below was skipped on every deploy. Close the sockets first,
    // then bound the wait so the drains fit inside pm2's kill-timeout no
    // matter what the remaining connections do.
    closeNodeWebSockets();
    await Promise.race([
      new Promise<void>((resolve) => server.close(() => resolve())),
      new Promise<void>((resolve) => {
        setTimeout(resolve, SHUTDOWN_HTTP_GRACE_MS).unref?.();
      }),
    ]);
    // Whatever was still holding a socket at that point does not get to hold
    // the port while the data below is written out.
    httpServer.closeAllConnections?.();
    // Stop the remaining background loops in dependency order: activity
    // sweeper, then drain the LiveStore + ArchiveWriter, then close the pool.
    stopActivityMode();
    stopFilterCacheRefresh();
    stopStatsArchiver();
    stopCleanupLoop();
    stopRdioSummaryScheduler();
    stopTranscriptAlertLoop();
    stopNodeEventsPruner();
    stopNodeHourlyRollup();
    // Awaited: writes out the partial minute of ADS-B counters rather than
    // discarding it on every restart.
    await stopAdsbDailyFlush();
    await stopNodeTrackArchive();
    // And the minute of aircraft positions in progress, so a deploy does not
    // leave a hole in the history map.
    await stopAdsbGlobeHistory();
    await stopAdsbTrackArchive();
    await stopNodeUptimeFlush();
    await stopApiKeyUsageFlush();
    stopWhisperHealth();
    stopVideoProcessor();
    stopMemoryWatch();
    // Centralwatch: stop the loops first so they don't enqueue more
    // browser jobs, then close the browser worker.
    stopCentralwatchRefreshLoop();
    stopCentralwatchImageBatchLoop();
    await centralwatchBrowser.shutdown();
    await marinetrafficBrowser.shutdown();
    await essentialBrowser.shutdown();
    await liveStore.stopAndFlush();
    await archiveWriter.stopAndFlush();
    await closePool();
    await closeRdioPool();
    await closeBotDbPool();
    log.info('shutdown complete');
    process.exit(0);
  } catch (err) {
    log.error({ err }, 'shutdown failed');
    process.exit(1);
  }
}

process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

// Surface unhandled errors instead of letting Node print a stack and
// silently leak the process. The pino logger gives us structured output
// that's easier to grep than a raw stack dump.
process.on('uncaughtException', (err) => {
  log.fatal({ err }, 'uncaughtException — exiting');
  process.exit(1);
});
process.on('unhandledRejection', (reason) => {
  log.fatal({ reason }, 'unhandledRejection — exiting');
  process.exit(1);
});
