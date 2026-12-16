/**
 * Migration runner.
 *
 * Reads `src/db/migrations/*.sql` in lexical order, runs each one
 * exactly once, records the filename in `schema_migrations`. Idempotent
 * on restart — already-applied files are skipped.
 *
 * Conventions:
 *   - Filenames: `NNN_short_name.sql` (e.g. `001_init.sql`). Numeric
 *     prefix gives total order; never rename or reorder once applied.
 *   - Each file is wrapped in a transaction unless it begins with the
 *     literal first line `-- noTransaction` (some DDL like CREATE INDEX
 *     CONCURRENTLY can't run inside a transaction block).
 *   - Migrations should be designed to be safe to re-run. We don't
 *     re-run them, but if someone manually clears schema_migrations and
 *     reapplies, things shouldn't break.
 *
 * Run with `npx tsx src/db/migrate.ts` or programmatically from the
 * server entrypoint before binding the port.
 */
import { readFile, readdir } from 'node:fs/promises';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { getPool } from './pool.js';
import { log } from '../lib/log.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const MIGRATIONS_DIR = join(__dirname, 'migrations');

async function ensureMigrationsTable(): Promise<void> {
  const pool = await getPool();
  if (!pool) throw new Error('DATABASE_URL not configured');
  await pool.query(`
    CREATE TABLE IF NOT EXISTS schema_migrations (
      filename TEXT PRIMARY KEY,
      applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
  `);
}

async function appliedSet(): Promise<Set<string>> {
  const pool = await getPool();
  if (!pool) throw new Error('DATABASE_URL not configured');
  const res = await pool.query<{ filename: string }>(
    'SELECT filename FROM schema_migrations',
  );
  return new Set(res.rows.map((r) => r.filename));
}

/**
 * How the last migration run ended, for /api/health. The server keeps
 * serving after a failure (a pm2 restart would only loop on the same SQL),
 * so this is what makes a half-migrated database visible from outside:
 * health answers 503 "degraded" and names the file. The error text itself
 * stays in the log — it can carry schema details the public need not see.
 */
export type MigrationState =
  | { ok: true }
  | { ok: false; failed: string | null; at: string };
let state: MigrationState = { ok: true };
export function migrationState(): MigrationState {
  return state;
}
export function _setMigrationStateForTests(s: MigrationState): void {
  state = s;
}

export async function runMigrations(): Promise<{
  applied: string[];
  skipped: string[];
}> {
  let current: string | null = null;
  try {
    const r = await runMigrationsInner((f) => {
      current = f;
    });
    state = { ok: true };
    return r;
  } catch (err) {
    state = { ok: false, failed: current, at: new Date().toISOString() };
    throw err;
  }
}

async function runMigrationsInner(onFile: (f: string) => void): Promise<{
  applied: string[];
  skipped: string[];
}> {
  const pool = await getPool();
  if (!pool) {
    log.warn('runMigrations: DATABASE_URL not set, skipping');
    return { applied: [], skipped: [] };
  }

  await ensureMigrationsTable();
  const already = await appliedSet();

  let files: string[];
  try {
    files = (await readdir(MIGRATIONS_DIR)).filter((f) => f.endsWith('.sql'));
  } catch (err) {
    log.error({ err, dir: MIGRATIONS_DIR }, 'migrations dir unreadable');
    throw err;
  }
  files.sort(); // lexical = numeric for NNN_*.sql

  const applied: string[] = [];
  const skipped: string[] = [];

  for (const f of files) {
    if (already.has(f)) {
      skipped.push(f);
      continue;
    }
    onFile(f);
    const sql = await readFile(join(MIGRATIONS_DIR, f), 'utf8');
    const noTx = /^\s*--\s*noTransaction/m.test(sql.split('\n')[0] ?? '');

    log.info({ file: f, noTx }, 'applying migration');
    const client = await pool.connect();
    try {
      // Migrations may build large indexes / scan multi-million-row
      // tables. The pool's default 30s statement_timeout from
      // db/pool.ts will kill them. Override here to "unlimited" so the
      // migration runner doesn't fight its own infrastructure.
      //
      // CRITICAL: this client comes from a pool and is reused. A plain
      // session-level `SET statement_timeout = 0` survives release() and
      // leaks an unlimited timeout onto the next borrower of the
      // connection. So:
      //   - tx path: `SET LOCAL` scopes the override to the BEGIN/COMMIT
      //     span and Postgres resets it automatically at COMMIT/ROLLBACK.
      //   - noTx path: there's no transaction to scope to, so set it
      //     session-level but `RESET` it in the finally before release.
      if (!noTx) {
        await client.query('BEGIN');
        await client.query('SET LOCAL statement_timeout = 0');
      } else {
        await client.query('SET statement_timeout = 0');
      }
      await client.query(sql);
      await client.query(
        'INSERT INTO schema_migrations (filename) VALUES ($1)',
        [f],
      );
      if (!noTx) await client.query('COMMIT');
      applied.push(f);
    } catch (err) {
      if (!noTx) {
        try {
          await client.query('ROLLBACK');
        } catch {
          /* ignore */
        }
      }
      log.error({ err, file: f }, 'migration failed');
      throw err;
    } finally {
      // For the noTx path the session-level SET above survives the
      // statement, so reset it before the client returns to the pool.
      // (The tx path's SET LOCAL is already gone via COMMIT/ROLLBACK,
      // but RESET is a harmless no-op there.)
      if (noTx) {
        try {
          await client.query('RESET statement_timeout');
        } catch {
          /* best-effort — the leak fix shouldn't mask the real error */
        }
      }
      client.release();
    }
  }

  log.info({ applied, skipped }, 'migrations complete');
  return { applied, skipped };
}

// Allow running directly: `npx tsx src/db/migrate.ts`
const isMain =
  import.meta.url === `file://${process.argv[1]?.replace(/\\/g, '/')}` ||
  process.argv[1]?.endsWith('migrate.ts') ||
  process.argv[1]?.endsWith('migrate.js');
if (isMain) {
  void runMigrations()
    .then(() => process.exit(0))
    .catch((err) => {
      log.fatal({ err }, 'migration runner failed');
      process.exit(1);
    });
}
