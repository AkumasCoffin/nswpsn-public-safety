"""
Database module for storing alert and pager configurations.
Uses PostgreSQL when BOT_DATABASE_URL is set, otherwise SQLite.
"""

import os
import re
import json
import hmac
import hashlib
import logging
import threading
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta, timezone
import alert_catalog

# Defensive: load .env here too so this module can be imported standalone
# (e.g. from migrate_sqlite_to_postgres.py or the Python REPL) and still
# pick up BOT_DATABASE_URL without relying on the caller having loaded it
# first. In the bot.py path this is a no-op since .env is already loaded.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

logger = logging.getLogger('nswpsn-bot.database')

# PostgreSQL connection URL (takes precedence over SQLite)
BOT_DATABASE_URL = os.getenv('BOT_DATABASE_URL')
# SQLite fallback - path to local file
DEFAULT_DB_PATH = os.path.join(os.path.dirname(__file__), 'bot_config.db')
DB_PATH = os.getenv('BOT_DB_PATH', DEFAULT_DB_PATH)

USE_POSTGRES = bool(BOT_DATABASE_URL)
if USE_POSTGRES:
    import psycopg2
    from psycopg2 import pool as pg_pool
    from psycopg2.extras import RealDictCursor, Json
else:
    import sqlite3

# Max pooled Postgres connections for the bot. The bot offloads sync DB calls
# to a thread pool (run_in_executor), so this must be thread-safe; keep it
# small — the bot's query rate is low and a tight cap protects the DB's
# connection limit. Tunable via env.
BOT_DB_POOL_MAX = max(2, int(os.getenv('BOT_DB_POOL_MAX', '12')))
_pool_lock = threading.Lock()


# =====================================================================
# BOT-ACTION HMAC SIGNING (cross-language parity with the Node backend)
# =====================================================================
# The web dashboard enqueues rows into pending_bot_actions that this bot
# later drains and executes with NO further authentication. To reject
# rows that didn't come from the backend, the backend HMAC-signs each row
# with a shared secret (BOT_ACTION_SIGNING_SECRET) and the bot verifies.
#
# The canonical string + HMAC below MUST stay byte-for-byte identical to
# the Node implementation in
# backends/node/src/services/botActionSign.ts (canonicalBotAction /
# signBotAction) or verification silently fails:
#
#   canonical = action + "\n" + requested_by + "\n" + _stable_json(params)
#   signature = hex( HMAC-SHA256(secret_utf8, canonical_utf8) )
#
# _stable_json sorts object keys so the canonical form round-trips through
# Postgres JSONB (which reorders keys). All params values here are
# strings / arrays-of-strings / arrays-of-objects-of-strings — no floats —
# so there is no number-formatting drift between the languages.

def _seen_before(stamp: Any, cutoff: datetime) -> bool:
    """Whether a stored seen_alerts timestamp is older than `cutoff`.

    Values are ISO strings, written in UTC by mark_*_seen; older rows came
    from a column default with no offset. A value that will not parse counts
    as old, so it is refreshed rather than left to expire under an item that
    is still in its feed.
    """
    if isinstance(stamp, datetime):
        t = stamp
    else:
        try:
            t = datetime.fromisoformat(str(stamp))
        except (TypeError, ValueError):
            return True
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return t < cutoff


def _stable_json(value: Any) -> str:
    """Deterministic serializer matching JS stableJson in botActionSign.ts.

    - None       -> "null"
    - bool       -> "true"/"false"  (checked BEFORE int, since bool is an int)
    - int/float  -> JSON number form (none expected here, but handled)
    - str        -> json.dumps(s, ensure_ascii=False)  (JSON-quoted)
    - list       -> "[" + items joined by "," + "]"
    - dict       -> "{" + sorted "key":value pairs joined by "," + "}"
    """
    if value is None:
        return 'null'
    # bool is a subclass of int — must be checked first.
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, (int, float)):
        return json.dumps(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (list, tuple)):
        return '[' + ','.join(_stable_json(v) for v in value) + ']'
    if isinstance(value, dict):
        keys = sorted(value.keys())
        return (
            '{'
            + ','.join(
                json.dumps(k, ensure_ascii=False) + ':' + _stable_json(value[k])
                for k in keys
            )
            + '}'
        )
    # Unexpected type — serialise as null so the signature stays deterministic.
    return 'null'


def canonical_bot_action(action: str, requested_by: str, params: Any) -> str:
    """Build the canonical signing string for a bot-action row."""
    return f"{action}\n{requested_by}\n{_stable_json(params)}"


def sign_bot_action(secret: str, action: str, requested_by: str, params: Any) -> str:
    """Compute the hex HMAC-SHA256 signature for a bot-action row."""
    canonical = canonical_bot_action(action, requested_by, params)
    return hmac.new(
        secret.encode('utf-8'), canonical.encode('utf-8'), hashlib.sha256
    ).hexdigest()


# A signature is a hex SHA-256 digest and nothing else. hmac.compare_digest
# raises TypeError on a str holding any non-ASCII character, and that TypeError
# would come out of the drain loop — which discord.ext.tasks does not retry —
# so one row with a stray non-ASCII sig would stop every admin action draining
# until a restart, then do it again on the next pass. Shape is checked first,
# and a wrong shape is a rejection rather than an exception.
_SIG_RE = re.compile(r'^[0-9a-fA-F]{64}$')


def verify_bot_action_sig(
    secret: str,
    action: str,
    requested_by: str,
    params: Any,
    sig: Optional[str],
) -> bool:
    """Constant-time verify a bot-action row's signature.

    Returns False when sig is missing/None, is not a 64-char hex digest, or
    does not match — the caller must refuse to execute the action in that
    case.
    """
    if not sig or not isinstance(sig, str) or not _SIG_RE.match(sig):
        return False
    expected = sign_bot_action(secret, action, requested_by, params)
    return hmac.compare_digest(expected, sig)


class _PooledConnection:
    """Thin proxy over a pooled psycopg2 connection.

    Everything delegates to the underlying connection EXCEPT:
      - close() returns the connection to the pool (putconn) instead of
        physically closing it, after a rollback to clear any open/aborted
        transaction so the next borrower gets a clean session; and
      - __del__ returns it as a safety net if a code path forgot to close
        (or raised before reaching close()).

    This makes every existing `conn = self._connect(); ...; conn.close()`
    call site pooled AND leak-proof with no other changes: a query error can
    no longer strand a connection, and we stop reconnecting per query.
    """
    __slots__ = ('_raw', '_pool', '_returned')

    def __init__(self, raw, pool):
        object.__setattr__(self, '_raw', raw)
        object.__setattr__(self, '_pool', pool)
        object.__setattr__(self, '_returned', False)

    def close(self):
        if self._returned:
            return
        object.__setattr__(self, '_returned', True)
        raw = self._raw
        try:
            if not raw.closed:
                raw.rollback()
        except Exception:
            pass
        try:
            self._pool.putconn(raw)
        except Exception:
            try:
                raw.close()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, '_raw'), name)

    def __setattr__(self, name, value):
        setattr(object.__getattribute__(self, '_raw'), name, value)


# Allow-list pattern for alert_type values that are string-formatted into
# jsonb_set path literals. Rejects anything outside [a-z0-9_] defensively —
# alert_type values in this codebase are lowercase snake_case identifiers.
_ALERT_TYPE_RE = re.compile(r'^[a-z0-9_]+$')


def _validate_alert_type_key(alert_type: str) -> str:
    if not isinstance(alert_type, str) or not _ALERT_TYPE_RE.match(alert_type):
        raise ValueError(f"invalid alert_type for jsonb key: {alert_type!r}")
    return alert_type


class Database:
    def __init__(self, db_path: str = None):
        self.db_path = db_path or DB_PATH
        self._pool = None
        # Last (alert_type, preset ids) reported as unscoped, so the notice in
        # get_presets_for_alert_type is logged on change rather than every
        # poll cycle.
        self._scoped_only_notice = None

    def _get_pool(self):
        """Lazily create the thread-safe Postgres connection pool. Lazy so the
        bot still starts if the DB is briefly unreachable at boot — the pool is
        built on first actual use. connect_timeout bounds a stalled connect so
        a sick DB surfaces an error instead of hanging the worker thread."""
        if self._pool is not None:
            return self._pool
        with _pool_lock:
            if self._pool is None:
                self._pool = pg_pool.ThreadedConnectionPool(
                    1, BOT_DB_POOL_MAX,
                    dsn=BOT_DATABASE_URL,
                    cursor_factory=RealDictCursor,
                    connect_timeout=10,
                )
        return self._pool

    def _connect(self):
        """Borrow a pooled connection (Postgres) or open a SQLite connection.

        Postgres connections come from a shared pool and are wrapped so
        `conn.close()` returns them to the pool — see _PooledConnection. This
        keeps the existing call sites unchanged while eliminating per-query
        reconnect churn and connection leaks on query errors."""
        if USE_POSTGRES:
            pool = self._get_pool()
            return _PooledConnection(pool.getconn(), pool)
        else:
            # timeout = how long sqlite3 will poll while the DB is locked.
            # Under load the event-loop thread and the queue-processor thread
            # both hit the DB; without a timeout readers raise "database is
            # locked" as soon as a writer holds it.
            conn = sqlite3.connect(self.db_path, timeout=30)
            conn.row_factory = sqlite3.Row
            # WAL lets readers and a single writer work concurrently — this is
            # the actual fix for the "database is locked" errors we were seeing
            # when poll_alerts fires while process_message_queue is committing
            # an incident_messages row. Pragma is persistent once set, so this
            # is effectively a no-op after the first connection.
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('PRAGMA synchronous=NORMAL')
            conn.execute('PRAGMA busy_timeout=30000')
            return conn
    
    def init_db(self):
        """Initialize the database tables"""
        conn = self._connect()
        try:
            c = conn.cursor()
        
            if USE_POSTGRES:
                # PostgreSQL DDL — alert_configs / pager_configs were dropped in
                # Phase 3 (everything lives in alert_presets now).
                c.execute('''
                    CREATE TABLE IF NOT EXISTS seen_alerts (
                        id SERIAL PRIMARY KEY,
                        alert_type TEXT NOT NULL,
                        alert_id TEXT NOT NULL,
                        first_seen TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD"T"HH24:MI:SS')),
                        UNIQUE(alert_type, alert_id)
                    )
                ''')
                c.execute('''
                    CREATE TABLE IF NOT EXISTS seen_pager (
                        id SERIAL PRIMARY KEY,
                        message_hash TEXT NOT NULL UNIQUE,
                        first_seen TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD"T"HH24:MI:SS'))
                    )
                ''')
                c.execute('''
                    CREATE TABLE IF NOT EXISTS incident_messages (
                        id SERIAL PRIMARY KEY,
                        incident_guid TEXT NOT NULL,
                        channel_id BIGINT NOT NULL,
                        message_url TEXT NOT NULL,
                        -- The snowflake, so an update can REPLY to this
                        -- message. Derivable from the last path segment of
                        -- message_url, but parsing a URL on the send path to
                        -- recover something we were handed is not worth it.
                        -- Nullable: rows written before this column existed
                        -- have no id, and are treated as un-replyable.
                        message_id BIGINT,
                        status TEXT,
                        created_at TEXT DEFAULT (to_char(now(), 'YYYY-MM-DD"T"HH24:MI:SS')),
                        UNIQUE(incident_guid, channel_id, status)
                    )
                ''')

                # ------------------------------------------------------------------
                # Phase 1: alert_presets + mute-state tables (Postgres only — uses
                # TEXT[], BIGINT[], JSONB, GIN, TIMESTAMPTZ). Mirrors schema_presets.sql.
                # ------------------------------------------------------------------
                c.execute('''
                    CREATE TABLE IF NOT EXISTS alert_presets (
                        id               SERIAL PRIMARY KEY,
                        guild_id         BIGINT NOT NULL,
                        channel_id       BIGINT NOT NULL,
                        name             TEXT NOT NULL,
                        alert_types      TEXT[] NOT NULL DEFAULT '{}',
                        pager_enabled    BOOLEAN NOT NULL DEFAULT FALSE,
                        pager_capcodes   TEXT,
                        role_ids         BIGINT[] NOT NULL DEFAULT '{}',
                        enabled          BOOLEAN NOT NULL DEFAULT TRUE,
                        enabled_ping     BOOLEAN NOT NULL DEFAULT TRUE,
                        type_overrides   JSONB NOT NULL DEFAULT '{}'::jsonb,
                        filters          JSONB NOT NULL DEFAULT '{}'::jsonb,
                        created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
                        updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
                        UNIQUE (guild_id, channel_id, name),
                        CHECK (coalesce(array_length(alert_types, 1), 0) > 0 OR pager_enabled = TRUE)
                    )
                ''')
                c.execute('CREATE INDEX IF NOT EXISTS idx_alert_presets_guild       ON alert_presets(guild_id)')
                c.execute('CREATE INDEX IF NOT EXISTS idx_alert_presets_channel     ON alert_presets(guild_id, channel_id)')
                c.execute('CREATE INDEX IF NOT EXISTS idx_alert_presets_alert_types ON alert_presets USING GIN(alert_types)')

                c.execute('''
                    CREATE TABLE IF NOT EXISTS channel_mute_state (
                        guild_id     BIGINT NOT NULL,
                        channel_id   BIGINT NOT NULL,
                        enabled      BOOLEAN NOT NULL DEFAULT TRUE,
                        enabled_ping BOOLEAN NOT NULL DEFAULT TRUE,
                        updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
                        PRIMARY KEY (guild_id, channel_id)
                    )
                ''')
                c.execute('''
                    CREATE TABLE IF NOT EXISTS guild_mute_state (
                        guild_id     BIGINT PRIMARY KEY,
                        enabled      BOOLEAN NOT NULL DEFAULT TRUE,
                        enabled_ping BOOLEAN NOT NULL DEFAULT TRUE,
                        updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                ''')

                c.execute('''
                    CREATE OR REPLACE FUNCTION trg_touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN NEW.updated_at = now(); RETURN NEW; END;
                    $$
                ''')
                c.execute('DROP TRIGGER IF EXISTS alert_presets_touch_updated ON alert_presets')
                c.execute('DROP TRIGGER IF EXISTS channel_mute_touch_updated  ON channel_mute_state')
                c.execute('DROP TRIGGER IF EXISTS guild_mute_touch_updated    ON guild_mute_state')
                c.execute('''
                    CREATE TRIGGER alert_presets_touch_updated BEFORE UPDATE ON alert_presets
                        FOR EACH ROW EXECUTE FUNCTION trg_touch_updated_at()
                ''')
                c.execute('''
                    CREATE TRIGGER channel_mute_touch_updated BEFORE UPDATE ON channel_mute_state
                        FOR EACH ROW EXECUTE FUNCTION trg_touch_updated_at()
                ''')
                c.execute('''
                    CREATE TRIGGER guild_mute_touch_updated BEFORE UPDATE ON guild_mute_state
                        FOR EACH ROW EXECUTE FUNCTION trg_touch_updated_at()
                ''')
                c.execute('''
                    CREATE TABLE IF NOT EXISTS preset_fire_log (
                        id         BIGSERIAL PRIMARY KEY,
                        preset_id  INTEGER NOT NULL REFERENCES alert_presets(id) ON DELETE CASCADE,
                        alert_type TEXT NOT NULL,
                        fired_at   TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                ''')
                c.execute('CREATE INDEX IF NOT EXISTS idx_pfl_preset_fired_at ON preset_fire_log(preset_id, fired_at DESC)')
                c.execute('CREATE INDEX IF NOT EXISTS idx_pfl_fired_at ON preset_fire_log(fired_at)')

                # Admin-triggered actions from the dashboard (/sync, /test, /cleanup).
                c.execute('''
                    CREATE TABLE IF NOT EXISTS pending_bot_actions (
                        id            BIGSERIAL PRIMARY KEY,
                        action        TEXT NOT NULL,
                        params        JSONB NOT NULL DEFAULT '{}'::jsonb,
                        status        TEXT NOT NULL DEFAULT 'pending',
                        requested_by  TEXT,
                        requested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                        claimed_at    TIMESTAMPTZ,
                        completed_at  TIMESTAMPTZ,
                        result        JSONB,
                        error         TEXT,
                        sig           TEXT
                    )
                ''')
                c.execute('CREATE INDEX IF NOT EXISTS idx_pending_bot_actions_status ON pending_bot_actions(status, requested_at)')

                # Staff moderation notifications: remembers which message was
                # posted for which item, so approving/rejecting later EDITS
                # that message instead of adding a second one. Keyed on
                # (kind, ref) because refs are only unique within a kind.
                c.execute('''
                    CREATE TABLE IF NOT EXISTS staff_notify_messages (
                        kind       TEXT NOT NULL,
                        ref        TEXT NOT NULL,
                        channel_id BIGINT NOT NULL,
                        message_id BIGINT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        PRIMARY KEY (kind, ref)
                    )
                ''')

                # Bug reports and suggestions. Per kind, the INTAKE channel
                # (messages posted there are filed as reports; the bot keeps
                # a how-to there, notice_message_id) and the public BOARD
                # channel (every report is posted there with its status).
                # Both are chosen on the staff page and pushed here by the
                # feedback_channels action — the bot never reads the
                # backend's settings.
                c.execute('''
                    CREATE TABLE IF NOT EXISTS feedback_channels (
                        kind              TEXT PRIMARY KEY,
                        guild_id          BIGINT,
                        intake_channel_id BIGINT,
                        notice_message_id BIGINT,
                        board_channel_id  BIGINT,
                        updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                ''')
                # Which board message is which report, so a status change
                # replies to and edits the right post. Keyed on the backend's
                # feedback id.
                c.execute('''
                    CREATE TABLE IF NOT EXISTS feedback_board_posts (
                        feedback_id INTEGER PRIMARY KEY,
                        kind        TEXT NOT NULL,
                        channel_id  BIGINT NOT NULL,
                        message_id  BIGINT NOT NULL,
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                ''')
                # The bot's own replies under a board post (status changes),
                # so removing a report takes them down with the post.
                c.execute('''
                    CREATE TABLE IF NOT EXISTS feedback_board_replies (
                        message_id  BIGINT PRIMARY KEY,
                        feedback_id INTEGER NOT NULL,
                        channel_id  BIGINT NOT NULL,
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                ''')
                c.execute('CREATE INDEX IF NOT EXISTS idx_feedback_board_replies_fb ON feedback_board_replies(feedback_id)')

                # Live-DB migration for the per-preset filters column.
                c.execute("ALTER TABLE alert_presets ADD COLUMN IF NOT EXISTS filters JSONB NOT NULL DEFAULT '{}'::jsonb")
                # Live-DB migration: HMAC signature column for bot-action rows.
                c.execute("ALTER TABLE pending_bot_actions ADD COLUMN IF NOT EXISTS sig TEXT")
                # Live-DB migration: the message snowflake, so an incident's
                # updates can REPLY to the message that first reported it.
                # Rows written before this stay NULL and are simply not
                # replied to — a missing reply is invisible, where guessing an
                # id would attach the update to somebody else's message.
                c.execute("ALTER TABLE incident_messages ADD COLUMN IF NOT EXISTS message_id BIGINT")
            else:
                # SQLite DDL — alert_configs / pager_configs are gone (Phase 3).
                # SQLite is also no longer the supported runtime; the bot expects
                # Postgres. Kept for the seen_alerts/seen_pager/incident_messages
                # tables in case anyone still imports this module against SQLite.
                c.execute('''
                    CREATE TABLE IF NOT EXISTS seen_alerts (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        alert_type TEXT NOT NULL,
                        alert_id TEXT NOT NULL,
                        first_seen TEXT DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE(alert_type, alert_id)
                    )
                ''')
                c.execute('''
                    CREATE TABLE IF NOT EXISTS seen_pager (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        message_hash TEXT NOT NULL UNIQUE,
                        first_seen TEXT DEFAULT CURRENT_TIMESTAMP
                    )
                ''')
                c.execute('''
                    CREATE TABLE IF NOT EXISTS incident_messages (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        incident_guid TEXT NOT NULL,
                        channel_id INTEGER NOT NULL,
                        message_url TEXT NOT NULL,
                        message_id INTEGER,
                        status TEXT,
                        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE(incident_guid, channel_id, status)
                    )
                ''')
        
            # last_seen: when the item was last confirmed still in its feed.
            # Retention runs on it, not on first_seen — see filter_unseen_alerts.
            try:
                if USE_POSTGRES:
                    c.execute('ALTER TABLE seen_alerts ADD COLUMN IF NOT EXISTS last_seen TEXT')
                else:
                    cols = [row[1] for row in c.execute('PRAGMA table_info(seen_alerts)').fetchall()]
                    if 'last_seen' not in cols:
                        c.execute('ALTER TABLE seen_alerts ADD COLUMN last_seen TEXT')
            except Exception as e:
                logger.warning(f"seen_alerts.last_seen not added: {e}")
                if USE_POSTGRES:
                    conn.rollback()
            c.execute('CREATE INDEX IF NOT EXISTS idx_seen_alerts_type ON seen_alerts(alert_type)')
            c.execute('CREATE INDEX IF NOT EXISTS idx_seen_pager_hash ON seen_pager(message_hash)')
            c.execute('CREATE INDEX IF NOT EXISTS idx_incident_messages_guid ON incident_messages(incident_guid)')

            conn.commit()
        finally:
            conn.close()

        logger.info(f"Database initialized ({'PostgreSQL' if USE_POSTGRES else self.db_path})")
    
    def _placeholders(self, n):
        return ','.join(['%s'] * n) if USE_POSTGRES else ','.join(['?'] * n)
    
    def _param(self, x):
        return '%s' if USE_POSTGRES else '?'
    
    # ==================== ROLE-IDS PARSER ====================

    @staticmethod
    def parse_role_ids(role_ids_value, legacy_role_id=None) -> List[int]:
        """Normalise role_ids column (CSV of ints) + legacy role_id into a list."""
        out = []
        if role_ids_value:
            for part in str(role_ids_value).split(','):
                part = part.strip()
                if not part:
                    continue
                try:
                    out.append(int(part))
                except ValueError:
                    continue
        if legacy_role_id is not None:
            try:
                rid = int(legacy_role_id)
                if rid and rid not in out:
                    out.append(rid)
            except (TypeError, ValueError):
                pass
        return out

    # ==================== ALERT PRESETS ====================

    @staticmethod
    def _require_postgres():
        if not USE_POSTGRES:
            raise RuntimeError("Alert presets require PostgreSQL (BOT_DATABASE_URL)")

    def create_preset(self, guild_id: int, channel_id: int, name: str,
                      alert_types: Optional[List[str]] = None,
                      pager_enabled: bool = False,
                      pager_capcodes: Optional[str] = None,
                      role_ids: Optional[List[int]] = None,
                      enabled: bool = True,
                      enabled_ping: bool = True) -> int:
        """Insert a new preset row, return id. Raises on UNIQUE violation."""
        self._require_postgres()
        alert_types = list(alert_types or [])
        role_ids = [int(r) for r in (role_ids or [])]
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('''
                INSERT INTO alert_presets
                    (guild_id, channel_id, name, alert_types, pager_enabled,
                     pager_capcodes, role_ids, enabled, enabled_ping)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
            ''', (guild_id, channel_id, name, alert_types, pager_enabled,
                  pager_capcodes, role_ids, enabled, enabled_ping))
            row = c.fetchone()
            if row is None:
                raise RuntimeError("create_preset: INSERT ... RETURNING id returned no row")
            preset_id = row['id']
            conn.commit()
        finally:
            conn.close()
        logger.info(f"Created preset id={preset_id} guild={guild_id} channel={channel_id} name={name!r}")
        return preset_id

    def get_preset(self, preset_id: int) -> Optional[Dict[str, Any]]:
        """Fetch a single preset by id."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT * FROM alert_presets WHERE id = %s', (preset_id,))
            row = c.fetchone()
        finally:
            conn.close()
        logger.debug(f"get_preset id={preset_id} -> {'hit' if row else 'miss'}")
        return dict(row) if row else None

    def get_preset_by_name(self, guild_id: int, channel_id: int, name: str) -> Optional[Dict[str, Any]]:
        """Fetch a preset by (guild, channel, name) tuple."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT * FROM alert_presets WHERE guild_id = %s AND channel_id = %s AND name = %s',
                      (guild_id, channel_id, name))
            row = c.fetchone()
        finally:
            conn.close()
        logger.debug(f"get_preset_by_name guild={guild_id} channel={channel_id} name={name!r} -> {'hit' if row else 'miss'}")
        return dict(row) if row else None

    def list_presets_in_channel(self, guild_id: int, channel_id: int) -> List[Dict[str, Any]]:
        """All presets in a channel, ordered by name."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT * FROM alert_presets WHERE guild_id = %s AND channel_id = %s ORDER BY name',
                      (guild_id, channel_id))
            rows = c.fetchall()
        finally:
            conn.close()
        logger.debug(f"list_presets_in_channel guild={guild_id} channel={channel_id} -> {len(rows)} rows")
        return [dict(row) for row in rows]

    def list_presets_in_guild(self, guild_id: int) -> List[Dict[str, Any]]:
        """All presets in a guild, ordered by (channel_id, name)."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT * FROM alert_presets WHERE guild_id = %s ORDER BY channel_id, name', (guild_id,))
            rows = c.fetchall()
        finally:
            conn.close()
        logger.debug(f"list_presets_in_guild guild={guild_id} -> {len(rows)} rows")
        return [dict(row) for row in rows]

    def list_all_presets(self) -> List[Dict[str, Any]]:
        """Every preset in every guild."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT * FROM alert_presets ORDER BY guild_id, channel_id, name')
            rows = c.fetchall()
        finally:
            conn.close()
        logger.debug(f"list_all_presets -> {len(rows)} rows")
        return [dict(row) for row in rows]

    # Alert types that a subscription must also SCOPE to be honoured.
    #
    # FIRMS is a satellite hotspot feed, not an incident feed: on 2026-10-12
    # one poll queued 2,577 hotspots for a single channel, 9,990 fired inside
    # the hour, the send queue filled and 1,996 messages were dropped, with
    # every other channel's alerts delayed behind the backlog. The two presets
    # responsible had swept `firms` in through a "select everything" type list
    # and carried no filters at all; the presets that were fine each had a
    # polygon geofilter holding the volume down to a region.
    #
    # So an unscoped hotspot subscription is not honoured. Enforced here, at
    # the one point where a subscription is resolved, for two reasons: the
    # poller asks the same question before it fetches, so FIRMS stops being
    # fetched and clustered at all once nobody is left subscribed; and the
    # rows that already name `firms` stop receiving it with no operator having
    # to re-save them. The other half of the rule — that a catch-all must not
    # choose the type in the first place — lives in bot.py's
    # _OPT_IN_ONLY_TYPES.
    # Shark reports are here on the same principle, before rather than after
    # an incident: a national feed of coastal events where a channel almost
    # always cares about one stretch of coast. Unscoped it is ~25 a day of
    # mostly-elsewhere; scoped to a region it is the handful that matter.
    _SCOPED_ONLY_ALERT_TYPES = {'firms', 'shark_report'}

    @staticmethod
    def preset_has_geoscope(preset: Dict[str, Any]) -> bool:
        """Does this preset confine itself to a region?

        Reads the same `filters` shapes the dispatcher's geofilter gate does,
        including the legacy un-wrapped `bbox` older presets still carry.
        """
        f = preset.get('filters') if isinstance(preset, dict) else None
        if not isinstance(f, dict):
            return False
        return isinstance(f.get('geofilter'), dict) or isinstance(f.get('bbox'), dict)

    @classmethod
    def subscription_is_honoured(cls, preset: Dict[str, Any],
                                 alert_type: str) -> bool:
        """Will this preset actually receive this alert type?

        True for everything except a _SCOPED_ONLY_ALERT_TYPES subscription
        with no region on the preset. /setup asks this as well as the
        dispatcher, so a subscription that is being refused isn't displayed as
        a healthy row.
        """
        canon = alert_catalog.canonical(alert_type) or alert_type
        if canon in cls._SCOPED_ONLY_ALERT_TYPES:
            return cls.preset_has_geoscope(preset)
        return True

    def get_presets_for_alert_type(self, alert_type: str) -> List[Dict[str, Any]]:
        """All presets subscribed to alert_type. Mute state NOT applied.

        Matches the canonical key OR any retired spelling of it. A preset saved
        before a rename still holds the old string until
        migrate_canonical_alert_types.py rewrites it, and matching the
        canonical key alone would silently drop those subscribers until then.

        Overlap (&&) rather than contains (@>) so one query covers all
        spellings; the GIN index on alert_types serves both.

        A type in _SCOPED_ONLY_ALERT_TYPES additionally needs the preset to
        name a region — see the comment there.
        """
        self._require_postgres()
        keys = alert_catalog.accepted_keys(alert_type)
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                'SELECT * FROM alert_presets WHERE alert_types && %s::TEXT[]',
                (keys,),
            )
            rows = c.fetchall()
        finally:
            conn.close()
        logger.debug(f"get_presets_for_alert_type {keys!r} -> {len(rows)} rows")
        presets = [dict(row) for row in rows]

        canon = alert_catalog.canonical(alert_type) or alert_type
        if canon in self._SCOPED_ONLY_ALERT_TYPES:
            scoped: List[Dict[str, Any]] = []
            dropped: List[Any] = []
            for p in presets:
                if self.subscription_is_honoured(p, canon):
                    scoped.append(p)
                else:
                    dropped.append(p['id'])
            if dropped:
                # Said once per change of the offending set, not once a
                # minute: the poll asks this question every cycle.
                note = (canon, tuple(sorted(dropped)))
                if note != self._scoped_only_notice:
                    self._scoped_only_notice = note
                    logger.info(
                        "%s: ignoring %d subscription(s) with no region — "
                        "preset id(s) %s. A hotspot subscription must name a "
                        "geofilter; add one on the dashboard or drop the type.",
                        canon, len(dropped),
                        ', '.join(str(i) for i in sorted(dropped)),
                    )
            presets = scoped
        return presets

    def get_presets_for_pager(self) -> List[Dict[str, Any]]:
        """All presets with pager_enabled = TRUE."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT * FROM alert_presets WHERE pager_enabled = TRUE')
            rows = c.fetchall()
        finally:
            conn.close()
        logger.debug(f"get_presets_for_pager -> {len(rows)} rows")
        return [dict(row) for row in rows]

    def update_preset(self, preset_id: int, *,
                      name: Optional[str] = None,
                      alert_types: Optional[List[str]] = None,
                      pager_enabled: Optional[bool] = None,
                      pager_capcodes: Optional[str] = None,
                      role_ids: Optional[List[int]] = None,
                      enabled: Optional[bool] = None,
                      enabled_ping: Optional[bool] = None,
                      type_overrides: Optional[Dict[str, Any]] = None) -> bool:
        """Partial update — only fields that aren't None are written. Returns True on 1+ row updated."""
        self._require_postgres()
        sets: List[str] = []
        params: List[Any] = []
        if name is not None:
            sets.append('name = %s'); params.append(name)
        if alert_types is not None:
            sets.append('alert_types = %s'); params.append(list(alert_types))
        if pager_enabled is not None:
            sets.append('pager_enabled = %s'); params.append(bool(pager_enabled))
        if pager_capcodes is not None:
            sets.append('pager_capcodes = %s'); params.append(pager_capcodes)
        if role_ids is not None:
            sets.append('role_ids = %s'); params.append([int(r) for r in role_ids])
        if enabled is not None:
            sets.append('enabled = %s'); params.append(bool(enabled))
        if enabled_ping is not None:
            sets.append('enabled_ping = %s'); params.append(bool(enabled_ping))
        if type_overrides is not None:
            sets.append('type_overrides = %s'); params.append(Json(type_overrides))
        if not sets:
            return False
        params.append(preset_id)
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(f"UPDATE alert_presets SET {', '.join(sets)} WHERE id = %s", params)
            updated = (c.rowcount or 0) > 0
            conn.commit()
        finally:
            conn.close()
        logger.info(f"update_preset id={preset_id} fields={[s.split(' =')[0] for s in sets]} updated={updated}")
        return updated

    def set_preset_type_override(self, preset_id: int, alert_type: str, *,
                                 enabled: Optional[bool] = None,
                                 enabled_ping: Optional[bool] = None):
        """Set per-type override inside type_overrides JSONB. If both args None, removes the key."""
        self._require_postgres()
        _validate_alert_type_key(alert_type)
        path = '{' + alert_type + '}'
        conn = self._connect()
        try:
            c = conn.cursor()
            if enabled is None and enabled_ping is None:
                c.execute('UPDATE alert_presets SET type_overrides = type_overrides #- %s WHERE id = %s',
                          (path, preset_id))
            else:
                # Default missing halves to True so stored record is well-formed.
                value = {
                    'enabled': True if enabled is None else bool(enabled),
                    'enabled_ping': True if enabled_ping is None else bool(enabled_ping),
                }
                c.execute(
                    'UPDATE alert_presets SET type_overrides = jsonb_set(type_overrides, %s, %s::jsonb, true) WHERE id = %s',
                    (path, json.dumps(value), preset_id),
                )
            conn.commit()
        finally:
            conn.close()
        logger.info(f"set_preset_type_override preset={preset_id} type={alert_type} enabled={enabled} ping={enabled_ping}")

    def clear_preset_type_override(self, preset_id: int, alert_type: str):
        """Remove a single per-type override key from type_overrides."""
        self._require_postgres()
        _validate_alert_type_key(alert_type)
        path = '{' + alert_type + '}'
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('UPDATE alert_presets SET type_overrides = type_overrides #- %s WHERE id = %s',
                      (path, preset_id))
            conn.commit()
        finally:
            conn.close()
        logger.info(f"clear_preset_type_override preset={preset_id} type={alert_type}")

    def set_preset_pager_filters(self, preset_id: int, block: Dict[str, Any]):
        """Write filters.pager (pager_filters.build_pager_filters), leaving the
        preset's other filters alone. An empty block removes the key."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            if block:
                c.execute(
                    "UPDATE alert_presets SET filters = jsonb_set(coalesce(filters, '{}'::jsonb), '{pager}', %s::jsonb, true) WHERE id = %s",
                    (json.dumps(block), preset_id),
                )
            else:
                c.execute("UPDATE alert_presets SET filters = coalesce(filters, '{}'::jsonb) - 'pager' WHERE id = %s",
                          (preset_id,))
            conn.commit()
        finally:
            conn.close()
        logger.info(f"set_preset_pager_filters preset={preset_id} block={block}")

    def delete_preset(self, preset_id: int) -> bool:
        """Delete one preset by id. Returns True if a row was deleted."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('DELETE FROM alert_presets WHERE id = %s', (preset_id,))
            deleted = (c.rowcount or 0) > 0
            conn.commit()
        finally:
            conn.close()
        logger.info(f"delete_preset id={preset_id} deleted={deleted}")
        return deleted

    def delete_presets_in_channel(self, guild_id: int, channel_id: int) -> int:
        """Delete every preset in a channel. Returns count deleted."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('DELETE FROM alert_presets WHERE guild_id = %s AND channel_id = %s',
                      (guild_id, channel_id))
            count = c.rowcount or 0
            conn.commit()
        finally:
            conn.close()
        logger.info(f"delete_presets_in_channel guild={guild_id} channel={channel_id} deleted={count}")
        return count

    # ==================== MUTE STATE ====================

    _DEFAULT_MUTE = {'enabled': True, 'enabled_ping': True}

    def get_guild_mute(self, guild_id: int) -> Dict[str, bool]:
        """Guild-level mute state. Defaults to (True, True) if no row."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT enabled, enabled_ping FROM guild_mute_state WHERE guild_id = %s', (guild_id,))
            row = c.fetchone()
        finally:
            conn.close()
        logger.debug(f"get_guild_mute guild={guild_id} -> {'hit' if row else 'default'}")
        if not row:
            return dict(self._DEFAULT_MUTE)
        return {'enabled': bool(row['enabled']), 'enabled_ping': bool(row['enabled_ping'])}

    def set_guild_mute(self, guild_id: int, *,
                       enabled: Optional[bool] = None,
                       enabled_ping: Optional[bool] = None):
        """UPSERT guild_mute_state. Partial updates preserve the other column; no-op if both args are None."""
        self._require_postgres()
        if enabled is None and enabled_ping is None:
            return
        # Build insert defaults + conflict updater. For unspecified args on
        # INSERT, lean on DEFAULT TRUE; on UPDATE, preserve existing via COALESCE.
        ins_enabled = True if enabled is None else bool(enabled)
        ins_ping = True if enabled_ping is None else bool(enabled_ping)
        upd_enabled_sql = 'guild_mute_state.enabled' if enabled is None else 'EXCLUDED.enabled'
        upd_ping_sql = 'guild_mute_state.enabled_ping' if enabled_ping is None else 'EXCLUDED.enabled_ping'
        sql = f'''
            INSERT INTO guild_mute_state (guild_id, enabled, enabled_ping)
            VALUES (%s, %s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET
                enabled = {upd_enabled_sql},
                enabled_ping = {upd_ping_sql}
        '''
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(sql, (guild_id, ins_enabled, ins_ping))
            conn.commit()
        finally:
            conn.close()
        logger.info(f"set_guild_mute guild={guild_id} enabled={enabled} ping={enabled_ping}")

    def clear_guild_mute(self, guild_id: int):
        """Drop guild_mute_state row (i.e. reset to defaults)."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('DELETE FROM guild_mute_state WHERE guild_id = %s', (guild_id,))
            conn.commit()
        finally:
            conn.close()
        logger.info(f"clear_guild_mute guild={guild_id}")

    def get_channel_mute(self, guild_id: int, channel_id: int) -> Dict[str, bool]:
        """Channel-level mute state. Defaults to (True, True) if no row."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT enabled, enabled_ping FROM channel_mute_state WHERE guild_id = %s AND channel_id = %s',
                      (guild_id, channel_id))
            row = c.fetchone()
        finally:
            conn.close()
        logger.debug(f"get_channel_mute guild={guild_id} channel={channel_id} -> {'hit' if row else 'default'}")
        if not row:
            return dict(self._DEFAULT_MUTE)
        return {'enabled': bool(row['enabled']), 'enabled_ping': bool(row['enabled_ping'])}

    def set_channel_mute(self, guild_id: int, channel_id: int, *,
                         enabled: Optional[bool] = None,
                         enabled_ping: Optional[bool] = None):
        """UPSERT channel_mute_state. Partial updates preserve the other column; no-op if both args are None."""
        self._require_postgres()
        if enabled is None and enabled_ping is None:
            return
        ins_enabled = True if enabled is None else bool(enabled)
        ins_ping = True if enabled_ping is None else bool(enabled_ping)
        upd_enabled_sql = 'channel_mute_state.enabled' if enabled is None else 'EXCLUDED.enabled'
        upd_ping_sql = 'channel_mute_state.enabled_ping' if enabled_ping is None else 'EXCLUDED.enabled_ping'
        sql = f'''
            INSERT INTO channel_mute_state (guild_id, channel_id, enabled, enabled_ping)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (guild_id, channel_id) DO UPDATE SET
                enabled = {upd_enabled_sql},
                enabled_ping = {upd_ping_sql}
        '''
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(sql, (guild_id, channel_id, ins_enabled, ins_ping))
            conn.commit()
        finally:
            conn.close()
        logger.info(f"set_channel_mute guild={guild_id} channel={channel_id} enabled={enabled} ping={enabled_ping}")

    def clear_channel_mute(self, guild_id: int, channel_id: int):
        """Drop channel_mute_state row."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('DELETE FROM channel_mute_state WHERE guild_id = %s AND channel_id = %s',
                      (guild_id, channel_id))
            conn.commit()
        finally:
            conn.close()
        logger.info(f"clear_channel_mute guild={guild_id} channel={channel_id}")

    def list_channel_mutes(self, guild_id: int) -> List[Dict[str, Any]]:
        """All channel mute rows for a guild."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('SELECT * FROM channel_mute_state WHERE guild_id = %s ORDER BY channel_id', (guild_id,))
            rows = c.fetchall()
        finally:
            conn.close()
        logger.debug(f"list_channel_mutes guild={guild_id} -> {len(rows)} rows")
        return [dict(row) for row in rows]

    # ---- 4-tier mute resolution ----

    @staticmethod
    def resolve_preset_effective_state(
        preset: Dict[str, Any],
        alert_type: Optional[str],
        channel_mute: Optional[Dict[str, Any]],
        guild_mute: Optional[Dict[str, Any]],
    ) -> Dict[str, bool]:
        """Collapse guild/channel/preset/per-type mute settings into a single
        (enabled, enabled_ping) decision. AND semantics: a `False` at ANY tier
        disables that channel. alert_type may be None for pager or generic checks
        (in which case per-type overrides are skipped).

        Returns: {"enabled": bool, "enabled_ping": bool}
        """
        enabled = True
        enabled_ping = True

        def _and(state: Optional[Dict[str, Any]]):
            nonlocal enabled, enabled_ping
            if not state:
                return
            if 'enabled' in state and state['enabled'] is not None:
                enabled = enabled and bool(state['enabled'])
            if 'enabled_ping' in state and state['enabled_ping'] is not None:
                enabled_ping = enabled_ping and bool(state['enabled_ping'])

        _and(guild_mute)
        _and(channel_mute)
        _and(preset)

        if alert_type is not None:
            overrides = preset.get('type_overrides') if preset else None
            if isinstance(overrides, dict):
                per_type = overrides.get(alert_type)
                if isinstance(per_type, dict):
                    _and(per_type)

        if not enabled:
            enabled_ping = False
        return {'enabled': enabled, 'enabled_ping': enabled_ping}

    # ==================== FIRE LOG ====================

    def log_preset_fires(self, rows: List[tuple]):
        """Append (preset_id, alert_type) pairs to preset_fire_log. Best-effort:
        a failure here must not prevent alert delivery, so we swallow errors."""
        if not rows or not USE_POSTGRES:
            return
        try:
            conn = self._connect()
            try:
                c = conn.cursor()
                c.executemany(
                    'INSERT INTO preset_fire_log (preset_id, alert_type) VALUES (%s, %s)',
                    [(int(pid), str(at)) for pid, at in rows],
                )
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            logger.warning(f"preset_fire_log insert failed: {e}")

    def cleanup_preset_fire_log(self, days: int = 30):
        if not USE_POSTGRES:
            return
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute("DELETE FROM preset_fire_log WHERE fired_at < NOW() - INTERVAL '1 day' * %s", (days,))
            conn.commit()
        finally:
            conn.close()

    # ==================== BOT ACTION QUEUE ====================

    def verify_bot_action_sig(self, secret: str, action: str, requested_by: str,
                              params: Any, sig: Optional[str]) -> bool:
        """Instance wrapper over the module-level verify_bot_action_sig so
        callers can use self.db.verify_bot_action_sig(...). Constant-time;
        returns False when sig is missing or does not match."""
        return verify_bot_action_sig(secret, action, requested_by, params, sig)

    def enqueue_bot_action(self, action: str, params: Optional[Dict[str, Any]] = None,
                           requested_by: Optional[str] = None) -> int:
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                'INSERT INTO pending_bot_actions (action, params, requested_by) '
                'VALUES (%s, %s::jsonb, %s) RETURNING id',
                (action, json.dumps(params or {}), requested_by),
            )
            row = c.fetchone()
            if row is None:
                raise RuntimeError("enqueue_bot_action: INSERT ... RETURNING id returned no row")
            conn.commit()
        finally:
            conn.close()
        return int(row['id'])

    def list_bot_actions(self, limit: int = 20) -> List[Dict[str, Any]]:
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                'SELECT * FROM pending_bot_actions ORDER BY requested_at DESC LIMIT %s',
                (int(limit),),
            )
            rows = c.fetchall()
        finally:
            conn.close()
        return [dict(r) for r in rows]

    def claim_next_bot_action(self) -> Optional[Dict[str, Any]]:
        """Atomically claim the oldest pending action, or None if the queue is
        empty. Uses SELECT ... FOR UPDATE SKIP LOCKED so multiple workers are
        safe."""
        if not USE_POSTGRES:
            return None
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('''
                UPDATE pending_bot_actions
                   SET status = 'running', claimed_at = now()
                 WHERE id = (
                   SELECT id FROM pending_bot_actions
                    WHERE status = 'pending'
                 ORDER BY requested_at ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                 )
             RETURNING *
            ''')
            row = c.fetchone()
            conn.commit()
            return dict(row) if row else None
        finally:
            conn.close()

    def complete_bot_action(self, action_id: int, *, result: Optional[Dict[str, Any]] = None,
                            error: Optional[str] = None):
        if not USE_POSTGRES:
            return
        conn = self._connect()
        try:
            c = conn.cursor()
            status = 'error' if error else 'done'
            c.execute(
                'UPDATE pending_bot_actions SET status = %s, completed_at = now(), '
                'result = %s::jsonb, error = %s WHERE id = %s',
                (status, json.dumps(result) if result else None, error, int(action_id)),
            )
            conn.commit()
        finally:
            conn.close()

    def cleanup_old_bot_actions(self, days: int = 7):
        if not USE_POSTGRES:
            return
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute("DELETE FROM pending_bot_actions WHERE requested_at < NOW() - INTERVAL '1 day' * %s",
                      (days,))
            conn.commit()
        finally:
            conn.close()

    # ==================== SEEN TRACKING METHODS ====================
    
    def is_alert_seen(self, alert_type: str, alert_id: str) -> bool:
        conn = self._connect()
        try:
            c = conn.cursor()
            p = self._param(1)
            c.execute(f'SELECT 1 FROM seen_alerts WHERE alert_type = {p} AND alert_id = {p}', (alert_type, alert_id))
            result = c.fetchone() is not None
        finally:
            conn.close()
        return result
    
    def mark_alert_seen(self, alert_type: str, alert_id: str):
        conn = self._connect()
        try:
            c = conn.cursor()
            # UTC so first_seen is comparable to Postgres NOW() in
            # cleanup_old_seen — a Sydney-local write was ~10-11h ahead of
            # NOW() and kept rows alive past the retention window.
            now = datetime.now(timezone.utc).isoformat()
            if USE_POSTGRES:
                c.execute('INSERT INTO seen_alerts (alert_type, alert_id, first_seen) VALUES (%s, %s, %s) ON CONFLICT (alert_type, alert_id) DO NOTHING', (alert_type, alert_id, now))
            else:
                c.execute('INSERT OR IGNORE INTO seen_alerts (alert_type, alert_id, first_seen) VALUES (?, ?, ?)', (alert_type, alert_id, now))
            conn.commit()
        finally:
            conn.close()

    # Pairs per query in filter_unseen_alerts. Postgres nests a row IN list one
    # OR deeper per pair, and a FIRMS feed of ~10,000 hotspots overflowed its
    # 2MB stack ("stack depth limit exceeded"): every alert cycle failed until
    # the feed shrank. 4,000 pairs still pass there; SQLite allows 999 parameters.
    UNSEEN_QUERY_PAIRS = 400

    def filter_unseen_alerts(self, alerts: List[tuple]) -> List[tuple]:
        """Given a list of (alert_type, alert_id) tuples, return only those not yet seen.
        One query per UNSEEN_QUERY_PAIRS pairs instead of one per alert.

        Also confirms the ones already seen as still present: their last_seen
        moves to now, at most once a day each. Retention (cleanup_old_seen)
        runs on last_seen, so an id is forgotten only after it has been out of
        its feed for the retention window. Pruned on first_seen, a roadwork
        listed for months was forgotten 7 days after it first appeared and
        alerted again as new — and one that drops out of its feed outside its
        working hours and comes back each night would have re-alerted weekly."""
        if not alerts:
            return []
        seen = set()
        stale = []
        now = datetime.now(timezone.utc)
        refresh_before = now - timedelta(days=1)
        conn = self._connect()
        try:
            c = conn.cursor()
            for start in range(0, len(alerts), self.UNSEEN_QUERY_PAIRS):
                part = alerts[start:start + self.UNSEEN_QUERY_PAIRS]
                if USE_POSTGRES:
                    values_str = ','.join(c.mogrify('(%s,%s)', (at, ai)).decode() for at, ai in part)
                    c.execute(f'SELECT alert_type, alert_id, COALESCE(last_seen, first_seen) FROM seen_alerts WHERE (alert_type, alert_id) IN ({values_str})')
                else:
                    placeholders = ','.join(['(?,?)'] * len(part))
                    flat = [v for pair in part for v in pair]
                    c.execute(f'SELECT alert_type, alert_id, COALESCE(last_seen, first_seen) FROM seen_alerts WHERE (alert_type, alert_id) IN ({placeholders})', flat)
                for row in c.fetchall():
                    # RealDictRow on Postgres (values in SELECT order), Row on SQLite.
                    at, ai, confirmed = list(row.values()) if hasattr(row, 'values') else list(row)
                    seen.add((at, ai))
                    if _seen_before(confirmed, refresh_before):
                        stale.append((at, ai))
            if stale:
                stamp = now.isoformat()
                if USE_POSTGRES:
                    c.executemany('UPDATE seen_alerts SET last_seen = %s WHERE alert_type = %s AND alert_id = %s',
                                  [(stamp, at, ai) for at, ai in stale])
                else:
                    c.executemany('UPDATE seen_alerts SET last_seen = ? WHERE alert_type = ? AND alert_id = ?',
                                  [(stamp, at, ai) for at, ai in stale])
                conn.commit()
        finally:
            conn.close()
        return [(at, ai) for at, ai in alerts if (at, ai) not in seen]

    def mark_alerts_seen_batch(self, alerts: List[tuple]):
        if not alerts:
            return
        conn = self._connect()
        try:
            c = conn.cursor()
            now = datetime.now(timezone.utc).isoformat()  # UTC — see mark_alert_seen
            data = [(alert_type, alert_id, now) for alert_type, alert_id in alerts]
            if USE_POSTGRES:
                c.executemany('INSERT INTO seen_alerts (alert_type, alert_id, first_seen) VALUES (%s, %s, %s) ON CONFLICT (alert_type, alert_id) DO NOTHING', data)
            else:
                c.executemany('INSERT OR IGNORE INTO seen_alerts (alert_type, alert_id, first_seen) VALUES (?, ?, ?)', data)
            conn.commit()
        finally:
            conn.close()
        logger.debug(f"Batch marked {len(alerts)} alerts as seen")
    
    def is_pager_seen(self, message_hash: str) -> bool:
        conn = self._connect()
        try:
            c = conn.cursor()
            p = self._param(1)
            c.execute(f'SELECT 1 FROM seen_pager WHERE message_hash = {p}', (message_hash,))
            result = c.fetchone() is not None
        finally:
            conn.close()
        return result
    
    def mark_pager_seen(self, message_hash: str):
        conn = self._connect()
        try:
            c = conn.cursor()
            now = datetime.now(timezone.utc).isoformat()  # UTC — see mark_alert_seen
            if USE_POSTGRES:
                c.execute('INSERT INTO seen_pager (message_hash, first_seen) VALUES (%s, %s) ON CONFLICT (message_hash) DO NOTHING', (message_hash, now))
            else:
                c.execute('INSERT OR IGNORE INTO seen_pager (message_hash, first_seen) VALUES (?, ?)', (message_hash, now))
            conn.commit()
        finally:
            conn.close()
    
    def mark_pager_seen_batch(self, message_hashes: List[str]):
        if not message_hashes:
            return
        conn = self._connect()
        try:
            c = conn.cursor()
            now = datetime.now(timezone.utc).isoformat()  # UTC — see mark_alert_seen
            data = [(h, now) for h in message_hashes]
            if USE_POSTGRES:
                c.executemany('INSERT INTO seen_pager (message_hash, first_seen) VALUES (%s, %s) ON CONFLICT (message_hash) DO NOTHING', data)
            else:
                c.executemany('INSERT OR IGNORE INTO seen_pager (message_hash, first_seen) VALUES (?, ?)', data)
            conn.commit()
        finally:
            conn.close()
        logger.debug(f"Batch marked {len(message_hashes)} pager messages as seen")
    
    def cleanup_old_seen(self, days: int = 7):
        conn = self._connect()
        try:
            c = conn.cursor()
            cutoff = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
            cutoff_str = cutoff.isoformat()

            if USE_POSTGRES:
                # Cast to timestamptz (not timestamp) so the UTC offset stored
                # by mark_*_seen is honoured regardless of the DB session
                # timezone — comparing a naive timestamp against NOW() would
                # silently re-introduce the offset skew this fix removes.
                # last_seen, not first_seen: forget an alert once it has been
                # out of its feed for `days`, not `days` after it appeared —
                # see filter_unseen_alerts.
                c.execute("DELETE FROM seen_alerts WHERE (COALESCE(last_seen, first_seen)::timestamptz) < NOW() - INTERVAL '1 day' * %s", (days,))
                c.execute("DELETE FROM seen_pager WHERE (first_seen::timestamptz) < NOW() - INTERVAL '1 day' * %s", (days,))
            else:
                c.execute("DELETE FROM seen_alerts WHERE date(COALESCE(last_seen, first_seen)) < date(?, '-' || ? || ' days')", (cutoff_str, days))
                c.execute("DELETE FROM seen_pager WHERE date(first_seen) < date(?, '-' || ? || ' days')", (cutoff_str, days))

            conn.commit()
        finally:
            conn.close()
        logger.info(f"Cleaned up seen records older than {days} days")
    
    # ==================== INCIDENT MESSAGE TRACKING ====================
    
    def save_incident_message(self, incident_guid: str, channel_id: int, message_url: str,
                              status: str = None, message_id: int = None):
        conn = self._connect()
        try:
            c = conn.cursor()
            # UTC for the same reason as mark_alert_seen above: the
            # cleanup compares created_at against Postgres NOW(), so a
            # Sydney-local naive write sat ~10-11h "in the future",
            # skewing the 14-day retention — and the TEXT ORDER BY
            # created_at used by get_previous_incident_message could
            # misorder rows written across a DST transition.
            now = datetime.now(timezone.utc).isoformat()
            if USE_POSTGRES:
                c.execute('''
                    INSERT INTO incident_messages (incident_guid, channel_id, message_url, message_id, status, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (incident_guid, channel_id, status) DO UPDATE SET message_url = EXCLUDED.message_url, message_id = EXCLUDED.message_id, created_at = EXCLUDED.created_at
                ''', (incident_guid, channel_id, message_url, message_id, status, now))
            else:
                c.execute('''
                    INSERT OR REPLACE INTO incident_messages (incident_guid, channel_id, message_url, message_id, status, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                ''', (incident_guid, channel_id, message_url, message_id, status, now))
            conn.commit()
        finally:
            conn.close()
    
    def get_previous_incident_message(self, incident_guid: str, channel_id: int) -> Optional[Dict[str, Any]]:
        conn = self._connect()
        try:
            c = conn.cursor()
            p = self._param(1)
            c.execute(f'''SELECT * FROM incident_messages WHERE incident_guid = {p} AND channel_id = {p} ORDER BY created_at DESC LIMIT 1''', (incident_guid, channel_id))
            row = c.fetchone()
        finally:
            conn.close()
        return dict(row) if row else None
    
    def get_first_incident_message(self, incident_guid: str, channel_id: int) -> Optional[Dict[str, Any]]:
        conn = self._connect()
        try:
            c = conn.cursor()
            p = self._param(1)
            c.execute(f'''SELECT * FROM incident_messages WHERE incident_guid = {p} AND channel_id = {p} ORDER BY created_at ASC LIMIT 1''', (incident_guid, channel_id))
            row = c.fetchone()
        finally:
            conn.close()
        return dict(row) if row else None
    
    def get_incident_reply_target(self, incident_guid: str, channel_id: int) -> Optional[int]:
        """The message an update to this incident should reply to.

        The OLDEST row that actually carries a message_id — not simply the
        oldest row. Rows written before the message_id column existed have
        NULL, and picking one of those would mean an incident first seen
        before the migration could never be replied to, even though every
        update since has a perfectly good id.

        Returns None when nothing is replyable, which is the correct outcome
        for a first sighting.
        """
        conn = self._connect()
        try:
            c = conn.cursor()
            p = self._param(1)
            c.execute(
                f"""SELECT message_id FROM incident_messages
                     WHERE incident_guid = {p} AND channel_id = {p}
                       AND message_id IS NOT NULL
                     ORDER BY created_at ASC LIMIT 1""",
                (incident_guid, channel_id),
            )
            row = c.fetchone()
        finally:
            conn.close()
        if not row:
            return None
        mid = row['message_id'] if USE_POSTGRES else row[0]
        return int(mid) if mid else None

    def get_incident_message_count(self, incident_guid: str, channel_id: int) -> int:
        conn = self._connect()
        try:
            c = conn.cursor()
            p = self._param(1)
            c.execute(f'SELECT COUNT(*) AS n FROM incident_messages WHERE incident_guid = {p} AND channel_id = {p}', (incident_guid, channel_id))
            row = c.fetchone()
            count = row['n'] if USE_POSTGRES else row[0]
        finally:
            conn.close()
        return count
    
    # ==================== STAFF NOTIFICATIONS ====================

    def record_staff_message(self, kind: str, ref: str, channel_id: int, message_id: int):
        """Remember the message posted for a staff item so a later
        resolution can edit it. Upserts: if an item somehow gets posted
        twice, the newest message is the one we'll edit."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                '''INSERT INTO staff_notify_messages (kind, ref, channel_id, message_id)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (kind, ref) DO UPDATE
                     SET channel_id = EXCLUDED.channel_id,
                         message_id = EXCLUDED.message_id,
                         created_at = now()''',
                (kind, ref, int(channel_id), int(message_id)),
            )
            conn.commit()
        finally:
            conn.close()

    def get_staff_message(self, kind: str, ref: str):
        """The message previously posted for this item, or None."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                'SELECT channel_id, message_id FROM staff_notify_messages WHERE kind = %s AND ref = %s',
                (kind, ref),
            )
            row = c.fetchone()
        finally:
            conn.close()
        return dict(row) if row else None

    def cleanup_old_staff_messages(self, days: int = 90):
        """Trim the message map. Only affects our ability to EDIT an old
        item in place; the Discord messages themselves are untouched."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                "DELETE FROM staff_notify_messages WHERE created_at < NOW() - INTERVAL '1 day' * %s",
                (days,),
            )
            conn.commit()
        finally:
            conn.close()

    # ==================== BUG REPORTS / SUGGESTIONS ====================

    def get_feedback_channels(self):
        """Every kind's channel row (bot.py loads these at startup)."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                'SELECT kind, guild_id, intake_channel_id, notice_message_id, board_channel_id FROM feedback_channels'
            )
            rows = c.fetchall()
        finally:
            conn.close()
        return [dict(r) for r in rows]

    def set_feedback_channels(self, kind: str, guild_id: int, intake_channel_id: int,
                              board_channel_id: int, notice_message_id: int):
        """Replace one kind's row. Zero for a channel means none."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                '''INSERT INTO feedback_channels (kind, guild_id, intake_channel_id, board_channel_id, notice_message_id)
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT (kind) DO UPDATE
                     SET guild_id = EXCLUDED.guild_id,
                         intake_channel_id = EXCLUDED.intake_channel_id,
                         board_channel_id = EXCLUDED.board_channel_id,
                         notice_message_id = EXCLUDED.notice_message_id,
                         updated_at = now()''',
                (kind, int(guild_id or 0) or None, int(intake_channel_id or 0) or None,
                 int(board_channel_id or 0) or None, int(notice_message_id or 0) or None),
            )
            conn.commit()
        finally:
            conn.close()

    def record_feedback_board_post(self, feedback_id: int, kind: str, channel_id: int, message_id: int):
        """Remember the board message for a report. Upserts, as record_staff_message does."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                '''INSERT INTO feedback_board_posts (feedback_id, kind, channel_id, message_id)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (feedback_id) DO UPDATE
                     SET kind = EXCLUDED.kind,
                         channel_id = EXCLUDED.channel_id,
                         message_id = EXCLUDED.message_id,
                         created_at = now()''',
                (int(feedback_id), kind, int(channel_id), int(message_id)),
            )
            conn.commit()
        finally:
            conn.close()

    def get_feedback_board_post(self, feedback_id: int):
        """The board message for this report, or None."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                'SELECT kind, channel_id, message_id FROM feedback_board_posts WHERE feedback_id = %s',
                (int(feedback_id),),
            )
            row = c.fetchone()
        finally:
            conn.close()
        return dict(row) if row else None

    def delete_feedback_board_post(self, feedback_id: int):
        """Forget a report's board post and the replies under it."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute('DELETE FROM feedback_board_replies WHERE feedback_id = %s', (int(feedback_id),))
            c.execute('DELETE FROM feedback_board_posts WHERE feedback_id = %s', (int(feedback_id),))
            conn.commit()
        finally:
            conn.close()

    def record_feedback_board_reply(self, feedback_id: int, channel_id: int, message_id: int):
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                '''INSERT INTO feedback_board_replies (message_id, feedback_id, channel_id)
                   VALUES (%s, %s, %s) ON CONFLICT (message_id) DO NOTHING''',
                (int(message_id), int(feedback_id), int(channel_id)),
            )
            conn.commit()
        finally:
            conn.close()

    def get_feedback_board_replies(self, feedback_id: int):
        """The replies the bot posted under this report's board post."""
        self._require_postgres()
        conn = self._connect()
        try:
            c = conn.cursor()
            c.execute(
                'SELECT channel_id, message_id FROM feedback_board_replies WHERE feedback_id = %s ORDER BY message_id',
                (int(feedback_id),),
            )
            rows = c.fetchall()
        finally:
            conn.close()
        return [dict(r) for r in rows]

    def cleanup_old_incident_messages(self, days: int = 14):
        conn = self._connect()
        try:
            c = conn.cursor()
            if USE_POSTGRES:
                # timestamptz cast for the same reason as cleanup_old_seen:
                # honour the +00:00 offset save_incident_message now writes,
                # independent of the DB session timezone.
                c.execute("DELETE FROM incident_messages WHERE (created_at::timestamptz) < NOW() - INTERVAL '1 day' * %s", (days,))
            else:
                cutoff = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
                cutoff_str = cutoff.isoformat()
                c.execute("DELETE FROM incident_messages WHERE date(created_at) < date(?, '-' || ? || ' days')", (cutoff_str, days))
            conn.commit()
        finally:
            conn.close()
