"""Persistence and audience queries for private Telegram interactions."""

from datetime import datetime, timezone

from psycopg2.extras import execute_values

AUDIENCE_LABELS = {
    "all": "👥 Seluruh Pengguna Bot",
    "paid": "🛍 Buyer yang Pernah Membeli",
    "ordered": "🧾 Pengguna yang Pernah Order",
    "unpaid": "🎯 Pengguna yang Belum Pernah Membeli",
    "chats": "📢 Channel / Grup",
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS user_registry (
    user_id BIGINT PRIMARY KEY CHECK (user_id > 0 AND user_id < 4503599627370496),
    username TEXT,
    display_name TEXT,
    first_seen TIMESTAMPTZ,
    last_seen TIMESTAMPTZ,
    reachability TEXT NOT NULL DEFAULT 'unknown'
        CHECK (reachability IN ('unknown', 'reachable', 'unreachable')),
    reachability_at TIMESTAMPTZ,
    broadcast_enabled BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX IF NOT EXISTS user_registry_eligible
    ON user_registry (user_id) WHERE broadcast_enabled AND reachability <> 'unreachable';
"""
MIGRATION_KEY = 'user_registry_history_seeded'
_VALID_ID = "user_id > 0 AND user_id < 4503599627370496"
_PAID = """EXISTS (SELECT FROM orders o WHERE o.user_id=u.user_id
                  AND (o.status='completed' OR o.payment_verified_at IS NOT NULL))"""
_ORDERED = "EXISTS (SELECT FROM orders o WHERE o.user_id=u.user_id)"
_NOT_BANNED = "NOT EXISTS (SELECT FROM banned_users b WHERE b.user_id=u.user_id)"
_ELIGIBLE = f"u.broadcast_enabled AND u.reachability <> 'unreachable' AND {_NOT_BANNED}"
_AUDIENCE_FILTERS = {"all": "TRUE", "paid": _PAID, "ordered": _ORDERED, "unpaid": f"NOT {_PAID}"}


def migrate(cursor):
    cursor.execute(SCHEMA)
    cursor.execute("SELECT 1 FROM settings WHERE key=%s", (MIGRATION_KEY,))
    if cursor.fetchone() is None:
        backfill(cursor)
        cursor.execute("INSERT INTO settings(key,value) VALUES (%s,'1') ON CONFLICT DO NOTHING",
                       (MIGRATION_KEY,))


def backfill(cursor):
    """Use tables that prove a private bot interaction; a group join alone is insufficient."""
    cursor.execute(f"""
        WITH evidence AS (
            SELECT user_id, MIN(created_at) AS first_seen, MAX(created_at) AS last_seen
                FROM orders WHERE {_VALID_ID} GROUP BY user_id
            UNION ALL
            SELECT r.user_id, MIN(j.created_at),
                   MAX(CASE WHEN r.status='sent' THEN r.updated_at ELSE j.created_at END)
                FROM broadcast_recipients r JOIN broadcast_jobs j ON j.id=r.job_id
                WHERE r.user_id > 0 AND r.user_id < 4503599627370496
                  AND (r.status='sent' OR COALESCE(j.payload->>'audience','buyers') IN
                       ('buyers','both','all','paid','ordered','unpaid'))
                GROUP BY r.user_id
            UNION ALL
            SELECT user_id, claimed_at, claimed_at FROM claim_free_claims WHERE {_VALID_ID}
            UNION ALL
            SELECT t.user_id, MIN(t.created_at), MAX(t.created_at)
                FROM testimonials t JOIN orders o ON o.order_id=t.order_id AND o.user_id=t.user_id
                WHERE t.user_id > 0 AND t.user_id < 4503599627370496 GROUP BY t.user_id
        )
        , combined AS (
            SELECT user_id,MIN(first_seen) AS first_seen,MAX(last_seen) AS last_seen
                FROM evidence GROUP BY user_id
        )
        INSERT INTO user_registry(user_id,display_name,first_seen,last_seen)
        SELECT e.user_id, names.display_name, e.first_seen, e.last_seen
          FROM combined e LEFT JOIN LATERAL (
            SELECT LEFT(o.user_name,256) AS display_name FROM orders o
             WHERE o.user_id=e.user_id AND o.user_name IS NOT NULL ORDER BY o.id DESC LIMIT 1
          ) names ON TRUE
        ON CONFLICT(user_id) DO NOTHING
    """)
    return cursor.rowcount


def observe(cursor, user_id, username, display_name, at, enabled=None):
    cursor.execute("""
        INSERT INTO user_registry AS u
            (user_id,username,display_name,first_seen,last_seen,reachability,reachability_at,broadcast_enabled)
        VALUES (%s,%s,%s,%s,%s,'reachable',%s,COALESCE(%s,TRUE))
        ON CONFLICT(user_id) DO UPDATE SET
            first_seen=LEAST(u.first_seen,EXCLUDED.first_seen),
            last_seen=GREATEST(u.last_seen,EXCLUDED.last_seen),
            username=CASE WHEN u.last_seen IS NULL OR EXCLUDED.last_seen >= u.last_seen
                THEN EXCLUDED.username ELSE u.username END,
            display_name=CASE WHEN u.last_seen IS NULL OR EXCLUDED.last_seen >= u.last_seen
                THEN EXCLUDED.display_name ELSE u.display_name END,
            reachability=CASE WHEN u.reachability_at IS NULL OR EXCLUDED.reachability_at >= u.reachability_at
                THEN 'reachable' ELSE u.reachability END,
            reachability_at=GREATEST(u.reachability_at,EXCLUDED.reachability_at),
            broadcast_enabled=COALESCE(%s,u.broadcast_enabled)
        RETURNING reachability
    """, (user_id, username, display_name, at, at, at, enabled, enabled))
    return cursor.fetchone()['reachability'] == 'reachable'


def permanent_failure(cursor, user_id, at):
    cursor.execute("""
        UPDATE user_registry SET reachability='unreachable', reachability_at=%s
        WHERE user_id=%s AND (reachability_at IS NULL OR reachability_at < %s)
          AND (last_seen IS NULL OR last_seen <= %s)
    """, (at, user_id, at, at))


def audience_counts(cursor, mode):
    cursor.execute(f"""
        SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE {_ELIGIBLE}) AS eligible
          FROM user_registry u WHERE {_AUDIENCE_FILTERS[mode]}
    """)
    return dict(cursor.fetchone())


def enqueue(cursor, mode, job_id):
    cursor.execute(f"""
        INSERT INTO broadcast_recipients(job_id,user_id)
        SELECT %s, u.user_id FROM user_registry u
         WHERE {_AUDIENCE_FILTERS[mode]} AND {_ELIGIBLE}
        ON CONFLICT DO NOTHING
    """, (job_id,))
    return cursor.rowcount


def statistics(cursor):
    cursor.execute(f"""
        WITH users AS (
            SELECT {_PAID} AS paid, {_ORDERED} AS ordered,
                   reachability='unreachable' AS unreachable,
                   NOT broadcast_enabled AS opted_out, NOT {_NOT_BANNED} AS banned
            FROM user_registry u
        )
        SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE paid) AS paid,
               COUNT(*) FILTER (WHERE ordered) AS ordered, COUNT(*) FILTER (WHERE NOT paid) AS unpaid,
               COUNT(*) FILTER (WHERE NOT ordered) AS no_order, COUNT(*) FILTER (WHERE unreachable) AS unreachable,
               COUNT(*) FILTER (WHERE opted_out) AS opted_out, COUNT(*) FILTER (WHERE banned) AS banned,
               COUNT(*) FILTER (WHERE NOT (unreachable OR opted_out OR banned)) AS eligible
          FROM users
    """)
    return dict(cursor.fetchone())


def historical_evidence(rows):
    """Validate offline evidence before importing. Input contains only ID and observed timestamps."""
    validated = []
    ids = set()
    for item in rows:
        if not isinstance(item, dict) or set(item) != {'user_id', 'first_seen', 'last_seen'}:
            raise ValueError("Format bukti pengguna tidak valid")
        uid = item['user_id']
        if type(uid) is not int or not 0 < uid < 2**52 or uid in ids:
            raise ValueError("ID pengguna tidak valid atau duplikat")
        timestamps = []
        for key in ('first_seen', 'last_seen'):
            value = item[key]
            if value is None:
                timestamps.append(None)
                continue
            at = datetime.fromisoformat(value)
            if at.tzinfo is None or at > datetime.now(timezone.utc):
                raise ValueError("Waktu bukti harus valid dan berzona waktu")
            timestamps.append(at)
        first, last = timestamps
        if (first is None) != (last is None) or (first and first > last):
            raise ValueError("Rentang waktu bukti tidak valid")
        ids.add(uid)
        validated.append((uid, first, last))
    return validated


def import_evidence(cursor, rows):
    if rows:
        execute_values(cursor, """
            INSERT INTO user_registry(user_id,first_seen,last_seen) VALUES %s
            ON CONFLICT(user_id) DO NOTHING
        """, rows, page_size=500)
