"""Consistent Hyper Store snapshots and recovery into an isolated PostgreSQL database."""
import argparse
import csv
import hashlib
import io
import json
import os
import sys
import zipfile
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import make_dsn

import user_registry

VERSION = "5.0"
FULL_VERSIONS = ("4.0", VERSION)
TABLES_V4 = (
    "products", "orders", "banned_users", "testimonials", "settings", "admins", "super_admins", "monitor_grant_revocations",
    "cooldowns", "claim_free_config", "claim_free_backup_requests",
    "claim_free_claims", "claim_free_invites", "broadcast_jobs",
    "broadcast_destinations", "broadcast_recipients", "backup_history",
)
TABLES = TABLES_V4 + ("user_registry",)
SERIALS = {"orders": "id", "testimonials": "id", "broadcast_jobs": "id", "backup_history": "id"}
CSV_TABLES = ("orders", "products", "banned_users", "testimonials", "admins")
DATA_LIMIT = 128 * 1024 * 1024
ARCHIVE_LIMIT = 50 * 1024 * 1024

HISTORY_SCHEMA = """
CREATE TABLE IF NOT EXISTS backup_history (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    trigger TEXT NOT NULL CHECK (trigger IN ('manual', 'automatic')),
    status TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    size_bytes BIGINT,
    table_count INTEGER,
    integrity_ok BOOLEAN,
    error_code TEXT
);
"""


def _columns(cursor, table):
    cursor.execute(
        """SELECT attname, format_type(atttypid, atttypmod)
           FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped
           ORDER BY attnum""",
        (table,),
    )
    return [list(row) for row in cursor.fetchall()]


def _sequence(cursor, table, column):
    cursor.execute("SELECT pg_get_serial_sequence(%s, %s)::regclass::oid", (table, column))
    sequence_oid = cursor.fetchone()[0]
    cursor.execute(
        """SELECT n.nspname, c.relname, s.seqincrement, s.seqmin, s.seqmax, s.seqcache, s.seqcycle
           FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           JOIN pg_sequence s ON s.seqrelid = c.oid WHERE c.oid = %s""",
        (sequence_oid,),
    )
    schema, name, increment, minimum, maximum, cache, cycle = cursor.fetchone()
    if increment != 1 or cache != 1 or cycle:
        raise ValueError("Sequence tidak kompatibel")
    return sql.Identifier(schema, name), minimum, maximum


def snapshot(conn):
    """Keep all table reads on one MVCC snapshot while the bot remains online."""
    with conn.cursor(cursor_factory=psycopg2.extensions.cursor) as cursor:
        cursor.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        try:
            payload = {
                "version": VERSION,
                "export_time": datetime.now(timezone.utc).isoformat(),
                "schema": {},
                "sequences": {},
            }
            for table in TABLES:
                payload["schema"][table] = _columns(cursor, table)
                cursor.execute(sql.SQL("SELECT row_to_json(t)::text FROM {} t").format(sql.Identifier(table)))
                payload[table] = [json.loads(row) for (row,) in cursor]
                if table in SERIALS:
                    column = SERIALS[table]
                    sequence, _, _ = _sequence(cursor, table, column)
                    cursor.execute(sql.SQL("SELECT last_value, is_called FROM {}").format(sequence))
                    value, called = cursor.fetchone()
                    payload["sequences"][table] = max(
                        value + int(called), max((row[column] + 1 for row in payload[table]), default=1)
                    )
            return payload
        finally:
            cursor.execute("ROLLBACK")


def _json(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _csv_cell(value):
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def build_archive(payload):
    files = {"backup.json": _json(payload)}
    for table in CSV_TABLES:
        with io.StringIO() as output:
            writer = csv.DictWriter(output, fieldnames=[name for name, _ in payload["schema"][table]])
            writer.writeheader()
            writer.writerows({name: _csv_cell(value) for name, value in row.items()} for row in payload[table])
            files[f"{table}.csv"] = output.getvalue().encode("utf-8")
    manifest = {
        "format": "hyper-store-database",
        "version": VERSION,
        "counts": {name: len(payload[name]) for name in TABLES},
        "sha256": {name: hashlib.sha256(content).hexdigest() for name, content in files.items()},
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in files.items():
            archive.writestr(name, content)
        archive.writestr("manifest.json", _json(manifest))
    size = buffer.tell()
    buffer.seek(0)
    read_archive(buffer)
    buffer.seek(0)
    return buffer, size


def read_archive(source):
    with zipfile.ZipFile(source) as archive:
        entries = archive.infolist()
        data_files = {"backup.json", *(f"{table}.csv" for table in CSV_TABLES)}
        if len(entries) != len(data_files) + 1 or {entry.filename for entry in entries} != data_files | {"manifest.json"}:
            raise ValueError("Isi ZIP tidak sesuai format backup lengkap")
        if sum(entry.file_size for entry in entries) > DATA_LIMIT:
            raise ValueError("Ukuran data backup melebihi batas")
        manifest = json.loads(archive.read("manifest.json"))
        if (not isinstance(manifest, dict) or manifest.get("format") != "hyper-store-database"
                or manifest.get("version") not in FULL_VERSIONS):
            raise ValueError("Versi backup tidak kompatibel")
        if not isinstance(manifest.get("sha256"), dict) or set(manifest["sha256"]) != data_files:
            raise ValueError("Checksum file tidak lengkap")
        backup_json = None
        for name, expected in manifest["sha256"].items():
            content = archive.read(name)
            if hashlib.sha256(content).hexdigest() != expected:
                raise ValueError("Checksum file tidak cocok")
            if name == "backup.json":
                backup_json = content
    payload = json.loads(backup_json)
    version = manifest["version"]
    tables = TABLES if version == VERSION else TABLES_V4
    if (not isinstance(payload, dict) or payload.get("version") != version
            or not isinstance(payload.get("schema"), dict) or set(payload["schema"]) != set(tables)
            or not isinstance(payload.get("sequences"), dict) or set(payload["sequences"]) != set(SERIALS)
            or not isinstance(manifest.get("counts"), dict) or set(manifest["counts"]) != set(tables)):
        raise ValueError("Skema backup tidak lengkap")
    datetime.fromisoformat(payload["export_time"])
    for table in tables:
        columns = payload["schema"][table]
        if not columns or any(
            not isinstance(column, list) or len(column) != 2 or not all(isinstance(part, str) for part in column)
            for column in columns
        ):
            raise ValueError("Metadata kolom tidak valid")
        names = {name for name, _ in columns}
        rows = payload[table]
        if (len(names) != len(columns) or not isinstance(rows, list) or len(rows) != manifest["counts"][table]
                or any(not isinstance(row, dict) or row.keys() != names for row in rows)):
            raise ValueError("Data backup tidak cocok dengan manifest")
    return payload


def restore(conn, payload):
    """Replace only a newly bootstrapped, isolated database in one transaction."""
    if not conn.info.dbname.startswith("hyper_store_restore_"):
        raise ValueError("Nama database tujuan pengujian tidak valid")
    version = payload["version"]
    if version not in FULL_VERSIONS:
        raise ValueError("Versi backup tidak kompatibel")
    tables = TABLES if version == VERSION else TABLES_V4
    with conn, conn.cursor() as cursor:
        cursor.execute(sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(
            sql.SQL(", ").join(map(sql.Identifier, TABLES))
        ))
        for table in TABLES:
            # Column order may differ between upgraded and freshly initialized servers.
            if table in tables and sorted(_columns(cursor, table)) != sorted(payload["schema"][table]):
                raise ValueError(f"Skema tujuan tidak kompatibel untuk {table}")
            if table not in ("settings", "claim_free_config"):
                cursor.execute(sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(sql.Identifier(table)))
                if cursor.fetchone()[0]:
                    raise ValueError("Database tujuan sudah berisi data")

        cursor.execute("DELETE FROM settings")
        cursor.execute("DELETE FROM claim_free_config")
        for table in tables:
            columns = sql.SQL(", ").join(sql.Identifier(name) for name, _ in payload["schema"][table])
            table_id = sql.Identifier(table)
            statement = sql.SQL("INSERT INTO {table} ({cols}) SELECT {cols} FROM "
                                "json_populate_recordset(NULL::{table}, %s::json)").format(table=table_id, cols=columns)
            rows = payload[table]
            for offset in range(0, len(rows), 500):
                cursor.execute(statement, (_json(rows[offset:offset + 500]).decode(),))
            cursor.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(table_id))
            if cursor.fetchone()[0] != len(rows):
                raise ValueError(f"Jumlah baris berbeda untuk {table}")

        for table, column in SERIALS.items():
            sequence, minimum, maximum = _sequence(cursor, table, column)
            next_id = payload["sequences"][table]
            if (type(next_id) is not int or not minimum <= next_id <= maximum
                    or any(next_id <= row[column] for row in payload[table])):
                raise ValueError(f"Sequence backup tidak valid untuk {table}")
            cursor.execute(sql.SQL("ALTER SEQUENCE {} RESTART WITH %s").format(sequence), (next_id,))

        if version == "4.0":
            user_registry.backfill(cursor)
            cursor.execute("INSERT INTO settings(key,value) VALUES (%s,'1') ON CONFLICT DO NOTHING",
                           (user_registry.MIGRATION_KEY,))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--database", help="Empty local database named hyper_store_restore_*")
    parser.add_argument("--socket-dir", type=Path, default=Path("/var/run/postgresql"))
    parser.add_argument("--local-tcp", action="store_true", help="Use 127.0.0.1 for an isolated local test cluster")
    parser.add_argument("--port", type=int, default=5432)
    parser.add_argument("--user", default="postgres")
    args = parser.parse_args()
    try:
        payload = read_archive(args.archive)
        if args.database:
            if not args.database.startswith("hyper_store_restore_") or not args.socket_dir.is_absolute():
                raise ValueError("Restore hanya menerima database pengujian lokal")
            address = "127.0.0.1" if args.local_tcp else str(args.socket_dir)
            dsn = make_dsn(host=address, hostaddr="127.0.0.1" if args.local_tcp else "",
                           port=args.port, user=args.user, dbname=args.database, options="-c search_path=public")
            with closing(psycopg2.connect(dsn)) as connection, connection.cursor() as cursor:
                cursor.execute("SELECT 1 FROM pg_tables WHERE schemaname = 'public' LIMIT 1")
                if cursor.fetchone():
                    raise ValueError("Buat database pengujian baru tanpa tabel")
            os.environ.update(DATABASE_URL=dsn, BOT_TOKEN="1:test", ADMIN_ID="1",
                              AUTOGOPAY_API_KEY="test", APP_ENV="test")
            import bot
            bot.init_pool()
            try:
                bot._claim_free.migrate()
                bot.init_db(seed_products=False)
                bot._delivery_schema_sync()
                bot._blast_schema_sync()
                bot._backup_schema_sync()
                bot._admin_schema_sync()
                with closing(psycopg2.connect(dsn)) as target:
                    restore(target, payload)
            finally:
                bot._pool.closeall()
        print(f"{'Restore selesai' if args.database else 'Backup valid'} ({len(payload['schema'])} tabel).")
    except (OSError, ValueError, TypeError, KeyError, zipfile.BadZipFile, psycopg2.Error) as error:
        print(f"Validasi atau restore gagal ({type(error).__name__}).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
