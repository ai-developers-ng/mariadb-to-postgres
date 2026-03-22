#!/usr/bin/env python3
"""
initial_load.py — Bulk copy MariaDB (TKR schema) → PostgreSQL (TKRREPL schema).

Run this BEFORE deploying the CDC stack with SnapshotMode=schema_only to
pre-populate the target database with all existing rows. The CDC pipeline then
takes over for ongoing changes, with no need for Debezium to re-snapshot.

Designed for large datasets (100 GB+):
  - SSDictCursor streams rows from MariaDB without loading full tables into memory
  - Parallel table loading (--workers, default 4) cuts total time proportionally
  - Each worker has its own database connections (thread-safe)
  - Per-batch commits allow crash recovery and safe reruns with --no-truncate
  - ON CONFLICT DO NOTHING makes every run idempotent

Table creation (--create-tables):
  - Auto-translates MariaDB column types to PostgreSQL equivalents
  - Creates the target schema if it does not exist
  - Translates primary keys, NOT NULL, and basic DEFAULT values
  - Does NOT translate secondary indexes, foreign keys, or triggers
    (add those manually after the load for performance reasons)

Usage:
    # Tables already exist in PostgreSQL:
    python initial_load.py --source-host ... --source-db TKR \\
      --target-host ... --target-db targetdb --target-schema TKRREPL

    # Let the script create tables automatically:
    python initial_load.py --source-host ... --source-db TKR \\
      --target-host ... --target-db targetdb --target-schema TKRREPL \\
      --create-tables

    # EC2 instance in the same VPC — typical production invocation:
    python initial_load.py \\
      --source-host mariadb.internal --source-user debezium --source-pass SECRET \\
      --source-db TKR \\
      --target-host postgres.internal --target-user pgwriter --target-pass SECRET \\
      --target-db targetdb --target-schema TKRREPL \\
      --create-tables --workers 4 --batch-size 10000

Requirements:
    pip install pymysql psycopg2-binary
"""

import argparse
import concurrent.futures
import logging
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any, Optional

import psycopg2
import psycopg2.extras
from psycopg2 import sql as pgsql
import pymysql
import pymysql.cursors

logger = logging.getLogger("initial_load")

# Protects print() calls from interleaving across worker threads
_print_lock = threading.Lock()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Bulk copy all tables from a MariaDB schema to a PostgreSQL schema.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    src = p.add_argument_group("MariaDB source")
    src.add_argument("--source-host", required=True)
    src.add_argument("--source-port", type=int, default=3306)
    src.add_argument("--source-user", required=True)
    src.add_argument("--source-pass", required=True)
    src.add_argument("--source-db", required=True, help="MariaDB database/schema name (e.g. TKR)")

    tgt = p.add_argument_group("PostgreSQL target")
    tgt.add_argument("--target-host", required=True)
    tgt.add_argument("--target-port", type=int, default=5432)
    tgt.add_argument("--target-user", required=True)
    tgt.add_argument("--target-pass", required=True)
    tgt.add_argument("--target-db", required=True, help="PostgreSQL database name")
    tgt.add_argument("--target-schema", default="TKRREPL", help="PostgreSQL schema to write into")

    p.add_argument(
        "--create-tables",
        action="store_true",
        help=(
            "Auto-create tables in PostgreSQL by translating the MariaDB schema. "
            "Also creates the target schema if it does not exist. "
            "Uses CREATE TABLE IF NOT EXISTS — safe to rerun. "
            "Note: secondary indexes, foreign keys, and triggers are NOT created; "
            "add those manually after the load."
        ),
    )
    p.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Number of tables to load in parallel. Each worker uses its own DB connections.",
    )
    p.add_argument("--batch-size", type=int, default=10_000, help="Rows per INSERT batch")
    p.add_argument(
        "--tables",
        default=None,
        help="Comma-separated list of tables to load (default: all tables in source schema)",
    )
    p.add_argument(
        "--no-truncate",
        action="store_true",
        help=(
            "Skip TRUNCATE before loading each table. "
            "Safe for reruns — ON CONFLICT DO NOTHING skips rows that already exist."
        ),
    )
    p.add_argument(
        "--ssl-ca",
        default=None,
        metavar="PATH",
        help=(
            "Path to the CA certificate bundle (e.g. /path/to/global-bundle.pem). "
            "When set, TLS certificate verification is enabled for both MariaDB "
            "(ssl_ca) and PostgreSQL (sslrootcert with sslmode=verify-full). "
            "Download the AWS RDS global bundle from the AWS documentation and "
            "place it on your EC2 instance before running this script."
        ),
    )
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return p.parse_args()


# ---------------------------------------------------------------------------
# Connection parameters (passed to worker threads instead of live connections)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class SourceConnArgs:
    host: str
    port: int
    user: str
    password: str
    database: str
    ssl_ca: Optional[str] = None   # Path to CA bundle (e.g. global-bundle.pem)


@dataclass(frozen=True)
class TargetConnArgs:
    host: str
    port: int
    user: str
    password: str
    dbname: str
    ssl_ca: Optional[str] = None   # Path to CA bundle (e.g. global-bundle.pem)


def open_source_conn(src: SourceConnArgs) -> pymysql.connections.Connection:
    """
    Open a MariaDB connection and start a consistent-snapshot read transaction.
    Session timeouts are set high enough for multi-hour bulk reads.
    """
    conn = pymysql.connect(
        host=src.host,
        port=src.port,
        user=src.user,
        password=src.password,
        database=src.database,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.SSDictCursor,
        connect_timeout=30,
        read_timeout=7200,   # 2 hours — large table reads can take a long time
        write_timeout=7200,
        ssl={"ca": src.ssl_ca} if src.ssl_ca else None,
    )
    with conn.cursor() as cur:
        cur.execute("SET SESSION wait_timeout = 28800")
        cur.execute("SET SESSION net_read_timeout = 7200")
        cur.execute("SET SESSION net_write_timeout = 7200")
        cur.execute("SET SESSION interactive_timeout = 28800")
        cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")
    return conn


def open_target_conn(tgt: TargetConnArgs) -> psycopg2.extensions.connection:
    ssl_kwargs: dict = {}
    if tgt.ssl_ca:
        ssl_kwargs["sslmode"] = "verify-full"
        ssl_kwargs["sslrootcert"] = tgt.ssl_ca
    conn = psycopg2.connect(
        host=tgt.host,
        port=tgt.port,
        user=tgt.user,
        password=tgt.password,
        dbname=tgt.dbname,
        connect_timeout=30,
        options="-c statement_timeout=0",
        **ssl_kwargs,
    )
    conn.autocommit = False
    return conn


# ---------------------------------------------------------------------------
# Binlog position
# ---------------------------------------------------------------------------

def get_binlog_position(src_conn: pymysql.connections.Connection) -> tuple[str, int]:
    """
    Return (binlog_file, binlog_position) at the moment the consistent snapshot
    was opened. Raises RuntimeError if binary logging is disabled.
    """
    with src_conn.cursor() as cur:
        cur.execute("SHOW MASTER STATUS")
        row = cur.fetchone()
    if not row:
        raise RuntimeError(
            "SHOW MASTER STATUS returned no rows. "
            "Ensure binary logging is enabled (log_bin=ON, binlog_format=ROW)."
        )
    return row["File"], int(row["Position"])


# ---------------------------------------------------------------------------
# Schema discovery
# ---------------------------------------------------------------------------

def discover_tables(
    src_conn: pymysql.connections.Connection,
    source_db: str,
    filter_tables: Optional[list[str]] = None,
) -> list[str]:
    with src_conn.cursor() as cur:
        cur.execute(
            """
            SELECT TABLE_NAME
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_NAME
            """,
            (source_db,),
        )
        all_tables = [row["TABLE_NAME"] for row in cur.fetchall()]

    if filter_tables is None:
        return all_tables

    all_set = set(all_tables)
    result = []
    for t in filter_tables:
        if t in all_set:
            result.append(t)
        else:
            logger.warning("Table '%s' not found in source schema '%s' — skipping", t, source_db)
    return sorted(result)


def get_column_names(
    src_conn: pymysql.connections.Connection,
    source_db: str,
    table: str,
) -> list[str]:
    """Return ordered column names from information_schema."""
    with src_conn.cursor() as cur:
        cur.execute(
            """
            SELECT COLUMN_NAME
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            ORDER BY ORDINAL_POSITION
            """,
            (source_db, table),
        )
        return [row["COLUMN_NAME"] for row in cur.fetchall()]


# ---------------------------------------------------------------------------
# MariaDB → PostgreSQL DDL translation
# ---------------------------------------------------------------------------

# Base type map (unsigned, precision, and length adjustments applied below)
_MARIADB_TO_PG: dict[str, str] = {
    "tinyint":            "SMALLINT",
    "smallint":           "SMALLINT",
    "mediumint":          "INTEGER",
    "int":                "INTEGER",
    "integer":            "INTEGER",
    "bigint":             "BIGINT",
    "float":              "REAL",
    "double":             "DOUBLE PRECISION",
    "real":               "DOUBLE PRECISION",
    "decimal":            "NUMERIC",
    "numeric":            "NUMERIC",
    "char":               "CHAR",
    "varchar":            "VARCHAR",
    "tinytext":           "TEXT",
    "text":               "TEXT",
    "mediumtext":         "TEXT",
    "longtext":           "TEXT",
    "tinyblob":           "BYTEA",
    "blob":               "BYTEA",
    "mediumblob":         "BYTEA",
    "longblob":           "BYTEA",
    "binary":             "BYTEA",
    "varbinary":          "BYTEA",
    "date":               "DATE",
    "time":               "TIME",
    "datetime":           "TIMESTAMP",
    "timestamp":          "TIMESTAMP",
    "year":               "SMALLINT",
    "enum":               "TEXT",
    "set":                "TEXT",
    "json":               "JSONB",
    "bit":                "BIT",
    "geometry":           "TEXT",
    "point":              "TEXT",
    "linestring":         "TEXT",
    "polygon":            "TEXT",
    "multipoint":         "TEXT",
    "multilinestring":    "TEXT",
    "multipolygon":       "TEXT",
    "geometrycollection": "TEXT",
}

_SPATIAL_TYPES = {
    "geometry", "point", "linestring", "polygon",
    "multipoint", "multilinestring", "multipolygon", "geometrycollection",
}

_UNSIGNED_PROMOTION = {
    "tinyint":   "SMALLINT",
    "smallint":  "INTEGER",
    "mediumint": "BIGINT",
    "int":       "BIGINT",
    "integer":   "BIGINT",
    "bigint":    "NUMERIC(20)",
}


def _map_column_type(col: dict) -> tuple[str, list[str]]:
    """
    Map one column's MariaDB type info to a PostgreSQL type string.
    Returns (pg_type, warnings).
    """
    warnings: list[str] = []
    data_type = (col["DATA_TYPE"] or "").lower()
    col_type  = (col["COLUMN_TYPE"] or "").lower()
    col_name  = col["COLUMN_NAME"]
    is_unsigned = "unsigned" in col_type

    # tinyint(1) → BOOLEAN (MySQL/MariaDB convention)
    if data_type == "tinyint" and "(1)" in col_type:
        return "BOOLEAN", warnings

    # Unsigned integers — promote to the next larger signed type
    if is_unsigned and data_type in _UNSIGNED_PROMOTION:
        pg_type = _UNSIGNED_PROMOTION[data_type]
        warnings.append(
            f"  {col_name}: UNSIGNED {data_type.upper()} → {pg_type} "
            f"(PostgreSQL has no unsigned integers)"
        )
        return pg_type, warnings

    pg_type = _MARIADB_TO_PG.get(data_type)
    if pg_type is None:
        warnings.append(f"  {col_name}: unknown type '{data_type}' → TEXT")
        pg_type = "TEXT"

    # Apply precision / length qualifiers
    prec     = col.get("NUMERIC_PRECISION")
    scale    = col.get("NUMERIC_SCALE")
    char_len = col.get("CHARACTER_MAXIMUM_LENGTH")

    if data_type in ("decimal", "numeric") and prec is not None:
        pg_type = f"NUMERIC({prec},{scale})" if scale is not None else f"NUMERIC({prec})"

    elif data_type in ("char", "varchar") and char_len is not None:
        # Guard against absurd lengths (e.g. LONGTEXT has CHARACTER_MAXIMUM_LENGTH = 4294967295)
        if char_len <= 10_485_760:
            pg_type = f"{pg_type}({char_len})"
        else:
            pg_type = "TEXT"
            warnings.append(f"  {col_name}: {data_type}({char_len}) too large → TEXT")

    elif data_type == "bit":
        if prec == 1:
            pg_type = "BOOLEAN"
        elif prec and prec > 1:
            pg_type = f"BIT({prec})"

    if data_type in _SPATIAL_TYPES:
        warnings.append(
            f"  {col_name}: spatial type '{data_type}' → TEXT. "
            "Consider PostGIS for proper spatial support."
        )

    return pg_type, warnings


def _map_default(default_val: Optional[str], pg_type: str) -> str:
    """Translate a MariaDB DEFAULT expression to a PostgreSQL DEFAULT clause."""
    if default_val is None:
        return ""
    upper = default_val.strip().upper()
    if upper == "NULL":
        return " DEFAULT NULL"
    if upper in ("CURRENT_TIMESTAMP", "NOW()", "LOCALTIME", "LOCALTIMESTAMP"):
        return " DEFAULT CURRENT_TIMESTAMP"
    if pg_type == "BOOLEAN":
        return " DEFAULT TRUE" if default_val.strip() == "1" else " DEFAULT FALSE"
    # Numeric literal
    try:
        float(default_val)
        return f" DEFAULT {default_val}"
    except (ValueError, TypeError):
        pass
    # String literal
    escaped = default_val.replace("'", "''")
    return f" DEFAULT '{escaped}'"


def _get_table_ddl_info(
    src_conn: pymysql.connections.Connection,
    source_db: str,
    table: str,
) -> tuple[list[dict], list[str]]:
    """
    Fetch full column metadata and primary key column list from information_schema.
    Uses DictCursor explicitly (not SSDictCursor) since these result sets are small.
    """
    with src_conn.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute(
            """
            SELECT
                COLUMN_NAME, DATA_TYPE, COLUMN_TYPE,
                CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE,
                IS_NULLABLE, COLUMN_DEFAULT, EXTRA
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            ORDER BY ORDINAL_POSITION
            """,
            (source_db, table),
        )
        columns = cur.fetchall()

        cur.execute(
            """
            SELECT COLUMN_NAME
            FROM information_schema.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
              AND CONSTRAINT_NAME = 'PRIMARY'
            ORDER BY ORDINAL_POSITION
            """,
            (source_db, table),
        )
        pk_cols = [row["COLUMN_NAME"] for row in cur.fetchall()]

    return columns, pk_cols


def generate_create_table_sql(
    src_conn: pymysql.connections.Connection,
    source_db: str,
    target_schema: str,
    table: str,
) -> tuple[str, list[str]]:
    """
    Generate CREATE TABLE IF NOT EXISTS SQL for PostgreSQL from a MariaDB table.

    AUTO_INCREMENT columns are mapped to INTEGER/BIGINT (not SERIAL) so that
    the data load can insert explicit IDs without conflict. If you need
    sequences for new rows after the load, run:

        SELECT setval(
            pg_get_serial_sequence('"TKRREPL"."table"', 'id_col'),
            MAX(id_col)
        ) FROM "TKRREPL"."table";

    after adding a sequence with:
        ALTER TABLE "TKRREPL"."table"
            ALTER COLUMN id_col SET DEFAULT nextval('...');

    What IS translated:   column types, NOT NULL, basic DEFAULTs, PRIMARY KEY
    What is NOT created:  secondary indexes, foreign keys, triggers, sequences
    """
    columns, pk_cols = _get_table_ddl_info(src_conn, source_db, table)
    if not columns:
        raise RuntimeError(f"No columns found for '{source_db}'.'{table}'")

    all_warnings: list[str] = []
    col_defs: list[str] = []

    for col in columns:
        col_name       = col["COLUMN_NAME"]
        is_auto_inc    = "auto_increment" in (col["EXTRA"] or "").lower()
        is_nullable    = col["IS_NULLABLE"] == "YES"
        pg_type, warns = _map_column_type(col)
        all_warnings.extend(warns)

        if is_auto_inc:
            # Use plain INTEGER/BIGINT so explicit values load without a sequence conflict.
            pg_type = "BIGINT" if pg_type == "BIGINT" else "INTEGER"
            col_defs.append(f'  "{col_name}" {pg_type}')
        else:
            default  = _map_default(col.get("COLUMN_DEFAULT"), pg_type)
            nullable = "" if is_nullable else " NOT NULL"
            col_defs.append(f'  "{col_name}" {pg_type}{default}{nullable}')

    if pk_cols:
        pk_list = ", ".join(f'"{c}"' for c in pk_cols)
        col_defs.append(f"  PRIMARY KEY ({pk_list})")
    else:
        all_warnings.append(
            f"  Table '{table}' has no primary key — ON CONFLICT DO NOTHING "
            "will catch any constraint violations but deduplication is limited."
        )

    cols_sql = ",\n".join(col_defs)
    sql = (
        f'CREATE TABLE IF NOT EXISTS "{target_schema}"."{table}" (\n'
        f"{cols_sql}\n"
        f")"
    )
    return sql, all_warnings


def ensure_schema(tgt: TargetConnArgs, target_schema: str) -> None:
    """Create the target schema in PostgreSQL if it does not exist."""
    conn = open_target_conn(tgt)
    try:
        with conn.cursor() as cur:
            cur.execute(
                pgsql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                    pgsql.Identifier(target_schema)
                )
            )
        conn.commit()
        logger.info("Schema '%s' is ready", target_schema)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Value coercion
# ---------------------------------------------------------------------------

def coerce_value(v: Any) -> Any:
    """
    Convert MariaDB-native Python types to psycopg2-compatible types.
    bytes/bytearray (BLOB columns) must become memoryview for psycopg2 BYTEA.
    """
    if isinstance(v, (bytes, bytearray)):
        return memoryview(v)
    return v


# ---------------------------------------------------------------------------
# Identifier validation (mirrors Lambda's validate_identifier)
# ---------------------------------------------------------------------------

def validate_identifier(name: str) -> None:
    """Reject identifiers that are empty, too long, or contain unsafe characters."""
    if not name or not isinstance(name, str) or len(name) > 128:
        raise ValueError(f"Invalid identifier: {name!r}")
    allowed = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_")
    if not all(c in allowed for c in name):
        raise ValueError(f"Identifier contains disallowed characters: {name!r}")


# ---------------------------------------------------------------------------
# Core: load one table
# ---------------------------------------------------------------------------

def load_table(
    src_conn: pymysql.connections.Connection,
    tgt_conn: psycopg2.extensions.connection,
    source_db: str,
    target_schema: str,
    table: str,
    batch_size: int,
    no_truncate: bool,
    create_tables: bool,
) -> dict:
    """
    Optionally create, then bulk copy one table from MariaDB to PostgreSQL.
    Returns {"table", "rows_copied", "elapsed_s", "error"}.
    """
    validate_identifier(table)
    validate_identifier(target_schema)

    t_start = time.monotonic()
    rows_copied = 0

    try:
        tgt_cur = tgt_conn.cursor()

        # --- Optional DDL ---
        if create_tables:
            ddl, ddl_warnings = generate_create_table_sql(src_conn, source_db, target_schema, table)
            for w in ddl_warnings:
                logger.warning("[%s] %s", table, w)
            tgt_cur.execute(ddl)
            tgt_conn.commit()
            logger.debug("CREATE TABLE IF NOT EXISTS %s.%s", target_schema, table)

        # --- Fetch column names ---
        col_names = get_column_names(src_conn, source_db, table)
        if not col_names:
            raise RuntimeError(f"No columns found for '{source_db}'.'{table}'")

        # --- Optional TRUNCATE ---
        if not no_truncate:
            tgt_cur.execute(
                pgsql.SQL("TRUNCATE TABLE {tbl}").format(
                    tbl=pgsql.Identifier(target_schema, table)
                )
            )
            tgt_conn.commit()

        # --- Build INSERT SQL once ---
        insert_sql = pgsql.SQL(
            "INSERT INTO {tbl} ({cols}) VALUES %s ON CONFLICT DO NOTHING"
        ).format(
            tbl=pgsql.Identifier(target_schema, table),
            cols=pgsql.SQL(", ").join(map(pgsql.Identifier, col_names)),
        ).as_string(tgt_conn)

        # --- Stream rows from MariaDB ---
        col_list = ", ".join(f"`{c}`" for c in col_names)
        src_cur = src_conn.cursor()
        src_cur.execute(f"SELECT {col_list} FROM `{source_db}`.`{table}`")

        batch: list[tuple] = []
        for row in src_cur:
            batch.append(tuple(coerce_value(row[c]) for c in col_names))
            if len(batch) >= batch_size:
                psycopg2.extras.execute_values(tgt_cur, insert_sql, batch, page_size=batch_size)
                tgt_conn.commit()
                rows_copied += len(batch)
                batch = []

        if batch:
            psycopg2.extras.execute_values(tgt_cur, insert_sql, batch, page_size=batch_size)
            tgt_conn.commit()
            rows_copied += len(batch)

        src_cur.close()
        tgt_cur.close()

    except Exception as exc:
        try:
            tgt_conn.rollback()
        except Exception:
            pass
        elapsed = time.monotonic() - t_start
        return {"table": table, "rows_copied": rows_copied, "elapsed_s": elapsed, "error": str(exc)}

    elapsed = time.monotonic() - t_start
    return {"table": table, "rows_copied": rows_copied, "elapsed_s": elapsed, "error": None}


# ---------------------------------------------------------------------------
# Worker: own connections per thread
# ---------------------------------------------------------------------------

def load_table_task(
    src_args: SourceConnArgs,
    tgt_args: TargetConnArgs,
    target_schema: str,
    table: str,
    batch_size: int,
    no_truncate: bool,
    create_tables: bool,
) -> dict:
    """Each worker thread opens its own connections (pymysql is not thread-safe)."""
    src_conn = open_source_conn(src_args)
    tgt_conn = open_target_conn(tgt_args)
    try:
        return load_table(
            src_conn, tgt_conn,
            src_args.database, target_schema,
            table, batch_size, no_truncate, create_tables,
        )
    finally:
        try:
            src_conn.close()
        except Exception:
            pass
        try:
            tgt_conn.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------

def _fmt_duration(seconds: float) -> str:
    s = int(seconds)
    h, rem = divmod(s, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m}m {s}s"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"


def _tprint(*args, **kwargs) -> None:
    with _print_lock:
        print(*args, **kwargs)


def print_binlog_handoff(binlog_file: str, binlog_pos: int) -> None:
    print()
    print("=" * 65)
    print("  BINLOG HANDOFF COORDINATES (captured at load start)")
    print(f"  binlog_file : {binlog_file}")
    print(f"  binlog_pos  : {binlog_pos}")
    print()
    print("  Deploy the CDC stack with SnapshotMode=schema_only.")
    print("  Debezium will stream changes from the current binlog")
    print("  position onward. Any DML that occurred during this load")
    print("  will arrive as CDC events and be upserted by Lambda.")
    print("=" * 65)
    print()


def print_summary(results: list[dict], total_elapsed: float) -> None:
    ok     = [r for r in results if r["error"] is None]
    failed = [r for r in results if r["error"] is not None]
    total_rows = sum(r["rows_copied"] for r in results)

    results_sorted = sorted(results, key=lambda r: r["table"])

    print()
    print("=" * 70)
    print(f"  {'TABLE':<35} {'ROWS':>12}  {'TIME':>9}  {'ROWS/S':>8}")
    print("  " + "-" * 68)
    for r in results_sorted:
        status = "  ERROR" if r["error"] else ""
        rps = r["rows_copied"] / r["elapsed_s"] if r["elapsed_s"] > 0 else 0
        print(
            f"  {r['table']:<35} {r['rows_copied']:>12,}  "
            f"{_fmt_duration(r['elapsed_s']):>9}  {rps:>8,.0f}{status}"
        )
    print("  " + "-" * 68)
    print(f"  {'TOTAL':<35} {total_rows:>12,}  {_fmt_duration(total_elapsed):>9}")
    print()
    print(f"  Tables OK     : {len(ok)}")
    print(f"  Tables failed : {len(failed)}")
    print("=" * 70)

    if failed:
        print()
        print("FAILED TABLES:")
        for r in failed:
            print(f"  - {r['table']}: {r['error']}")
        print()
        print("Rerun with: --tables", ",".join(r["table"] for r in failed), "--no-truncate")
        sys.exit(1)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    args = parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s  %(levelname)-8s  [%(threadName)s]  %(message)s",
        datefmt="%H:%M:%S",
    )

    src_args = SourceConnArgs(
        host=args.source_host, port=args.source_port,
        user=args.source_user, password=args.source_pass,
        database=args.source_db,
        ssl_ca=args.ssl_ca,
    )
    tgt_args = TargetConnArgs(
        host=args.target_host, port=args.target_port,
        user=args.target_user, password=args.target_pass,
        dbname=args.target_db,
        ssl_ca=args.ssl_ca,
    )
    filter_tables = [t.strip() for t in args.tables.split(",")] if args.tables else None

    # --- Ensure target schema exists (if --create-tables) ---
    if args.create_tables:
        ensure_schema(tgt_args, args.target_schema)

    # --- Discovery connection (short-lived) ---
    logger.info("Connecting to MariaDB %s:%s db=%s (discovery)", src_args.host, src_args.port, src_args.database)
    disc_conn = open_source_conn(src_args)
    logger.info("Capturing binlog position...")
    binlog_file, binlog_pos = get_binlog_position(disc_conn)
    logger.info("Consistent snapshot opened at %s position %s", binlog_file, binlog_pos)
    tables = discover_tables(disc_conn, src_args.database, filter_tables)
    disc_conn.close()

    if not tables:
        logger.error("No tables found. Check --source-db and --tables arguments.")
        sys.exit(1)

    total = len(tables)
    logger.info(
        "Found %d table(s) to load | workers=%d | batch=%d | create-tables=%s",
        total, args.workers, args.batch_size, args.create_tables,
    )

    # --- Parallel loading ---
    results: list[dict] = []
    completed = 0
    overall_start = time.monotonic()

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=args.workers,
        thread_name_prefix="loader",
    ) as executor:
        future_to_table = {
            executor.submit(
                load_table_task,
                src_args, tgt_args,
                args.target_schema, table,
                args.batch_size, args.no_truncate, args.create_tables,
            ): table
            for table in tables
        }

        for future in concurrent.futures.as_completed(future_to_table):
            result = future.result()
            results.append(result)
            completed += 1

            if result["error"]:
                _tprint(
                    f"[{completed:>3}/{total}] FAILED    {result['table']} — "
                    f"{result['rows_copied']:,} rows before error: {result['error']}"
                )
            else:
                rps = result["rows_copied"] / result["elapsed_s"] if result["elapsed_s"] > 0 else 0
                _tprint(
                    f"[{completed:>3}/{total}] Done      {result['table']} — "
                    f"{result['rows_copied']:,} rows in "
                    f"{_fmt_duration(result['elapsed_s'])} ({rps:,.0f} rows/s)"
                )

    total_elapsed = time.monotonic() - overall_start

    print_binlog_handoff(binlog_file, binlog_pos)
    print_summary(results, total_elapsed)


if __name__ == "__main__":
    main()
