# sync_mysql_to_postgres.py
# ETL MySQL -> PostgreSQL (ALL TABLES) with logging + email alert

import os
os.environ["PYTHONUTF8"] = "1"

import sys
import logging
import smtplib
from email.message import EmailMessage
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import mysql.connector
import psycopg
from dotenv import load_dotenv


# =========================
# LOAD ENV
# =========================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))


# =========================
# CONFIG
# =========================
MYSQL = dict(
    host=os.getenv("MYSQL_HOST"),
    port=int(os.getenv("MYSQL_PORT", "3306")),
    database=os.getenv("MYSQL_DB"),
    user=os.getenv("MYSQL_USER"),
    password=os.getenv("MYSQL_PASSWORD"),
    ssl_disabled=False,
    use_pure=True,
)

PG = dict(
    host=os.getenv("PG_HOST", "localhost"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "horas"),
    user=os.getenv("PG_USER", "postgres"),
    password=os.getenv("PG_PASSWORD", ""),
)

PG_SCHEMA = os.getenv("PG_SCHEMA", "raw_horas")

UPDATED_COL_BY_TABLE: Dict[str, str] = {}

CHUNK_SIZE = 5000
EXCLUDE_TABLES = set()


# =========================
# LOGGING
# =========================
def setup_logging(base_dir: str) -> Tuple[logging.Logger, str]:
    logs_dir = os.path.join(base_dir, "logs")
    os.makedirs(logs_dir, exist_ok=True)

    today = datetime.now().strftime("%Y-%m-%d")
    log_path = os.path.join(logs_dir, f"etl_{today}.log")

    logger = logging.getLogger("etl")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")

    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setLevel(logging.INFO)
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    logger.info("==== ETL START ====")
    logger.info(f"Log file: {log_path}")

    return logger, log_path


# =========================
# EMAIL ALERTS
# =========================
def send_failure_email(subject: str, body: str, logger: logging.Logger):
    to_raw = os.getenv("ALERT_EMAIL_TO", "") or os.getenv("EMAIL_DESTINO", "")
    from_email = os.getenv("ALERT_EMAIL_FROM") or os.getenv("SMTP_FROM_EMAIL")
    host = os.getenv("SMTP_HOST")
    port = int(os.getenv("SMTP_PORT", "587"))
    user = os.getenv("SMTP_USER") or os.getenv("SMTP_USERNAME")
    password = os.getenv("SMTP_PASSWORD")

    if not all([to_raw, from_email, host, user, password]):
        logger.warning("Email de alerta não configurado (variáveis SMTP/ALERT ausentes no .env).")
        return

    to_emails = [e.strip() for e in to_raw.replace(";", ",").split(",") if e.strip()]

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = from_email
    msg["To"] = ", ".join(to_emails)
    msg.set_content(body)

    try:
        with smtplib.SMTP(host, port, timeout=30) as smtp:
            smtp.ehlo()
            smtp.starttls()
            smtp.login(user, password)
            smtp.send_message(msg)

        logger.info(f"Alerta enviado para: {to_emails}")

    except Exception:
        logger.exception("Falha ao enviar email de alerta.")


# =========================
# HELPERS
# =========================
def qident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def pg_table_exists(pg_conn, schema: str, table: str) -> bool:
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = %s
              AND table_name = %s
            """,
            (schema, table),
        )
        return cur.fetchone() is not None


def ensure_schema_and_state_table(pg_conn):
    with pg_conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {qident(PG_SCHEMA)};")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {qident(PG_SCHEMA)}._etl_state (
                table_name text PRIMARY KEY,
                last_watermark_ts timestamptz,
                last_pk_value bigint,
                updated_at timestamptz DEFAULT now()
            );
            """
        )
    pg_conn.commit()


def get_state(pg_conn, table_name: str) -> Tuple[Optional[datetime], Optional[int]]:
    with pg_conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT last_watermark_ts, last_pk_value
            FROM {qident(PG_SCHEMA)}._etl_state
            WHERE table_name = %s
            """,
            (table_name,),
        )

        row = cur.fetchone()

        if not row:
            return None, None

        return row[0], row[1]


def set_state(pg_conn, table_name: str, last_ts: Optional[datetime], last_pk: Optional[int]):
    with pg_conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO {qident(PG_SCHEMA)}._etl_state
                (table_name, last_watermark_ts, last_pk_value, updated_at)
            VALUES
                (%s, %s, %s, now())
            ON CONFLICT (table_name)
            DO UPDATE SET
                last_watermark_ts = EXCLUDED.last_watermark_ts,
                last_pk_value = EXCLUDED.last_pk_value,
                updated_at = now();
            """,
            (table_name, last_ts, last_pk),
        )

    pg_conn.commit()


def list_mysql_tables(mysql_conn) -> List[str]:
    q = """
    SELECT TABLE_NAME
    FROM information_schema.TABLES
    WHERE TABLE_SCHEMA = %s
      AND TABLE_TYPE = 'BASE TABLE'
    ORDER BY TABLE_NAME;
    """

    with mysql_conn.cursor() as cur:
        cur.execute(q, (MYSQL["database"],))
        return [r[0] for r in cur.fetchall()]


def get_mysql_columns(mysql_conn, table: str) -> List[str]:
    with mysql_conn.cursor() as cur:
        cur.execute(f"SHOW COLUMNS FROM `{MYSQL['database']}`.`{table}`;")
        return [r[0] for r in cur.fetchall()]


def get_mysql_column_meta(mysql_conn, table: str) -> Dict[str, Dict[str, str]]:
    q = """
    SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = %s
      AND TABLE_NAME = %s
    """

    meta: Dict[str, Dict[str, str]] = {}

    with mysql_conn.cursor() as cur:
        cur.execute(q, (MYSQL["database"], table))

        for col, data_type, col_type in cur.fetchall():
            meta[col] = {
                "data_type": (data_type or "").lower(),
                "column_type": (col_type or "").lower(),
            }

    return meta


def mysql_primary_key_columns(mysql_conn, table: str) -> List[str]:
    q = """
    SELECT k.COLUMN_NAME
    FROM information_schema.TABLE_CONSTRAINTS t
    JOIN information_schema.KEY_COLUMN_USAGE k
      ON t.CONSTRAINT_NAME = k.CONSTRAINT_NAME
     AND t.TABLE_SCHEMA = k.TABLE_SCHEMA
     AND t.TABLE_NAME = k.TABLE_NAME
    WHERE t.CONSTRAINT_TYPE = 'PRIMARY KEY'
      AND t.TABLE_SCHEMA = %s
      AND t.TABLE_NAME = %s
    ORDER BY k.ORDINAL_POSITION;
    """

    with mysql_conn.cursor() as cur:
        cur.execute(q, (MYSQL["database"], table))
        return [r[0] for r in cur.fetchall()]


def is_integer_like(mysql_conn, table: str, col: str) -> bool:
    with mysql_conn.cursor() as cur:
        cur.execute(
            """
            SELECT DATA_TYPE
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = %s
              AND TABLE_NAME = %s
              AND COLUMN_NAME = %s
            """,
            (MYSQL["database"], table, col),
        )

        row = cur.fetchone()

        if not row:
            return False

        return row[0].lower() in (
            "int",
            "bigint",
            "mediumint",
            "smallint",
            "tinyint",
        )


def ensure_etl_columns(pg_conn, table: str):
    with pg_conn.cursor() as cur:
        cur.execute(
            f"""
            ALTER TABLE {qident(PG_SCHEMA)}.{qident(table)}
            ADD COLUMN IF NOT EXISTS _etl_synced_at timestamptz,
            ADD COLUMN IF NOT EXISTS _etl_synced_date date;
            """
        )

    pg_conn.commit()


def ensure_unique_index_on_pk(pg_conn, table: str, pk_cols: List[str]):
    if not pk_cols:
        return

    idx_name = f"{table}__pk_uniq"
    cols_sql = ", ".join(qident(c) for c in pk_cols)

    with pg_conn.cursor() as cur:
        cur.execute(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS {qident(idx_name)}
            ON {qident(PG_SCHEMA)}.{qident(table)} ({cols_sql});
            """
        )

    pg_conn.commit()


def fetch_mysql_rows(mysql_conn, table: str, cols: List[str], where_sql: str, params: Tuple):
    col_sql = ", ".join([f"`{c}`" for c in cols])
    q = f"SELECT {col_sql} FROM `{MYSQL['database']}`.`{table}` {where_sql}"

    cur = mysql_conn.cursor(dictionary=True)
    cur.execute(q, params)

    while True:
        rows = cur.fetchmany(CHUNK_SIZE)

        if not rows:
            break

        yield rows

    cur.close()


def normalize_value_for_postgres(col_meta: Dict[str, Dict[str, str]], column: str, val):
    if val is None:
        return None

    info = col_meta.get(column, {})
    data_type = info.get("data_type", "")
    column_type = info.get("column_type", "")

    if data_type == "tinyint" and column_type.startswith("tinyint(1"):
        if isinstance(val, (int, bool)):
            return bool(int(val))
        return val

    if data_type == "bit" and column_type.startswith("bit(1"):
        if isinstance(val, (bytes, bytearray)) and len(val) == 1:
            return bool(val[0])
        if isinstance(val, (int, bool)):
            return bool(int(val))
        return val

    return val


def upsert_pg(pg_conn, table: str, rows: List[dict], pk_cols: List[str], col_meta: Dict[str, Dict[str, str]]) -> int:
    if not rows:
        return 0

    now = datetime.now()

    src_cols = list(rows[0].keys())
    all_cols = src_cols + ["_etl_synced_at", "_etl_synced_date"]

    values = []

    for r in rows:
        row_vals = []

        for c in src_cols:
            val = r.get(c)
            val = normalize_value_for_postgres(col_meta, c, val)
            row_vals.append(val)

        row_vals.append(now)
        row_vals.append(now.date())

        values.append(tuple(row_vals))

    cols_sql = ", ".join(qident(c) for c in all_cols)
    placeholders = ", ".join(["%s"] * len(all_cols))

    if pk_cols:
        conflict_cols = ", ".join(qident(c) for c in pk_cols)
        set_cols = [c for c in all_cols if c not in pk_cols]

        set_sql = ", ".join(
            [f"{qident(c)} = EXCLUDED.{qident(c)}" for c in set_cols]
        )

        sql = f"""
        INSERT INTO {qident(PG_SCHEMA)}.{qident(table)} ({cols_sql})
        VALUES ({placeholders})
        ON CONFLICT ({conflict_cols})
        DO UPDATE SET {set_sql};
        """
    else:
        sql = f"""
        INSERT INTO {qident(PG_SCHEMA)}.{qident(table)} ({cols_sql})
        VALUES ({placeholders});
        """

    with pg_conn.cursor() as cur:
        cur.executemany(sql, values)

    pg_conn.commit()

    return len(rows)


def full_refresh_table(logger: logging.Logger, mysql_conn, pg_conn, table: str):
    if not pg_table_exists(pg_conn, PG_SCHEMA, table):
        logger.warning(
            f"PULANDO '{table}': não existe no Postgres ({PG_SCHEMA}.{table}). Migre/crie primeiro."
        )
        return

    logger.info(f"FULL REFRESH: {table}")

    mysql_cols = get_mysql_columns(mysql_conn, table)
    pk_cols = mysql_primary_key_columns(mysql_conn, table)
    col_meta = get_mysql_column_meta(mysql_conn, table)

    ensure_etl_columns(pg_conn, table)
    ensure_unique_index_on_pk(pg_conn, table, pk_cols)

    with pg_conn.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE {qident(PG_SCHEMA)}.{qident(table)};")

    pg_conn.commit()

    total = 0

    for chunk in fetch_mysql_rows(mysql_conn, table, mysql_cols, "", tuple()):
        total += upsert_pg(pg_conn, table, chunk, pk_cols, col_meta)

    set_state(pg_conn, table, None, None)

    logger.info(f"OK: {total} linhas (full refresh)")


def sync_table(logger: logging.Logger, mysql_conn, pg_conn, table: str):
    if table in EXCLUDE_TABLES:
        logger.info(f"SKIP (excluded): {table}")
        return

    if not pg_table_exists(pg_conn, PG_SCHEMA, table):
        logger.warning(
            f"PULANDO '{table}': não existe no Postgres ({PG_SCHEMA}.{table}). Migre/crie primeiro."
        )
        return

    logger.info(f"=== Sync {table} ===")

    mysql_cols = get_mysql_columns(mysql_conn, table)
    pk_cols = mysql_primary_key_columns(mysql_conn, table)
    col_meta = get_mysql_column_meta(mysql_conn, table)

    ensure_etl_columns(pg_conn, table)
    ensure_unique_index_on_pk(pg_conn, table, pk_cols)

    updated_col = UPDATED_COL_BY_TABLE.get(table)
    last_ts, last_pk = get_state(pg_conn, table)

    total = 0

    if updated_col and updated_col in mysql_cols:
        if last_ts is None:
            where_sql = f"ORDER BY `{updated_col}` ASC"
            params = tuple()
        else:
            where_sql = f"WHERE `{updated_col}` > %s ORDER BY `{updated_col}` ASC"
            params = (last_ts,)

        max_ts = last_ts

        for chunk in fetch_mysql_rows(mysql_conn, table, mysql_cols, where_sql, params):
            for r in chunk:
                ts = r.get(updated_col)

                if ts and (max_ts is None or ts > max_ts):
                    max_ts = ts

            total += upsert_pg(pg_conn, table, chunk, pk_cols, col_meta)

        set_state(pg_conn, table, max_ts, last_pk)

        logger.info(f"OK: {total} linhas upsert | watermark_ts={max_ts}")
        return

    pk_num = pk_cols[0] if pk_cols else None

    if not pk_num or pk_num not in mysql_cols or not is_integer_like(mysql_conn, table, pk_num):
        logger.warning(
            f"Aviso: '{table}' sem coluna de atualização e sem PK numérica. Fazendo FULL refresh."
        )
        full_refresh_table(logger, mysql_conn, pg_conn, table)
        return

    if last_pk is None:
        where_sql = f"ORDER BY `{pk_num}` ASC"
        params = tuple()
    else:
        where_sql = f"WHERE `{pk_num}` > %s ORDER BY `{pk_num}` ASC"
        params = (last_pk,)

    max_pk = last_pk

    for chunk in fetch_mysql_rows(mysql_conn, table, mysql_cols, where_sql, params):
        for r in chunk:
            pkv = r.get(pk_num)

            if pkv is not None and (max_pk is None or int(pkv) > int(max_pk)):
                max_pk = int(pkv)

        total += upsert_pg(pg_conn, table, chunk, pk_cols, col_meta)

    set_state(pg_conn, table, last_ts, max_pk)

    logger.info(f"OK: {total} linhas upsert | last_pk={max_pk}")


def tail_file(path: str, n_lines: int = 120) -> str:
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()
            return "".join(lines[-n_lines:])
    except Exception:
        return "Não consegui ler o arquivo de log."


def main() -> int:
    logger, log_path = setup_logging(BASE_DIR)

    mysql_conn = None
    pg_conn = None
    had_errors = False

    try:
        logger.info(
            f"MySQL DB: {MYSQL.get('database')} @ {MYSQL.get('host')}:{MYSQL.get('port')}"
        )
        logger.info(
            f"Postgres DB: {PG.get('dbname')} schema: {PG_SCHEMA} @ {PG.get('host')}:{PG.get('port')}"
        )

        mysql_conn = mysql.connector.connect(**MYSQL)
        pg_conn = psycopg.connect(**PG)

        ensure_schema_and_state_table(pg_conn)

        tables = list_mysql_tables(mysql_conn)
        tables = [t for t in tables if t not in EXCLUDE_TABLES]

        logger.info(f"Tabelas encontradas no MySQL: {len(tables)}")

        start = datetime.now()

        for t in tables:
            try:
                sync_table(logger, mysql_conn, pg_conn, t)
            except Exception:
                had_errors = True
                logger.exception(f"ERRO ao sincronizar tabela '{t}' (continuando para a próxima)")

        elapsed = datetime.now() - start

        logger.info(f"==== ETL END | duração: {elapsed} ====")

        if had_errors:
            subject = "ETL MySQL -> PostgreSQL com ERROS"
            body = (
                "O ETL executou, mas houve erro em uma ou mais tabelas.\n\n"
                f"Data/hora: {datetime.now()}\n"
                f"Projeto: {BASE_DIR}\n"
                f"Log: {log_path}\n\n"
                "---- Últimas linhas do log ----\n"
                f"{tail_file(log_path)}\n"
            )

            send_failure_email(subject, body, logger)

            return 2

        return 0

    except Exception:
        logger.exception("ERRO FATAL no ETL")

        subject = "ETL MySQL -> PostgreSQL FALHA FATAL"
        body = (
            "O ETL falhou antes de concluir.\n\n"
            f"Data/hora: {datetime.now()}\n"
            f"Projeto: {BASE_DIR}\n"
            f"Log: {log_path}\n\n"
            "---- Últimas linhas do log ----\n"
            f"{tail_file(log_path)}\n"
        )

        send_failure_email(subject, body, logger)

        return 1

    finally:
        try:
            if mysql_conn:
                mysql_conn.close()
        except Exception:
            pass

        try:
            if pg_conn:
                pg_conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())