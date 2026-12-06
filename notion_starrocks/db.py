"""Thin StarRocks access layer.

Statements are sent as fully rendered SQL with escaped literals (no server-side
placeholders), the same approach dag_pipeline/write_service_work.py uses, since
StarRocks' FE handles plain literals most reliably.
"""
from __future__ import annotations

import contextlib
import queue
from datetime import date, datetime, timezone
from typing import Any, Iterable, Iterator

import pymysql
import pymysql.cursors

from . import config


def lit(value: Any) -> str:
    """Render a Python value as a StarRocks SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, datetime):
        return "'" + value.strftime("%Y-%m-%d %H:%M:%S") + "'"
    if isinstance(value, date):
        return "'" + value.isoformat() + "'"
    text = str(value).replace("\x00", "")
    text = text.replace("\\", "\\\\").replace("'", "\\'")
    return "'" + text + "'"


def lit_list(values: Iterable[Any]) -> str:
    return "(" + ", ".join(lit(v) for v in values) + ")"


def like_pattern(text: str) -> str:
    """A LIKE pattern matching `text` anywhere, with wildcards escaped."""
    esc = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return "%" + esc + "%"


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


class _Pool:
    """A small connection pool; StarRocks FE connections are cheap but not free."""

    def __init__(self, size: int = 8):
        self._idle: "queue.LifoQueue[pymysql.connections.Connection]" = queue.LifoQueue(size)

    def _connect(self, database: str | None) -> pymysql.connections.Connection:
        return pymysql.connect(
            host=config.DB_HOST,
            port=config.DB_PORT,
            user=config.DB_USER,
            password=config.DB_PASSWORD,
            database=database,
            charset="utf8mb4",
            autocommit=True,
            cursorclass=pymysql.cursors.DictCursor,
            connect_timeout=10,
            read_timeout=300,
            write_timeout=300,
        )

    @contextlib.contextmanager
    def connection(self) -> Iterator[pymysql.connections.Connection]:
        try:
            conn = self._idle.get_nowait()
            try:
                conn.ping(False)
            except Exception:
                with contextlib.suppress(Exception):
                    conn.close()
                conn = self._connect(config.DB_NAME)
        except queue.Empty:
            conn = self._connect(config.DB_NAME)
        broken = False
        try:
            yield conn
        except (pymysql.err.OperationalError, pymysql.err.InterfaceError):
            broken = True
            raise
        finally:
            if broken:
                with contextlib.suppress(Exception):
                    conn.close()
            else:
                try:
                    self._idle.put_nowait(conn)
                except queue.Full:
                    conn.close()

    def close_all(self) -> None:
        while True:
            try:
                self._idle.get_nowait().close()
            except queue.Empty:
                return


pool = _Pool()


def query(sql: str) -> list[dict[str, Any]]:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(sql)
        return list(cur.fetchall())


def query_one(sql: str) -> dict[str, Any] | None:
    rows = query(sql)
    return rows[0] if rows else None


def execute(sql: str) -> int:
    with pool.connection() as conn, conn.cursor() as cur:
        return cur.execute(sql)


def insert_rows(table: str, columns: list[str], rows: list[list[Any]], batch: int = 200) -> None:
    """INSERT literal VALUES in batches. On PRIMARY KEY tables this is an upsert."""
    cols = ", ".join(columns)
    for start in range(0, len(rows), batch):
        values = ", ".join(lit_list(r) for r in rows[start : start + batch])
        execute(f"INSERT INTO {table} ({cols}) VALUES {values}")


def init_schema() -> None:
    """Create the database and tables if they do not exist yet."""
    from .schema import statements

    conn = pool._connect(None)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{config.DB_NAME}`")
            cur.execute(f"USE `{config.DB_NAME}`")
            for stmt in statements(config.REPLICATION_NUM):
                cur.execute(stmt)
    finally:
        conn.close()
