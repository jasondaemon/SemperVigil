"""Run normal queue jobs using the collector's restricted database and network setup."""

import os
import socket

import psycopg

from . import worker
from .db import DBConn


def connect_guarded():
    raw = psycopg.connect(os.environ["SV_DB_URL"], connect_timeout=3)
    conn = DBConn(raw, "postgres")
    try:
        conn.execute("SET TRANSACTION READ ONLY")
        if conn.execute("SELECT current_database(), current_user").fetchone() != (
            "sempervigil_darkstart", "sempervigil_darkstart",
        ):
            raise RuntimeError("Unexpected breach worker database")
        if not conn.execute("SELECT 1 FROM schema_migrations WHERE version = %s",
                            ("pg_breach_intake_083",)).fetchone():
            raise RuntimeError("Breach intake schema is missing")
        conn.commit()
        return conn
    except BaseException:
        conn.close()
        raise


def main():
    if os.environ.get("SV_BREACH_GATEWAY_ORIGIN") != "http://breach-gateway:8080":
        raise RuntimeError("Expected the existing production authority gateway")
    worker.init_db = connect_guarded
    return worker.run_loop(socket.gethostname(), 5, ["breach_check"], queue_name="breach", lease_seconds=900)


if __name__ == "__main__":
    raise SystemExit(main())
