"""An ordinary database owner on the disposable Compose server."""
from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
import uuid

root = Path(__file__).resolve().parents[1]
compose = ["docker", "compose", "-f", "compose.yaml"]


def sql(statement):
    subprocess.run([*compose, "exec", "-T", "postgres", "psql", "-Xq", "-U", "postgres",
                    "-d", "postgres", "-v", "ON_ERROR_STOP=1"], cwd=root, input=statement,
                   text=True, check=True, timeout=30)


@contextmanager
def database():
    # Use the same project and port for fixture setup and for the application.
    address = subprocess.check_output([*compose, "port", "postgres", "5432"], cwd=root, text=True, timeout=15).strip()
    if address != "127.0.0.1:" + os.getenv("JPGMQ_TEST_PORT", "55432"):
        raise RuntimeError(f"Unexpected PostgreSQL address {address}")
    name = "jpgmq_distribution_" + uuid.uuid4().hex
    try:
        sql(f"CREATE ROLE {name} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'jpgmq-test';")
        sql(f"CREATE DATABASE {name} OWNER {name} TEMPLATE template0;")
        yield dict(os.environ, JPGMQ_JDBC_URL=f"jdbc:postgresql://{address}/{name}",
                   JPGMQ_DB_USER=name, JPGMQ_DB_PASSWORD="jpgmq-test")
    finally:
        try:
            sql(f"DROP DATABASE IF EXISTS {name} WITH (FORCE);")
        finally:
            sql(f"DROP ROLE IF EXISTS {name};")
