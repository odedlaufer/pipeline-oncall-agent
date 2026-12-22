from pathlib import Path

import duckdb
import pytest

from mcp_servers.warehouse import readonly
from mcp_servers.warehouse.readonly import SqlTimeout, run_readonly_sql
from mcp_servers.warehouse.sql_guard import Policy, SqlBlocked, guard

POLICY = Policy(catalog="warehouse")


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            "select * from raw.green_trips limit 5",
            "SELECT * FROM warehouse.raw.green_trips LIMIT 5",
        ),
        (
            "select * from fct_daily_zone_revenue",
            "SELECT * FROM warehouse.main.fct_daily_zone_revenue LIMIT 1000",
        ),
        ("select 1 union all select 2", "SELECT 1 UNION ALL SELECT 2 LIMIT 1000"),
        (
            "with d as (select * from raw.t) select count(*) from d",
            "WITH d AS (SELECT * FROM warehouse.raw.t) SELECT COUNT(*) FROM d LIMIT 1000",
        ),
        (
            "select column_name from information_schema.columns where table_name = 'x'",
            'SELECT column_name FROM information_schema."columns" '
            "WHERE table_name = 'x' LIMIT 1000",
        ),
        (
            "select * from warehouse.raw.t limit 10 offset 5",
            "SELECT * FROM warehouse.raw.t LIMIT 10 OFFSET 5",
        ),
        ("select * from raw.t fetch first 3 rows only", "SELECT * FROM warehouse.raw.t LIMIT 3"),
        ("select * from raw.t limit 5000", "SELECT * FROM warehouse.raw.t LIMIT 1000"),
        ("from raw.t", "SELECT * FROM warehouse.raw.t LIMIT 1000"),
        ("select * from raw.t;", "SELECT * FROM warehouse.raw.t LIMIT 1000"),
        ("select 1 -- ; drop table raw.t", "SELECT 1 LIMIT 1000"),
        ("select 1 -- */ , (select k from secret.keys) /*", "SELECT 1 LIMIT 1000"),
        (
            "select * from raw.t a join main.m b on a.id = b.id "
            "where a.id in (select id from raw.u)",
            "SELECT * FROM warehouse.raw.t AS a JOIN warehouse.main.m AS b ON a.id = b.id "
            "WHERE a.id IN (SELECT id FROM warehouse.raw.u) LIMIT 1000",
        ),
    ],
)
def test_allowed_queries_are_qualified_and_limited(sql: str, expected: str) -> None:
    assert guard(sql, POLICY).sql == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # A bare name is pinned to the warehouse's main schema, so it can never resolve to a
        # DuckDB system view of the same name (those live in the system catalog).
        ("select * from duckdb_tables", "SELECT * FROM warehouse.main.duckdb_tables LIMIT 1000"),
        # A CTE can only use the CTEs defined before it; a later name means a table.
        (
            "with a as (select * from b), b as (select 1) select * from a",
            "WITH a AS (SELECT * FROM warehouse.main.b), b AS (SELECT 1) "
            "SELECT * FROM a LIMIT 1000",
        ),
    ],
)
def test_names_never_resolve_outside_the_warehouse(sql: str, expected: str) -> None:
    assert guard(sql, POLICY).sql == expected


def test_reports_tables_and_notes() -> None:
    result = guard("with d as (select * from raw.t) select * from d, m limit 5000", POLICY)
    assert result.tables == ("main.m", "raw.t")
    assert result.notes == ("LIMIT 5000 capped at 1000",)


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        ("drop table raw.t", "only SELECT"),
        ("delete from raw.t", "only SELECT"),
        ("insert into raw.t select 1", "only SELECT"),
        ("create table main.x as select 1", "only SELECT"),
        ("select 1; drop table raw.t", "exactly one statement"),
        ("select 1;select 2", "exactly one statement"),
        ("", "exactly one statement"),
        ("pragma database_list", "only SELECT"),
        ("attach 'other.db'", "only SELECT"),
        ("copy (select 1) to 'out.csv'", "only SELECT"),
        ("install httpfs", "only SELECT"),
        ("set threads = 1", "only SELECT"),
        ("call pragma_version()", "only SELECT"),
        ("describe raw.t", "only SELECT"),
        ("select * into main.x from raw.t", "not allowed"),
        ("select * from read_csv('/etc/passwd')", "read_csv"),
        ("select * from read_parquet('s3://bucket/x.parquet')", "read_parquet"),
        ("select * from 'data/secret.parquet'", "reading files"),
        ("select * from glob('*')", "glob"),
        ("select getenv('HOME')", "getenv"),
        ("select current_setting('threads')", "current_setting"),
        ("select * from duckdb_settings()", "duckdb_settings"),
        ("select * from query_table('raw.t')", "query_table"),
        ("select * from information_schema.schemata", "schema information_schema"),
        ("select * from pg_catalog.pg_tables", "schema pg_catalog"),
        ("select * from system.main.duckdb_settings", "catalog system"),
        ("select * from warehouse.information_schema.columns", "without a catalog"),
        ("select * from secret_schema.t", "schema secret_schema"),
        ("select * from raw.t limit (select 5)", "whole number"),
        ("select * from raw.t limit 10%", "whole number"),
        ("select * from raw.t fetch first 50 percent rows only", "whole number"),
        ("select * from raw.t fetch first 5 rows with ties", "whole number"),
        ("select * from (with x as (select 1) select * from x)", "WITH is allowed only"),
        ("selec * from raw.t", "could not parse"),
        ("explain select 1", "only SELECT"),
        ("summarize raw.t", "only SELECT"),
        ("load httpfs", "only SELECT"),
        ("detach warehouse", "only SELECT"),
        ("values (1)", "only SELECT"),
        ("with x as (delete from raw.t returning *) select * from x", "DELETE"),
        ("select * from raw.t union select * from secret.k", "schema secret"),
        ("select (select k from secret.k)", "schema secret"),
        ("select 1 where exists (select 1 from system.main.duckdb_settings)", "catalog system"),
    ],
)
def test_blocked_queries(sql: str, reason: str) -> None:
    with pytest.raises(SqlBlocked, match=reason.replace("(", r"\(")):
        guard(sql, POLICY)


def test_cte_order_and_recursion() -> None:
    sql = "with a as (select 1 x), b as (select * from a) select * from b"
    assert "FROM a" in guard(sql, POLICY).sql
    recursive = (
        "with recursive n(i) as (select 1 union all select i + 1 from n where i < 3) "
        "select * from n"
    )
    assert guard(recursive, POLICY).sql.startswith("WITH RECURSIVE n(i) AS")


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    path = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE SCHEMA raw")
        con.execute("CREATE TABLE raw.green_trips AS SELECT range AS id FROM range(2500)")
        con.execute("CREATE TABLE main.fct AS SELECT 1 AS zone, 9.5 AS revenue")
        con.execute("CREATE SCHEMA secret")
        con.execute("CREATE TABLE secret.keys AS SELECT 'sk-live' AS k")
    (tmp_path / "s.csv").write_text("a\n1\n")
    return path


def test_runs_guarded_sql_read_only(warehouse: Path) -> None:
    result = run_readonly_sql(warehouse, "select count(*) as n from raw.green_trips")
    assert result.columns == ("n",) and result.rows == [(2500,)]
    capped = run_readonly_sql(warehouse, "select id from raw.green_trips limit 5000")
    assert len(capped.rows) == 1000 and capped.notes == ("LIMIT 5000 capped at 1000",)
    assert run_readonly_sql(warehouse, "select * from fct").rows == [(1, 9.5)]
    cols = run_readonly_sql(
        warehouse, "select column_name from information_schema.columns where table_name = 'fct'"
    )
    assert sorted(r[0] for r in cols.rows) == ["revenue", "zone"]
    with pytest.raises(SqlBlocked):
        run_readonly_sql(warehouse, "select * from secret.keys")
    with pytest.raises(duckdb.CatalogException, match="does not exist"):
        run_readonly_sql(warehouse, "select * from duckdb_tables")


def test_connection_blocks_what_the_guard_would(warehouse: Path) -> None:
    # Unguarded SQL straight on the connection: the second layer still refuses it.
    csv = warehouse.parent / "s.csv"
    with readonly.connect(warehouse) as con:
        for sql in [
            f"SELECT * FROM read_csv('{csv}')",
            "CREATE TABLE main.x (i INT)",
            "SET threads = 1",
            f"ATTACH '{warehouse.parent / 'other.db'}'",
            "INSTALL httpfs",
        ]:
            with pytest.raises(duckdb.Error):
                readonly.execute(con, sql)


def test_slow_queries_are_stopped(warehouse: Path) -> None:
    with readonly.connect(warehouse) as con, pytest.raises(SqlTimeout, match=r"0\.3 s"):
        readonly.execute(con, "SELECT count(*) FROM range(100000000000)", timeout_s=0.3)
    with pytest.raises(SqlTimeout):
        run_readonly_sql(
            warehouse,
            "select count(*) from raw.green_trips a, raw.green_trips b, raw.green_trips c, "
            "raw.green_trips d",
            timeout_s=0.3,
        )


def test_missing_warehouse(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        run_readonly_sql(tmp_path / "nope.duckdb", "select 1")
