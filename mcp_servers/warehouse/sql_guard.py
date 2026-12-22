"""SQL guard for agent-written queries (SAFE-2).

A query is allowed only if sqlglot parses it as exactly one SELECT (set operations and CTEs
included) that reads tables of the allowed schemas or allowlisted system tables. The guard returns
the SQL to run: every table is fully qualified, so a bare name can never resolve to a DuckDB system
view, and the outer LIMIT is added or capped at the policy maximum. Anything else is blocked with a
reason the agent can act on and the tool_calls log can record.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

from mcp_servers.common.tools import Blocked

DIALECT = "duckdb"

# Function names (lower case) that read files, the environment or settings, or run SQL text.
_BLOCKED_FUNCTIONS = frozenset(
    {"getenv", "current_setting", "query", "query_table", "glob", "sniff_csv", "load_extension"}
)
_BLOCKED_PREFIXES = ("read_", "duckdb_", "pragma_", "sqlite_", "parquet_", "iceberg_", "delta_")
_BLOCKED_NODES: tuple[type, ...] = (
    exp.DDL,
    exp.DML,
    exp.Command,
    exp.Pragma,
    exp.Set,
    exp.Attach,
    exp.Detach,
    exp.Install,
    exp.Use,
    exp.Transaction,
    exp.Commit,
    exp.Rollback,
    exp.Describe,
    exp.Into,
)


class SqlBlocked(Blocked):
    """The query is not allowed; str(error) is the reason."""


@dataclass(frozen=True)
class Policy:
    catalog: str  # the warehouse's DuckDB catalog (current_database())
    schemas: frozenset[str] = frozenset({"raw", "main"})
    default_schema: str = "main"
    system_tables: frozenset[tuple[str, str]] = frozenset(
        {("information_schema", "tables"), ("information_schema", "columns")}
    )
    max_limit: int = 1000


@dataclass(frozen=True)
class Guarded:
    sql: str
    tables: tuple[str, ...]
    notes: tuple[str, ...] = field(default=())


def _function_name(node: exp.Func) -> str:
    if isinstance(node, exp.Anonymous):
        return str(node.this).lower()
    return node.sql_name().lower()


def _check_functions(tree: exp.Expression) -> None:
    for func in tree.find_all(exp.Func):
        name = _function_name(func)
        if name in _BLOCKED_FUNCTIONS or name.startswith(_BLOCKED_PREFIXES):
            raise SqlBlocked(f"function {name}() is not allowed")


def _qualify(table: exp.Table, policy: Policy, ctes: set[str]) -> str | None:
    """Pins table to the warehouse catalog and an allowed schema; None for a CTE reference."""
    if not isinstance(table.this, exp.Identifier):
        raise SqlBlocked("table functions are not allowed; read tables by name")
    name, schema, catalog = table.name, table.db, table.catalog
    if "." in name or "/" in name:
        raise SqlBlocked(f"reading files is not allowed: {name}")
    if not schema and not catalog and name.lower() in ctes:
        return None
    schema = (schema or policy.default_schema).lower()
    if (schema, name.lower()) in policy.system_tables:
        if catalog:
            raise SqlBlocked(f"use {schema}.{name} without a catalog")
        return f"{schema}.{name}"
    if catalog and catalog.lower() != policy.catalog.lower():
        raise SqlBlocked(f"catalog {catalog} is not allowed")
    if schema not in policy.schemas:
        allowed = ", ".join(sorted(policy.schemas))
        raise SqlBlocked(f"schema {schema} is not allowed (allowed: {allowed})")
    table.set("catalog", exp.to_identifier(policy.catalog))
    table.set("db", exp.to_identifier(schema))
    return f"{schema}.{name}"


def _qualify_all(tree: exp.Expression, policy: Policy, ctes: set[str], seen: list[str]) -> None:
    for table in list(tree.find_all(exp.Table)):
        qualified = _qualify(table, policy, ctes)
        if qualified:
            seen.append(qualified)


def _limit(root: exp.Query, policy: Policy) -> str | None:
    """Adds or caps the outer LIMIT (FETCH FIRST n ROWS ONLY counts as LIMIT n)."""
    node = root.args.get("limit")
    if node is None:
        root.set("limit", exp.Limit(expression=exp.Literal.number(policy.max_limit)))
        return f"added LIMIT {policy.max_limit}"
    value = node.args.get("count") if isinstance(node, exp.Fetch) else node.expression
    options = node.args.get("limit_options")
    if (options and (options.args.get("percent") or options.args.get("with_ties"))) or not (
        isinstance(value, exp.Literal) and not value.is_string and value.this.isdigit()
    ):
        raise SqlBlocked("LIMIT must be a whole number of rows")
    rows = min(int(value.this), policy.max_limit)
    root.set("limit", exp.Limit(expression=exp.Literal.number(rows)))
    if int(value.this) > policy.max_limit:
        return f"LIMIT {value.this} capped at {policy.max_limit}"
    return None


def guard(sql: str, policy: Policy) -> Guarded:
    """The SQL to run for this query, or SqlBlocked with the reason."""
    try:
        statements = [s for s in sqlglot.parse(sql, read=DIALECT) if s is not None]
    except ParseError as e:
        raise SqlBlocked(f"could not parse the query: {str(e).splitlines()[0]}") from e
    if len(statements) != 1:
        raise SqlBlocked("send exactly one statement")
    root = statements[0]
    if not isinstance(root, exp.Select | exp.SetOperation):
        raise SqlBlocked(f"only SELECT is allowed, not {root.key.upper()}")
    for node in root.walk():
        if isinstance(node, _BLOCKED_NODES):
            raise SqlBlocked(f"{node.key.upper()} is not allowed")
    _check_functions(root)

    # CTEs are allowed only at the top, and each one sees only the CTEs defined before it, so a
    # CTE name can never stand in for a catalog object that DuckDB would resolve instead.
    with_ = root.args.get("with_")
    ctes = list(with_.expressions) if with_ else []
    for node in root.find_all(exp.With):
        if node is not with_:
            raise SqlBlocked("WITH is allowed only at the start of the query")
    recursive = bool(with_ and with_.args.get("recursive"))
    tables: list[str] = []
    defined: set[str] = set()
    for cte in ctes:
        alias = cte.alias_or_name.lower()
        _qualify_all(cte.this, policy, defined | ({alias} if recursive else set()), tables)
        defined.add(alias)
    if with_:
        with_.pop()
    _qualify_all(root, policy, defined, tables)
    if ctes:
        root.set("with_", exp.With(expressions=ctes, recursive=recursive))

    notes = [n for n in [_limit(root, policy)] if n]
    # Comments are dropped: the SQL that runs is exactly what was checked.
    return Guarded(
        sql=root.sql(dialect=DIALECT, comments=False),
        tables=tuple(sorted(set(tables))),
        notes=tuple(notes),
    )
