import re
from typing import Any, Literal

from backend.core.catalog import get_numeric_query_columns
from backend.core.sql_validator import escape_sql_literal

_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_AGG_TERM_RE = re.compile(
    r"^(?:count|sum|avg|min|max|uniq|uniqExact|uniq_exact|p50|p95|p99)\(\s*(?:\*|[a-zA-Z_][a-zA-Z0-9_]*)?\s*\)(?:\s+as\s+[a-zA-Z_][a-zA-Z0-9_]*)?$",
    re.IGNORECASE,
)
_NUMERIC_PIPE_COLUMNS = get_numeric_query_columns() | frozenset({"metric_value", "error_line", "error_col"})


class PipeCompilerError(Exception):
    pass


def _validate_ident(token: str) -> str:
    if not _IDENT_RE.fullmatch(token):
        raise PipeCompilerError(f"Invalid identifier: {token}")
    return token


def _validate_aggs(raw_aggs: str) -> str:
    parts = [part.strip() for part in raw_aggs.split(",") if part.strip()]
    if not parts:
        raise PipeCompilerError("stats requires at least one aggregate expression")
    for part in parts:
        if not _AGG_TERM_RE.fullmatch(part):
            raise PipeCompilerError(f"Invalid aggregate expression: {part}")
    return ", ".join(parts)


def _ident_list(tokens: list[str]) -> list[str]:
    return [_validate_ident(name) for name in re.split(r"[\s,]+", " ".join(tokens)) if name]


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def _parse_stage(stage_str: str) -> list[str]:
    tokens = []
    current = ""
    in_quotes = False
    quote_char = None
    for char in stage_str:
        if in_quotes:
            current += char
            if char == quote_char:
                tokens.append(current)
                current = ""
                in_quotes = False
                quote_char = None
        elif char in ('"', "'"):
            if current:
                tokens.append(current)
                current = ""
            current += char
            in_quotes = True
            quote_char = char
        elif char.isspace():
            if current:
                tokens.append(current)
                current = ""
        else:
            current += char
    if current:
        tokens.append(current)
    return tokens


def _compile_expr(tokens: list[str], params: dict, dialect: str) -> str:
    if not tokens:
        return ""
    if len(tokens) >= 3:
        lhs = tokens[0]
        op = tokens[1]
        rhs = " ".join(tokens[2:])
        if not _IDENT_RE.fullmatch(lhs):
            raise PipeCompilerError(f"Invalid identifier: {lhs}")
        if op not in ("=", "!=", ">", "<", ">=", "<=", "~", "!~"):
            raise PipeCompilerError(f"Invalid operator: {op}")

        param_name = f"p_{len(params)}"
        val = _unquote(rhs)

        if op == "~":
            sql_op = "match" if dialect == "clickhouse" else "REGEXP"
            if dialect == "clickhouse":
                params[param_name] = val
                return f"{sql_op}({lhs}, %({param_name})s)"
            else:
                params[param_name] = val
                return f"{lhs} {sql_op} %({param_name})s"
        elif op == "!~":
            sql_op = "NOT match" if dialect == "clickhouse" else "NOT REGEXP"
            if dialect == "clickhouse":
                params[param_name] = val
                return f"NOT match({lhs}, %({param_name})s)"
            else:
                params[param_name] = val
                return f"{lhs} {sql_op} %({param_name})s"

        params[param_name] = val
        return f"{lhs} {op} %({param_name})s"
    raise PipeCompilerError(f"Invalid filter expression: {' '.join(tokens)}")


def compile_pipe_to_sql(
    pipe: str, dialect: Literal["clickhouse", "duckdb"] = "clickhouse", default_table: str = "logs"
) -> tuple[str, dict]:
    stages = [s.strip() for s in pipe.split("|") if s.strip()]
    if not stages:
        return f"SELECT * FROM {default_table}", {}

    table = _validate_ident(default_table)
    where_exprs = []
    fields = "*"
    group_by = []
    order_by = ""
    limit = ""

    params: dict[str, Any] = {}

    first_tokens = _parse_stage(stages[0])
    if not first_tokens or first_tokens[0].lower() not in ("where", "fields", "stats", "sort", "limit"):
        where_exprs.append(_compile_expr(first_tokens, params, dialect))
        stages = stages[1:]

    for stage in stages:
        tokens = _parse_stage(stage)
        if not tokens:
            continue
        cmd = tokens[0].lower()
        if cmd == "where":
            if len(tokens) < 2:
                raise PipeCompilerError("where requires a filter expression")
            where_exprs.append(_compile_expr(tokens[1:], params, dialect))
        elif cmd == "fields":
            cols = _ident_list(tokens[1:])
            if not cols:
                raise PipeCompilerError("fields requires at least one column")
            fields = ", ".join(cols)
        elif cmd == "stats":
            by_idx = -1
            for i, t in enumerate(tokens):
                if t.lower() == "by":
                    by_idx = i
                    break
            if by_idx != -1:
                aggs = _validate_aggs(" ".join(tokens[1:by_idx]))
                dims = _ident_list(tokens[by_idx + 1 :])
                if not dims:
                    raise PipeCompilerError("stats by requires at least one grouping column")
                fields = f"{', '.join(dims)}, {aggs}"
                group_by = dims
            else:
                fields = _validate_aggs(" ".join(tokens[1:]))
        elif cmd == "sort":
            if len(tokens) not in (2, 3):
                raise PipeCompilerError("sort expects `<column> [ASC|DESC]`")
            col = tokens[1]
            if not _IDENT_RE.fullmatch(col) and not _AGG_TERM_RE.fullmatch(col):
                raise PipeCompilerError(f"Invalid sort column: {col}")
            direction = tokens[2] if len(tokens) > 2 else "ASC"
            if direction.upper() not in ("ASC", "DESC"):
                raise PipeCompilerError(f"Invalid sort direction: {direction}")
            order_by = f"ORDER BY {col} {direction}"
        elif cmd == "limit":
            if len(tokens) != 2 or not re.fullmatch(r"[0-9]+", tokens[1]):
                raise PipeCompilerError(f"Invalid limit: {' '.join(tokens[1:])}")
            limit_val = int(tokens[1])
            if limit_val < 1 or limit_val > 10000:
                raise PipeCompilerError(f"Limit out of range: {limit_val}")
            limit = f"LIMIT {limit_val}"
        else:
            raise PipeCompilerError(f"Unknown pipe command: {cmd}")

    sql = f"SELECT {fields} FROM {table}"
    if where_exprs:
        sql += " WHERE " + " AND ".join(filter(None, where_exprs))
    if group_by:
        sql += " GROUP BY " + ", ".join(group_by)
    if order_by:
        sql += f" {order_by}"
    if limit:
        sql += f" {limit}"

    return sql, params


def compile_pipe_to_clickhouse_sql(pipe: str, default_table: str = "logs") -> str:
    """Compile a pipe query into literal ClickHouse SQL suitable for `validate_user_sql`."""
    sql, params = compile_pipe_to_sql(pipe, dialect="clickhouse", default_table=default_table)

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        val = str(params.get(key, ""))
        before = sql[: match.start()].rstrip()
        if re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", val) and not before.endswith(","):
            col_match = re.search(r"([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:>=|<=|!=|=|>|<)\s*$", before)
            if col_match and col_match.group(1).lower() in _NUMERIC_PIPE_COLUMNS:
                return val
        escaped = escape_sql_literal(val.replace("\\", "\\\\"))
        return f"'{escaped}'"

    return re.sub(r"%\((p_\d+)\)s", _replace, sql)
