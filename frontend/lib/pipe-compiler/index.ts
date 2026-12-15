import { GENERATED_NUMERIC_QUERY_COLUMNS, GENERATED_VIRTUAL_CSV_COLUMNS } from '@/lib/generated/catalogMeta.generated';

export class PipeCompilerError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'PipeCompilerError';
  }
}

function parseStage(stageStr: string): string[] {
  const tokens: string[] = [];
  let current = '';
  let inQuotes = false;
  let quoteChar: string | null = null;

  for (const char of stageStr) {
    if (inQuotes) {
      current += char;
      if (char === quoteChar) {
        tokens.push(current);
        current = '';
        inQuotes = false;
        quoteChar = null;
      }
    } else if (char === '"' || char === "'") {
      if (current) {
        tokens.push(current);
        current = '';
      }
      current += char;
      inQuotes = true;
      quoteChar = char;
    } else if (/\s/.test(char)) {
      if (current) {
        tokens.push(current);
        current = '';
      }
    } else {
      current += char;
    }
  }
  if (current) {
    tokens.push(current);
  }
  return tokens;
}

const IDENT_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const AGG_TERM_RE =
  /^(?:count|sum|avg|min|max|uniq|uniqExact|uniq_exact|p50|p95|p99)\(\s*(?:\*|[a-zA-Z_][a-zA-Z0-9_]*)?\s*\)(?:\s+as\s+[a-zA-Z_][a-zA-Z0-9_]*)?$/i;

function validateIdent(token: string): string {
  if (!IDENT_RE.test(token)) {
    throw new PipeCompilerError(`Invalid identifier: ${token}`);
  }
  return token;
}

function identList(tokens: string[]): string[] {
  return tokens.join(' ').split(/[\s,]+/).filter(Boolean).map(validateIdent);
}

function unquote(value: string): string {
  if (value.length >= 2 && value[0] === value[value.length - 1] && (value[0] === "'" || value[0] === '"')) {
    return value.slice(1, -1);
  }
  return value;
}

function validateAggs(rawAggs: string): string {
  const parts = rawAggs.split(',').map((p) => p.trim()).filter(Boolean);
  if (parts.length === 0) {
    throw new PipeCompilerError('stats requires at least one aggregate expression');
  }
  for (const part of parts) {
    if (!AGG_TERM_RE.test(part)) {
      throw new PipeCompilerError(`Invalid aggregate expression: ${part}`);
    }
  }
  return parts.join(', ');
}

function compileExpr(tokens: string[], params: Record<string, unknown>, dialect: 'clickhouse' | 'duckdb'): string {
  if (tokens.length === 0) return '';
  if (tokens.length >= 3) {
    const lhs = tokens[0];
    const op = tokens[1];
    const rhs = tokens.slice(2).join(' ');

    if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(lhs)) {
      throw new PipeCompilerError(`Invalid identifier: ${lhs}`);
    }
    if (!['=', '!=', '>', '<', '>=', '<=', '~', '!~'].includes(op)) {
      throw new PipeCompilerError(`Invalid operator: ${op}`);
    }

    const paramName = `p_${Object.keys(params).length}`;
    const val = unquote(rhs);

    if (op === '~') {
      const sqlOp = dialect === 'clickhouse' ? 'match' : 'REGEXP';
      if (dialect === 'clickhouse') {
        params[paramName] = val;
        return `match(${lhs}, {${paramName}:String})`;
      } else {
        params[paramName] = val;
        return `${lhs} ${sqlOp} $${paramName}`;
      }
    } else if (op === '!~') {
      const sqlOp = dialect === 'clickhouse' ? 'NOT match' : 'NOT REGEXP';
      if (dialect === 'clickhouse') {
        params[paramName] = val;
        return `NOT match(${lhs}, {${paramName}:String})`;
      } else {
        params[paramName] = val;
        return `${lhs} ${sqlOp} $${paramName}`;
      }
    }

    params[paramName] = val;
    if (dialect === 'clickhouse') {
      return `${lhs} ${op} {${paramName}:String}`;
    }
    const backingCol = (GENERATED_VIRTUAL_CSV_COLUMNS as Readonly<Record<string, string>>)[lhs];
    if (backingCol && (op === '=' || op === '!=')) {
      const tokExpr = `list_contains(list_transform(string_split(COALESCE(CAST(${backingCol} AS VARCHAR), ''), ','), x -> trim(x)), $${paramName})`;
      return op === '!=' ? `NOT (${tokExpr})` : tokExpr;
    }
    return `${lhs} ${op} $${paramName}`;
  }
  throw new PipeCompilerError(`Invalid filter expression: ${tokens.join(' ')}`);
}

export function compilePipeToSql(pipe: string, dialect: 'clickhouse' | 'duckdb' = 'clickhouse', defaultTable: string = 'logs'): { sql: string; params: Record<string, unknown> } {
  const stages = pipe.split('|').map(s => s.trim()).filter(Boolean);
  if (stages.length === 0) {
    return { sql: `SELECT * FROM ${defaultTable}`, params: {} };
  }

  const table = validateIdent(defaultTable);
  const whereExprs: string[] = [];
  let fields = '*';
  let groupBy: string[] = [];
  let orderBy = '';
  let limit = '';
  const params: Record<string, unknown> = {};

  const firstStage = stages[0];
  const firstCmd = parseStage(firstStage)[0]?.toLowerCase();
  if (!['where', 'fields', 'stats', 'sort', 'limit'].includes(firstCmd)) {
    whereExprs.push(compileExpr(parseStage(firstStage), params, dialect));
    stages.shift();
  }

  for (const stage of stages) {
    const tokens = parseStage(stage);
    if (!tokens.length) continue;
    const cmd = tokens[0].toLowerCase();

    if (cmd === 'where') {
      if (tokens.length < 2) {
        throw new PipeCompilerError('where requires a filter expression');
      }
      whereExprs.push(compileExpr(tokens.slice(1), params, dialect));
    } else if (cmd === 'fields') {
      const cols = identList(tokens.slice(1));
      if (cols.length === 0) {
        throw new PipeCompilerError('fields requires at least one column');
      }
      fields = cols.join(', ');
    } else if (cmd === 'stats') {
      const byIdx = tokens.findIndex(t => t.toLowerCase() === 'by');
      if (byIdx !== -1) {
        const aggs = validateAggs(tokens.slice(1, byIdx).join(' '));
        const dims = identList(tokens.slice(byIdx + 1));
        if (dims.length === 0) {
          throw new PipeCompilerError('stats by requires at least one grouping column');
        }
        fields = `${dims.join(', ')}, ${aggs}`;
        groupBy = dims;
      } else {
        fields = validateAggs(tokens.slice(1).join(' '));
      }
    } else if (cmd === 'sort') {
      if (tokens.length !== 2 && tokens.length !== 3) {
        throw new PipeCompilerError('sort expects `<column> [ASC|DESC]`');
      }
      const col = tokens[1];
      if (!IDENT_RE.test(col) && !AGG_TERM_RE.test(col)) {
        throw new PipeCompilerError(`Invalid sort column: ${col}`);
      }
      const direction = tokens.length > 2 ? tokens[2] : 'ASC';
      if (direction.toUpperCase() !== 'ASC' && direction.toUpperCase() !== 'DESC') {
        throw new PipeCompilerError(`Invalid sort direction: ${direction}`);
      }
      orderBy = `ORDER BY ${col} ${direction}`;
    } else if (cmd === 'limit') {
      if (tokens.length !== 2 || !/^\d+$/.test(tokens[1])) {
        throw new PipeCompilerError(`Invalid limit: ${tokens.slice(1).join(' ')}`);
      }
      const limitVal = Number(tokens[1]);
      if (limitVal < 1 || limitVal > 10000) {
        throw new PipeCompilerError(`Limit out of range: ${limitVal}`);
      }
      limit = `LIMIT ${limitVal}`;
    } else {
      throw new PipeCompilerError(`Unknown pipe command: ${cmd}`);
    }
  }

  let sql = `SELECT ${fields} FROM ${table}`;
  const validWhere = whereExprs.filter(Boolean);
  if (validWhere.length > 0) {
    sql += ' WHERE ' + validWhere.join(' AND ');
  }
  if (groupBy.length > 0) {
    sql += ' GROUP BY ' + groupBy.join(', ');
  }
  if (orderBy) {
    sql += ` ${orderBy}`;
  }
  if (limit) {
    sql += ` ${limit}`;
  }

  return { sql, params };
}

const NUMERIC_PIPE_COLUMNS = new Set(GENERATED_NUMERIC_QUERY_COLUMNS);

export function compilePipeToDuckDBSql(
  pipe: string,
  defaultTable: string = 'requests',
  extraNumericColumns?: Iterable<string>,
): string {
  const { sql, params } = compilePipeToSql(pipe, 'duckdb', defaultTable);
  const extraSet = extraNumericColumns
    ? new Set(Array.from(extraNumericColumns, (c) => c.toLowerCase()))
    : null;
  return sql.replace(/\$(p_\d+)/g, (_full, key: string, offset: number) => {
    const val = String(params[key] ?? '');
    const before = sql.slice(0, offset).trimEnd();
    const numericLiteral = /^-?\d+(\.\d+)?$/.test(val);
    if (numericLiteral && !/\bREGEXP\s*$/i.test(before)) {
      const colMatch = before.match(/([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:>=|<=|!=|=|>|<)\s*$/);
      const colKey = colMatch?.[1]?.toLowerCase();
      if (colKey && (NUMERIC_PIPE_COLUMNS.has(colKey) || extraSet?.has(colKey))) {
        return val;
      }
    }
    return `'${val.replace(/'/g, "''")}'`;
  });
}
