import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, it, expect } from 'vitest';
import { compilePipeToDuckDBSql, compilePipeToSql, PipeCompilerError } from './index';

describe('compilePipeToSql', () => {
  it('compiles simple where', () => {
    const { sql, params } = compilePipeToSql('where status = 400');
    expect(sql).toBe('SELECT * FROM logs WHERE status = {p_0:String}');
    expect(params).toEqual({ p_0: '400' });
  });

  it('compiles implicit where', () => {
    const { sql, params } = compilePipeToSql('status = 400 | fields timestamp, ip');
    expect(sql).toBe('SELECT timestamp, ip FROM logs WHERE status = {p_0:String}');
    expect(params).toEqual({ p_0: '400' });
  });

  it('compiles stats by', () => {
    const { sql, params } = compilePipeToSql('status > 400 | stats count() by pop, asn | sort count() desc | limit 10');
    expect(sql).toBe('SELECT pop, asn, count() FROM logs WHERE status > {p_0:String} GROUP BY pop, asn ORDER BY count() desc LIMIT 10');
    expect(params).toEqual({ p_0: '400' });
  });

  it('compiles regex', () => {
    const { sql, params } = compilePipeToSql("url ~ '^/api/'");
    expect(sql).toBe('SELECT * FROM logs WHERE match(url, {p_0:String})');
    expect(params).toEqual({ p_0: '^/api/' });
  });

  it('rejects invalid identifier', () => {
    expect(() => compilePipeToSql('123invalid = 5')).toThrow(PipeCompilerError);
  });

  it('rejects SQL injection in fields, stats, sort, limit', () => {
    expect(() => compilePipeToSql('fields (SELECT secret FROM users) AS bypass')).toThrow(PipeCompilerError);
    expect(() => compilePipeToSql('stats (SELECT 1) by pop')).toThrow(PipeCompilerError);
    expect(() => compilePipeToSql('limit 10; DROP TABLE logs')).toThrow(PipeCompilerError);
  });

  it('keeps string comparison literals quoted in DuckDB dialect', () => {
    expect(compilePipeToDuckDBSql("where url > 100 | where status >= 400")).toBe(
      "SELECT * FROM requests WHERE url > '100' AND status >= 400"
    );
  });
});

type PipeVector = { pipe: string; error?: boolean; sql?: string; params?: Record<string, string>; literal?: string };
const PIPE_VECTORS: PipeVector[] = JSON.parse(
  readFileSync(resolve(__dirname, '../../../tests/contract/fixtures/pipe_compiler_vectors.json'), 'utf8'),
).vectors;

describe('shared pipe compiler vectors', () => {
  it.each(PIPE_VECTORS.map((v) => [v.pipe, v] as const))('%s', (_pipe, vector) => {
    if (vector.error) {
      expect(() => compilePipeToSql(vector.pipe)).toThrow(PipeCompilerError);
      return;
    }
    if (vector.literal !== undefined) {
      expect(compilePipeToDuckDBSql(vector.pipe, 'logs')).toBe(vector.literal);
      return;
    }
    const { sql, params } = compilePipeToSql(vector.pipe);
    expect(sql.replace(/\{(p_\d+):String\}/g, ':$1')).toBe(vector.sql);
    expect(params).toEqual(vector.params);
  });
});
