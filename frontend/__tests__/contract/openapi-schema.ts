export type JsonSchema = {
  $ref?: string;
  type?: string | string[];
  anyOf?: JsonSchema[];
  oneOf?: JsonSchema[];
  allOf?: JsonSchema[];
  enum?: unknown[];
  const?: unknown;
  minimum?: number;
  maximum?: number;
  required?: string[];
  properties?: Record<string, JsonSchema>;
  additionalProperties?: boolean | JsonSchema;
  items?: JsonSchema;
};

export type OpenApiSpec = {
  paths: Record<string, Record<string, { responses?: Record<string, { content?: Record<string, { schema?: JsonSchema }> }> }>>;
  components?: { schemas?: Record<string, JsonSchema> };
};

export type SchemaWalkOptions = {
  /** Reject keys an object schema with `properties` does not declare, even without `additionalProperties: false`. */
  closedObjects?: boolean;
};

function resolveRef(spec: OpenApiSpec, ref: string): JsonSchema {
  if (!ref.startsWith("#/components/schemas/")) {
    throw new Error(`Unsupported $ref: ${ref}`);
  }
  const name = ref.slice("#/components/schemas/".length);
  const schema = spec.components?.schemas?.[name];
  if (!schema) throw new Error(`Missing schema ${name}`);
  return schema;
}

export function validateValueAgainstSchema(
  spec: OpenApiSpec,
  value: unknown,
  schema: JsonSchema,
  path = "$",
  options: SchemaWalkOptions = {},
  depth = 0,
): string[] {
  if (depth > 25) return [];
  const walk = (v: unknown, s: JsonSchema, p: string) => validateValueAgainstSchema(spec, v, s, p, options, depth + 1);
  if (schema.$ref) {
    return walk(value, resolveRef(spec, schema.$ref), path);
  }
  if (schema.allOf) {
    return schema.allOf.flatMap((sub) => walk(value, sub, path));
  }
  if (schema.anyOf) {
    for (const branch of schema.anyOf) {
      if (walk(value, branch, path).length === 0) return [];
    }
    return [`${path}: value did not satisfy anyOf`];
  }
  if (schema.oneOf) {
    for (const branch of schema.oneOf) {
      if (walk(value, branch, path).length === 0) return [];
    }
    return [`${path}: value did not satisfy oneOf`];
  }
  if ("const" in schema && value !== schema.const) {
    return [`${path}: expected const ${JSON.stringify(schema.const)}, got ${JSON.stringify(value)}`];
  }
  if (schema.enum && !schema.enum.includes(value)) {
    return [`${path}: expected one of ${JSON.stringify(schema.enum)}, got ${JSON.stringify(value)}`];
  }

  const allowedTypes = schema.type ? (Array.isArray(schema.type) ? schema.type : [schema.type]) : null;
  if (allowedTypes) {
    const actualType =
      value === null
        ? "null"
        : Array.isArray(value)
          ? "array"
          : typeof value === "number"
            ? Number.isInteger(value)
              ? "integer"
              : "number"
            : typeof value;
    const matches = allowedTypes.some(
      (t) => t === actualType || (t === "number" && actualType === "integer"),
    );
    if (!matches) {
      return [`${path}: expected type ${allowedTypes.join("|")}, got ${actualType}`];
    }
  }

  if (typeof value === "number") {
    if (schema.minimum !== undefined && value < schema.minimum) {
      return [`${path}: ${value} < minimum ${schema.minimum}`];
    }
    if (schema.maximum !== undefined && value > schema.maximum) {
      return [`${path}: ${value} > maximum ${schema.maximum}`];
    }
  }

  if (Array.isArray(value) && schema.items) {
    const errs: string[] = [];
    for (let i = 0; i < Math.min(value.length, 10); i++) {
      errs.push(...walk(value[i], schema.items, `${path}[${i}]`));
    }
    return errs;
  }

  if (value !== null && typeof value === "object" && !Array.isArray(value)) {
    const record = value as Record<string, unknown>;
    const errs: string[] = [];
    for (const reqKey of schema.required ?? []) {
      if (!(reqKey in record)) {
        errs.push(`${path}: missing required key '${reqKey}'`);
      }
    }
    const props = schema.properties ?? {};
    const closed =
      schema.additionalProperties === false ||
      (options.closedObjects === true && schema.properties !== undefined && schema.additionalProperties === undefined);
    for (const [key, val] of Object.entries(record)) {
      if (key in props) {
        errs.push(...walk(val, props[key], `${path}.${key}`));
      } else if (closed) {
        errs.push(`${path}.${key}: unexpected additional property`);
      } else if (schema.additionalProperties && typeof schema.additionalProperties === "object") {
        errs.push(...walk(val, schema.additionalProperties, `${path}.${key}`));
      }
    }
    return errs;
  }

  return [];
}

export function getResponseSchema(spec: OpenApiSpec, method: string, openapiPath: string): JsonSchema | null {
  const op = spec.paths[openapiPath]?.[method.toLowerCase()];
  if (!op) throw new Error(`Route missing in spec: ${method} ${openapiPath}`);
  return op.responses?.["200"]?.content?.["application/json"]?.schema ?? null;
}
