import ts from "typescript";

export type Contract = { paths: Record<string, Record<string, unknown>> };
export type OpenApiContract = Contract;
export const INGEST_SHAPE_MODULE = "usage/ingestShape";

export function undeclaredApiCalls(
  source: string,
  contract: Contract,
): string[] {
  const file = ts.createSourceFile(
    "frontend.tsx",
    source,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TSX,
  );
  const errors = new Set<string>();
  const visit = (node: ts.Node) => {
    if (
      ts.isStringLiteralLike(node) &&
      node.text.startsWith("/api/") &&
      !contract.paths[node.text]
    ) {
      errors.add(node.text);
    }
    if (
      ts.isCallExpression(node) &&
      ts.isPropertyAccessExpression(node.expression)
    ) {
      const method = node.expression.name.text.toLowerCase();
      const first = node.arguments[0];
      if (
        ["get", "post", "put", "patch", "delete"].includes(method) &&
        first &&
        ts.isStringLiteralLike(first) &&
        first.text.startsWith("/api/") &&
        !contract.paths[first.text]?.[method]
      ) {
        errors.add(`${method.toUpperCase()} ${first.text}`);
      }
    }
    if (
      ts.isNewExpression(node) &&
      node.expression.getText(file) === "EventSource"
    )
      errors.add("EventSource");
    ts.forEachChild(node, visit);
  };
  visit(file);
  return [...errors];
}

const COMPUTE_CALLEES = new Set(["fetch", "fetchCloudMetadata", "adminRequest"]);

function requestPathTemplate(node: ts.Expression): string | null {
  if (ts.isStringLiteralLike(node)) return node.text;
  if (!ts.isTemplateExpression(node)) return null;
  let path = node.head.text;
  for (const span of node.templateSpans) {
    // A substitution that does not fill a whole path segment appends a query or suffix.
    if (!path.endsWith("/")) break;
    path += `{}${span.literal.text}`;
  }
  return path;
}

export function undeclaredComputeRequests(
  source: string,
  contract: Contract,
): string[] {
  const file = ts.createSourceFile(
    "frontend.tsx",
    source,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TSX,
  );
  const declared = Object.keys(contract.paths).map(
    (path) => new RegExp(`^${path.replace(/\{[^}]+\}/g, "[^/]+")}$`),
  );
  const errors = new Set<string>();
  const visit = (node: ts.Node) => {
    if (
      ts.isCallExpression(node) &&
      ts.isIdentifier(node.expression) &&
      COMPUTE_CALLEES.has(node.expression.text) &&
      node.arguments[0]
    ) {
      const template = requestPathTemplate(node.arguments[0]);
      if (template?.startsWith("/api/")) {
        const path = template.split("?")[0] ?? template;
        if (!declared.some((pattern) => pattern.test(path))) errors.add(path);
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  return [...errors];
}
