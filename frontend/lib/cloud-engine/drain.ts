import { scrubIpText } from "./query";

export type PatternCluster = {
  template: string;
  count: number;
  wildcardCount: number;
  newInWindow: boolean;
  share: number;
  sparkline: number[];
  sampleUrls: string[];
  sampleReqIds: string[];
};

export type PatternsResponse = {
  clusters: PatternCluster[];
  capped?: boolean;
};

export type PatternsRequest = {
  windowSizeHrs: number;
  baselineHours: number;
  clampEnd?: string;
  filters?: Record<string, unknown>;
};

const IP_REGEX = /\b(?:\d{1,3}\.){3}\d{1,3}\b|\b(?:[A-Fa-f0-9]{1,4}:){7}[A-Fa-f0-9]{1,4}\b/g;
const UUID_REGEX = /\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b/g;
const HEX_REGEX = /\b(?:[0-9a-fA-F]{10,}|[A-Za-z0-9_-]{20,})\b/g;
const NUM_REGEX = /^\d+$/;

function preMaskUrl(url: string): string[] {
  let path = url;
  let qs = "";
  try {
    const urlObj = new URL(url, "http://localhost");
    path = urlObj.pathname;
    qs = urlObj.search;
  } catch {
  }

  path = path.replace(IP_REGEX, "<IP>");
  path = path.replace(UUID_REGEX, "<UUID>");
  path = path.replace(HEX_REGEX, "<HEX>");

  const tokens: string[] = [];
  const segments = path.split("/").filter(Boolean);
  for (const seg of segments) {
    if (NUM_REGEX.test(seg)) {
      tokens.push("<NUM>");
    } else {
      tokens.push(seg);
    }
  }

  if (qs) {
    const params = new URLSearchParams(qs);
    params.forEach((_, key) => {
      tokens.push(`?${key}=<QS>`);
    });
  }

  return tokens;
}

export type DrainInputRow = {
  url: string;
  w_count?: number;
  b_count?: number;
  sample_timestamps?: number[];
  sample_req_ids?: string[];
};

type DrainClusterEntry = {
  template: string[];
  id: number;
};

class DrainNode {
  children: Map<string, DrainNode> = new Map();
  cluster?: DrainClusterEntry[];
}

export class Drain {
  depth: number;
  simThreshold: number;
  maxChildren: number;
  root: DrainNode;
  clusters: DrainClusterEntry[];

  constructor(depth = 4, simThreshold = 0.4, maxChildren = 100) {
    this.depth = depth;
    this.simThreshold = simThreshold;
    this.maxChildren = maxChildren;
    this.root = new DrainNode();
    this.clusters = [];
  }

  seqDist(seq1: string[], seq2: string[]): number {
    if (seq1.length !== seq2.length) return 0.0;
    let simTokens = 0;
    for (let i = 0; i < seq1.length; i++) {
      if (seq1[i] === seq2[i]) simTokens++;
    }
    return simTokens / seq1.length;
  }

  train(tokens: string[]) {
    const seqLen = tokens.length;
    const seqLenStr = String(seqLen);
    if (!this.root.children.has(seqLenStr)) {
      this.root.children.set(seqLenStr, new DrainNode());
    }

    let parent = this.root.children.get(seqLenStr)!;

    for (let i = 0; i < Math.min(this.depth - 2, seqLen); i++) {
      let token = tokens[i];
      if (!parent.children.has(token)) {
        if (parent.children.size >= this.maxChildren) {
          token = "<*>";
          if (!parent.children.has(token)) {
            parent.children.set(token, new DrainNode());
          }
        } else {
          parent.children.set(token, new DrainNode());
        }
      }
      parent = parent.children.get(token)!;
    }

    let matchCluster = null;
    let maxSim = -1;

    if (!parent.cluster) {
      parent.cluster = [];
    }

    for (const cluster of parent.cluster) {
      const sim = this.seqDist(cluster.template, tokens);
      if (sim >= this.simThreshold && sim > maxSim) {
        maxSim = sim;
        matchCluster = cluster;
      }
    }

    if (!matchCluster) {
      const newCluster = {
        template: [...tokens],
        id: this.clusters.length,
      };
      parent.cluster.push(newCluster);
      this.clusters.push(newCluster);
      matchCluster = newCluster;
    } else {
      for (let i = 0; i < seqLen; i++) {
        if (matchCluster.template[i] !== tokens[i]) {
          matchCluster.template[i] = "<*>";
        }
      }
    }
    return matchCluster.id;
  }
}

export function matchesTemplate(tokens: string[], template: string[]): boolean {
  if (tokens.length !== template.length) return false;
  for (let i = 0; i < tokens.length; i++) {
    if (template[i] !== "<*>" && tokens[i] !== template[i]) {
      return false;
    }
  }
  return true;
}

export function clusterUrlsWithDrain(
  rows: DrainInputRow[],
  maskIps: boolean,
  windowStartMs: number,
  bucketSizeMs: number
): PatternCluster[] {
  const drain = new Drain();
  const rowTokens = rows.map((r) => {
    const tokens = preMaskUrl(r.url);
    drain.train(tokens);
    return { row: r, tokens };
  });

  const templates = drain.clusters.map((c) => c.template as string[]);

  templates.sort((a, b) => {
    const wA = a.filter((x) => x === "<*>").length;
    const wB = b.filter((x) => x === "<*>").length;
    if (wA !== wB) return wA - wB;
    return b.length - a.length;
  });

  const clusterStats = templates.map((t) => {
    let tmplStr = "/" + t.join("/");
    if (tmplStr === "/") tmplStr = "/";
    if (maskIps) {
      tmplStr = scrubIpText(tmplStr);
    }
    return {
      templateTokens: t,
      template: tmplStr,
      count: 0,
      wildcardCount: t.filter((x) => x === "<*>").length,
      bCount: 0,
      sparkline: new Array(24).fill(0),
      sampleUrls: [] as string[],
      sampleReqIds: [] as string[],
      paramValuesBaseline: new Set<string>(),
      paramValuesWindow: new Set<string>(),
    };
  });

  let totalWindowCount = 0;

  for (const { row, tokens } of rowTokens) {
    const wCount = row.w_count || 0;
    const bCount = row.b_count || 0;

    let matchIdx = -1;
    for (let i = 0; i < templates.length; i++) {
      if (matchesTemplate(tokens, templates[i])) {
        matchIdx = i;
        break;
      }
    }

    if (matchIdx !== -1) {
      const c = clusterStats[matchIdx];
      c.count += wCount;
      c.bCount += bCount;
      totalWindowCount += wCount;

      for (let i = 0; i < tokens.length; i++) {
        if (c.templateTokens[i] === "<*>") {
          if (wCount > 0) c.paramValuesWindow.add(tokens[i]);
          if (bCount > 0) c.paramValuesBaseline.add(tokens[i]);
        }
      }

      if (wCount > 0) {
        if (c.sampleUrls.length < 5) {
          let url = row.url;
          if (maskIps) {
            url = scrubIpText(url);
          }
          c.sampleUrls.push(url);
        }

        const timestamps = row.sample_timestamps || [];
        for (const ts of timestamps) {
          if (ts >= windowStartMs) {
            const bucket = Math.floor((ts - windowStartMs) / bucketSizeMs);
            if (bucket >= 0 && bucket < 24) {
              c.sparkline[bucket]++;
            }
          }
        }

        const reqIds = row.sample_req_ids || [];
        for (const reqId of reqIds) {
          if (c.sampleReqIds.length < 5) {
            c.sampleReqIds.push(reqId);
          }
        }
      }
    }
  }

  const clusters: PatternCluster[] = [];
  for (const c of clusterStats) {
    if (c.count === 0) continue;

    const share = totalWindowCount > 0 ? c.count / totalWindowCount : 0;
    let newInWindow = false;

    if (c.bCount === 0) {
      newInWindow = true;
    } else {
      for (const p of c.paramValuesWindow) {
        if (!c.paramValuesBaseline.has(p)) {
          newInWindow = true;
          break;
        }
      }
    }

    clusters.push({
      template: c.template,
      count: c.count,
      wildcardCount: c.wildcardCount,
      newInWindow,
      share,
      sparkline: c.sparkline,
      sampleUrls: c.sampleUrls,
      sampleReqIds: c.sampleReqIds,
    });
  }

  clusters.sort((a, b) => b.count - a.count);
  return clusters;
}

export function handlePatternsRequest(
  req: PatternsRequest,
  rows: DrainInputRow[],
  maskIps: boolean,
  windowStartMs: number,
  windowEndMs: number,
  capped = false
): PatternsResponse {
  const bucketSizeMs = Math.max(1, (windowEndMs - windowStartMs) / 24);
  const clusters = clusterUrlsWithDrain(rows, maskIps, windowStartMs, bucketSizeMs);
  return { clusters, capped };
}
