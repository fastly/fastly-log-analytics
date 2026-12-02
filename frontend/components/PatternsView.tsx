import React, { useState } from "react";
import type { PatternCluster } from "../lib/cloud-engine/drain";
import { Sparkline } from "./Sparkline";
import { formatCount } from "@/lib/format";

interface PatternsViewProps {
  clusters: PatternCluster[];
  onFilterClick?: (template: string) => void;
}

const HIGHLIGHT_TOKENS = ["<NUM>", "<UUID>", "<HEX>", "<QS>", "<IP>"];

export function PatternsView({ clusters, onFilterClick }: PatternsViewProps) {
  const [denoise, setDenoise] = useState(false);

  // Apply denoise filter
  const visibleClusters = denoise
    ? clusters.filter((c) => c.share <= 0.05)
    : clusters;

  const renderTemplate = (template: string) => {
    const parts = template.split(/(\<[^>]+\>)/g);
    const keyedParts: Array<{ key: string; part: string }> = [];
    let offset = 0;
    for (const part of parts) {
      keyedParts.push({ key: `${offset}:${part}`, part });
      offset += part.length;
    }
    return (
      <span className="font-mono text-sm">
        {keyedParts.map(({ key, part }) => {
          if (HIGHLIGHT_TOKENS.includes(part) || part === "<*>") {
            return (
              <span
                key={key}
                className="bg-blue-100 text-blue-800 px-1 mx-0.5 rounded text-xs"
              >
                {part}
              </span>
            );
          }
          return <span key={key}>{part}</span>;
        })}
      </span>
    );
  };

  return (
    <div className="flex flex-col gap-4">
      <div className="flex items-center justify-between">
        <h2 className="text-lg font-semibold">Log Patterns</h2>
        <label className="flex items-center gap-2 text-sm cursor-pointer">
          <input
            type="checkbox"
            checked={denoise}
            onChange={(e) => setDenoise(e.target.checked)}
            className="rounded text-blue-600 focus:ring-blue-500"
          />
          Denoise ({">5%"})
        </label>
      </div>

      <div className="overflow-x-auto">
        <table className="min-w-full divide-y divide-gray-200 text-sm">
          <thead className="bg-gray-50">
            <tr>
              <th className="px-4 py-2 text-left font-medium text-gray-500">Pattern</th>
              <th className="px-4 py-2 text-right font-medium text-gray-500">Count</th>
              <th className="px-4 py-2 text-right font-medium text-gray-500">Share</th>
              <th className="px-4 py-2 text-center font-medium text-gray-500">Status</th>
              <th className="px-4 py-2 text-center font-medium text-gray-500">Timeline</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-200 bg-white">
            {visibleClusters.map((c) => {
              const sparklineData = c.sparkline.map((val, i) => ({
                ts: new Date(Date.now() - (23 - i) * 3600000).toISOString(),
                value: val
              }));
              return (
                <tr key={c.template} className="hover:bg-gray-50">
                  <td className="px-4 py-2 max-w-xl truncate">
                    <button
                      onClick={() => onFilterClick?.(c.template)}
                      className="text-left hover:underline focus:outline-none"
                      title={c.template}
                    >
                      {renderTemplate(c.template)}
                    </button>
                  </td>
                  <td className="px-4 py-2 text-right">{formatCount(c.count)}</td>
                  <td className="px-4 py-2 text-right">
                    {(c.share * 100).toFixed(1)}%
                  </td>
                  <td className="px-4 py-2 text-center">
                    {c.newInWindow && (
                      <span className="inline-flex items-center px-2 py-0.5 rounded text-xs font-medium bg-green-100 text-green-800">
                        {c.wildcardCount > 0 ? "New Values" : "New Pattern"}
                      </span>
                    )}
                  </td>
                  <td className="px-4 py-2">
                    <div className="w-24 h-6 ml-auto">
                      <Sparkline points={sparklineData} interactive={false} stroke="#3b82f6" />
                    </div>
                  </td>
                </tr>
              );
            })}
            {visibleClusters.length === 0 && (
              <tr>
                <td colSpan={5} className="px-4 py-8 text-center text-gray-500">
                  No patterns found.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
