const realtimeCursors = new Map<string, number>();

export function getRealtimeCursor(serviceId: string): number {
  return realtimeCursors.get(serviceId) ?? 0;
}

export function setRealtimeCursor(serviceId: string, cursor: number): void {
  const normalized = Number.isFinite(cursor) && cursor >= 0 ? Math.trunc(cursor) : 0;
  realtimeCursors.set(serviceId, normalized);
}

export function resetRealtimeCursors(): void {
  realtimeCursors.clear();
}
