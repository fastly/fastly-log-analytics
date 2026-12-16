/**
 * Removes the browser storage that Cloud wrote under its old `flp` names, which no current code
 * reads or clears. `flp-saved-views-v2:*` stays: `migrateLegacySavedViews` still reads it.
 */
export const LEGACY_STORAGE_MARKER = "fla-legacy-flp-storage-cleared-v1";

const LEGACY_CACHE_PREFIX = "flp-";
const LEGACY_LOCAL_STORAGE_PREFIX = "flp-dashboard-cache-";
const LEGACY_OPFS_DIRECTORY = "flp-parquet-opfs-v1";

export async function clearLegacyBrowserStorage(): Promise<void> {
  if (typeof sessionStorage !== "undefined") {
    for (const key of Object.keys(sessionStorage)) {
      if (key.startsWith("flp:value-stats:v1:")) sessionStorage.removeItem(key);
    }
  }
  if (typeof localStorage === "undefined" || localStorage.getItem(LEGACY_STORAGE_MARKER)) return;
  if (typeof caches !== "undefined") {
    for (const name of await caches.keys()) {
      if (name.startsWith(LEGACY_CACHE_PREFIX)) await caches.delete(name);
    }
  }
  const getDirectory = globalThis.navigator?.storage?.getDirectory;
  if (typeof getDirectory === "function") {
    const root = await getDirectory.call(navigator.storage);
    try {
      await root.removeEntry(LEGACY_OPFS_DIRECTORY, { recursive: true });
    } catch (error) {
      if (!(error instanceof DOMException && error.name === "NotFoundError")) throw error;
    }
  }
  for (const key of Object.keys(localStorage)) {
    if (key.startsWith(LEGACY_LOCAL_STORAGE_PREFIX)) localStorage.removeItem(key);
  }
  localStorage.setItem(LEGACY_STORAGE_MARKER, "1");
}
