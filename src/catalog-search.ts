import type { CatalogStore } from "./catalog-store.ts";
import type { ActionSearchIndexProvider } from "./core/action-search.ts";

import { createActionSearchIndexProvider } from "./core/action-search.ts";

const indexes = new WeakMap<CatalogStore, ActionSearchIndexProvider>();

/** Scope search indexes to immutable catalog views, including the lifetime of their custom MCP snapshot. */
export function catalogSearch(catalog: CatalogStore): ActionSearchIndexProvider {
  let search = indexes.get(catalog);
  if (!search) {
    search = createActionSearchIndexProvider(catalog.actions);
    indexes.set(catalog, search);
  }
  return search;
}
