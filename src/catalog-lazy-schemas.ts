import type { IndexedProvider } from "./catalog-index.ts";
import type { CatalogProviderMetadata } from "./catalog-store.ts";
import type { ActionDefinition, ProviderDefinition } from "./core/types.ts";

import { readFile } from "node:fs/promises";
import { AsyncLru } from "./core/async-lru.ts";

export const defaultLazySchemaCacheFiles = 64;

interface FileCatalog {
  providers: CatalogProviderMetadata[];
  readAction(id: string): Promise<ActionDefinition>;
}

/** Metadata has no accessors; only readAction performs file I/O. Failed reads are retryable. */
export async function loadFileCatalog(
  filePaths: string[],
  indexed?: IndexedProvider[],
  cacheFiles: number = defaultLazySchemaCacheFiles,
): Promise<FileCatalog> {
  if (!Number.isInteger(cacheFiles) || cacheFiles < 1) {
    throw new Error(`lazySchemaCacheFiles must be a positive integer, got ${cacheFiles}`);
  }
  const providers: CatalogProviderMetadata[] = [];
  const paths = new Map<string, string>();
  const addProvider = (provider: ProviderDefinition | IndexedProvider["provider"], filePath: string): void => {
    providers.push({
      ...provider,
      actions: provider.actions.map(({ inputSchema: _input, outputSchema: _output, ...action }) => {
        paths.set(action.id, filePath);
        return action;
      }),
    });
  };
  if (indexed) {
    for (const entry of indexed) addProvider(entry.provider, entry.filePath);
  } else {
    for (const filePath of filePaths)
      addProvider(JSON.parse(await readFile(filePath, "utf8")) as ProviderDefinition, filePath);
  }
  const cache = new AsyncLru<Map<string, ActionDefinition>>(cacheFiles);
  return {
    providers,
    async readAction(id) {
      const filePath = paths.get(id)!;
      const actions = await cache.get(filePath, async () => {
        const provider = JSON.parse(await readFile(filePath, "utf8")) as ProviderDefinition;
        return new Map(provider.actions.map((action) => [action.id, action]));
      });
      const action = actions.get(id);
      if (!action) throw new Error(`Catalog action ${id} is missing from ${filePath}`);
      return action;
    },
  };
}
