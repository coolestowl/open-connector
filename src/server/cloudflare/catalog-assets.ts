import type {
  CatalogSource,
  CatalogStore,
  DeferredCatalog,
  CatalogProviderMetadata,
  ProviderHeader,
  ExecutableActionOptions,
} from "../../catalog-store.ts";
import type { WaitUntil } from "../../core/promise-cache.ts";
import type { ActionDefinition, ProviderDefinition } from "../../core/types.ts";
import type { AssetsBinding } from "./cloudflare-bindings.ts";

import {
  createCatalogStore,
  createCatalogFromMetadata,
  mergeCustomProviders,
  resolveExecutableActionIds,
  readAllActions,
} from "../../catalog-store.ts";
import { AsyncLru } from "../../core/async-lru.ts";
import { PromiseCache } from "../../core/promise-cache.ts";
import { isProviderId } from "../../core/provider-id.ts";

const catalogIndexPath = "/catalog/index.json";
const chunkNamePattern = /^apps-\d{4}\.json$/;
const jsonContentTypePattern = /^application\/(?:[\w.+-]+\+)?json$/i;
const maxIndividualMetadataReads = 32;

interface ChunkIndex {
  providerCount: number;
  chunks: string[];
}

export interface CatalogAssetIndex extends ChunkIndex {
  version: 2;
  providers: (Omit<ProviderHeader, "execution"> & { actionCount: number })[];
}

interface AssetOptions extends ExecutableActionOptions {
  customProviders?: readonly ProviderDefinition[];
  waitUntil?: WaitUntil;
}

export async function loadCatalogFromAssets(assets: AssetsBinding, options: AssetOptions = {}): Promise<CatalogSource> {
  const index = parseCatalogIndex(await readJsonAsset(assets, catalogIndexPath), catalogIndexPath);
  if (index.version === 2) return createAssetCatalog(assets, index, options);
  return loadChunks(assets, index, options);
}

async function loadChunks(assets: AssetsBinding, index: ChunkIndex, options: AssetOptions): Promise<CatalogStore> {
  const chunks = await Promise.all(index.chunks.map((chunk) => requireProviderArrayAsset(assets, `/catalog/${chunk}`)));
  const providers = chunks.flat();
  if (providers.length !== index.providerCount) {
    throw new Error(
      `Cloudflare asset catalog provider count mismatch: index declares ${index.providerCount}, loaded ${providers.length}`,
    );
  }

  return createCatalog(mergeCustomProviders(providers, options.customProviders ?? []), options);
}

function createCatalog(providers: ProviderDefinition[], options: ExecutableActionOptions): CatalogStore {
  return createCatalogStore(providers, {
    executableActionIds: resolveExecutableActionIds(providers, options),
  });
}

type Summaries = CatalogProviderMetadata["actions"];
type Schema = Pick<ActionDefinition, "id" | "inputSchema" | "outputSchema">;

function createAssetCatalog(assets: AssetsBinding, index: CatalogAssetIndex, options: AssetOptions): DeferredCatalog {
  const executableServices = new Set(options.executableServices);
  const custom = createCatalog([...(options.customProviders ?? [])], options);
  const directory = new Map<string, ProviderHeader>();
  for (const { actionCount, ...header } of index.providers) {
    const locallyExecutableActionCount = executableServices.has(header.service) ? actionCount : 0;
    directory.set(header.service, {
      ...header,
      execution: {
        actionCount,
        locallyExecutableActionCount,
        catalogOnlyActionCount: actionCount - locallyExecutableActionCount,
      },
    });
  }
  for (const provider of custom.providers) {
    if (directory.has(provider.service))
      throw new Error(`Provider service already exists in the catalog: ${provider.service}`);
  }
  const metadata = new AsyncLru<CatalogStore>(64, options.waitUntil);
  const schemas = new AsyncLru<Map<string, Schema>>(16, options.waitUntil);
  const global = new PromiseCache<CatalogStore>(options.waitUntil);
  function withActions(service: string, rows: unknown): CatalogProviderMetadata {
    const header = directory.get(service)!;
    if (
      !Array.isArray(rows) ||
      rows.length !== header.execution.actionCount ||
      rows.some(
        (row) =>
          !isRecord(row) ||
          row.service !== service ||
          typeof row.id !== "string" ||
          !row.id.startsWith(`${service}.`) ||
          "inputSchema" in row ||
          "outputSchema" in row,
      )
    )
      throw new Error(`Invalid action metadata for ${service}`);
    return { ...header, actions: rows as Summaries };
  }
  async function readSchema(id: string): Promise<Schema> {
    if (custom.actionsById.has(id)) return (await custom.getAction(id))!;
    const service = id.split(".", 1)[0]!;
    const actions = await schemas.get(service, async () => {
      const rows = await readJsonAsset(assets, `/catalog/schemas/${service}.json`);
      if (
        !Array.isArray(rows) ||
        rows.length !== directory.get(service)?.execution.actionCount ||
        rows.some(
          (row) =>
            !isRecord(row) ||
            typeof row.id !== "string" ||
            !row.id.startsWith(`${service}.`) ||
            !("inputSchema" in row) ||
            !("outputSchema" in row),
        )
      )
        throw new Error(`Invalid action schemas for ${service}`);
      return new Map(rows.map((row: Schema) => [row.id, row]));
    });
    const schema = actions.get(id);
    if (!schema) throw new Error(`Catalog action ${id} is missing from ${service}`);
    return schema;
  }
  function build(providers: CatalogProviderMetadata[]): CatalogStore {
    return createCatalogFromMetadata(providers, readSchema, {
      executableActionIds: resolveExecutableActionIds(providers, { ...options, executableServices }),
    });
  }
  async function select(services?: readonly string[]): Promise<CatalogStore> {
    const selected = services && [...new Set(services)].filter((service) => directory.has(service));
    if (!selected || selected.length > maxIndividualMetadataReads)
      return global.get("", async () => {
        const rows = await readJsonAsset(assets, "/catalog/metadata.json");
        if (!Array.isArray(rows) || rows.length !== index.providers.length)
          throw new Error("Invalid Cloudflare catalog metadata");
        return build([
          ...index.providers.map(({ service }, position) => withActions(service, rows[position])),
          ...custom.providers,
        ]);
      });
    const catalogs = await Promise.all(
      selected.map((service) =>
        metadata.get(service, async () =>
          build([withActions(service, await readJsonAsset(assets, `/catalog/metadata/${service}.json`))]),
        ),
      ),
    );
    const extra = custom.providers.filter((provider) => services?.includes(provider.service));
    if (catalogs.length === 1 && !extra.length) return catalogs[0]!;
    return build([...catalogs.flatMap((catalog) => catalog.providers), ...extra]);
  }
  return {
    providers: [...directory.values(), ...custom.providers].sort((left, right) =>
      left.service.localeCompare(right.service),
    ),
    select,
    async getAction(id) {
      return (await select([id.split(".", 1)[0]!])).getAction(id);
    },
    async allActions() {
      return readAllActions(await loadChunks(assets, index, options));
    },
  };
}

function parseCatalogIndex(value: unknown, path: string): CatalogAssetIndex | (ChunkIndex & { version: 1 }) {
  if (!isRecord(value)) {
    throw new Error(`Cloudflare asset catalog index must be an object: ${path}`);
  }
  const keys = Object.keys(value).sort();
  if (
    keys.join(",") !== "chunks,providerCount,version" &&
    !(value.version === 2 && keys.join(",") === "chunks,providerCount,providers,version")
  ) {
    throw new Error("Cloudflare asset catalog index must contain only version, providerCount, and chunks");
  }
  if (value.version !== 1 && !(value.version === 2 && Array.isArray(value.providers))) {
    throw new Error(`Unsupported Cloudflare asset catalog index version: ${String(value.version)}`);
  }
  if (
    typeof value.providerCount !== "number" ||
    !Number.isSafeInteger(value.providerCount) ||
    value.providerCount < 0
  ) {
    throw new Error("Cloudflare asset catalog index providerCount must be a non-negative safe integer");
  }
  if (!Array.isArray(value.chunks) || !value.chunks.every((chunk): chunk is string => typeof chunk === "string")) {
    throw new Error("Cloudflare asset catalog index chunks must be an array of strings");
  }
  if (!value.chunks.every((chunk) => chunkNamePattern.test(chunk))) {
    throw new Error("Cloudflare asset catalog index contains an invalid chunk name");
  }
  if (new Set(value.chunks).size !== value.chunks.length) {
    throw new Error("Cloudflare asset catalog index contains duplicate chunks");
  }

  if (value.version === 2) {
    const providers = value.providers as CatalogAssetIndex["providers"];
    if (
      providers.length !== value.providerCount ||
      providers.some(
        (provider) =>
          !isRecord(provider) ||
          typeof provider.service !== "string" ||
          !isProviderId(provider.service) ||
          !Number.isSafeInteger(provider.actionCount) ||
          provider.actionCount < 0,
      ) ||
      new Set(providers.map((provider) => provider.service)).size !== providers.length
    )
      throw new Error("Invalid Cloudflare catalog provider directory");
    return { version: 2, providers, providerCount: value.providerCount, chunks: value.chunks };
  }
  return {
    version: 1,
    providerCount: value.providerCount,
    chunks: value.chunks,
  };
}

async function requireProviderArrayAsset(assets: AssetsBinding, path: string): Promise<ProviderDefinition[]> {
  return requireProviderArray(await readJsonAsset(assets, path), path);
}

function requireProviderArray(value: unknown, path: string): ProviderDefinition[] {
  if (!Array.isArray(value)) {
    throw new Error(`Cloudflare asset catalog must be an array: ${path}`);
  }

  return value as ProviderDefinition[];
}

/**
 * Read one catalog asset as JSON.
 *
 * `not_found_handling: "single-page-application"` (see `wrangler.example.jsonc`) makes the assets
 * binding answer an unknown path with `index.html` and status 200 rather than 404, and it does so
 * for binding fetches regardless of the request's `Accept` header. A missing index or chunk is
 * therefore detected by the response content type as well as by the status, otherwise the SPA shell
 * would be parsed as catalog JSON.
 */
async function readJsonAsset(assets: AssetsBinding, path: string): Promise<unknown> {
  const response = await fetchAsset(assets, path);
  if (response.status === 404) {
    throw assetRequestError(path, "returned 404");
  }
  if (!response.ok) {
    throw assetRequestError(path, `returned ${response.status}`);
  }

  const contentType = response.headers.get("content-type");
  if (!isJsonContentType(contentType)) {
    throw assetRequestError(path, `returned content type ${contentType ?? "(none)"} instead of JSON`);
  }

  return await readResponseJson(response, path);
}

function fetchAsset(assets: AssetsBinding, path: string): Promise<Response> {
  return assets.fetch(
    new Request(new URL(path, "https://assets.local"), {
      headers: { accept: "application/json" },
    }),
  );
}

function isJsonContentType(contentType: string | null): boolean {
  return contentType !== null && jsonContentTypePattern.test(contentType.split(";", 1)[0]!.trim());
}

async function readResponseJson(response: Response, path: string): Promise<unknown> {
  try {
    return await response.json();
  } catch {
    throw new Error(`Cloudflare asset catalog contains invalid JSON: ${path}`);
  }
}

function assetRequestError(path: string, reason: string): Error {
  return new Error(`Cloudflare asset catalog request failed: ${path} ${reason}`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
