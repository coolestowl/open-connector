import type {
  CatalogSource,
  CatalogStore,
  DeferredCatalog,
  ProviderHeader,
  RuntimeActionDefinition,
} from "../catalog-store.ts";
import type { WaitUntil } from "../core/promise-cache.ts";
import type { CustomMcpStore } from "../server/storage/custom-mcp-store.ts";
import type { CustomMcpRecord } from "./definition.ts";

import { AsyncLocalStorage } from "node:async_hooks";
import { createCatalogFromMetadata, createCatalogStore, readAllActions, selectCatalog } from "../catalog-store.ts";
import { PromiseCache } from "../core/promise-cache.ts";
import { customMcpProvider } from "./definition.ts";

interface CatalogSnapshot {
  version: string;
  records: Map<string, CustomMcpRecord>;
  providers: ProviderHeader[];
  custom?: CatalogStore;
  full: PromiseCache<CatalogStore>;
}

/** Combines generated definitions with database providers, keeping a stable view within each request. */
export class CustomMcpCatalog implements DeferredCatalog {
  private loaded?: CatalogSource;
  private readonly load: () => Promise<CatalogSource>;
  private readonly store: CustomMcpStore;
  private readonly waitUntil?: WaitUntil;
  private readonly scope = new AsyncLocalStorage<CatalogSnapshot>();
  private snapshot: CatalogSnapshot;

  constructor(base: CatalogSource | (() => Promise<CatalogSource>), store: CustomMcpStore, waitUntil?: WaitUntil) {
    this.load = typeof base === "function" ? base : async () => base;
    if (typeof base !== "function") this.loaded = base;
    this.store = store;
    this.waitUntil = waitUntil;
    this.snapshot = {
      version: "",
      records: new Map(),
      providers: this.loaded?.providers ?? [],
      full: new PromiseCache(waitUntil),
    };
  }

  private get base(): CatalogSource {
    if (!this.loaded) throw new Error("Catalog accessed outside a prepared snapshot");
    return this.loaded;
  }

  private get current(): CatalogSnapshot {
    return this.scope.getStore() ?? this.snapshot;
  }
  get providers(): ProviderHeader[] {
    return this.current.providers;
  }
  async select(services?: readonly string[]): Promise<CatalogStore> {
    const snapshot = this.current;
    const custom = snapshot.custom;
    if (!custom) return selectCatalog(this.base, services);
    if (services?.length === 1) return snapshot.records.has(services[0]!) ? custom : selectCatalog(this.base, services);
    const combine = async () => {
      const base = await selectCatalog(this.base, services);
      return createCatalogFromMetadata(
        [...base.providers, ...custom.providers],
        async (id) => (await (custom.actionsById.has(id) ? custom : base).getAction(id))!,
        { executableActionIds: [...base.executableActionIds, ...custom.executableActionIds] },
      );
    };
    return services ? combine() : snapshot.full.get("", combine);
  }
  async allActions(): Promise<RuntimeActionDefinition[]> {
    const custom = this.current.custom;
    const actions = await readAllActions(this.base);
    if (!custom) return actions;
    return [...actions, ...(await readAllActions(custom))].sort(
      (left, right) => left.service.localeCompare(right.service) || left.id.localeCompare(right.id),
    );
  }
  getAction(id: string): Promise<RuntimeActionDefinition | undefined> {
    const custom = this.current.custom;
    return (custom?.actionsById.has(id) ? custom : this.base).getAction(id);
  }
  getRecord(service: string): CustomMcpRecord | undefined {
    return this.current.records.get(service);
  }
  listRecords(): CustomMcpRecord[] {
    return [...this.current.records.values()];
  }

  async withSnapshot<T>(run: () => Promise<T>): Promise<T> {
    const snapshot = await this.refresh();
    return this.scope.run(snapshot, run);
  }

  async refresh(): Promise<CatalogSnapshot> {
    this.loaded ??= await this.load();
    const version = await this.store.version();
    if (version === this.snapshot.version) return this.snapshot;
    const stored = await this.store.list();
    // A stored record never shadows a provider of the base catalog, which may have gained that service id later.
    const baseServices = new Set(this.base.providers.map((provider) => provider.service));
    const records = stored.filter((record) => !baseServices.has(record.service));
    const definitions = records.map(customMcpProvider);
    const custom = records.length
      ? createCatalogStore(definitions, {
          executableActionIds: definitions.flatMap((provider) => provider.actions.map((action) => action.id)),
        })
      : undefined;
    this.snapshot = {
      version: JSON.stringify(stored.map((record) => [record.service, record.revision])),
      records: new Map(records.map((record) => [record.service, record])),
      custom,
      providers: custom
        ? [...this.base.providers, ...custom.providers].sort((left, right) => left.service.localeCompare(right.service))
        : this.base.providers,
      full: new PromiseCache(this.waitUntil),
    };
    return this.snapshot;
  }
}
