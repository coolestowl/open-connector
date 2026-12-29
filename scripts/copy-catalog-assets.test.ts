import type { ProviderDefinition } from "../src/core/types.ts";
import type { AssetsBinding } from "../src/server/cloudflare/cloudflare-bindings.ts";

import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { selectCatalog, readAllActions } from "../src/catalog-store.ts";
import { loadCatalogFromAssets } from "../src/server/cloudflare/catalog-assets.ts";
import { copyCatalogAssets } from "./copy-catalog-assets.ts";

const temporaryDirectories: string[] = [];

afterEach(async () => {
  await Promise.all(temporaryDirectories.splice(0).map((directory) => rm(directory, { recursive: true, force: true })));
});

describe("copyCatalogAssets", () => {
  it("loads a provider on demand, shares concurrent reads and retries failed schemas", async () => {
    const { sourceDir, targetDir } = await fixture();
    const services = ["alpha", "bravo"];
    for (const service of services) {
      const action = {
        id: `${service}.read`,
        service,
        name: "read",
        description: "Read",
        inputSchema: { type: "object" },
        outputSchema: { type: "string" },
      };
      await writeFile(
        join(sourceDir, `${service}.json`),
        JSON.stringify({ ...providerDefinition(service), actions: [action] }),
      );
    }
    await copyCatalogAssets({ sourceDir, targetDir });
    const paths: string[] = [];
    const directory = directoryAssets(targetDir);
    let fail = true;
    const catalog = await loadCatalogFromAssets(
      {
        async fetch(request) {
          const path = new URL(request.url).pathname;
          paths.push(path);
          if (path === "/catalog/schemas/alpha.json" && fail) {
            fail = false;
            return new Response("try again", { status: 503 });
          }
          return directory.fetch(request);
        },
      },
      { executableServices: services },
    );
    expect(paths).toEqual(["/catalog/index.json"]);
    expect(await catalog.getAction("../secret")).toBeUndefined();
    const [first, second] = await Promise.all([selectCatalog(catalog, ["alpha"]), selectCatalog(catalog, ["alpha"])]);
    expect(first).toBe(second);
    expect(first.actions[0]).not.toHaveProperty("inputSchema");
    expect(paths).toEqual(["/catalog/index.json", "/catalog/metadata/alpha.json"]);
    await expect(catalog.getAction("alpha.read")).rejects.toThrow("503");
    const [detail, again] = await Promise.all([catalog.getAction("alpha.read"), catalog.getAction("alpha.read")]);
    expect(detail).toBe(again);
    expect(detail).toMatchObject({
      inputSchema: { type: "object" },
      outputSchema: { type: "string" },
      execution: { locallyExecutable: true },
    });
    expect(paths.slice(2)).toEqual(["/catalog/schemas/alpha.json", "/catalog/schemas/alpha.json"]);
    const global = await selectCatalog(catalog);
    expect(global.actions).toHaveLength(2);
    expect(await global.getAction("alpha.read")).toEqual(detail);
    expect((await readAllActions(catalog))[0]).toEqual(detail);
  });

  it("writes deterministic, size-bounded chunks in provider filename order", async () => {
    const { sourceDir, targetDir } = await fixture();
    const zulu = { ...providerDefinition("zulu"), label: "中中" };
    const alpha = { ...providerDefinition("alpha"), label: "中中" };
    await writeFile(join(sourceDir, "zulu.json"), JSON.stringify(zulu));
    await writeFile(join(sourceDir, "alpha.json"), JSON.stringify(alpha));

    const index = await copyCatalogAssets({ sourceDir, targetDir, maxChunkBytes: 200 });

    expect(index).toMatchObject({
      version: 2,
      providerCount: 2,
      chunks: ["apps-0000.json", "apps-0001.json"],
    });
    expect(JSON.parse(await readFile(join(targetDir, "index.json"), "utf8"))).toEqual(index);
    expect(JSON.parse(await readFile(join(targetDir, "apps-0000.json"), "utf8"))).toEqual([alpha]);
    expect(JSON.parse(await readFile(join(targetDir, "apps-0001.json"), "utf8"))).toEqual([zulu]);
    for (const chunk of index.chunks) {
      expect(Buffer.byteLength(await readFile(join(targetDir, chunk), "utf8"))).toBeLessThanOrEqual(200);
    }
    expect((await readdir(targetDir)).sort()).toEqual([
      "apps-0000.json",
      "apps-0001.json",
      "index.json",
      "metadata",
      "metadata.json",
      "schemas",
    ]);
  });

  // Production chunks hold ~170 providers each, so the greedy fill and its separator accounting —
  // not the one-provider-per-chunk degenerate case above — are what the byte cap actually rests on.
  it("packs as many providers into a chunk as the byte cap allows", async () => {
    const { sourceDir, targetDir } = await fixture();
    const providers = ["a", "b", "c", "d"].map(providerDefinition);
    const first = JSON.stringify(providers.slice(0, 3)) + "\n";
    for (const provider of providers) {
      await writeFile(join(sourceDir, `${provider.service}.json`), JSON.stringify(provider));
    }

    const index = await copyCatalogAssets({ sourceDir, targetDir, maxChunkBytes: Buffer.byteLength(first) });

    expect(index.chunks).toEqual(["apps-0000.json", "apps-0001.json"]);
    expect(await readFile(join(targetDir, "apps-0000.json"), "utf8")).toBe(first);
    expect(await readFile(join(targetDir, "apps-0001.json"), "utf8")).toBe(JSON.stringify(providers.slice(3)) + "\n");
  });

  it("replaces chunks left behind by an earlier build", async () => {
    const { sourceDir, targetDir } = await fixture();
    await mkdir(targetDir, { recursive: true });
    await writeFile(join(targetDir, "apps-0007.json"), "[]\n");
    await writeFile(join(targetDir, "apps.json"), "[]\n");
    await writeFile(join(sourceDir, "alpha.json"), JSON.stringify(providerDefinition("alpha")));

    await copyCatalogAssets({ sourceDir, targetDir });

    expect((await readdir(targetDir)).sort()).toEqual([
      "apps-0000.json",
      "index.json",
      "metadata",
      "metadata.json",
      "schemas",
    ]);
  });

  it("accounts for UTF-8 bytes when rejecting an oversized provider", async () => {
    const { sourceDir, targetDir } = await fixture();
    await writeFile(join(sourceDir, "unicode.json"), JSON.stringify({ label: "中中" }));

    await expect(copyCatalogAssets({ sourceDir, targetDir, maxChunkBytes: 19 })).rejects.toThrow(
      "unicode.json requires 21 bytes",
    );
  });

  it("includes the provider filename when JSON parsing fails", async () => {
    const { sourceDir, targetDir } = await fixture();
    await writeFile(join(sourceDir, "broken-provider.json"), "{invalid");

    await expect(copyCatalogAssets({ sourceDir, targetDir })).rejects.toMatchObject({
      message: "Failed to parse catalog provider file: broken-provider.json",
      cause: expect.any(SyntaxError),
    });
  });

  it("writes an empty index for an empty catalog", async () => {
    const { sourceDir, targetDir } = await fixture();

    const index = await copyCatalogAssets({ sourceDir, targetDir });

    expect(index).toEqual({ version: 2, providerCount: 0, chunks: [], providers: [] });
    expect(JSON.parse(await readFile(join(targetDir, "metadata.json"), "utf8"))).toEqual([]);
  });

  // The index shape and the `apps-NNNN.json` naming are declared once here and once in the worker
  // loader, so nothing but this round trip stops the two ends of the asset contract from drifting.
  it("produces an asset layout the Cloudflare worker loader can read back", async () => {
    const { sourceDir, targetDir } = await fixture();
    for (const service of ["alpha", "zulu"]) {
      await writeFile(join(sourceDir, `${service}.json`), JSON.stringify(providerDefinition(service)));
    }

    const index = await copyCatalogAssets({ sourceDir, targetDir, maxChunkBytes: 256 });
    const catalog = await loadCatalogFromAssets(directoryAssets(targetDir));

    expect(index.chunks.length).toBeGreaterThan(1);
    expect(catalog.providers.map((entry) => entry.service)).toEqual(["alpha", "zulu"]);
    expect(await readAllActions(catalog)).toEqual([]);
    expect((await selectCatalog(catalog)).providers.map((entry) => entry.service)).toEqual(["alpha", "zulu"]);
  });
});

describe("copyCatalogAssets with a provider allowlist", () => {
  it("copies only the allowlisted providers and counts them in the index", async () => {
    const { sourceDir, targetDir } = await fixture();
    for (const service of ["alpha", "bravo", "charlie"]) {
      await writeFile(join(sourceDir, `${service}.json`), JSON.stringify(providerDefinition(service)));
    }

    const index = await copyCatalogAssets({ sourceDir, targetDir, providers: ["alpha", "charlie"] });

    expect(index).toMatchObject({ version: 2, providerCount: 2, chunks: ["apps-0000.json"] });
    const catalog = await loadCatalogFromAssets(directoryAssets(targetDir), {
      executableServices: ["alpha", "charlie"],
    });
    expect(catalog.providers.map((entry) => entry.service)).toEqual(["alpha", "charlie"]);
  });

  it("copies every provider when no allowlist is given", async () => {
    const { sourceDir, targetDir } = await fixture();
    for (const service of ["alpha", "bravo"]) {
      await writeFile(join(sourceDir, `${service}.json`), JSON.stringify(providerDefinition(service)));
    }

    const index = await copyCatalogAssets({ sourceDir, targetDir, providers: undefined });

    expect(index.providerCount).toBe(2);
  });

  // Custom providers never come from the catalog files, so a filtered catalog must still merge them in.
  it("still serves custom providers next to a filtered catalog", async () => {
    const { sourceDir, targetDir } = await fixture();
    for (const service of ["alpha", "bravo"]) {
      await writeFile(join(sourceDir, `${service}.json`), JSON.stringify(providerDefinition(service)));
    }

    await copyCatalogAssets({ sourceDir, targetDir, providers: ["alpha"] });
    const catalog = await loadCatalogFromAssets(directoryAssets(targetDir), {
      executableServices: ["alpha", "custom"],
      customProviders: [providerDefinition("custom") as unknown as ProviderDefinition],
    });

    expect(catalog.providers.map((entry) => entry.service).sort()).toEqual(["alpha", "custom"]);
  });

  it("refuses an allowlist naming a provider that has no catalog file", async () => {
    const { sourceDir, targetDir } = await fixture();
    await writeFile(join(sourceDir, "alpha.json"), JSON.stringify(providerDefinition("alpha")));

    await expect(copyCatalogAssets({ sourceDir, targetDir, providers: ["alpha", "alhpa", "zzz"] })).rejects.toThrow(
      "OPENCONNECTOR_PROVIDERS lists unknown providers: alhpa (did you mean alpha?), zzz",
    );
  });
});

/** Serve a directory the way the Cloudflare assets binding does, including its SPA miss behaviour. */
function directoryAssets(directory: string): AssetsBinding {
  return {
    async fetch(request) {
      const name = new URL(request.url).pathname.replace("/catalog/", "");
      try {
        return new Response(await readFile(join(directory, name), "utf8"), {
          headers: { "content-type": "application/json" },
        });
      } catch {
        return new Response("<!doctype html><html></html>", {
          headers: { "content-type": "text/html; charset=utf-8" },
        });
      }
    },
  };
}

function providerDefinition(service: string): Record<string, unknown> {
  return {
    service,
    displayName: service,
    categories: ["Developer Tools"],
    authTypes: ["no_auth"],
    auth: [{ type: "no_auth" }],
    actions: [],
  };
}

async function fixture(): Promise<{ sourceDir: string; targetDir: string }> {
  const root = await mkdtemp(join(tmpdir(), "open-connector-catalog-"));
  temporaryDirectories.push(root);
  const sourceDir = join(root, "source");
  const targetDir = join(root, "target");
  await mkdir(sourceDir);
  return { sourceDir, targetDir };
}
