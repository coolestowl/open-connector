import type { WaitUntil } from "./promise-cache.ts";

/** Share in-flight loads and retain only the most recently used successful values. */
export class AsyncLru<Value> {
  private readonly limit: number;
  private readonly waitUntil?: WaitUntil;
  private readonly values = new Map<string, Value>();
  private readonly pending = new Map<string, Promise<Value>>();

  constructor(limit: number, waitUntil?: WaitUntil) {
    this.limit = limit;
    this.waitUntil = waitUntil;
  }

  get(key: string, load: () => Promise<Value>): Promise<Value> {
    const value = this.values.get(key);
    if (value !== undefined) {
      this.values.delete(key);
      this.values.set(key, value);
      return Promise.resolve(value);
    }
    const existing = this.pending.get(key);
    if (existing) return existing;
    const loading = load()
      .then((result) => {
        this.values.set(key, result);
        if (this.values.size > this.limit) this.values.delete(this.values.keys().next().value!);
        return result;
      })
      .finally(() => this.pending.delete(key));
    this.waitUntil?.(loading);
    this.pending.set(key, loading);
    return loading;
  }
}
