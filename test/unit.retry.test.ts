import { describe, expect, it } from "vitest";
import { backoffMs, runWithRetry } from "../src/retry.ts";

describe("backoffMs", () => {
  it("doubles each time", () => {
    expect([1, 2, 3, 4].map((a) => backoffMs(a, 100, 100000))).toEqual([100, 200, 400, 800]);
  });

  it("stops at the cap", () => {
    expect(backoffMs(10, 100, 1000)).toBe(1000);
  });

  it("refuses attempt zero", () => {
    expect(() => backoffMs(0, 100, 1000)).toThrow(RangeError);
  });
});

describe("runWithRetry", () => {
  const noSleep = async () => undefined;

  it("returns on the first success without sleeping", async () => {
    const slept: number[] = [];
    const r = await runWithRetry(async () => "ok", { maxAttempts: 3, baseMs: 10, maxMs: 100, sleep: async (m) => void slept.push(m) });
    expect(r).toEqual({ ok: true, value: "ok", attempts: 1 });
    expect(slept).toEqual([]);
  });

  it("retries a transient failure and reports the attempt that worked", async () => {
    let n = 0;
    const slept: number[] = [];
    const r = await runWithRetry(
      async () => {
        n += 1;
        if (n < 3) throw new Error("db down");
        return n;
      },
      { maxAttempts: 5, baseMs: 10, maxMs: 100, sleep: async (m) => void slept.push(m) },
    );
    expect(r).toMatchObject({ ok: true, attempts: 3 });
    expect(slept).toEqual([10, 20]);
  });

  it("gives up after maxAttempts and keeps the last error", async () => {
    let n = 0;
    const r = await runWithRetry(async () => { n += 1; throw new Error(`boom ${n}`); }, { maxAttempts: 3, baseMs: 1, maxMs: 5, sleep: noSleep });
    expect(r.ok).toBe(false);
    if (!r.ok) {
      expect(r.attempts).toBe(3);
      expect(r.permanent).toBe(false);
      expect((r.error as Error).message).toBe("boom 3");
    }
  });

  it("does not retry an error marked permanent", async () => {
    let n = 0;
    const r = await runWithRetry(async () => { n += 1; throw new TypeError("bad"); }, {
      maxAttempts: 5, baseMs: 1, maxMs: 5, sleep: noSleep, isPermanent: (e) => e instanceof TypeError,
    });
    expect(n).toBe(1);
    expect(r).toMatchObject({ ok: false, attempts: 1, permanent: true });
  });

  it("with maxAttempts 1 there is no retry at all", async () => {
    let n = 0;
    await runWithRetry(async () => { n += 1; throw new Error("x"); }, { maxAttempts: 1, baseMs: 1, maxMs: 5, sleep: noSleep });
    expect(n).toBe(1);
  });

  it("tells onRetry which attempt failed and how long it will wait", async () => {
    const seen: [number, number][] = [];
    await runWithRetry(async () => { throw new Error("x"); }, {
      maxAttempts: 3, baseMs: 7, maxMs: 100, sleep: noSleep, onRetry: (a, _e, d) => seen.push([a, d]),
    });
    expect(seen).toEqual([[1, 7], [2, 14]]);
  });
});
