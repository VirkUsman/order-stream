export interface RetryOptions {
  maxAttempts: number;
  baseMs: number;
  maxMs: number;
  sleep?: (ms: number) => Promise<void>;
  /** Errors for which this returns true are not retried. */
  isPermanent?: (err: unknown) => boolean;
  onRetry?: (attempt: number, err: unknown, delayMs: number) => void;
}

export type RetryResult<T> =
  | { ok: true; value: T; attempts: number }
  | { ok: false; error: unknown; attempts: number; permanent: boolean };

/** Delay before the retry that follows `attempt` (1 based): base, 2x base, 4x base, capped. */
export function backoffMs(attempt: number, baseMs: number, maxMs: number): number {
  if (attempt < 1) throw new RangeError("attempt starts at 1");
  return Math.min(maxMs, baseMs * 2 ** (attempt - 1));
}

const defaultSleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

export async function runWithRetry<T>(fn: (attempt: number) => Promise<T>, opts: RetryOptions): Promise<RetryResult<T>> {
  const sleep = opts.sleep ?? defaultSleep;
  let attempt = 0;
  for (;;) {
    attempt += 1;
    try {
      return { ok: true, value: await fn(attempt), attempts: attempt };
    } catch (error) {
      const permanent = opts.isPermanent?.(error) ?? false;
      if (permanent || attempt >= opts.maxAttempts) {
        return { ok: false, error, attempts: attempt, permanent };
      }
      const delay = backoffMs(attempt, opts.baseMs, opts.maxMs);
      opts.onRetry?.(attempt, error, delay);
      await sleep(delay);
    }
  }
}
