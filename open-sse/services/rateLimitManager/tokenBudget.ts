/**
 * rateLimitManager/tokenBudget — per-connection TPM/TPD counters.
 *
 * Bottleneck's reservoir counts requests, so the operator's `tpm` / `tpd` overrides need
 * their own counters: a rolling 60s window and a rolling 24h window per connection.
 *
 * Tokens are only known once a response completes, so the check is "is the window already
 * spent?": a request is admitted while usage is below the limit, and requests already in
 * flight can overshoot it. The windows then recover as old usage ages out.
 *
 * Counters are created on the first check of a connection that has a token limit, seeded
 * from usage_history so a restart does not reset the day. Counting fails open.
 *
 * @module services/rateLimitManager/tokenBudget
 */

import type { ConnectionRateLimitOverrides } from "@/lib/db/providers/columns";
import { getConnectionTokenUsageSince } from "@/lib/db/connectionTokenUsage";
import { markLocalRateLimitError, RATE_LIMIT_TOKEN_BUDGET_CODE } from "./errors";

const MINUTE_MS = 60_000;
const DAY_MS = 24 * 60 * MINUTE_MS;

interface Bucket {
  start: number;
  tokens: number;
}

/** Rolling token total over `windowMs`, kept in `bucketMs`-wide buckets to bound memory. */
class TokenWindow {
  private buckets: Bucket[] = [];

  constructor(
    private readonly windowMs: number,
    private readonly bucketMs: number
  ) {}

  add(tokens: number, at: number): void {
    const start = Math.floor(at / this.bucketMs) * this.bucketMs;
    const last = this.buckets.at(-1);
    if (last && last.start >= start) last.tokens += tokens;
    else this.buckets.push({ start, tokens });
    this.prune(at);
  }

  used(now: number): number {
    this.prune(now);
    return this.buckets.reduce((sum, bucket) => sum + bucket.tokens, 0);
  }

  /** Ms until enough usage ages out for the total to drop below `limit`; 0 = below already. */
  msUntilBelow(limit: number, now: number): number {
    let total = this.used(now);
    for (const bucket of this.buckets) {
      if (total < limit) return 0;
      total -= bucket.tokens;
      if (total < limit) return this.expiresAt(bucket) - now;
    }
    return 0;
  }

  private expiresAt(bucket: Bucket): number {
    return bucket.start + this.bucketMs + this.windowMs;
  }

  private prune(now: number): void {
    const firstLive = this.buckets.findIndex((bucket) => this.expiresAt(bucket) > now);
    if (firstLive === -1) this.buckets = [];
    else if (firstLive > 0) this.buckets.splice(0, firstLive);
  }
}

interface ConnectionCounters {
  minute: TokenWindow;
  day: TokenWindow;
}

const counters = new Map<string, ConnectionCounters>();

function addTokens(entry: ConnectionCounters, tokens: number, at: number, now: number): void {
  if (now - at < MINUTE_MS) entry.minute.add(tokens, at);
  entry.day.add(tokens, at);
}

function getOrSeedCounters(connectionId: string, now: number): ConnectionCounters {
  const existing = counters.get(connectionId);
  if (existing) return existing;
  const entry: ConnectionCounters = {
    minute: new TokenWindow(MINUTE_MS, 1_000),
    day: new TokenWindow(DAY_MS, MINUTE_MS),
  };
  try {
    for (const row of getConnectionTokenUsageSince(connectionId, now - DAY_MS)) {
      addTokens(entry, row.tokens, row.at, now);
    }
  } catch (err) {
    console.warn(
      "[RATE-LIMIT] Could not seed token counters from usage history; starting at 0:",
      err instanceof Error ? err.message : err
    );
  }
  counters.set(connectionId, entry);
  return entry;
}

/**
 * Count the tokens of a completed response. Must run after the usage_history write: a
 * connection without counters is skipped, because its first check seeds from that table.
 */
export function recordConnectionTokens(
  connectionId: string | null | undefined,
  tokens: number,
  now = Date.now()
): void {
  const entry = connectionId ? counters.get(connectionId) : undefined;
  if (entry && tokens > 0) addTokens(entry, tokens, now, now);
}

/**
 * Returns a typed `RATE_LIMIT_TOKEN_BUDGET` error (429) when the connection has spent its
 * `tpm` or `tpd` override, or `null` when the request may proceed. 0/missing = no limit.
 */
export function checkTokenBudget(
  connectionId: string,
  overrides: ConnectionRateLimitOverrides | undefined,
  now = Date.now()
): Error | null {
  const tpm = overrides?.tpm ?? 0;
  const tpd = overrides?.tpd ?? 0;
  if (tpm <= 0 && tpd <= 0) return null;

  const { minute, day } = getOrSeedCounters(connectionId, now);
  // Day first: when both are spent, the longer wait is the accurate one.
  for (const [window, limit, label] of [
    [day, tpd, "tokens per day (TPD)"],
    [minute, tpm, "tokens per minute (TPM)"],
  ] as const) {
    if (limit <= 0) continue;
    const waitMs = window.msUntilBelow(limit, now);
    if (waitMs <= 0) continue;
    return markLocalRateLimitError(
      new Error(
        `Request rejected: this connection has used ${window.used(now)} of its configured ` +
          `${limit} ${label}. This is OmniRoute's local limit, not an upstream rejection. ` +
          `Retry in ${Math.ceil(waitMs / 1000)}s.`
      ),
      RATE_LIMIT_TOKEN_BUDGET_CODE
    );
  }
  return null;
}

export function resetTokenBudgets(): void {
  counters.clear();
}
