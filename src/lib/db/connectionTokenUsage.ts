/**
 * db/connectionTokenUsage.ts — per-connection token totals read from usage_history.
 *
 * Seeds the in-memory TPM/TPD counters (open-sse/services/rateLimitManager/tokenBudget.ts)
 * so a restart does not forget the tokens a connection already spent in the window.
 *
 * @module db/connectionTokenUsage
 */

import { getDbInstance } from "./core";

export interface ConnectionTokenUsageRow {
  /** Epoch ms at which the usage was recorded. */
  at: number;
  tokens: number;
}

/**
 * Token usage of one connection since `sinceMs`, oldest first, one row per second.
 *
 * Billable total = input + output + reasoning: cache reads/writes are a breakdown already
 * inside tokens_input. Must mirror computeBillableTokens() in chatCore/upstreamTimeouts.ts.
 */
export function getConnectionTokenUsageSince(
  connectionId: string,
  sinceMs: number
): ConnectionTokenUsageRow[] {
  const rows = getDbInstance()
    .prepare(
      `SELECT MAX(timestamp) AS at,
              SUM(COALESCE(tokens_input, 0) + COALESCE(tokens_output, 0)
                + COALESCE(tokens_reasoning, 0)) AS tokens
         FROM usage_history
        WHERE connection_id = ? AND timestamp >= ?
        GROUP BY substr(timestamp, 1, 19)
        ORDER BY at`
    )
    .all(connectionId, new Date(sinceMs).toISOString()) as Array<{ at: string; tokens: number }>;
  return rows
    .map((row) => ({ at: Date.parse(row.at), tokens: Number(row.tokens) }))
    .filter((row) => Number.isFinite(row.at) && row.tokens > 0);
}
