// Per-connection TPM/TPD overrides: rolling counters, restart seeding from usage_history,
// enforcement in withRateLimit(), and account/combo failover through handleChat().
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const TEST_DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), "omniroute-token-budget-"));
process.env.DATA_DIR = TEST_DATA_DIR;
process.env.REQUIRE_API_KEY = "false";
process.env.DASHBOARD_PASSWORD = "";
process.env.INITIAL_PASSWORD = "";
delete process.env.JWT_SECRET;
process.env.API_KEY_SECRET ||= `test-token-budget-${Date.now()}`;

const core = await import("../../src/lib/db/core.ts");
const providersDb = await import("../../src/lib/db/providers.ts");
const combosDb = await import("../../src/lib/db/combos.ts");
const { saveRequestUsage } = await import("../../src/lib/usage/usageHistory.ts");
const budget = await import("../../open-sse/services/rateLimitManager/tokenBudget.ts");
const { getTrustedLocalRateLimitError } =
  await import("../../open-sse/services/rateLimitManager/errors.ts");
const manager = await import("../../open-sse/services/rateLimitManager.ts");
const { handleChat } = await import("../../src/sse/handlers/chat.ts");
const { initTranslators } = await import("../../open-sse/translator/index.ts");
const { getCircuitBreaker, resetAllCircuitBreakers } =
  await import("../../src/shared/utils/circuitBreaker.ts");

const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const originalFetch = globalThis.fetch;

initTranslators();

test.afterEach(async () => {
  globalThis.fetch = originalFetch;
  resetAllCircuitBreakers();
  await manager.__resetRateLimitManagerForTests();
});

test.after(() => {
  core.resetDbInstance();
  fs.rmSync(TEST_DATA_DIR, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
});

function saveUsage(connectionId: string, ageMs: number, input: number, output: number) {
  return saveRequestUsage({
    provider: "openai",
    model: "gpt-4.1",
    tokens: { prompt_tokens: input, completion_tokens: output },
    status: "200",
    success: true,
    connectionId,
    timestamp: new Date(Date.now() - ageMs).toISOString(),
  });
}

// --- Counters ---------------------------------------------------------------

test("no token override (missing or 0) never limits", () => {
  assert.equal(budget.checkTokenBudget("none", undefined), null);
  assert.equal(budget.checkTokenBudget("none", { rpm: 5 }), null);
  assert.equal(budget.checkTokenBudget("none", { tpm: 0, tpd: 0 }), null);
});

test("TPM: rejects at the limit and recovers as usage leaves the rolling minute", () => {
  const t0 = Date.now();
  const limits = { tpm: 100 };
  assert.equal(budget.checkTokenBudget("tpm", limits, t0), null);
  budget.recordConnectionTokens("tpm", 60, t0);
  assert.equal(budget.checkTokenBudget("tpm", limits, t0 + SECOND), null);
  budget.recordConnectionTokens("tpm", 40, t0 + 30 * SECOND);

  const err = budget.checkTokenBudget("tpm", limits, t0 + 31 * SECOND);
  assert.deepEqual(getTrustedLocalRateLimitError(err), {
    code: "RATE_LIMIT_TOKEN_BUDGET",
    status: 429,
  });
  assert.match(err?.message ?? "", /100 of its configured 100 tokens per minute/);
  const retryIn = Number(/Retry in (\d+)s/.exec(err?.message ?? "")?.[1]);
  assert.ok(retryIn >= 29 && retryIn <= 31, `unexpected retry hint: ${retryIn}s`);

  // The first 60 tokens have aged out, the later 40 have not.
  assert.equal(budget.checkTokenBudget("tpm", limits, t0 + 62 * SECOND), null);
  assert.ok(budget.checkTokenBudget("tpm", { tpm: 40 }, t0 + 62 * SECOND));
});

test("TPD: counts separately from TPM over a rolling 24h", () => {
  const t0 = Date.now();
  const limits = { tpm: 1_000, tpd: 500 };
  assert.equal(budget.checkTokenBudget("tpd", limits, t0), null);
  budget.recordConnectionTokens("tpd", 300, t0);
  budget.recordConnectionTokens("tpd", 200, t0 + 2 * HOUR);

  const err = budget.checkTokenBudget("tpd", limits, t0 + 3 * HOUR);
  assert.match(err?.message ?? "", /500 of its configured 500 tokens per day/);
  assert.equal(budget.checkTokenBudget("tpd", limits, t0 + 24 * HOUR + 2 * MINUTE), null);
});

test("counters are per connection", () => {
  const limits = { tpm: 10 };
  budget.checkTokenBudget("a", limits);
  budget.checkTokenBudget("b", limits);
  budget.recordConnectionTokens("a", 10);
  assert.ok(budget.checkTokenBudget("a", limits));
  assert.equal(budget.checkTokenBudget("b", limits), null);
});

test("restart: counters are seeded from usage_history, without double counting", async () => {
  await saveUsage("seed", 25 * HOUR, 9_000, 0); // outside the day
  await saveUsage("seed", 5 * HOUR, 300, 100);
  await saveUsage("seed", 5 * SECOND, 40, 10);
  await saveUsage("other", 5 * SECOND, 7_000, 0);
  // Recorded before the first check: already in usage_history, so it must not be added again.
  budget.recordConnectionTokens("seed", 50);

  assert.match(budget.checkTokenBudget("seed", { tpd: 450 })?.message ?? "", /used 450 of/);
  assert.match(budget.checkTokenBudget("seed", { tpm: 50 })?.message ?? "", /used 50 of/);
  assert.equal(budget.checkTokenBudget("seed", { tpd: 451, tpm: 51 }), null);
});

// --- withRateLimit() --------------------------------------------------------

test("withRateLimit rejects a spent connection without calling upstream", async () => {
  manager.enableRateLimitProtection("wired");
  manager.refreshConnectionRateLimits("wired", { tpm: 100 });
  const run = () => manager.withRateLimit("openai", "wired", "gpt-4.1", async () => "ok");

  assert.equal(await run(), "ok");
  budget.recordConnectionTokens("wired", 100);
  await assert.rejects(run(), { code: "RATE_LIMIT_TOKEN_BUDGET", status: 429 });

  // Raising the limit takes effect at once and keeps the usage counted so far.
  manager.refreshConnectionRateLimits("wired", { tpm: 101 });
  assert.equal(await run(), "ok");
});

test("a request already queued is re-checked when it reaches the front", async () => {
  manager.enableRateLimitProtection("queued");
  manager.refreshConnectionRateLimits("queued", { tpm: 100, maxConcurrent: 1 });
  let secondRan = false;
  const first = manager.withRateLimit("openai", "queued", "gpt-4.1", async () => {
    await new Promise((resolve) => setTimeout(resolve, 100));
    budget.recordConnectionTokens("queued", 100);
  });
  const second = manager.withRateLimit("openai", "queued", "gpt-4.1", async () => {
    secondRan = true;
  });
  const secondRejected = assert.rejects(second, { code: "RATE_LIMIT_TOKEN_BUDGET" });
  await first;
  await secondRejected;
  assert.equal(secondRan, false);
});

// --- handleChat() -----------------------------------------------------------

async function seedConnection(name: string, tpd: number | null): Promise<string> {
  const row = (await providersDb.createProviderConnection({
    provider: "openai",
    authType: "apikey",
    name,
    apiKey: `sk-${name}`,
    isActive: true,
    testStatus: "active",
    rateLimitOverrides: tpd ? { tpd } : null,
  })) as { id: string };
  manager.enableRateLimitProtection(row.id);
  manager.refreshConnectionRateLimits(row.id, tpd ? { tpd } : null);
  return row.id;
}

/** Answers every upstream call with 120 tokens of usage and records which key was used. */
function stubUpstream(): string[] {
  const keys: string[] = [];
  globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
    keys.push(String(new Headers(init?.headers).get("authorization")).replace("Bearer sk-", ""));
    return Response.json({
      id: "chatcmpl-token-budget",
      object: "chat.completion",
      model: "gpt-4.1",
      choices: [
        { index: 0, message: { role: "assistant", content: "hello" }, finish_reason: "stop" },
      ],
      usage: { prompt_tokens: 100, completion_tokens: 20, total_tokens: 120 },
    });
  }) as typeof fetch;
  return keys;
}

let nonce = 0;
function chat(model: string, stream = false) {
  return handleChat(
    new Request("http://localhost/v1/chat/completions", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        model,
        stream,
        messages: [{ role: "user", content: `token budget ${nonce++}` }],
      }),
    })
  );
}

async function assertHealthy(connectionId: string) {
  const row = (await providersDb.getProviderConnectionById(connectionId)) as Record<
    string,
    unknown
  >;
  assert.equal(row.testStatus, "active");
  assert.ok(!row.rateLimitedUntil, "a local limit must not cool the account");
  assert.equal(getCircuitBreaker("openai").getStatus().state, "CLOSED");
}

async function deleteConnections() {
  for (const row of (await providersDb.getProviderConnections({})) as Array<{ id: string }>) {
    await providersDb.deleteProviderConnection(row.id);
  }
}

test("handleChat: response usage spends the budget, then the client gets a clean 429", async () => {
  await deleteConnections();
  const id = await seedConnection("solo", 100);
  const keys = stubUpstream();

  const ok = await chat("openai/gpt-4.1");
  assert.equal(ok.status, 200);
  await ok.text();

  for (const stream of [false, true]) {
    const refused = await chat("openai/gpt-4.1", stream);
    assert.equal(refused.status, 429);
    const text = await refused.text();
    assert.match(text, /RATE_LIMIT_TOKEN_BUDGET/);
    assert.match(text, /120 of its configured 100 tokens per day/);
    assert.ok(!text.includes("at /"));
  }
  assert.deepEqual(keys, ["solo"]);
  await assertHealthy(id);
});

test("handleChat: another account of the provider takes over", async () => {
  await deleteConnections();
  const limited = await seedConnection("limited", 100);
  await saveUsage(limited, MINUTE, 100, 0);
  await seedConnection("spare", null);
  const keys = stubUpstream();

  for (let i = 0; i < 4; i++) {
    const res = await chat("openai/gpt-4.1");
    assert.equal(res.status, 200);
    await res.text();
  }
  assert.deepEqual(keys, ["spare", "spare", "spare", "spare"]);
  await assertHealthy(limited);
});

for (const strategy of ["priority", "round-robin"]) {
  test(`handleChat: a ${strategy} combo moves past a pinned connection that is spent`, async () => {
    await deleteConnections();
    const limited = await seedConnection("limited", 100);
    await saveUsage(limited, MINUTE, 100, 0);
    const spare = await seedConnection("spare", null);
    const name = `token-budget-${strategy}`;
    await combosDb.createCombo({
      name,
      strategy,
      config: { maxRetries: 0 },
      models: [limited, spare].map((connectionId, i) => ({
        id: `${name}-${i}`,
        kind: "model",
        providerId: "openai",
        model: "openai/gpt-4.1",
        connectionId,
      })),
    });
    const keys = stubUpstream();

    const res = await chat(name);
    assert.equal(res.status, 200);
    await res.text();
    assert.deepEqual(keys, ["spare"]);
    await assertHealthy(limited);
  });
}
