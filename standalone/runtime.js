// Standalone Copy-LP orchestrator:
//   monitor (addLiquidity / removeLiquidity) → signal → screening →
//   revalidated deploy → copy-close (removeLiquidity) + deterministic exits.
//
// Entry and exit paths are independent: exits keep running while a signal is
// being screened, and wallet mutations are serialized by the wallet lock
// (close_position > other writes > deploy_position) in standalone/transactions.js.

import fs from "node:fs";
import { config, computeDeployAmount } from "../config.js";
import { log } from "../logger.js";
import { repoPath } from "../repo-root.js";
import {
  sendHTML as tgSendHtml,
  isEnabled as tgEnabled,
  notifyWalletLpEvent,
  notifyShadowDeploy,
  notifyShadowClose,
  notifyShadowSkipped,
} from "../telegram.js";
import { listSmartWallets } from "../smart-wallets.js";
import {
  MonitorStore,
  finishSignal,
  recordShadowOpen,
  recordShadowClose,
  getOpenShadowPositions,
  clearClosedAttempt,
} from "./store.js";
import { WalletMonitor } from "./monitor.js";
import { screenMint, screenMintForCopy, poolDetail } from "./screening.js";
import { exposureStillPresent } from "./events.js";
import { getMyPositions } from "../tools/dlmm.js";
import { executeTool } from "../tools/executor.js";
import { getWalletBalances } from "../tools/wallet.js";
import {
  getTrackedPositions,
  markCopiedSourceClosed,
  recordDryRunClose,
  markDryRunCopiedSourceClosed,
  confirmPeak,
  updatePnlAndCheckExits,
  registerExitSignal,
  syncOpenPositions,
} from "../state.js";
import { recordPositionSnapshot } from "../pool-memory.js";
import { getDeterministicCloseRule, computeBinsBelow } from "../exit-rules.js";
import { startAdmin } from "./telegram-admin.js";

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

let store = null;
let monitor = null;
let lockPath = null;
let stopAdmin = null;
let shuttingDown = false;
let manageBusy = false;
let pollBusy = false;
let pursuing = false;
let exiting = false;
const timers = {};
const signalQueue = [];
const exitQueue = [];
const notifiedWalletEvents = new Set();

function isShadowRun() {
  return Boolean(config.standalone.shadow || process.env.DRY_RUN === "true");
}

function walletNameOf(address) {
  try {
    const found = listSmartWallets().wallets.find(w => w.address === address);
    return found?.name || address?.slice(0, 8) || "unknown";
  } catch {
    return address?.slice(0, 8) || "unknown";
  }
}

async function notify(text) {
  try { if (tgEnabled()) await tgSendHtml(text); } catch { /* notifications are best-effort */ }
}

function onWalletEvent(ev) {
  if (!config.copy?.notifyWalletEvents || !tgEnabled()) return;
  const key = `${ev.signature}:${ev.position}:${ev.type}`;
  if (notifiedWalletEvents.has(key)) return;
  notifiedWalletEvents.add(key);
  if (notifiedWalletEvents.size > 1000) {
    const first = notifiedWalletEvents.values().next().value;
    notifiedWalletEvents.delete(first);
  }
  void notifyWalletLpEvent({ ...ev, walletName: walletNameOf(ev.wallet) }).catch(() => {});
}

// ─── Signal pursuit (addLiquidity → open position) ───────────────────────────

function onSignal(signal) {
  signalQueue.push(signal);
  void drainSignals();
}

async function drainSignals() {
  if (pursuing) return;
  pursuing = true;
  try {
    while (signalQueue.length && !shuttingDown) {
      const signal = signalQueue.shift();
      try {
        await pursueSignal(signal);
      } catch (e) {
        finishSignal(store, signal, `error: ${e.message}`, config.standalone);
        log("signal_error", `Signal ${signal.mint.slice(0, 8)} aborted: ${e.message}`);
      }
    }
  } finally {
    pursuing = false;
  }
}

// Screen and enter within the signal deadline. Terminal outcomes finish the
// signal; temporary failures retry every retrySec until the deadline expires.
async function pursueSignal(signal) {
  const wallets = signal.events.map(e => `${walletNameOf(e.wallet)}(◎${e.depositSol.toFixed(1)})`).join(", ");
  log("signal", `Signal on ${signal.mint.slice(0, 8)}: ${signal.events.length} wallet(s) [${wallets}] — screening with ${config.standalone.screeningDeadlineSec}s deadline`);
  let lastReason = "no attempt";
  while (!shuttingDown && !signal.done && Date.now() < signal.deadline) {
    const reason = await attemptEntry(signal);
    if (reason == null) return;
    lastReason = reason;
    const wait = Math.min(config.standalone.retrySec * 1000, signal.deadline - Date.now());
    if (wait > 0) await sleep(wait);
  }
  if (!signal.done) {
    finishSignal(store, signal, lastReason, config.standalone);
    log("signal", `Signal ${signal.mint.slice(0, 8)} expired: ${lastReason}`);
    if (isShadowRun()) {
      void notifyShadowSkipped({
        mint: signal.mint,
        wallets: signal.events.map(e => walletNameOf(e.wallet)),
        reason: lastReason,
      }).catch(() => {});
    }
  }
}

function finishBlockedSignal(signal, reason) {
  finishSignal(store, signal, reason, config.standalone);
  if (isShadowRun()) {
    void notifyShadowSkipped({
      mint: signal.mint,
      wallets: signal.events.map(e => walletNameOf(e.wallet)),
      reason,
    }).catch(() => {});
  }
}

// One entry attempt. Returns null when the signal is finished (entered,
// terminal rejection, or fatal condition), or a reason string to retry.
async function attemptEntry(signal) {
  const mint = signal.mint;
  const shadow = isShadowRun();
  const attempt = store.data.attempts[mint];
  // One active attempt chain per mint; closed positions unlock future re-entries.
  if (attempt && ["entered", "proposed", "submitting"].includes(attempt.status)) {
    finishSignal(store, signal, `mint already attempted (${attempt.status})`, config.standalone);
    return null;
  }
  if (attempt?.status === "failed" && (attempt.failures ?? 0) >= 2) {
    finishSignal(store, signal, "deploy failed repeatedly", config.standalone);
    return null;
  }

  const targetPoolAddress = config.copy?.exactPool ? signal.events.at(-1)?.pool ?? null : null;

  if (shadow) {
    const openShadow = getOpenShadowPositions(store);
    if (openShadow.length >= config.risk.maxPositions) {
      finishBlockedSignal(signal, "shadow portfolio full");
      return null;
    }
    if (openShadow.some(p => p.mint === mint || (targetPoolAddress && p.pool === targetPoolAddress))) {
      finishBlockedSignal(signal, "already holding shadow position for mint/pool");
      return null;
    }
  } else {
    // A failed position read is unavailable data, never "no positions".
    const positions = await getMyPositions({ force: true }).catch(() => null);
    if (!positions || positions.error || !Array.isArray(positions.positions)) return "position read unavailable";
    if (positions.positions.length >= config.risk.maxPositions) {
      finishSignal(store, signal, "portfolio full", config.standalone);
      return null;
    }
  }

  // Focused screening: exact pool from copied wallet when copyExactPool is enabled.
  let screened;
  try {
    screened = config.copy?.skipScreening
      ? await screenMintForCopy(mint, { poolAddress: targetPoolAddress })
      : await screenMint(mint, { poolAddress: targetPoolAddress });
  } catch (e) {
    return `screening error: ${e.message}`;
  }
  if (!screened.pass) {
    if (screened.terminal) {
      finishBlockedSignal(signal, `blocked: ${screened.reason}`);
      return null;
    }
    return screened.reason;
  }

  const gate = await finalRecheck(signal, screened, shadow);
  if (gate) return gate;

  // In Shadow/Dry-Run without capital, simulate with configured deployAmountSol.
  let amountY = config.management.deployAmountSol;
  let simulatedCapital = false;
  if (shadow) {
    const balances = await getWalletBalances({ force: true, nativeOnly: true }).catch(() => null);
    if (balances && !balances.error && Number.isFinite(balances.sol) && balances.sol >= config.management.minSolToOpen + config.management.gasReserve) {
      amountY = computeDeployAmount(balances.sol);
    } else {
      simulatedCapital = true;
    }
  } else {
    const balances = await getWalletBalances({ force: true, nativeOnly: true });
    if (balances.error || !Number.isFinite(balances.sol)) return "balance read unavailable";
    amountY = computeDeployAmount(balances.sol);
    if (balances.sol < config.management.minSolToOpen + config.management.gasReserve) {
      finishSignal(store, signal, "insufficient spendable SOL", config.standalone);
      return null;
    }
  }

  const pool = screened.pool;
  let binsBelow;
  if (Number(pool.volatility) > 0) {
    binsBelow = computeBinsBelow(pool.volatility);
  } else if (config.copy?.skipScreening) {
    binsBelow = config.strategy.defaultBinsBelow;
  } else {
    return "pool volatility unavailable";
  }

  const copiedFrom = signal.events.map(e => ({
    wallet: e.wallet,
    walletName: walletNameOf(e.wallet),
    position: e.position,
    pool: e.pool,
    mint: e.mint,
    signature: e.signature,
    depositSol: e.depositSol,
    closed: false,
  }));

  const pairName = pool.token_x?.symbol
    ? `${pool.token_x.symbol}/SOL`
    : screened.token?.symbol
      ? `${screened.token.symbol}/SOL`
      : `${mint.slice(0, 4)}…${mint.slice(-4)}/SOL`;

  // Checkpoint before building anything: a crash mid-sequence leaves a
  // recovery pointer instead of a silent duplicate-entry risk.
  store.data.attempts[mint] = {
    at: Date.now(), mint, pool: pool.pool_address, wallets: signal.events.map(e => e.wallet),
    status: "submitting", failures: attempt?.failures ?? 0, position: null, txs: [],
  };
  store.save();

  let submitted = 0;
  const result = await executeTool("deploy_position", {
    pool_address: pool.pool_address,
    pool_name: pairName,
    base_mint: mint,
    bin_step: pool.dlmm_params?.bin_step ?? null,
    volatility: Number(pool.volatility) > 0 ? Number(pool.volatility) : null,
    amount_y: amountY,
    bins_below: binsBelow,
    copied_from: copiedFrom,
    entry_price: Number(pool.pool_price) || null,
    simulated_capital: simulatedCapital,
    silent_notify: shadow,
    before_submit: async () => {
      // Gate only the first transaction of the sequence. Once creation has
      // been sent, completing the sequence is safer than abandoning a
      // half-built position.
      if (submitted++ > 0) return;
      const fresh = await finalRecheck(signal, screened, shadow);
      if (fresh) throw new Error(`Pre-submit recheck failed: ${fresh}`);
    },
    on_prepared: position => {
      store.data.attempts[mint].position = position;
      store.save();
    },
  }).catch(e => ({ error: e.message }));

  const record = store.data.attempts[mint];
  const ok = result && result.success !== false && !result.error && !result.blocked;
  if (ok) {
    record.status = result.dry_run ? "proposed" : "entered";
    record.position = result.position ?? result.shadow_position ?? record.position;
    record.txs = result.txs ?? [];
    record.amountSol = amountY;
    store.save();
    finishSignal(store, signal, record.status === "proposed" ? "shadow proposal recorded" : "entered", config.standalone);

    if (result.dry_run) {
      const shadowId = record.position || `shadow_${pool.pool_address.slice(0, 8)}_${Date.now()}`;
      recordShadowOpen(store, {
        id: shadowId,
        pool: pool.pool_address,
        poolName: pairName,
        pair: pairName,
        mint,
        strategy: result.strategy || config.strategy.strategy,
        binsBelow,
        amountSol: amountY,
        entryPrice: Number(pool.pool_price) || result.range_coverage?.active_price || null,
        entryAt: Date.now(),
        copiedFrom,
      });
      log("entry", `[SHADOW] Open ${pairName} ${amountY} SOL → pool ${pool.pool_address.slice(0, 8)} (${binsBelow} bins below, copy from ${copiedFrom.map(c => c.walletName).join(",")})`);
      void notifyShadowDeploy({
        pair: pairName,
        pool: pool.pool_address,
        mint,
        amountSol: amountY,
        strategy: result.strategy || config.strategy.strategy,
        binsBelow,
        priceRange: result.price_range,
        rangeCoverage: result.range_coverage,
        binStep: result.bin_step ?? pool.dlmm_params?.bin_step,
        baseFee: result.base_fee,
        shadowPosition: shadowId,
        copiedFrom,
        simulatedCapital,
      }).catch(() => {});
    } else {
      log("entry", `Deployed ${amountY} SOL → pool ${pool.pool_address.slice(0, 8)} mint ${mint.slice(0, 8)} (${binsBelow} bins below, ${signal.events.length}-wallet copy)`);
    }
    return null;
  }

  record.status = "failed";
  record.failures = (record.failures ?? 0) + 1;
  record.error = result?.error || result?.reason || "unknown";
  if (Array.isArray(record.txs) && record.txs.length > 0) record.note = "transaction submitted before failure — outcome uncertain";
  store.save();
  return `deploy failed (${record.error})`;
}

// Immediate pre-entry conditions: the triggering wallets still hold their
// exposure, the market has not run away since screening, and spendable funds
// cover the entry (live mode). Returns null when everything holds, else the reason.
async function finalRecheck(signal, screened, shadow = isShadowRun()) {
  let present = 0;
  for (const e of signal.events) {
    try { if (await exposureStillPresent(e)) present++; } catch { /* unreadable position = not confirmed */ }
  }
  if (present < config.standalone.walletThreshold) {
    return `wallet exposure gone (${present}/${signal.events.length} remain)`;
  }
  const base = Number(screened.pool.pool_price);
  if (base > 0) {
    try {
      const fresh = await poolDetail(screened.pool.pool_address);
      const now = Number(fresh.pool_price);
      if (!(now > 0)) return "price unavailable for move check";
      const movePct = Math.abs(now - base) / base * 100;
      if (movePct > config.standalone.maxPriceMovePct) return `price moved ${movePct.toFixed(1)}% since screening`;
    } catch (e) {
      if (!config.copy?.skipScreening) return `fresh pool read failed (${e.message})`;
    }
  } else if (!config.copy?.skipScreening) {
    return "price unavailable for move check";
  }

  if (!shadow) {
    const balances = await getWalletBalances({ force: true, nativeOnly: true });
    if (balances.error || !Number.isFinite(balances.sol)) return "balance read unavailable";
    if (balances.sol < config.management.minSolToOpen + config.management.gasReserve) return "insufficient spendable SOL";
  }
  return null;
}

// ─── Copy exit pursuit (removeLiquidity → close position) ────────────────────

export function matchCopiedPosition(pos, exitEvent) {
  const sources = pos?.copied_from || pos?.copiedFrom;
  if (!Array.isArray(sources) || sources.length === 0) return false;
  return sources.some(src => {
    if (src.closed || src.wallet !== exitEvent.wallet) return false;
    if (exitEvent.position && src.position && src.position === exitEvent.position) return true;
    if (exitEvent.pool && src.pool && src.pool === exitEvent.pool) return true;
    return false;
  });
}

function onExit(exitEvent) {
  exitQueue.push(exitEvent);
  void drainExits();
}

async function drainExits() {
  if (exiting) return;
  exiting = true;
  try {
    while (exitQueue.length && !shuttingDown) {
      const exitEvent = exitQueue.shift();
      try {
        await processCopyExit(exitEvent);
      } catch (e) {
        log("copy_exit_error", `Copy exit error for ${exitEvent.position?.slice(0, 8)}: ${e.message}`);
      }
    }
  } finally {
    exiting = false;
  }
}

/**
 * Process a detected removeLiquidity/positionClose event from a monitored wallet.
 * Exported with optional dependency overrides for deterministic unit testing.
 */
export async function processCopyExit(exitEvent, deps = {}) {
  const copyCfg = deps.copyConfig ?? config.copy;
  if (!copyCfg?.closeEnabled) return { action: "disabled" };
  if (exitEvent.isRebalance && !copyCfg.closeOnRebalance) {
    log("copy_exit", `Skipping rebalance exit from ${exitEvent.wallet.slice(0, 8)} on pool ${exitEvent.pool?.slice(0, 8) || "?"}`);
    return { action: "ignored_rebalance" };
  }
  if (!exitEvent.isFullClose && !copyCfg.closeOnPartial) {
    log("copy_exit", `Skipping partial removeLiquidity from ${exitEvent.wallet.slice(0, 8)} on pos ${exitEvent.position.slice(0, 8)}`);
    return { action: "ignored_partial" };
  }

  const activeStore = deps.store ?? store;
  const shadow = deps.shadow ?? isShadowRun();
  const walletName = deps.walletName ?? walletNameOf(exitEvent.wallet);
  const closeMode = copyCfg.closeMode || "any";

  if (shadow) {
    const openShadow = getOpenShadowPositions(activeStore);
    const matches = openShadow.filter(sp => matchCopiedPosition(sp, exitEvent));
    if (!matches.length) return { action: "no_match" };

    const closedIds = [];
    const markDryRunFn = deps.markDryRunCopiedSourceClosed ?? markDryRunCopiedSourceClosed;
    const recordDryRunCloseFn = deps.recordDryRunClose ?? recordDryRunClose;
    for (const sp of matches) {
      for (const src of sp.copiedFrom || []) {
        if (src.wallet === exitEvent.wallet && (src.position === exitEvent.position || (exitEvent.pool && src.pool === exitEvent.pool))) {
          src.closed = true;
          src.closedAt = Date.now();
          src.closeSignature = exitEvent.signature;
        }
      }
      markDryRunFn(sp.id, {
        wallet: exitEvent.wallet,
        position: exitEvent.position,
        pool: exitEvent.pool,
        signature: exitEvent.signature,
      });
      const allClosed = (sp.copiedFrom || []).every(s => !!s.closed);
      if (closeMode === "all" && !allClosed) {
        activeStore.save();
        continue;
      }

      let exitPrice = null, estPnlPct = null;
      if (sp.entryPrice > 0 && sp.pool) {
        try {
          const detailFn = deps.poolDetail ?? poolDetail;
          const fresh = await detailFn(sp.pool);
          const p = Number(fresh?.pool_price);
          if (p > 0) {
            exitPrice = p;
            estPnlPct = ((exitPrice - sp.entryPrice) / sp.entryPrice) * 100;
          }
        } catch { /* best-effort valuation */ }
      }
      const durationMin = sp.entryAt ? Math.max(0, Math.round((Date.now() - sp.entryAt) / 60_000)) : null;
      const reason = `Copy removeLiquidity (${walletName})`;
      recordShadowClose(activeStore, sp.id, {
        reason,
        triggerTx: exitEvent.signature,
        triggerWallet: exitEvent.wallet,
        exitPrice,
        estPnlPct,
      });
      recordDryRunCloseFn(sp.id, {
        reason,
        trigger_tx: exitEvent.signature,
        trigger_wallet: exitEvent.wallet,
        exit_price: exitPrice,
        est_pnl_pct: estPnlPct,
        pool: sp.pool,
        pool_name: sp.poolName || sp.pair,
      });
      if (copyCfg.allowReentryAfterClose && sp.mint) clearClosedAttempt(activeStore, sp.mint);
      closedIds.push(sp.id);

      log("copy_exit", `[SHADOW] Closed ${sp.pair || sp.pool?.slice(0, 8)} (${sp.id}) — triggered by ${walletName} removeLiquidity`);
      const notifyFn = deps.notifyShadowClose ?? notifyShadowClose;
      await Promise.resolve(notifyFn({
        pair: sp.pair || sp.poolName,
        pool: sp.pool,
        mint: sp.mint,
        shadowPosition: sp.id,
        triggerWalletName: walletName,
        triggerWallet: exitEvent.wallet,
        triggerSignature: exitEvent.signature,
        reason,
        durationMin,
        entryPrice: sp.entryPrice,
        exitPrice,
        estPnlPct,
      })).catch(() => {});
    }
    return { action: closedIds.length ? "shadow_closed" : "waiting_all", closedIds };
  }

  // Live mode: match open tracked positions in state.json
  const trackedList = (deps.getTrackedPositions ?? getTrackedPositions)(true);
  const matches = trackedList.filter(p => matchCopiedPosition(p, exitEvent));
  if (!matches.length) return { action: "no_match" };

  const closedIds = [];
  const markFn = deps.markCopiedSourceClosed ?? markCopiedSourceClosed;
  const execFn = deps.executeTool ?? executeTool;
  for (const pos of matches) {
    const { matched, allClosed } = markFn(pos.position, {
      wallet: exitEvent.wallet,
      position: exitEvent.position,
      pool: exitEvent.pool,
      signature: exitEvent.signature,
    });
    if (!matched) continue;
    if (closeMode === "all" && !allClosed) continue;

    const reason = `Copy removeLiquidity (${walletName} closed ${exitEvent.position.slice(0, 8)})`;
    log("copy_exit", `Closing live position ${pos.pool_name || pos.position.slice(0, 8)} — ${reason}`);
    const res = await execFn("close_position", { position_address: pos.position, reason }).catch(e => ({ error: e.message }));
    const ok = res?.success !== false && !res?.error && !res?.blocked;
    if (ok) {
      closedIds.push(pos.position);
      const mint = res?.base_mint || pos.copied_from?.[0]?.mint;
      if (copyCfg.allowReentryAfterClose && mint && activeStore) clearClosedAttempt(activeStore, mint);
    } else {
      log("copy_exit_warn", `Live copy-close failed for ${pos.position.slice(0, 8)}: ${res?.error || res?.reason || "unknown"}`);
    }
  }
  return { action: closedIds.length ? "live_closed" : "waiting_all", closedIds };
}

// ─── Exits (deterministic, no LLM) ──────────────────────────────────────────

// One management pass: trailing/rule exits and fee claims. Never triggers
// screening — an empty portfolio just waits for the next convergence signal.
export async function manageOnce() {
  if (manageBusy || shuttingDown) return null;
  manageBusy = true;
  try {
    const live = await getMyPositions({ force: true }).catch(() => null);
    if (!live || live.error || !Array.isArray(live.positions)) {
      log("manage_warn", "Position read unavailable — holding this cycle");
      return null;
    }
    syncOpenPositions(live.positions.map(p => p.position));
    if (live.positions.length === 0) return "No open positions";
    for (const p of live.positions) {
      recordPositionSnapshot(p.pool, p);
      // Slow backstop: raise peaks immediately and act on detected exits.
      // Real-time confirmation lives in the fast poller below.
      confirmPeak(p.position, p.pnl_pct, 1);
      const exit = updatePnlAndCheckExits(p.position, p, config.management);
      const closeRule = exit
        ? { action: "CLOSE", rule: "exit", reason: exit.reason }
        : getDeterministicCloseRule(p, config.management);
      let action = null;
      if (closeRule?.action === "CLOSE") {
        action = { tool: "close_position", args: { position_address: p.position, reason: closeRule.reason }, label: `close (${closeRule.reason})` };
      } else if ((p.unclaimed_fees_usd ?? 0) >= config.management.minClaimAmount) {
        action = { tool: "claim_fees", args: { position_address: p.position }, label: "claim fees" };
      }
      if (!action) continue;
      const res = await executeTool(action.tool, action.args).catch(e => ({ error: e.message }));
      const ok = res?.success !== false && !res?.error && !res?.blocked;
      if (ok && action.tool === "close_position" && store && config.copy?.allowReentryAfterClose && p.base_mint) {
        clearClosedAttempt(store, p.base_mint);
      }
      log("manage", `${p.pair ?? p.position.slice(0, 8)}: ${action.label} ${ok ? "done" : `FAILED — ${res?.error || res?.reason || "unknown"}`}`);
    }
    return null;
  } finally {
    manageBusy = false;
  }
}

// Fast exit poller (RPC + Meteora deposits, no LLM). An exit fires only after
// `confirmTicks` consecutive confirming polls; confirmed exits close directly.
function startPnlPoller() {
  const pollMs = Math.max(1, Number(config.pnl.pollIntervalSec ?? 3)) * 1000;
  const confirmTicks = Math.max(1, Number(config.pnl.confirmTicks ?? 2));
  timers.pnl = setInterval(async () => {
    if (manageBusy || pollBusy || shuttingDown) return;
    if (getTrackedPositions(true).length === 0) return;
    pollBusy = true;
    try {
      const live = await getMyPositions({ force: true, silent: true }).catch(() => null);
      if (!live?.positions?.length) return;
      for (const p of live.positions) {
        confirmPeak(p.position, p.pnl_pct, confirmTicks);
        const exit = updatePnlAndCheckExits(p.position, p, config.management);
        const closeRule = exit ? null : getDeterministicCloseRule(p, config.management);
        let signal = null, reason = null;
        if (exit) { signal = exit.action ?? "EXIT"; reason = exit.reason; }
        else if (closeRule) { signal = `RULE_${closeRule.rule}`; reason = closeRule.reason; }
        const { fire } = registerExitSignal(p.position, signal, confirmTicks);
        if (!signal || !fire) continue;
        log("poll", `Exit confirmed (${confirmTicks} ticks): ${p.pair ?? p.position.slice(0, 8)} — ${reason} — closing`);
        manageBusy = true; // hold the slow cycle off this position
        try {
          const res = await executeTool("close_position", { position_address: p.position, reason }).catch(e => ({ error: e.message }));
          const ok = res?.success !== false && !res?.error && !res?.blocked;
          if (ok && store && config.copy?.allowReentryAfterClose && p.base_mint) {
            clearClosedAttempt(store, p.base_mint);
          }
          log("poll", `${p.pair ?? p.position.slice(0, 8)}: ${ok ? "closed" : `close FAILED — ${res?.error || res?.reason || "unknown"}`}`);
        } finally {
          manageBusy = false;
        }
        break; // one action per tick
      }
    } finally {
      pollBusy = false;
    }
  }, pollMs);
}

// ─── Lifecycle ───────────────────────────────────────────────────────────────

function startHeartbeat() {
  timers.heartbeat = setInterval(() => {
    const stats = monitor?.stats ?? {};
    const active = Object.values(store.data.signals).filter(s => !s.done).length;
    const shadowOpen = getOpenShadowPositions(store).length;
    const pending = Object.keys(store.data.pending).length;
    const lag = stats.lastLagMs != null ? `${(stats.lastLagMs / 1000).toFixed(1)}s` : "n/a";
    log("heartbeat", `mode=${isShadowRun() ? "shadow" : "live"} | monitor tx=${stats.transactions ?? 0} entries=${stats.entries ?? 0} exits=${stats.exits ?? 0} lag=${lag} pending=${pending} errors=${stats.errors ?? 0} | signals active=${active} queued=${signalQueue.length} shadowOpen=${shadowOpen}`);
    store.prune();
    store.save();
  }, 60_000);
}

function acquireLock() {
  lockPath = repoPath("standalone.lock");
  if (fs.existsSync(lockPath)) {
    const pid = Number(fs.readFileSync(lockPath, "utf8").trim());
    let alive = false;
    try { process.kill(pid, 0); alive = true; } catch { /* not running or invalid pid */ }
    if (alive && pid !== process.pid) throw new Error(`Another standalone instance is running (pid ${pid}) — refusing to start`);
    log("runtime", `Removing stale standalone lock (pid ${pid || "unknown"} is not running)`);
    fs.rmSync(lockPath);
  }
  fs.writeFileSync(lockPath, String(process.pid));
}

async function shutdown(signalName) {
  if (shuttingDown) return;
  shuttingDown = true;
  log("runtime", `${signalName} received — shutting down`);
  for (const timer of Object.values(timers)) clearInterval(timer);
  try { stopAdmin?.(); } catch { /* best-effort */ }
  try { await monitor?.stop(); } catch { /* best-effort */ }
  // Best-effort stop notice; never let a slow Telegram call hold shutdown.
  await Promise.race([notify(`🛑 Meridian Copy-LP stopped (${signalName})`), sleep(3000)]).catch(() => {});
  try { if (lockPath) fs.rmSync(lockPath, { force: true }); } catch { /* best-effort */ }
  process.exit(0);
}

export async function startStandalone() {
  if (!config.standalone.monitorRpcUrl) throw new Error("Standalone requires RPC_URL or MONITOR_RPC_URL");
  if (process.env.TELEGRAM_BOT_TOKEN && !tgEnabled()) {
    log("telegram_warn", "TELEGRAM_BOT_TOKEN is set without TELEGRAM_CHAT_ID — Telegram notifications are disabled");
  }
  acquireLock();

  store = new MonitorStore();
  for (const [mint, attempt] of Object.entries(store.data.attempts)) {
    if (attempt.status === "submitting") {
      log("runtime_warn", `Mint ${mint.slice(0, 8)} was mid-submit at shutdown (position ${attempt.position ?? "unknown"}, txs ${attempt.txs?.length ?? 0}) — reconcile on-chain before re-enabling entries`);
    }
  }

  monitor = new WalletMonitor(store, config.standalone, { onSignal, onExit, onWalletEvent });
  log("runtime", `Standalone Copy-LP starting — ${isShadowRun() ? "SHADOW MODE (dry-run proposals + Telegram, nothing submitted)" : "LIVE MODE"} | threshold=${config.standalone.walletThreshold} wallet(s) / ${config.standalone.windowSec}s | copyClose=${config.copy.closeEnabled ? config.copy.closeMode : "off"} | screeningDeadline=${config.standalone.screeningDeadlineSec}s`);

  await monitor.start();
  if (!monitor.healthy()) {
    log("runtime_warn", "Monitor baseline incomplete — wallets without a portfolio baseline produce no signals until reconciliation succeeds");
  }

  // Entries come only from signals; exits run via copy-close + deterministic rules.
  timers.manage = setInterval(() => { void manageOnce(); }, Math.max(1, config.schedule.managementIntervalMin) * 60_000);
  startPnlPoller();
  startHeartbeat();
  if (!isShadowRun()) void manageOnce();
  stopAdmin = startAdmin({
    monitor,
    activeSignals: () => Object.values(store.data.signals).filter(s => !s.done).length,
    openShadowPositions: () => getOpenShadowPositions(store),
  });

  const trackedWallets = Object.keys(store.data.wallets).length;
  const openShadowCount = getOpenShadowPositions(store).length;
  void notify(
    `🤖 <b>Meridian Copy-LP started</b> — ${isShadowRun() ? "🌑 SHADOW / DRY-RUN (tanpa eksekusi on-chain)" : "🔴 LIVE"}\n` +
    `Wallets monitored: ${trackedWallets} | trigger: ${config.standalone.walletThreshold} within ${config.standalone.windowSec}s\n` +
    `Flow: addLiquidity → removeLiquidity (${config.copy.closeEnabled ? `copy close: ${config.copy.closeMode}` : "copy close OFF"})\n` +
    `Screening: ${config.copy.skipScreening ? "fast copy (skip strict filters)" : "full Meridian screening"}${openShadowCount ? ` | open shadow: ${openShadowCount}` : ""}`
  );

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  log("runtime", `Running — Copy-LP addLiquidity → removeLiquidity active; waiting for wallet events`);
}
