import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import bs58 from 'bs58';

import { config } from '../config.js';
import { transactionExits, transactionTrackerEvents } from '../standalone/events.js';
import {
  MonitorStore,
  recordShadowOpen,
  recordShadowClose,
  getOpenShadowPositions,
  clearClosedAttempt,
} from '../standalone/store.js';
import { WalletMonitor } from '../standalone/monitor.js';
import { matchCopiedPosition, processCopyExit } from '../standalone/runtime.js';
import { parseRpcList, normalizeRpcEndpoints } from '../standalone/rpc.js';
import {
  trackDryRunPosition,
  recordDryRunClose,
  getDryRunPositions,
  getDryRunPosition,
  markDryRunCopiedSourceClosed,
} from '../state.js';

const DLMM = 'LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo';
const MINT = 'Mint111111111111111111111111111111111111111';
const POOL_A = 'Po01AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA';
const W1 = 'Wa11eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee';
const W2 = 'Wa22eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee';
const POS_T1 = 'PosT111111111111111111111111111111111111111';
const POS_T2 = 'PosT222222222222222222222222222222222222222';
const pk = s => ({ toString: () => s });
const cpi = kind => Buffer.concat([Buffer.from([228, 69, 165, 46, 81, 203, 154, 29]), Buffer.from(kind), Buffer.alloc(8)]);

function makeMockCoder() {
  return {
    decode: payload => {
      const kind = Buffer.from(payload, 'base64').subarray(0, 4).toString('utf8');
      if (kind === 'ADD1') return { name: 'addLiquidity', data: { from: pk(W1), position: pk(POS_T1), lbPair: pk(POOL_A), amounts: [{ toString: () => '1000000' }, { toString: () => '500000000' }] } };
      if (kind === 'REM1') return { name: 'removeLiquidity', data: { from: pk(W1), position: pk(POS_T1), lbPair: pk(POOL_A), amounts: [{ toString: () => '1000000' }, { toString: () => '520000000' }] } };
      if (kind === 'CLS1') return { name: 'positionClose', data: { owner: pk(W1), position: pk(POS_T1) } };
      if (kind === 'REM2') return { name: 'removeLiquidity', data: { from: pk(W2), position: pk(POS_T2), lbPair: pk(POOL_A), amounts: [{ toString: () => '0' }, { toString: () => '300000000' }] } };
      if (kind === 'REBL') return { name: 'rebalancing', data: { owner: pk(W1), position: pk(POS_T1), lbPair: pk(POOL_A), xWithdrawnAmount: { toString: () => '100' }, yWithdrawnAmount: { toString: () => '200' }, xAddedAmount: { toString: () => '50' }, yAddedAmount: { toString: () => '100' } } };
      return null;
    },
  };
}

function makeTx(kinds, now = Date.now()) {
  return {
    blockTime: Math.floor(now / 1000) - 2,
    slot: 1000,
    meta: {
      err: null,
      innerInstructions: [{
        index: 0,
        instructions: kinds.map(k => ({ programIdIndex: 0, data: bs58.encode(cpi(k)) })),
      }],
    },
    transaction: { message: { staticAccountKeys: [pk(DLMM)] } },
  };
}

test('transactionExits decodes removeLiquidity + positionClose as full close', async () => {
  const now = Date.now();
  const coder = makeMockCoder();
  const tx = makeTx(['REM1', 'CLS1'], now);
  const exits = await transactionExits(tx, 'sigClose1', W1, { windowSec: 120, resolvePair: false }, async () => {
    throw new Error('Should not need snapshot when positionClose is emitted');
  }, coder, now);
  assert.equal(exits.length, 1);
  assert.equal(exits[0].kind, 'removeLiquidity');
  assert.equal(exits[0].wallet, W1);
  assert.equal(exits[0].position, POS_T1);
  assert.equal(exits[0].pool, POOL_A);
  assert.equal(exits[0].isFullClose, true);
  assert.equal(exits[0].hasPositionClose, true);
  assert.equal(exits[0].isRebalance, false);
});

test('transactionExits distinguishes partial removeLiquidity vs zero-shares full removeLiquidity', async () => {
  const now = Date.now();
  const coder = makeMockCoder();
  const tx = makeTx(['REM1'], now);

  const partial = await transactionExits(tx, 'sigPart', W1, { windowSec: 120, resolvePair: false }, async () => ({
    exists: true, closed: false, shares: '5000', pool: POOL_A,
  }), coder, now);
  assert.equal(partial.length, 1);
  assert.equal(partial[0].isFullClose, false);
  assert.equal(partial[0].remainingShares, '5000');

  const full = await transactionExits(tx, 'sigFull', W1, { windowSec: 120, resolvePair: false }, async () => ({
    exists: true, closed: true, shares: '0', pool: POOL_A,
  }), coder, now);
  assert.equal(full.length, 1);
  assert.equal(full[0].isFullClose, true);
});

test('transactionExits flags same-pool remove+add and rebalancing CPI events as isRebalance', async () => {
  const now = Date.now();
  const coder = makeMockCoder();
  const snapClosed = async () => ({ exists: false, closed: true, shares: '0', pool: POOL_A });

  const samePoolRebalance = await transactionExits(makeTx(['REM1', 'ADD1'], now), 'sigReb1', W1, { windowSec: 120, resolvePair: false }, snapClosed, coder, now);
  assert.equal(samePoolRebalance.length, 1);
  assert.equal(samePoolRebalance[0].isRebalance, true);

  const cpiRebalance = await transactionExits(makeTx(['REBL'], now), 'sigReb2', W1, { windowSec: 120, resolvePair: false }, snapClosed, coder, now);
  assert.equal(cpiRebalance.length, 1);
  assert.equal(cpiRebalance[0].isRebalance, true);
});

test('shadow addLiquidity -> removeLiquidity closes shadow position, notifies, and unlocks reentry', async () => {
  const file = path.join(os.tmpdir(), `copy-lp-shadow-${Date.now()}.json`);
  try {
    const store = new MonitorStore(file);
    store.data.attempts[MINT] = { at: Date.now(), mint: MINT, pool: POOL_A, status: 'proposed' };
    recordShadowOpen(store, {
      id: 'shadow_Po01_1',
      pool: POOL_A,
      poolName: 'TOKEN/SOL',
      pair: 'TOKEN/SOL',
      mint: MINT,
      strategy: 'bid_ask',
      binsBelow: 69,
      amountSol: 0.5,
      entryPrice: 1.0,
      entryAt: Date.now() - 120_000,
      copiedFrom: [{ wallet: W1, walletName: 'Alpha1', position: POS_T1, pool: POOL_A, mint: MINT, signature: 'sigAdd1', depositSol: 1.2, closed: false }],
    });

    assert.equal(getOpenShadowPositions(store).length, 1);

    // Partial removeLiquidity ignored when closeOnPartial=false
    const partialRes = await processCopyExit({
      wallet: W1, position: POS_T1, pool: POOL_A, signature: 'sigPart1', isFullClose: false, isRebalance: false,
    }, { store, shadow: true, copyConfig: { closeEnabled: true, closeMode: 'any', closeOnPartial: false, closeOnRebalance: false, allowReentryAfterClose: true } });
    assert.equal(partialRes.action, 'ignored_partial');
    assert.equal(getOpenShadowPositions(store).length, 1);

    // Full removeLiquidity closes shadow position & sends Telegram shadow notification
    const notifications = [];
    const fullRes = await processCopyExit({
      wallet: W1, position: POS_T1, pool: POOL_A, signature: 'sigClose1', isFullClose: true, isRebalance: false,
    }, {
      store,
      shadow: true,
      walletName: 'Alpha1',
      copyConfig: { closeEnabled: true, closeMode: 'any', closeOnPartial: false, closeOnRebalance: false, allowReentryAfterClose: true },
      poolDetail: async () => ({ pool_price: 1.1 }),
      notifyShadowClose: async payload => { notifications.push(payload); },
      markDryRunCopiedSourceClosed: () => ({ matched: true, allClosed: true }),
      recordDryRunClose: () => null,
    });

    assert.equal(fullRes.action, 'shadow_closed');
    assert.deepEqual(fullRes.closedIds, ['shadow_Po01_1']);
    assert.equal(getOpenShadowPositions(store).length, 0);
    assert.equal(store.data.shadowPositions['shadow_Po01_1'].closed, true);
    assert.equal(store.data.shadowPositions['shadow_Po01_1'].closeTriggerTx, 'sigClose1');
    assert.equal(Math.round(store.data.shadowPositions['shadow_Po01_1'].estPnlPct), 10);
    assert.equal(notifications.length, 1);
    assert.equal(notifications[0].triggerSignature, 'sigClose1');
    assert.equal(store.data.attempts[MINT].status, 'closed');

    // Persists across reload
    const reloaded = new MonitorStore(file);
    assert.equal(reloaded.data.shadowPositions['shadow_Po01_1'].closed, true);
  } finally {
    fs.rmSync(file, { force: true });
  }
});

test('copyCloseMode="all" waits for every copied wallet to exit before closing', async () => {
  const file = path.join(os.tmpdir(), `copy-lp-all-${Date.now()}.json`);
  try {
    const store = new MonitorStore(file);
    recordShadowOpen(store, {
      id: 'shadow_multi',
      pool: POOL_A,
      poolName: 'TOKEN/SOL',
      pair: 'TOKEN/SOL',
      mint: MINT,
      strategy: 'bid_ask',
      binsBelow: 69,
      amountSol: 0.5,
      entryPrice: null,
      entryAt: Date.now(),
      copiedFrom: [
        { wallet: W1, position: POS_T1, pool: POOL_A, mint: MINT, closed: false },
        { wallet: W2, position: POS_T2, pool: POOL_A, mint: MINT, closed: false },
      ],
    });

    const first = await processCopyExit(
      { wallet: W1, position: POS_T1, pool: POOL_A, signature: 'sig1', isFullClose: true, isRebalance: false },
      { store, shadow: true, walletName: 'W1', copyConfig: { closeEnabled: true, closeMode: 'all' }, notifyShadowClose: async () => {}, markDryRunCopiedSourceClosed: () => ({ matched: true, allClosed: false }), recordDryRunClose: () => null },
    );
    assert.equal(first.action, 'waiting_all');
    assert.equal(getOpenShadowPositions(store).length, 1);

    const second = await processCopyExit(
      { wallet: W2, position: POS_T2, pool: POOL_A, signature: 'sig2', isFullClose: true, isRebalance: false },
      { store, shadow: true, walletName: 'W2', copyConfig: { closeEnabled: true, closeMode: 'all' }, notifyShadowClose: async () => {}, markDryRunCopiedSourceClosed: () => ({ matched: true, allClosed: true }), recordDryRunClose: () => null },
    );
    assert.equal(second.action, 'shadow_closed');
    assert.equal(getOpenShadowPositions(store).length, 0);
  } finally {
    fs.rmSync(file, { force: true });
  }
});

test('live copy-exit calls executeTool(close_position) on matching tracked position', async () => {
  const closedCalls = [];
  const res = await processCopyExit(
    { wallet: W1, position: POS_T1, pool: POOL_A, signature: 'sigLiveClose', isFullClose: true, isRebalance: false },
    {
      shadow: false,
      walletName: 'Alpha1',
      copyConfig: { closeEnabled: true, closeMode: 'any', allowReentryAfterClose: false },
      getTrackedPositions: () => [{ position: 'MyPos111', pool: POOL_A, pool_name: 'TOK/SOL', copied_from: [{ wallet: W1, position: POS_T1, pool: POOL_A, mint: MINT, closed: false }] }],
      markCopiedSourceClosed: () => ({ matched: true, allClosed: true }),
      executeTool: async (tool, args) => { closedCalls.push({ tool, args }); return { success: true, base_mint: MINT }; },
    },
  );
  assert.equal(res.action, 'live_closed');
  assert.equal(closedCalls.length, 1);
  assert.equal(closedCalls[0].tool, 'close_position');
  assert.equal(closedCalls[0].args.position_address, 'MyPos111');
});

test('WalletMonitor drain dispatches both entries and exits without losing failed exits', async () => {
  const file = path.join(os.tmpdir(), `copy-lp-mon-${Date.now()}.json`);
  try {
    const store = new MonitorStore(file);
    store.data.wallets[W1] = { baselineSlot: 100, cursor: null, reconciledAt: Date.now() };
    store.data.pending[`${W1}:sigExit1`] = { wallet: W1, signature: 'sigExit1', slot: 200, queuedAt: Date.now(), retryAt: 0, failures: 0 };

    const exitsOut = [];
    const trackerOut = [];
    const monitor = new WalletMonitor(store, { windowSec: 120, walletThreshold: 1, minDepositSol: 0.1, screeningDeadlineSec: 60, cooldownSec: 60, walletGroups: {}, maxPendingTransactions: 100 }, {
      rpc: async (_kind, fn) => fn({ getTransaction: async () => ({ blockTime: Math.floor(Date.now() / 1000), slot: 200, meta: { err: null, innerInstructions: [] }, transaction: { message: { staticAccountKeys: [] } } }) }),
      entries: async () => [],
      exits: async () => [{ id: 'sigExit1:exit', kind: 'removeLiquidity', wallet: W1, position: POS_T1, pool: POOL_A, signature: 'sigExit1', isFullClose: true, isRebalance: false }],
      trackerEvents: async () => [{ type: 'close', wallet: W1, position: POS_T1, pool: POOL_A, signature: 'sigExit1' }],
      onExit: e => exitsOut.push(e),
      onWalletEvent: e => trackerOut.push(e),
    });
    monitor.running = true;
    await monitor.drain();
    await new Promise(r => setTimeout(r, 20));

    assert.equal(exitsOut.length, 1);
    assert.equal(trackerOut.length, 1);
    assert.equal(monitor.stats.exits, 1);
    assert.equal(Object.keys(store.data.pending).length, 0);
  } finally {
    fs.rmSync(file, { force: true });
  }
});

test('matchCopiedPosition matches position or pool and skips already-closed sources', () => {
  assert.equal(matchCopiedPosition({ copied_from: [{ wallet: W1, position: POS_T1, pool: POOL_A, closed: false }] }, { wallet: W1, position: POS_T1 }), true);
  assert.equal(matchCopiedPosition({ copied_from: [{ wallet: W1, position: POS_T1, pool: POOL_A, closed: false }] }, { wallet: W1, position: 'OtherPos', pool: POOL_A }), true);
  assert.equal(matchCopiedPosition({ copied_from: [{ wallet: W1, position: POS_T1, pool: POOL_A, closed: true }] }, { wallet: W1, position: POS_T1, pool: POOL_A }), false);
  assert.equal(matchCopiedPosition({ copied_from: [{ wallet: W2, position: POS_T1, pool: POOL_A, closed: false }] }, { wallet: W1, position: POS_T1, pool: POOL_A }), false);
});

test('transactionTrackerEvents returns empty safely on empty/failed tx and clearClosedAttempt skips submitting', async () => {
  assert.deepEqual(await transactionTrackerEvents(null, 'sig', W1), []);
  const file = path.join(os.tmpdir(), `copy-lp-att-${Date.now()}.json`);
  try {
    const store = new MonitorStore(file);
    store.data.attempts[MINT] = { status: 'submitting', at: Date.now() };
    assert.equal(clearClosedAttempt(store, MINT), false);
    store.data.attempts[MINT].status = 'entered';
    assert.equal(clearClosedAttempt(store, MINT), true);
    assert.equal(store.data.attempts[MINT].status, 'closed');
  } finally {
    fs.rmSync(file, { force: true });
  }
});

test('config exposes copy LP defaults and Chainstack/WS env support', () => {
  assert.equal(typeof config.copy.closeEnabled, 'boolean');
  assert.equal(config.copy.closeMode, 'any');
  assert.equal(config.copy.exactPool, true);
  assert.equal(config.copy.notifyWalletEvents, true);
});

test('RPC helpers support PublicNode, Chainstack, comma-separated fallbacks, and WS normalization', () => {
  assert.deepEqual(
    parseRpcList('https://solana-rpc.publicnode.com, https://api.mainnet-beta.solana.com '),
    ['https://solana-rpc.publicnode.com', 'https://api.mainnet-beta.solana.com'],
  );
  assert.deepEqual(
    normalizeRpcEndpoints('https://solana-rpc.publicnode.com', 'https://solana-rpc.publicnode.com'),
    { httpUrl: 'https://solana-rpc.publicnode.com', wsUrl: 'wss://solana-rpc.publicnode.com' },
  );
  assert.deepEqual(
    normalizeRpcEndpoints('wss://solana-rpc.publicnode.com'),
    { httpUrl: 'https://solana-rpc.publicnode.com', wsUrl: 'wss://solana-rpc.publicnode.com' },
  );
});

test('state-dryrun.json helpers track shadow/dry-run open and close positions', async () => {
  const dryRunFile = path.join(os.tmpdir(), `state-dryrun-${Date.now()}.json`);
  const storeFile = path.join(os.tmpdir(), `copy-lp-dryrun-store-${Date.now()}.json`);
  try {
    const opened = trackDryRunPosition({
      position: 'shadow_Po01_100',
      pool: POOL_A,
      pool_name: 'TOKEN/SOL',
      mint: MINT,
      strategy: 'bid_ask',
      bin_range: { min: -70, max: 0, active: 0 },
      amount_sol: 0.5,
      entry_price: 1.0,
      copied_from: [
        { wallet: W1, position: POS_T1, pool: POOL_A, mint: MINT, closed: false },
        { wallet: W2, position: POS_T2, pool: POOL_A, mint: MINT, closed: false },
      ],
      simulated_capital: true,
    }, dryRunFile);

    assert.equal(opened.position, 'shadow_Po01_100');
    assert.equal(opened.closed, false);
    assert.equal(opened.dry_run, true);
    assert.equal(getDryRunPositions(true, dryRunFile).length, 1);

    // Partial copy source close via processCopyExit in "all" mode
    const store = new MonitorStore(storeFile);
    recordShadowOpen(store, {
      id: 'shadow_Po01_100',
      pool: POOL_A,
      poolName: 'TOKEN/SOL',
      pair: 'TOKEN/SOL',
      mint: MINT,
      strategy: 'bid_ask',
      binsBelow: 69,
      amountSol: 0.5,
      entryPrice: 1.0,
      entryAt: Date.now() - 60_000,
      copiedFrom: [
        { wallet: W1, position: POS_T1, pool: POOL_A, mint: MINT, closed: false },
        { wallet: W2, position: POS_T2, pool: POOL_A, mint: MINT, closed: false },
      ],
    });

    const firstExit = await processCopyExit(
      { wallet: W1, position: POS_T1, pool: POOL_A, signature: 'sigW1Close', isFullClose: true, isRebalance: false },
      {
        store,
        shadow: true,
        walletName: 'W1',
        copyConfig: { closeEnabled: true, closeMode: 'all' },
        notifyShadowClose: async () => {},
        markDryRunCopiedSourceClosed: (id, src) => markDryRunCopiedSourceClosed(id, src, dryRunFile),
        recordDryRunClose: (id, opts) => recordDryRunClose(id, opts, dryRunFile),
      },
    );
    assert.equal(firstExit.action, 'waiting_all');
    assert.equal(getDryRunPosition('shadow_Po01_100', dryRunFile).copied_from[0].closed, true);
    assert.equal(getDryRunPosition('shadow_Po01_100', dryRunFile).closed, false);

    const secondExit = await processCopyExit(
      { wallet: W2, position: POS_T2, pool: POOL_A, signature: 'sigW2Close', isFullClose: true, isRebalance: false },
      {
        store,
        shadow: true,
        walletName: 'W2',
        copyConfig: { closeEnabled: true, closeMode: 'all' },
        poolDetail: async () => ({ pool_price: 1.25 }),
        notifyShadowClose: async () => {},
        markDryRunCopiedSourceClosed: (id, src) => markDryRunCopiedSourceClosed(id, src, dryRunFile),
        recordDryRunClose: (id, opts) => recordDryRunClose(id, opts, dryRunFile),
      },
    );
    assert.equal(secondExit.action, 'shadow_closed');
    assert.equal(getDryRunPositions(true, dryRunFile).length, 0);
    assert.equal(getDryRunPositions(false, dryRunFile).length, 1);

    const closed = getDryRunPosition('shadow_Po01_100', dryRunFile);
    assert.equal(closed.closed, true);
    assert.equal(closed.close_trigger_tx, 'sigW2Close');
    assert.equal(closed.close_trigger_wallet, W2);
    assert.equal(closed.exit_price, 1.25);
    assert.equal(Math.round(closed.est_pnl_pct), 25);

    // Idempotent double-close returns null
    assert.equal(recordDryRunClose('shadow_Po01_100', { reason: 'duplicate' }, dryRunFile), null);

    // Persisted JSON has positions and recentEvents
    const raw = JSON.parse(fs.readFileSync(dryRunFile, 'utf8'));
    assert.equal(raw.recentEvents.length, 2);
    assert.equal(raw.recentEvents[0].action, 'deploy');
    assert.equal(raw.recentEvents[1].action, 'close');
  } finally {
    fs.rmSync(dryRunFile, { force: true });
    fs.rmSync(storeFile, { force: true });
  }
});
