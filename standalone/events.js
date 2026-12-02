import { PublicKey } from '@solana/web3.js';
import bs58 from 'bs58';
import { config } from '../config.js';
import { readRpc, fetchJson } from './rpc.js';

export const DLMM_PROGRAM = 'LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo';
const EVENT_CPI = Buffer.from([228, 69, 165, 46, 81, 203, 154, 29]);
let coder;
async function getCoder() {
  if (!coder) {
    const { createProgram } = await import('@meteora-ag/dlmm');
    coder = await readRpc('monitor', c => createProgram(c).coder);
  }
  return coder;
}
// Decode only Anchor event CPI instructions emitted by the verified DLMM program.
// Never interpret arbitrary log strings or another program's payload as an LP entry.
export function decodeEvents(tx, eventCoder) {
  if (!tx?.meta || tx.meta.err || tx.blockTime == null) return [];
  const message = tx.transaction.message;
  const keys = message.staticAccountKeys || message.accountKeys;
  const allKeys = [...keys, ...(tx.meta.loadedAddresses?.writable || []), ...(tx.meta.loadedAddresses?.readonly || [])];
  const events = [];
  for (const group of tx.meta.innerInstructions || []) for (const ix of group.instructions) {
    if (String(allKeys[ix.programIdIndex]) !== DLMM_PROGRAM || !ix.data) continue;
    const bytes = typeof ix.data === 'string' ? Buffer.from(bs58.decode(ix.data)) : Buffer.from(ix.data);
    if (bytes.length < 16 || !bytes.subarray(0, 8).equals(EVENT_CPI)) continue;
    const payload = bytes.subarray(8).toString('base64');
    let event = null;
    if (typeof eventCoder?.events?.decode === 'function') {
      try { event = eventCoder.events.decode(payload); } catch { /* fallback below */ }
    }
    if (!event && typeof eventCoder?.decode === 'function') {
      try { event = eventCoder.decode(payload); } catch { /* skip */ }
    }
    if (event) events.push(event);
  }
  return events;
}
async function account(address, type, minContextSlot) {
  const result = await readRpc('monitor', c => c.getAccountInfoAndContext(new PublicKey(address), { commitment: 'confirmed', minContextSlot }));
  const info = result.value;
  if (!info) return null;
  if (info.owner.toString() !== DLMM_PROGRAM) throw new Error('Unexpected account owner');
  return (await getCoder()).accounts.decode(type, info.data);
}
export async function positionSnapshot(position, wallet, pool, minContextSlot = 0) {
  const [p, pair] = await Promise.all([account(position, 'positionV2', minContextSlot), account(pool, 'lbPair', minContextSlot)]);
  if (!p || !pair || p.owner.toString() !== wallet || p.lbPair.toString() !== pool) return null;
  // Wide positions require dynamic extension decoding. Conservatively exclude them
  // from wallet confirmation rather than misreading their inline liquidity.
  if (p.upperBinId - p.lowerBinId >= 70) return null;
  const shares = p.liquidityShares.reduce((sum, n) => sum + BigInt(n.toString()), 0n);
  return {
    shares: shares.toString(), xMint: pair.tokenXMint.toString(), yMint: pair.tokenYMint.toString(),
    lower: p.lowerBinId, upper: p.upperBinId, active: pair.activeId,
    inRange: p.lowerBinId <= pair.activeId && pair.activeId <= p.upperBinId && shares > 0n,
  };
}
let solPrice;
export async function solPriceUsd() {
  if (solPrice && Date.now() - solPrice.at <= 60_000 && solPrice.price > 0) return solPrice.price;
  try {
    const data = await fetchJson(`https://api.jup.ag/price/v3?ids=${config.tokens.SOL}`, {
      headers: config.jupiter.apiKey ? { 'x-api-key': config.jupiter.apiKey } : {},
    });
    const price = Number(data?.[config.tokens.SOL]?.usdPrice);
    if (price > 0) {
      solPrice = { price, at: Date.now() };
      return price;
    }
  } catch { /* fallback below */ }
  try {
    const cg = await fetchJson('https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd');
    const price = Number(cg?.solana?.usd);
    if (price > 0) {
      solPrice = { price, at: Date.now() };
      return price;
    }
  } catch { /* ignore */ }
  if (solPrice?.price > 0) return solPrice.price;
  throw new Error('SOL price unavailable for stablecoin deposit valuation');
}

async function quoteInSol(mint, raw) {
  if (mint === config.tokens.SOL) return Number(raw) / 1e9;
  const price = await solPriceUsd();
  return Number(raw) / 1e6 / price;
}

const lbPairCache = new Map();
export async function readLbPairCached(poolAddress, minContextSlot = 0) {
  if (!poolAddress) return null;
  const cached = lbPairCache.get(poolAddress);
  if (cached && Date.now() - cached.at < 15 * 60_000) return cached.pair;
  const pair = await account(poolAddress, 'lbPair', minContextSlot).catch(() => null);
  if (!pair) return null;
  const meta = {
    tokenXMint: pair.tokenXMint.toString(),
    tokenYMint: pair.tokenYMint.toString(),
    activeId: pair.activeId,
  };
  lbPairCache.set(poolAddress, { at: Date.now(), pair: meta });
  return meta;
}

const tokenMetaCache = new Map();
export async function fetchTokenMeta(mint) {
  if (!mint) return null;
  const cached = tokenMetaCache.get(mint);
  if (cached && Date.now() - cached.at < 30 * 60_000) return cached.meta;
  try {
    const data = await fetchJson(`https://datapi.jup.ag/v1/assets/search?query=${mint}`);
    const list = Array.isArray(data) ? data : (data?.data || []);
    const exact = list.find(x => x.id === mint) || list[0];
    const meta = exact ? { symbol: exact.symbol || null, name: exact.name || null } : null;
    tokenMetaCache.set(mint, { at: Date.now(), meta });
    return meta;
  } catch {
    return cached?.meta ?? null;
  }
}

export async function positionCloseSnapshot(position, wallet, _pool, minContextSlot = 0) {
  const result = await readRpc('monitor', c => c.getAccountInfoAndContext(new PublicKey(position), { commitment: 'confirmed', minContextSlot }));
  const info = result.value;
  if (!info || info.owner.toString() !== DLMM_PROGRAM) {
    return { exists: false, closed: true, shares: '0', pool: null };
  }
  const p = (await getCoder()).accounts.decode('positionV2', info.data);
  if (p.owner.toString() !== wallet) return null;
  const wide = p.upperBinId - p.lowerBinId >= 70;
  const shares = p.liquidityShares.reduce((sum, n) => sum + BigInt(n.toString()), 0n);
  return {
    exists: true,
    closed: !wide && shares === 0n,
    shares: shares.toString(),
    pool: p.lbPair.toString(),
    lower: p.lowerBinId,
    upper: p.upperBinId,
  };
}
export async function transactionEntries(tx, signature, wallet, options, snapshot = positionSnapshot, eventCoder = null, now = Date.now()) {
  if (!tx?.meta || tx.meta.err || tx.blockTime == null || now - tx.blockTime * 1000 > options.windowSec * 1000 || tx.blockTime * 1000 > now) return [];
  const events = decodeEvents(tx, eventCoder || (await getCoder()).events);
  // Rebalances/withdraw-and-redeposit are not new conviction, including cross-pool moves.
  if (events.some(e => /removeLiquidity|rebalanc/i.test(e.name))) return [];
  const deposits = new Map();
  for (const e of events.filter(e => e.name === 'addLiquidity')) {
    const d = e.data;
    if (d.from.toString() !== wallet) continue;
    const position = d.position.toString(), pool = d.lbPair.toString();
    const key = `${pool}:${position}`;
    const prior = deposits.get(key) || { position, pool, amounts: [0n, 0n] };
    prior.amounts = prior.amounts.map((n, i) => n + BigInt(d.amounts[i].toString()));
    deposits.set(key, prior);
  }
  const out = [];
  const quotes = new Set(Object.values(config.tokens));
  const requireInRange = options?.inrangeentry !== false;
  for (const d of deposits.values()) {
    const p = await snapshot(d.position, wallet, d.pool, tx.slot);
    if (!p || !(BigInt(p.shares ?? 0) > 0n)) continue;
    if (requireInRange && !p.inRange) continue;
    const xQuote = quotes.has(p.xMint), yQuote = quotes.has(p.yMint);
    if (xQuote === yQuote) continue;
    const mint = xQuote ? p.yMint : p.xMint;
    const quote = xQuote ? p.xMint : p.yMint;
    // Require a meaningful quote-side deposit. Token-only inventory selling is excluded.
    const depositSol = await quoteInSol(quote, d.amounts[xQuote ? 0 : 1]);
    if (depositSol < options.minDepositSol) continue;
    out.push({ id: `${signature}:${wallet}:${d.position}`, signature, wallet, position: d.position, pool: d.pool, mint, at: tx.blockTime * 1000, slot: tx.slot, depositSol, shares: p.shares });
  }
  return out;
}
export async function exposureStillPresent(event, options = config.standalone, snapshot = positionSnapshot) {
  const p = await snapshot(event.position, event.wallet, event.pool, event.slot);
  if (!p || !(BigInt(p.shares ?? 0) > 0n)) return false;
  if (options?.inrangeentry !== false && !p.inRange) return false;
  return (p.xMint === event.mint || p.yMint === event.mint) && BigInt(p.shares) * 2n >= BigInt(event.shares);
}

/**
 * Extract removeLiquidity / positionClose / rebalancing events for a monitored wallet.
 * Distinguishes full position closures from partial withdrawals and same-pool rebalances.
 */
export async function transactionExits(tx, signature, wallet, options = {}, closeSnapshot = positionCloseSnapshot, eventCoder = null, now = Date.now()) {
  if (!tx?.meta || tx.meta.err || tx.blockTime == null) return [];
  if (options.windowSec != null && (now - tx.blockTime * 1000 > options.windowSec * 1000 || tx.blockTime * 1000 > now)) return [];
  const events = decodeEvents(tx, eventCoder || (await getCoder()).events);
  if (!events.length) return [];

  const addedPools = new Set();
  for (const e of events) {
    if (e.name !== 'addLiquidity') continue;
    const d = e.data || {};
    if (d.from?.toString?.() === wallet && d.lbPair) addedPools.add(d.lbPair.toString());
  }

  const byPos = new Map();
  for (const e of events) {
    const name = String(e.name || '');
    if (name !== 'removeLiquidity' && name !== 'positionClose' && name !== 'rebalancing') continue;
    const d = e.data || {};
    const actor = (d.from || d.owner)?.toString?.();
    if (!actor || actor !== wallet || !d.position) continue;
    const position = d.position.toString();
    const pool = d.lbPair?.toString?.() || null;
    const prior = byPos.get(position) || {
      position, pool, amounts: [0n, 0n],
      hasRemoveLiquidity: false, hasPositionClose: false, rebalancedInSameTx: false,
    };
    if (!prior.pool && pool) prior.pool = pool;
    if (name === 'removeLiquidity') {
      prior.hasRemoveLiquidity = true;
      if (Array.isArray(d.amounts) && d.amounts.length >= 2) {
        prior.amounts = [
          prior.amounts[0] + BigInt(d.amounts[0].toString()),
          prior.amounts[1] + BigInt(d.amounts[1].toString()),
        ];
      }
    } else if (name === 'positionClose') {
      prior.hasPositionClose = true;
    } else if (name === 'rebalancing') {
      prior.hasRemoveLiquidity = true;
      prior.amounts = [
        prior.amounts[0] + BigInt((d.xWithdrawnAmount ?? 0).toString()),
        prior.amounts[1] + BigInt((d.yWithdrawnAmount ?? 0).toString()),
      ];
      if (BigInt((d.xAddedAmount ?? 0).toString()) > 0n || BigInt((d.yAddedAmount ?? 0).toString()) > 0n) {
        prior.rebalancedInSameTx = true;
      }
    }
    byPos.set(position, prior);
  }

  const out = [];
  const quotes = new Set(Object.values(config.tokens));
  for (const item of byPos.values()) {
    let isFullClose = item.hasPositionClose;
    let remainingShares = item.hasPositionClose ? '0' : null;
    let resolvedPool = item.pool;
    if (!isFullClose) {
      const snap = await closeSnapshot(item.position, wallet, item.pool, tx.slot);
      if (snap && snap.pool && !resolvedPool) resolvedPool = snap.pool;
      if (!snap || snap.closed) {
        isFullClose = true;
        remainingShares = '0';
      } else {
        remainingShares = snap.shares ?? null;
      }
    }
    const isRebalance = Boolean(item.rebalancedInSameTx || (resolvedPool && addedPools.has(resolvedPool)));
    let withdrawnSol = null;
    if (resolvedPool && (item.amounts[0] > 0n || item.amounts[1] > 0n) && options.resolvePair !== false) {
      try {
        const pair = await readLbPairCached(resolvedPool, tx.slot);
        if (pair) {
          const xQuote = quotes.has(pair.tokenXMint);
          const yQuote = quotes.has(pair.tokenYMint);
          if (xQuote !== yQuote) {
            const qMint = xQuote ? pair.tokenXMint : pair.tokenYMint;
            const qRaw = item.amounts[xQuote ? 0 : 1];
            withdrawnSol = await quoteInSol(qMint, qRaw);
          }
        }
      } catch { /* valuation is best-effort for exits */ }
    }
    out.push({
      id: `${signature}:${wallet}:${item.position}:exit`,
      kind: 'removeLiquidity',
      signature,
      wallet,
      position: item.position,
      pool: resolvedPool,
      amounts: item.amounts.map(a => a.toString()),
      withdrawnSol,
      isFullClose,
      hasPositionClose: item.hasPositionClose,
      isRebalance,
      remainingShares,
      at: tx.blockTime * 1000,
      slot: tx.slot,
    });
  }
  return out;
}

/**
 * Extract rich tracker summaries (addLiquidity / removeLiquidity) for Telegram alerts.
 * Unlike transactionEntries, this reports all tracked LP activity even for single-wallet
 * or non-SOL quote pools so Telegram shadow/tracker notifications stay complete.
 */
export async function transactionTrackerEvents(tx, signature, wallet, eventCoder = null) {
  if (!tx?.meta || tx.meta.err || tx.blockTime == null) return [];
  const events = decodeEvents(tx, eventCoder || (await getCoder()).events);
  if (!events.length) return [];

  const grouped = new Map();
  for (const e of events) {
    const name = String(e.name || '');
    const isAdd = name === 'addLiquidity';
    const isRemove = name === 'removeLiquidity' || name === 'positionClose';
    if (!isAdd && !isRemove) continue;
    const d = e.data || {};
    const actor = (d.from || d.owner)?.toString?.();
    if (!actor || actor !== wallet || !d.position) continue;
    const type = isAdd ? 'add' : 'close';
    const pos = d.position.toString();
    const key = `${type}:${pos}`;
    const prior = grouped.get(key) || {
      type, wallet, position: pos, pool: d.lbPair?.toString?.() || null,
      amounts: [0n, 0n], hasPositionClose: false,
    };
    if (!prior.pool && d.lbPair) prior.pool = d.lbPair.toString();
    if (name === 'positionClose') prior.hasPositionClose = true;
    if (Array.isArray(d.amounts) && d.amounts.length >= 2) {
      prior.amounts = [
        prior.amounts[0] + BigInt(d.amounts[0].toString()),
        prior.amounts[1] + BigInt(d.amounts[1].toString()),
      ];
    }
    grouped.set(key, prior);
  }

  if (!grouped.size) return [];
  let solUsd = 0;
  try { solUsd = await solPriceUsd(); } catch { /* best-effort */ }

  const out = [];
  for (const item of grouped.values()) {
    let tokenMint = null, quoteMint = null, quoteRaw = 0n, amountSol = null, amountUsd = null, pairName = null, meta = null;
    if (item.pool) {
      const pair = await readLbPairCached(item.pool, tx.slot).catch(() => null);
      if (pair) {
        const xIsSol = pair.tokenXMint === config.tokens.SOL;
        const yIsSol = pair.tokenYMint === config.tokens.SOL;
        const xIsStable = pair.tokenXMint === config.tokens.USDC || pair.tokenXMint === config.tokens.USDT;
        const yIsStable = pair.tokenYMint === config.tokens.USDC || pair.tokenYMint === config.tokens.USDT;
        if (yIsSol || yIsStable) {
          tokenMint = pair.tokenXMint; quoteMint = pair.tokenYMint; quoteRaw = item.amounts[1];
        } else if (xIsSol || xIsStable) {
          tokenMint = pair.tokenYMint; quoteMint = pair.tokenXMint; quoteRaw = item.amounts[0];
        } else {
          tokenMint = pair.tokenXMint; quoteMint = pair.tokenYMint; quoteRaw = item.amounts[1];
        }
        if (quoteRaw > 0n && (quoteMint === config.tokens.SOL || quoteMint === config.tokens.USDC || quoteMint === config.tokens.USDT)) {
          if (quoteMint === config.tokens.SOL) {
            amountSol = Number(quoteRaw) / 1e9;
            amountUsd = solUsd > 0 ? amountSol * solUsd : null;
          } else {
            amountUsd = Number(quoteRaw) / 1e6;
            amountSol = solUsd > 0 ? amountUsd / solUsd : null;
          }
        }
        meta = tokenMint ? await fetchTokenMeta(tokenMint).catch(() => null) : null;
        const quoteSym = quoteMint === config.tokens.USDC ? 'USDC' : quoteMint === config.tokens.USDT ? 'USDT' : quoteMint === config.tokens.SOL ? 'SOL' : '';
        const baseSym = meta?.symbol || (tokenMint ? `${tokenMint.slice(0, 4)}…${tokenMint.slice(-4)}` : '?');
        pairName = quoteSym ? `${baseSym}/${quoteSym}` : baseSym;
      }
    }
    out.push({
      type: item.type,
      wallet: item.wallet,
      position: item.position,
      pool: item.pool,
      tokenMint,
      tokenSymbol: meta?.symbol || null,
      tokenName: meta?.name || null,
      pairName,
      amountSol,
      amountUsd,
      hasPositionClose: item.hasPositionClose,
      signature,
      at: tx.blockTime * 1000,
    });
  }
  return out;
}
