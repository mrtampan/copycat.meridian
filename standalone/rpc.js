import { Connection } from '@solana/web3.js';
import { config } from '../config.js';

export async function fetchJson(url, options = {}) {
  const response = await fetch(url, { ...options, signal: options.signal ?? AbortSignal.timeout(10_000) });
  if (!response.ok) throw new Error(`Data request failed (HTTP ${response.status})`);
  return response.json();
}

export function parseRpcList(value) {
  if (!value || typeof value !== 'string') return [];
  return value.split(',').map(s => s.trim()).filter(Boolean);
}

export function normalizeRpcEndpoints(url, wsEndpoint) {
  const rawUrl = String(url || '').trim();
  const rawWs = String(wsEndpoint || '').trim();
  let httpUrl = rawUrl;
  let wsUrl = rawWs || undefined;

  if (/^wss?:\/\//i.test(rawUrl)) {
    httpUrl = rawUrl.replace(/^ws(s?):\/\//i, 'http$1://');
    if (!wsUrl) wsUrl = rawUrl;
  }
  if (wsUrl && /^https?:\/\//i.test(wsUrl)) {
    wsUrl = wsUrl.replace(/^http(s?):\/\//i, 'ws$1://');
  }
  return { httpUrl, wsUrl };
}

export function connection(url, wsEndpoint) {
  if (!url) throw new Error('Configure RPC_URL (and optionally MONITOR_RPC_URL/BALANCE_RPC_URL)');
  const { httpUrl, wsUrl } = normalizeRpcEndpoints(url, wsEndpoint);
  return new Connection(httpUrl, {
    commitment: 'confirmed', ...(wsUrl ? { wsEndpoint: wsUrl } : {}),
    disableRetryOnRateLimit: true,
    fetch: (target, options) => fetch(target, { ...options, signal: AbortSignal.timeout(15_000) }),
  });
}

const connections = new Map();
export async function readRpc(kind, fn) {
  const primary = kind === 'balance' ? config.standalone.balanceRpcUrl : config.standalone.monitorRpcUrl;
  const urls = [...new Set([...parseRpcList(primary), ...parseRpcList(config.standalone.fallbackRpcUrl)])];
  if (!urls.length) throw new Error('RPC_URL is required');
  let error;
  for (const url of urls) {
    try {
      const { httpUrl } = normalizeRpcEndpoints(url);
      if (!connections.has(httpUrl)) connections.set(httpUrl, connection(httpUrl));
      return await fn(connections.get(httpUrl));
    } catch (e) { error = e; }
  }
  // Provider errors may contain authenticated URLs. Keep them out of persisted state.
  const code = /\b429\b/.test(error?.message || '') ? '429 rate-limit' : (error?.name || 'Error');
  throw new Error(`RPC ${kind} read failed (${code})`);
}
