// Outbound notifications used by the standalone runtime and transaction executor.
import fs from "node:fs";
import { log } from "./logger.js";
import { repoPath } from "./repo-root.js";
const USER_CONFIG_PATH = repoPath("user-config.json");
const TOKEN = process.env.TELEGRAM_BOT_TOKEN || null;
const BASE = TOKEN ? `https://api.telegram.org/bot${TOKEN}` : null;
const chatId = resolveChatId();

function nonEmptyChatId(value) {
  if (value == null) return null;
  const trimmed = String(value).trim();
  return trimmed || null;
}

function resolveChatId() {
  const fromEnv = nonEmptyChatId(process.env.TELEGRAM_CHAT_ID);
  let fromConfig = null;
  try {
    if (fs.existsSync(USER_CONFIG_PATH)) {
      const cfg = JSON.parse(fs.readFileSync(USER_CONFIG_PATH, "utf8"));
      fromConfig = nonEmptyChatId(cfg.telegramChatId);
    }
  } catch (error) {
    log("telegram_warn", `Invalid user-config.json; chatId not loaded: ${error.message}`);
  }
  // user-config wins when set; otherwise fall back to .env
  const resolved = fromConfig || fromEnv || null;
  return resolved != null ? String(resolved) : null;
}

export function isEnabled() {
  return !!(TOKEN && chatId);
}

function esc(s) {
  return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

function fmtWib(ms) {
  const d = new Date((ms || Date.now()) + 7 * 3600_000);
  const pad = n => String(n).padStart(2, "0");
  return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())} WIB`;
}

async function postTelegram(method, body) {
  if (!TOKEN || !chatId) return null;
  try {
    const res = await fetch(`${BASE}/${method}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ chat_id: chatId, ...body }),
    });
    if (!res.ok) {
      const err = await res.text();
      if (res.status === 401) {
        log("telegram_error", `${method} 401 Unauthorized — check TELEGRAM_BOT_TOKEN in .env (invalid, revoked, or encrypted without .envrypt key)`);
      } else {
        log("telegram_error", `${method} ${res.status}: ${err.slice(0, 200)}`);
      }
      return null;
    }
    return await res.json();
  } catch (e) {
    log("telegram_error", `${method} failed: ${e.message}`);
    return null;
  }
}

export async function sendMessage(text) {
  if (!TOKEN || !chatId) return;
  return postTelegram("sendMessage", { text: String(text).slice(0, 4096) });
}

export async function sendHTML(html) {
  if (!TOKEN || !chatId) return;
  return postTelegram("sendMessage", {
    text: String(html).slice(0, 4096),
    parse_mode: "HTML",
    disable_web_page_preview: true,
  });
}

// ─── Admin console transport: inline menus + authorized update polling ──────

export async function sendMenu(text, keyboard) {
  if (!TOKEN || !chatId) return null;
  return postTelegram("sendMessage", {
    text: String(text).slice(0, 4096),
    parse_mode: "HTML",
    ...(keyboard ? { reply_markup: { inline_keyboard: keyboard } } : {}),
  });
}

export async function editMenu(messageId, text, keyboard) {
  if (!TOKEN || !chatId || !messageId) return null;
  return postTelegram("editMessageText", {
    message_id: messageId,
    text: String(text).slice(0, 4096),
    parse_mode: "HTML",
    ...(keyboard ? { reply_markup: { inline_keyboard: keyboard } } : {}),
  });
}

export async function answerCallbackQuery(id, text = "") {
  if (!TOKEN || !id) return null;
  return postTelegram("answerCallbackQuery", { callback_query_id: id, ...(text ? { text: String(text).slice(0, 190) } : {}) });
}

// Register the bot's command list so Telegram clients show current commands
// instead of a stale cached set. Called on every startup by the admin console.
export async function setBotCommands(commands) {
  if (!TOKEN || !Array.isArray(commands) || !commands.length) return null;
  return postTelegram("setMyCommands", { commands });
}

/**
 * Long-poll getUpdates for the admin console. Anything queued before startup
 * is skipped. Only updates from TELEGRAM_ALLOWED_USER_IDS are forwarded;
 * with no allowlist configured, polling stays off entirely.
 * Returns a stop() function.
 */
export function startAdminPolling(onUpdate) {
  const allowed = String(process.env.TELEGRAM_ALLOWED_USER_IDS || "")
    .split(",").map(s => s.trim()).filter(Boolean);
  if (!TOKEN || !allowed.length) {
    if (TOKEN) log("telegram_warn", "Admin console disabled — set TELEGRAM_ALLOWED_USER_IDS to enable in-chat commands");
    return () => {};
  }
  let offset = null;
  let stopped = false;
  let timer = null;

  async function poll() {
    try {
      const params = new URLSearchParams({
        timeout: "25",
        allowed_updates: JSON.stringify(["message", "callback_query"]),
      });
      if (offset != null) params.set("offset", String(offset));
      const res = await fetch(`${BASE}/getUpdates?${params}`, { signal: AbortSignal.timeout(30_000) });
      if (!res.ok) throw new Error(`getUpdates ${res.status}`);
      const updates = (await res.json()).result || [];
      if (offset == null) {
        // First successful poll: skip the pre-start backlog entirely.
        offset = updates.length ? updates[updates.length - 1].update_id + 1 : 0;
      } else {
        for (const u of updates) {
          offset = u.update_id + 1;
          const msg = u.message;
          const cb = u.callback_query;
          const fromId = msg?.from?.id ?? cb?.from?.id;
          if (fromId == null) continue;
          if (!allowed.includes(String(fromId))) {
            log("telegram_warn", `Ignored update from unauthorized user ${fromId}`);
            continue;
          }
          try {
            if (msg?.text) await onUpdate({ message: msg });
            else if (cb) await onUpdate({ callback: cb });
          } catch (e) {
            log("telegram_error", `admin update failed: ${e.message}`);
          }
        }
      }
    } catch { /* transient network/API errors — next tick retries */ }
    if (!stopped) timer = setTimeout(poll, 2000);
  }

  void poll();
  log("telegram", `Admin console polling active (${allowed.length} authorized user(s))`);
  return () => { stopped = true; clearTimeout(timer); };
}

export async function notifyDeploy({ pair, amountSol, position, tx, priceRange, rangeCoverage, binStep, baseFee }) {
  const priceStr = priceRange
    ? `Price range: ${priceRange.min < 0.0001 ? priceRange.min.toExponential(3) : priceRange.min.toFixed(6)} – ${priceRange.max < 0.0001 ? priceRange.max.toExponential(3) : priceRange.max.toFixed(6)}\n`
    : "";
  const coverageStr = rangeCoverage
    ? `Range cover: ${fmtPct(rangeCoverage.downside_pct)} downside | ${fmtPct(rangeCoverage.upside_pct)} upside | ${fmtPct(rangeCoverage.width_pct)} total\n`
    : "";
  const poolStr = (binStep || baseFee)
    ? `Bin step: ${binStep ?? "?"}  |  Base fee: ${baseFee != null ? baseFee + "%" : "?"}\n`
    : "";
  const txLine = tx
    ? `Tx: <a href="https://solscan.io/tx/${esc(tx)}">${esc(tx.slice(0, 12))}…</a>`
    : `Tx: <code>—</code>`;
  await sendHTML(
    `✅ <b>Deployed</b> ${esc(pair)}\n` +
    `Amount: ${amountSol} SOL\n` +
    priceStr +
    coverageStr +
    poolStr +
    `Position: <code>${esc(position?.slice(0, 12) ?? "—")}…</code>\n` +
    txLine
  );
}

export async function notifyClose({ pair, pnlUsd, pnlPct, tx = null, reason = null, solMode = false }) {
  const sign = pnlUsd >= 0 ? "+" : "";
  const pnlStr = solMode
    ? `${sign}${(pnlUsd ?? 0).toFixed(4)} SOL`
    : `${sign}$${(pnlUsd ?? 0).toFixed(2)}`;
  const reasonLine = reason ? `\nReason: ${esc(reason)}` : "";
  const txLine = tx ? `\nTx: <a href="https://solscan.io/tx/${esc(tx)}">${esc(tx.slice(0, 12))}…</a>` : "";
  await sendHTML(
    `🔒 <b>Closed</b> ${esc(pair)}\n` +
    `PnL: ${pnlStr} (${sign}${(pnlPct ?? 0).toFixed(2)}%)` +
    reasonLine +
    txLine
  );
}

export async function notifyWalletLpEvent(ev) {
  const isAdd = ev.type === "add";
  const header = isAdd ? "🟢 <b>ADD LIQUIDITY</b>" : "🔴 <b>REMOVE LIQUIDITY</b>";
  const lines = [header, ""];
  if (ev.pairName) lines.push(`🎯 <b>Pair:</b> <b>${esc(ev.pairName)}</b>`);
  if (ev.tokenName) lines.push(`📛 <b>Token:</b> ${esc(ev.tokenName)}${ev.tokenSymbol ? ` (${esc(ev.tokenSymbol)})` : ""}`);
  if (ev.pairName || ev.tokenName) lines.push("");

  lines.push(`👤 <b>Wallet:</b> ${esc(ev.walletName || ev.wallet?.slice(0, 8))}`);
  lines.push(`🔗 <code>${esc(ev.wallet)}</code>`);
  lines.push("");

  if (ev.tokenMint) {
    const shortMint = `${ev.tokenMint.slice(0, 4)}…${ev.tokenMint.slice(-4)}`;
    lines.push(`🪙 <b>Mint:</b> <a href="https://solscan.io/token/${esc(ev.tokenMint)}">${esc(shortMint)}</a>`);
    lines.push(`   <code>${esc(ev.tokenMint)}</code>`);
  }
  if (ev.pool) lines.push(`🏊 <b>Pool:</b> <code>${esc(ev.pool)}</code>`);
  if (ev.position) lines.push(`📍 <b>Position:</b> <code>${esc(ev.position)}</code>`);

  const hasSol = ev.amountSol != null && Number.isFinite(ev.amountSol) && ev.amountSol > 0;
  const usdStr = ev.amountUsd != null && Number.isFinite(ev.amountUsd) && ev.amountUsd > 0 ? `$${ev.amountUsd.toFixed(2)}` : null;
  if (hasSol) lines.push(`💰 <b>Nilai:</b> ${ev.amountSol.toFixed(4)} SOL${usdStr ? ` (~${usdStr})` : ""}`);
  else if (usdStr) lines.push(`💰 <b>Nilai:</b> ${usdStr}`);

  lines.push("");
  lines.push(`🕒 <b>Waktu:</b> ${esc(fmtWib(ev.at))}`);
  if (ev.signature) lines.push(`📄 <a href="https://solscan.io/tx/${esc(ev.signature)}">Lihat di Solscan</a>`);
  if (ev.wallet) lines.push(`🤖 <a href="https://app.lpagent.io/portfolio?address=${esc(ev.wallet)}&chain=SOL">Lihat di LP Agent</a>`);

  await sendHTML(lines.join("\n"));
}

export async function notifyShadowDeploy({
  pair, pool, mint, amountSol, strategy, binsBelow, priceRange, rangeCoverage,
  binStep, baseFee, shadowPosition, copiedFrom = [], simulatedCapital = false,
}) {
  const lines = [
    `🕯️ <b>[SHADOW / DRY-RUN] OPEN POSITION</b>`,
    `<i>Aksi: addLiquidity (simulasi tanpa eksekusi on-chain)</i>`,
    "",
    `🎯 <b>Pair:</b> <b>${esc(pair || pool?.slice(0, 8))}</b>`,
    `🪙 <b>Mint:</b> <a href="https://solscan.io/token/${esc(mint)}">${esc(mint.slice(0, 6))}…${esc(mint.slice(-4))}</a>`,
    `🏊 <b>Pool:</b> <code>${esc(pool)}</code>`,
    `🆔 <b>Shadow Pos:</b> <code>${esc(shadowPosition)}</code>`,
    "",
    `💰 <b>Simulasi Modal:</b> ${amountSol} SOL${simulatedCapital ? " <i>(virtual default)</i>" : ""}`,
    `📐 <b>Strategy:</b> ${esc(strategy)} | ${binsBelow} bins below`,
  ];
  if (priceRange) {
    const pMin = priceRange.min < 0.0001 ? priceRange.min.toExponential(3) : priceRange.min.toFixed(6);
    const pMax = priceRange.max < 0.0001 ? priceRange.max.toExponential(3) : priceRange.max.toFixed(6);
    lines.push(`📊 <b>Price Range:</b> ${pMin} – ${pMax}`);
  }
  if (rangeCoverage) {
    lines.push(`📏 <b>Cover:</b> ${fmtPct(rangeCoverage.downside_pct)} down | ${fmtPct(rangeCoverage.width_pct)} width`);
  }
  if (binStep || baseFee) {
    lines.push(`⚙️ <b>Pool Params:</b> binStep=${binStep ?? "?"} | baseFee=${baseFee != null ? `${baseFee}%` : "?"}`);
  }
  if (copiedFrom.length) {
    lines.push("");
    lines.push(`👥 <b>Copy dari:</b>`);
    for (const s of copiedFrom) {
      const label = s.walletName || s.wallet?.slice(0, 8);
      const txLink = s.signature ? ` (<a href="https://solscan.io/tx/${esc(s.signature)}">tx</a>)` : "";
      lines.push(`• ${esc(label)}: ◎${Number(s.depositSol || 0).toFixed(2)}${txLink}`);
    }
  }
  lines.push("", `🕒 ${esc(fmtWib(Date.now()))}`);
  await sendHTML(lines.join("\n"));
}

export async function notifyShadowClose({
  pair, pool, mint, shadowPosition, triggerWalletName, triggerWallet,
  triggerSignature, reason, durationMin, entryPrice, exitPrice, estPnlPct,
}) {
  const lines = [
    `🕯️ <b>[SHADOW / DRY-RUN] CLOSE POSITION</b>`,
    `<i>Aksi: removeLiquidity (simulasi tanpa eksekusi on-chain)</i>`,
    "",
    `🎯 <b>Pair:</b> <b>${esc(pair || pool?.slice(0, 8) || shadowPosition)}</b>`,
  ];
  if (mint) lines.push(`🪙 <b>Mint:</b> <a href="https://solscan.io/token/${esc(mint)}">${esc(mint.slice(0, 6))}…${esc(mint.slice(-4))}</a>`);
  if (pool) lines.push(`🏊 <b>Pool:</b> <code>${esc(pool)}</code>`);
  lines.push(`🆔 <b>Shadow Pos:</b> <code>${esc(shadowPosition)}</code>`);
  lines.push("");
  if (triggerWalletName || triggerWallet) {
    lines.push(`👤 <b>Trigger Wallet:</b> ${esc(triggerWalletName || triggerWallet?.slice(0, 8))}`);
  }
  if (reason) lines.push(`📝 <b>Reason:</b> ${esc(reason)}`);
  if (durationMin != null) lines.push(`⏱ <b>Durasi Hold:</b> ${durationMin} menit`);
  if (entryPrice != null && exitPrice != null) {
    const sign = estPnlPct >= 0 ? "+" : "";
    lines.push(`📈 <b>Pool Price:</b> ${entryPrice.toPrecision(5)} → ${exitPrice.toPrecision(5)} (${sign}${Number(estPnlPct || 0).toFixed(2)}%)`);
  }
  if (triggerSignature) {
    lines.push(`📄 <a href="https://solscan.io/tx/${esc(triggerSignature)}">Lihat removeLiquidity di Solscan</a>`);
  }
  lines.push("", `🕒 ${esc(fmtWib(Date.now()))}`);
  await sendHTML(lines.join("\n"));
}

export async function notifyShadowSkipped({ mint, wallets = [], reason }) {
  const walletStr = wallets.map(w => esc(w)).join(", ") || "—";
  await sendHTML(
    `⏭️ <b>[SHADOW] Signal Skipped</b>\n` +
    `Mint: <a href="https://solscan.io/token/${esc(mint)}">${esc(mint.slice(0, 6))}…${esc(mint.slice(-4))}</a>\n` +
    `Wallet: ${walletStr}\n` +
    `Alasan: ${esc(reason)}`
  );
}

export async function notifySwap({ inputSymbol, outputSymbol, amountIn, amountOut, tx }) {
  const txLine = tx ? `Tx: <a href="https://solscan.io/tx/${esc(tx)}">${esc(tx.slice(0, 12))}…</a>` : "Tx: <code>—</code>";
  await sendHTML(
    `🔄 <b>Swapped</b> ${esc(inputSymbol)} → ${esc(outputSymbol)}\n` +
    `In: ${amountIn ?? "?"} | Out: ${amountOut ?? "?"}\n` +
    txLine
  );
}

function fmtPct(value) {
  const n = Number(value);
  return Number.isFinite(n) ? `${n.toFixed(2)}%` : "?";
}
