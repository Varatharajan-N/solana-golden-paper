import http from 'node:http';
import http2 from 'node:http2';
import fs from 'node:fs';
import path from 'node:path';

const PORT = Number(process.env.PORT || 10000);
const WSOL = 'So11111111111111111111111111111111111111112';
const IGNORED = new Set([
  WSOL,
  'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v',
  'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB',
  'JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN',
  'mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So',
]);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const CONFIG = {
  version: 'v7.4-antiburner-hybrid',
  tradeSizeSol: 0.25,          // Sweet spot: low fixed-fee impact (<1%) & low slippage
  initialBankrollSol: 10.0,
  maxOpenTrades: 5,
  scanIntervalMs: 30_000,      // Poll @solearlytrending every 30s (0 Helius credits when idle!)
  pricePollMs: 3_000,          // 3s Jupiter v3 safety-net + sub-second WS/gRPC triggers
  pumpOnly: true,              // STRICT: ...pump tokens only (non-pump failed 0/7 today!)
  maxCallAgeMs: 12 * 60_000,   // Only act on fresh TG calls <= 12m old
  minLiqUsd: 8_000,            // Minimum liquidity sanity
  minBuySolFilter: 0.02,       // Ignore dust <0.02 SOL
  minCheckedBuyers: 10,        // Must have >=10 real non-creator buyers in pre-TG 100 swaps
  maxTopBuyersCheck: 15,       // Check top 15 biggest buyers by SOL spent
  freshBurnerMaxSec: 7200,     // Wallet born <= 2h before graduation = fresh burner
  maxFreshBurnersAllowed: 0,   // STRICT: 0 fresh burners allowed among top 15 buyers
  tp1Mult: 1.50,               // +50%: Sell 50%
  slMult: 0.80,                // -20%: Hard Stop Loss
  stallExitMs: 8 * 60_000,     // 8-min stall cut if peak < +15%
  stallMinMult: 1.15,
  trailActivateMult: 1.55,     // Activate 22% trailing stop on remaining 50% after +55%
  trailKeepMult: 0.78,
  maxHoldMs: 45 * 60_000,      // 45m max hold
  feePct: 0.08,                // 8% conservative round-trip slippage + DEX fees
  gasSol: 0.002,               // Fixed priority fee + gas buffer
  cooldownMs: 3 * 3600 * 1000,
};

function getRpcUrls() {
  const urls = [];
  if (process.env.SOLANA_RPC_URL) urls.push(process.env.SOLANA_RPC_URL.trim());
  if (process.env.HELIUS_API_KEY) urls.push(`https://mainnet.helius-rpc.com/?api-key=${process.env.HELIUS_API_KEY.trim()}`);
  if (process.env.SOLANA_FALLBACK_RPCS) {
    for (const u of process.env.SOLANA_FALLBACK_RPCS.split(',')) if (u.trim()) urls.push(u.trim());
  }
  if (!urls.includes('https://api.mainnet-beta.solana.com')) urls.push('https://api.mainnet-beta.solana.com');
  return [...new Set(urls)];
}

const RPC_URLS = getRpcUrls();
let rpcIdx = 0;

async function rpcCall(method, params) {
  for (let i = 0; i < RPC_URLS.length; i++) {
    const url = RPC_URLS[(rpcIdx + i) % RPC_URLS.length];
    try {
      const r = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
        signal: AbortSignal.timeout(10_000),
      });
      if (!r.ok) continue;
      const j = await r.json();
      if (j.error) continue;
      rpcIdx = (rpcIdx + i) % RPC_URLS.length;
      return j.result;
    } catch {}
  }
  return null;
}

function getIstParts(date = new Date()) {
  const shifted = new Date(date.getTime() + 19800 * 1000);
  const str = shifted.toISOString().replace('T', ' ').slice(5, 19);
  return { str };
}

function fmtUsd(n) {
  if (!n || n <= 0) return '$0';
  if (n >= 1_000_000) return `$${(n / 1_000_000).toFixed(2)}M`;
  if (n >= 1_000) return `$${(n / 1_000).toFixed(1)}K`;
  return `$${n.toFixed(0)}`;
}

const DATA_DIR = path.resolve('data');
const STATE_FILE = path.join(DATA_DIR, 'golden_ledger_v7.json');
fs.mkdirSync(DATA_DIR, { recursive: true });

let state = {
  strategy: CONFIG.version,
  startedAtIST: getIstParts().str,
  initialBankrollSol: CONFIG.initialBankrollSol,
  currentRealBankrollSol: CONFIG.initialBankrollSol,
  currentPaperBankrollSol: CONFIG.initialBankrollSol,
  activeTrades: [],
  closedTrades: [],
  recentLogs: [],
  enteredCas: {},
  checkedTgCas: {}, // ca -> audited summary (prevents re-checking same call)
  lastScanIST: '-',
  lastScanCandidates: 0,
};

function addLog(msg) {
  const line = `[${getIstParts().str} IST] ${msg}`;
  console.log(line);
  state.recentLogs.unshift(line);
  if (state.recentLogs.length > 50) state.recentLogs.length = 50;
}

async function loadState() {
  if (fs.existsSync(STATE_FILE)) {
    try {
      state = { ...state, ...JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')) };
      addLog('Loaded v7 state from local disk.');
      return;
    } catch {}
  }
  const token = process.env.STATE_TOKEN;
  const repo = process.env.STATE_REPO;
  if (token && repo) {
    try {
      const r = await fetch(`https://api.github.com/repos/${repo}/contents/golden_ledger_v7.json`, {
        headers: { Authorization: `token ${token}`, Accept: 'application/vnd.github+json' },
      });
      if (r.ok) {
        const j = await r.json();
        const raw = Buffer.from(j.content || '', 'base64').toString('utf8');
        if (raw) {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed.currentRealBankrollSol === 'number') {
            state = { ...state, ...parsed };
            addLog(`Restored v7 state from private repo (${state.closedTrades.length} closed, ${state.activeTrades.length} active).`);
          }
        }
      }
    } catch (e) {
      addLog(`State restore skipped: ${e.message}`);
    }
  }
}

let lastRemoteSave = 0;
async function saveState(forceRemote = false) {
  try {
    fs.writeFileSync(STATE_FILE, JSON.stringify(state, null, 2));
  } catch {}
  const token = process.env.STATE_TOKEN;
  const repo = process.env.STATE_REPO;
  if (token && repo && (forceRemote || Date.now() - lastRemoteSave > 180_000)) {
    lastRemoteSave = Date.now();
    try {
      const h = { Authorization: `token ${token}`, Accept: 'application/vnd.github+json', 'Content-Type': 'application/json' };
      const cur = await fetch(`https://api.github.com/repos/${repo}/contents/golden_ledger_v7.json`, { headers: h });
      const sha = cur.ok ? (await cur.json()).sha : undefined;
      await fetch(`https://api.github.com/repos/${repo}/contents/golden_ledger_v7.json`, {
        method: 'PUT',
        headers: h,
        body: JSON.stringify({
          message: `Update v7 ledger ${getIstParts().str}`,
          content: Buffer.from(JSON.stringify(state, null, 2)).toString('base64'),
          ...(sha ? { sha } : {}),
        }),
      });
    } catch {}
  }
}

async function sendTelegram(text) {
  const bot = process.env.TELEGRAM_BOT_TOKEN;
  const chatId = process.env.TELEGRAM_CHAT_ID;
  if (!bot || !chatId) return;
  try {
    await fetch(`https://api.telegram.org/bot${bot}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: chatId, text, parse_mode: 'HTML', disable_web_page_preview: true }),
    });
  } catch {}
}

let lastSolUsd = 67.0;
let lastSolUsdFetchMs = 0;
const lastJupDetails = new Map();

async function fetchJupiterPricesV3(cas) {
  const prices = new Map();
  const list = [...new Set([WSOL, ...cas.filter(Boolean)])];
  if (!list.length) return prices;
  for (let i = 0; i < list.length; i += 40) {
    try {
      const r = await fetch(`https://lite-api.jup.ag/price/v3?ids=${list.slice(i, i + 40).join(',')}`, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(4000),
      });
      if (!r.ok) continue;
      const j = await r.json();
      if (j?.[WSOL]?.usdPrice > 10 && j[WSOL].usdPrice < 500) {
        lastSolUsd = Number(j[WSOL].usdPrice);
        lastSolUsdFetchMs = Date.now();
      }
      for (const ca of cas) {
        const entry = j?.[ca];
        const p = Number(entry?.usdPrice || 0);
        if (p > 0) {
          prices.set(ca, p);
          lastJupDetails.set(ca, {
            usdPrice: p,
            liquidity: Number(entry?.liquidity || 0),
            createdAt: entry?.createdAt || '',
          });
          if (lastJupDetails.size > 500) lastJupDetails.clear();
        }
      }
    } catch {}
  }
  return prices;
}

async function getHeliusPoolInfo(ca) {
  const res = await rpcCall('getTransactionsForAddress', [
    ca,
    { transactionDetails: 'full', encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, limit: 25, sortOrder: 'desc', filters: { status: 'succeeded' } },
  ]);
  for (const tx of res?.data || []) {
    if (!tx || tx.meta?.err) continue;
    const rawKeys = tx?.transaction?.message?.accountKeys || [];
    const fp = typeof rawKeys[0] === 'string' ? rawKeys[0] : rawKeys[0]?.pubkey;
    if (!fp) continue;
    const byOwner = new Map();
    for (const b of tx.meta?.postTokenBalances || []) {
      const ow = b.owner;
      if (!ow || ow === fp) continue;
      if (!byOwner.has(ow)) byOwner.set(ow, {});
      byOwner.get(ow)[b.mint] = Number(b.uiTokenAmount?.uiAmount || 0);
    }
    let bestPool = null;
    for (const [ow, m] of byOwner.entries()) {
      const wsol = m[WSOL] || 0;
      const tok = m[ca] || 0;
      if (wsol >= 1 && wsol < 5000 && tok > 0) {
        if (!bestPool || wsol > bestPool.wsol) bestPool = { owner: ow, wsol };
      }
    }
    if (bestPool) {
      return {
        pairAddress: bestPool.owner,
        liqUsd: Math.round(bestPool.wsol * 2 * lastSolUsd),
        blockTime: tx.blockTime || 0,
      };
    }
  }
  return null;
}

async function fetchDexPair(ca, diagOut = null) {
  const hdrs = { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36', Accept: 'application/json' };
  let best = null;
  for (const url of [
    `https://api.dexscreener.com/tokens/v1/solana/${ca}`,
    `https://api.dexscreener.com/latest/dex/tokens/${ca}`,
  ]) {
    try {
      const r = await fetch(url, { headers: hdrs, signal: AbortSignal.timeout(5000) });
      if (diagOut) diagOut.push(`dex:${r.status}`);
      if (!r.ok) continue;
      const j = await r.json();
      const rawPairs = Array.isArray(j) ? j : (j?.pairs || []);
      const pairs = rawPairs.filter((p) => p.chainId === 'solana');
      pairs.sort((a, b) => (b.liquidity?.usd || 0) - (a.liquidity?.usd || 0));
      if (pairs[0]?.pairAddress) {
        best = { ...pairs[0], _source: 'dexscreener' };
        break;
      }
    } catch (e) {
      if (diagOut) diagOut.push(`dex:err:${e.message}`);
    }
  }
  // Check GeckoTerminal if DexScreener failed OR reported missing/low liquidity
  if (!best || Number(best.liquidity?.usd || 0) < CONFIG.minLiqUsd) {
    try {
      const r = await fetch(`https://api.geckoterminal.com/api/v2/networks/solana/tokens/${ca}/pools?page=1`, {
        headers: hdrs,
        signal: AbortSignal.timeout(5000),
      });
      if (diagOut) diagOut.push(`gecko:${r.status}`);
      if (r.ok) {
        const j = await r.json();
        const pools = (j?.data || []).slice().sort((a, b) => Number(b?.attributes?.reserve_in_usd || 0) - Number(a?.attributes?.reserve_in_usd || 0));
        const a = pools[0]?.attributes;
        if (a?.address) {
          const gk = {
            pairAddress: a.address,
            liquidity: { usd: Number(a.reserve_in_usd || 0) },
            priceUsd: Number(a.base_token_price_usd || 0),
            fdv: Number(a.fdv_usd || a.market_cap_usd || 0),
            marketCap: Number(a.market_cap_usd || a.fdv_usd || 0),
            pairCreatedAt: a.pool_created_at ? new Date(a.pool_created_at).getTime() : 0,
            baseToken: { symbol: (a.name || '').split('/')[0]?.trim() || '' },
            _source: 'gecko',
          };
          if (!best || Number(gk.liquidity.usd) > Number(best.liquidity?.usd || 0)) best = gk;
        }
      }
    } catch (e) {
      if (diagOut) diagOut.push(`gecko:err:${e.message}`);
    }
  }
  // Fallback when DexScreener & Gecko both fail/429 on shared IP: dedicated Helius pool + Jupiter Price v3
  if (!best || Number(best.liquidity?.usd || 0) === 0) {
    await fetchJupiterPricesV3([ca]);
    const jd = lastJupDetails.get(ca);
    const hp = await getHeliusPoolInfo(ca);
    if (diagOut) diagOut.push(`helius:${hp ? hp.liqUsd : 'none'},jup:${jd ? Math.round(jd.liquidity) : 'none'}`);
    const liq = Math.max(Number(hp?.liqUsd || 0), Number(jd?.liquidity || 0));
    if (hp || jd?.usdPrice > 0) {
      return {
        pairAddress: best?.pairAddress || hp?.pairAddress || ca,
        liquidity: { usd: liq },
        priceUsd: jd?.usdPrice || best?.priceUsd || 0,
        fdv: best?.fdv || 0,
        pairCreatedAt: best?.pairCreatedAt || (jd?.createdAt ? new Date(jd.createdAt).getTime() : 0),
        baseToken: best?.baseToken || { symbol: '' },
        _source: hp && Number(hp.liqUsd) >= Number(jd?.liquidity || 0) ? 'helius_pool' : 'jup_v3',
      };
    }
  }
  return best;
}

async function fetchTelegramCalls() {
  const out = [];
  const cutoffMs = Date.now() - CONFIG.maxCallAgeMs;
  try {
    const r = await fetch('https://t.me/s/solearlytrending', {
      headers: { 'User-Agent': 'Mozilla/5.0' },
      signal: AbortSignal.timeout(7000),
    });
    if (!r.ok) return out;
    const html = await r.text();
    const parts = html.split('<div class="tgme_widget_message_wrap');
    const seen = new Set();
    for (let i = 1; i < parts.length; i++) {
      const part = parts[i];
      const timeM = part.match(/<time datetime="([^"]+)"/);
      const tgMs = timeM ? new Date(timeM[1]).getTime() : 0;
      if (!tgMs || tgMs < cutoffMs) continue;
      const textM = part.match(/<div class="tgme_widget_message_text\b[^>]*>([\s\S]*?)<\/div>/);
      const text = textM ? textM[1].replace(/<br\s*\/?>/gi, '\n').replace(/<[^>]+>/g, '').trim() : '';
      if (!text.includes('New Trending')) continue;
      const caM = part.match(/soulterminal\.ai\/token\/([1-9A-HJ-NP-Za-km-z]{32,44})/) || part.match(/solscan\.io\/token\/([1-9A-HJ-NP-Za-km-z]{32,44})/);
      const ca = caM?.[1];
      if (!ca || seen.has(ca)) continue;
      seen.add(ca);
      const firstLine = text.split('\n')[0] || '';
      const name = firstLine.replace(/New Trending.*/i, '').replace(/&lrm;|&amp;/g, '').replace(/[^\x20-\x7E]/g, '').trim() || ca.slice(0, 6);
      const mcM = text.match(/MC:\s*(?:&#036;|\$)([\d.]+)([KM]?)/i);
      const mc = mcM ? parseFloat(mcM[1]) * (mcM[2].toUpperCase() === 'K' ? 1000 : mcM[2].toUpperCase() === 'M' ? 1e6 : 1) : 0;
      out.push({ ca, symbol: name.slice(0, 14), name, tgMs, tgSec: Math.floor(tgMs / 1000), tgMc: Math.round(mc) });
    }
  } catch {}
  return out;
}

const walletBirthCache = new Map();
async function getWalletFirstTxUnix(wallet) {
  if (!wallet) return 0;
  if (walletBirthCache.has(wallet)) return walletBirthCache.get(wallet);
  const res = await rpcCall('getTransactionsForAddress', [
    wallet,
    { transactionDetails: 'signatures', limit: 2, sortOrder: 'asc', filters: { status: 'succeeded' } },
  ]);
  const firstUnix = res?.data?.[0]?.blockTime || 0;
  if (firstUnix > 0) walletBirthCache.set(wallet, firstUnix);
  if (walletBirthCache.size > 5000) walletBirthCache.clear();
  return firstUnix;
}

function parseBuyFromTx(tx, ca) {
  if (!tx || tx.meta?.err || !tx.blockTime) return null;
  const keys = (tx.transaction?.message?.accountKeys || []).map((k) => (typeof k === 'string' ? k : k.pubkey));
  const wallet = keys[0];
  if (!wallet) return null;
  const preT = (tx.meta?.preTokenBalances || []).filter((b) => b.owner === wallet && b.mint === ca).reduce((s, b) => s + Number(b.uiTokenAmount?.uiAmount || 0), 0);
  const postT = (tx.meta?.postTokenBalances || []).filter((b) => b.owner === wallet && b.mint === ca).reduce((s, b) => s + Number(b.uiTokenAmount?.uiAmount || 0), 0);
  const tokDelta = postT - preT;
  if (tokDelta <= 100) return null; // Only BUY swaps
  let wPre = 0, wPost = 0;
  for (const b of tx.meta?.preTokenBalances || []) if (b.owner === wallet && b.mint === WSOL) wPre += Number(b.uiTokenAmount?.uiAmount || 0);
  for (const b of tx.meta?.postTokenBalances || []) if (b.owner === wallet && b.mint === WSOL) wPost += Number(b.uiTokenAmount?.uiAmount || 0);
  const nat = ((tx.meta?.postBalances?.[0] || 0) - (tx.meta?.preBalances?.[0] || 0)) / 1e9;
  const solAmt = Math.abs(wPost - wPre) > 0.002 ? Math.abs(wPost - wPre) : Math.abs(nat);
  if (solAmt < CONFIG.minBuySolFilter || solAmt > 500) return null;
  return { wallet, solAmt };
}

async function auditAntiBurner(ca, tgSec, gradSec) {
  // 1. Mint & Freeze authority revoked + earliest mint tx (creator)
  const [mintInfo, mintSigRes, preRes] = await Promise.all([
    rpcCall('getAccountInfo', [ca, { encoding: 'jsonParsed' }]),
    rpcCall('getTransactionsForAddress', [
      ca,
      { transactionDetails: 'signatures', limit: 2, sortOrder: 'asc', filters: { status: 'succeeded' } },
    ]),
    rpcCall('getTransactionsForAddress', [
      ca,
      { transactionDetails: 'full', encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, limit: 100, sortOrder: 'desc', filters: { blockTime: { lte: tgSec }, status: 'succeeded' } },
    ]),
  ]);

  const info = mintInfo?.value?.data?.parsed?.info || {};
  const mintOk = info.mintAuthority === null || info.mintAuthority === undefined;
  const freezeOk = info.freezeAuthority === null || info.freezeAuthority === undefined;
  if (!mintOk || !freezeOk) return { ok: false, reason: 'Mint/Freeze active', checked: 0, fresh: 0 };

  let creator = '';
  const firstSig = mintSigRes?.data?.[0]?.signature;
  if (firstSig) {
    const ft = await rpcCall('getTransaction', [firstSig, { encoding: 'jsonParsed', maxSupportedTransactionVersion: 1 }]);
    const keys = (ft?.transaction?.message?.accountKeys || []).map((k) => (typeof k === 'string' ? k : k.pubkey));
    creator = keys[0] || '';
  }

  const buyVolByWallet = new Map();
  for (const tx of preRes?.data || []) {
    const b = parseBuyFromTx(tx, ca);
    if (!b || b.wallet === creator) continue;
    buyVolByWallet.set(b.wallet, (buyVolByWallet.get(b.wallet) || 0) + b.solAmt);
  }

  const top15 = [...buyVolByWallet.entries()]
    .sort((a, b) => b[1] - a[1])
    .slice(0, CONFIG.maxTopBuyersCheck)
    .map(([w]) => w);

  if (top15.length < CONFIG.minCheckedBuyers) {
    return { ok: false, reason: `THIN (${top15.length}/10 buyers)`, checked: top15.length, fresh: 0 };
  }

  const firstTimes = [];
  for (let i = 0; i < top15.length; i += 8) {
    const batch = await Promise.all(top15.slice(i, i + 8).map((w) => getWalletFirstTxUnix(w)));
    firstTimes.push(...batch);
  }

  let fresh = 0, unknown = 0;
  for (const ft of firstTimes) {
    if (!ft) { unknown++; continue; }
    if (gradSec - ft <= CONFIG.freshBurnerMaxSec) fresh++;
  }

  if (fresh > CONFIG.maxFreshBurnersAllowed) {
    return { ok: false, reason: `FRESH_BURNER (${fresh}/${top15.length} <2h)`, checked: top15.length, fresh };
  }
  if (unknown > 2) {
    return { ok: false, reason: `UNKNOWN_WALLETS (${unknown}/${top15.length})`, checked: top15.length, fresh };
  }
  return { ok: true, reason: 'CLEAN_OLD_BUYERS', checked: top15.length, fresh: 0 };
}

async function getHeliusSwapPrice(ca) {
  const txsRes = await rpcCall('getTransactionsForAddress', [
    ca,
    { transactionDetails: 'full', encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, limit: 30, sortOrder: 'desc', filters: { status: 'succeeded' } },
  ]);
  const nowSec = Math.floor(Date.now() / 1000);
  const prices = [];
  let latestPoolWsol = 0;
  for (const tx of txsRes?.data || []) {
    if (!tx || tx.meta?.err || !tx.blockTime || nowSec - tx.blockTime > 720) continue;
    const rawKeys = tx?.transaction?.message?.accountKeys || [];
    const fp = typeof rawKeys[0] === 'string' ? rawKeys[0] : rawKeys[0]?.pubkey;
    if (!fp) continue;
    for (const b of tx.meta?.postTokenBalances || []) {
      if (b.mint === WSOL && b.owner !== fp) {
        const amt = Number(b.uiTokenAmount?.uiAmount || 0);
        if (amt > latestPoolWsol && amt < 5000) latestPoolWsol = amt;
      }
    }
    const preT = (tx.meta?.preTokenBalances || []).filter((b) => b.owner === fp && b.mint === ca).reduce((s, b) => s + Number(b.uiTokenAmount?.uiAmount || 0), 0);
    const postT = (tx.meta?.postTokenBalances || []).filter((b) => b.owner === fp && b.mint === ca).reduce((s, b) => s + Number(b.uiTokenAmount?.uiAmount || 0), 0);
    const tokDelta = Math.abs(postT - preT);
    if (tokDelta < 100) continue;
    let wPre = 0, wPost = 0;
    for (const b of tx.meta?.preTokenBalances || []) if (b.owner === fp && b.mint === WSOL) wPre += Number(b.uiTokenAmount?.uiAmount || 0);
    for (const b of tx.meta?.postTokenBalances || []) if (b.owner === fp && b.mint === WSOL) wPost += Number(b.uiTokenAmount?.uiAmount || 0);
    const nat = ((tx.meta?.postBalances?.[0] || 0) - (tx.meta?.preBalances?.[0] || 0)) / 1e9;
    const solAmt = Math.abs(wPost - wPre) > 0.01 ? Math.abs(wPost - wPre) : Math.abs(nat);
    if (solAmt >= 0.005 && solAmt <= 200) {
      const pSol = (solAmt / tokDelta) * 1_000_000;
      if (pSol > 0 && pSol < 500) prices.push(pSol);
    }
  }
  return { prices, latestPoolWsol };
}

async function fetchTokenSupply(ca) {
  const res = await rpcCall('getTokenSupply', [ca]);
  const ui = Number(res?.value?.uiAmount || 0);
  return ui > 0 ? ui : 1_000_000_000;
}

async function fetchActivePrices(trades) {
  const byPool = new Map();
  if (!trades.length) return byPool;
  const cas = trades.map((t) => t.ca).filter(Boolean);

  // Tier 1: Jupiter Price v3
  const jupMap = await fetchJupiterPricesV3(cas);
  for (const t of trades) {
    const pUsd = jupMap.get(t.ca);
    if (pUsd > 0 && t.entryPriceUsd > 0) {
      const mc = t.tokenSupply > 0 ? Math.round(pUsd * t.tokenSupply) : Math.round(t.entryMc * (pUsd / t.entryPriceUsd));
      byPool.set(t.poolAddress, { priceUsd: pUsd, mc, source: 'jup_v3' });
    }
  }

  // Tier 2: GeckoTerminal multi fallback
  const missingPools = [...new Set(trades.filter((t) => !byPool.has(t.poolAddress)).map((t) => t.poolAddress).filter(Boolean))];
  for (let i = 0; i < missingPools.length; i += 20) {
    try {
      const r = await fetch(`https://api.geckoterminal.com/api/v2/networks/solana/pools/multi/${missingPools.slice(i, i + 20).join(',')}`, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(5000),
      });
      if (r.ok) {
        const j = await r.json();
        for (const item of j?.data || []) {
          const a = item.attributes || {};
          if (a.address && Number(a.base_token_price_usd) > 0) {
            const pUsd = Number(a.base_token_price_usd);
            const tMatch = trades.find((x) => x.poolAddress === a.address);
            const mc = tMatch?.tokenSupply > 0 ? Math.round(pUsd * tMatch.tokenSupply) : Number(a.fdv_usd || a.market_cap_usd || 0);
            byPool.set(a.address, { priceUsd: pUsd, mc, source: 'gecko_multi' });
          }
        }
      }
    } catch {}
  }

  // Tier 2.5: DexScreener fallback (avoids noisy single-tx Helius spikes)
  for (const t of trades) {
    if (byPool.has(t.poolAddress)) continue;
    const dex = await fetchDexPair(t.ca);
    const dPrice = Number(dex?.priceUsd || 0);
    if (dPrice > 0) {
      const mc = t.tokenSupply > 0 ? Math.round(dPrice * t.tokenSupply) : Math.round(Number(dex?.fdv || dex?.marketCap || 0));
      byPool.set(t.poolAddress, { priceUsd: dPrice, mc, source: 'dexscreener' });
    }
  }

  // Tier 3: Helius swap fallback + LP Rug detection
  for (const t of trades) {
    if (byPool.has(t.poolAddress)) continue;
    const { prices, latestPoolWsol } = await getHeliusSwapPrice(t.ca);
    if (prices.length >= 1 && (latestPoolWsol === 0 || latestPoolWsol >= 1.5)) {
      const top = prices.slice(0, Math.min(5, prices.length)).sort((a, b) => a - b);
      const estPriceUsd = (top[Math.floor(top.length / 2)] / 1_000_000) * lastSolUsd;
      if (estPriceUsd > 0 && t.entryPriceUsd > 0) {
        const mc = t.tokenSupply > 0 ? Math.round(estPriceUsd * t.tokenSupply) : Math.round(t.entryMc * (estPriceUsd / t.entryPriceUsd));
        byPool.set(t.poolAddress, { priceUsd: estPriceUsd, mc, source: 'helius_live' });
      }
    } else if (Date.now() - t.entryMs >= 5 * 60_000) {
      byPool.set(t.poolAddress, { deadRug: true, priceUsd: t.entryPriceUsd * 0.05, mc: Math.round(t.entryMc * 0.05), source: 'lp_rug_check' });
    }
  }
  return byPool;
}

let evalInFlight = false;
let evalWakeTimer = null;
let lastPriceSource = 'idle';

function scheduleFastEval(delayMs = 350) {
  if (!state.activeTrades.length || evalWakeTimer) return;
  evalWakeTimer = setTimeout(() => { evalWakeTimer = null; evaluateActiveTrades(); }, delayMs);
}

async function evaluateActiveTrades() {
  if (evalInFlight || state.activeTrades.length === 0) return;
  evalInFlight = true;
  try {
    const now = Date.now();
    const ist = getIstParts();
    const poolsMap = await fetchActivePrices(state.activeTrades);
    const remaining = [];
    let changed = false;

    for (const tr of state.activeTrades) {
      const p = poolsMap.get(tr.poolAddress);
      if (!p || !p.priceUsd) { remaining.push(tr); continue; }
      lastPriceSource = p.source;
      if (p.deadRug) {
        tr.deadTicks = (tr.deadTicks || 0) + 1;
        if (tr.deadTicks < 3) { remaining.push(tr); continue; }
      } else {
        tr.deadTicks = 0;
      }

      const curPrice = p.priceUsd;
      const curMc = p.mc || tr.lastMc;
      const stepRatio = !p.deadRug && tr.lastPriceUsd > 0 ? curPrice / tr.lastPriceUsd : 1;
      if ((stepRatio >= 2.2 || stepRatio <= 0.45) && !tr.pendingExtreme) {
        tr.pendingExtreme = true;
        remaining.push(tr);
        continue;
      }
      tr.pendingExtreme = false;

      const mult = curPrice / tr.entryPriceUsd;
      if (mult > tr.highestMult) {
        tr.highestMult = mult;
        tr.highestMc = Math.max(tr.highestMc, curMc);
      }

      let closedNow = false;
      let reason = '';
      let grossReturnMult = mult;

      if (p.deadRug && tr.deadTicks >= 3) {
        closedNow = true;
        reason = 'LP-RUG';
        grossReturnMult = tr.tp1Hit ? tr.realizedHalfMult + 0.5 * 0.05 : 0.05;
      } else if (!tr.tp1Hit) {
        if (mult <= CONFIG.slMult) {
          closedNow = true;
          reason = 'SL -20%';
          grossReturnMult = mult;
        } else if (mult >= CONFIG.tp1Mult) {
          tr.tp1Hit = true;
          tr.realizedHalfMult = 0.5 * CONFIG.tp1Mult;
          tr.moonPeakMult = mult;
          changed = true;
          addLog(`[TP1 +50%] ${tr.symbol} hit ${mult.toFixed(2)}x (${fmtUsd(curMc)})! Sold 50%, trailing rest.`);
          await sendTelegram(`🟡 <b>TP1 +50% HIT: ${tr.symbol} (${tr.id})</b>\nPrice: ${fmtUsd(curMc)} (<b>${mult.toFixed(2)}x</b>)\nSold 50% — trailing remaining 50%!`);
        } else if (now - tr.entryMs >= CONFIG.stallExitMs && tr.highestMult < CONFIG.stallMinMult) {
          closedNow = true;
          reason = '8m-Stall (<+15%)';
          grossReturnMult = mult;
        } else if (now - tr.entryMs >= CONFIG.maxHoldMs) {
          closedNow = true;
          reason = '45m-Timeout';
          grossReturnMult = mult;
        }
      } else {
        if (mult > tr.moonPeakMult) tr.moonPeakMult = mult;
        const floor = Math.max(1.02, tr.moonPeakMult * CONFIG.trailKeepMult);
        if (mult <= floor) {
          closedNow = true;
          reason = `TP1(+50%)+Trail(${tr.moonPeakMult.toFixed(2)}xPk)`;
          grossReturnMult = tr.realizedHalfMult + 0.5 * mult;
        } else if (now - tr.entryMs >= CONFIG.maxHoldMs) {
          closedNow = true;
          reason = 'TP1(+50%)+45mEnd';
          grossReturnMult = tr.realizedHalfMult + 0.5 * mult;
        }
      }

      tr.lastPriceUsd = curPrice;
      tr.lastMc = Math.round(curMc);
      tr.lastMult = Number(mult.toFixed(3));

      if (closedNow) {
        changed = true;
        const grossPct = grossReturnMult - 1;
        const paperPnl = CONFIG.tradeSizeSol * grossPct;
        const realPnl = paperPnl - CONFIG.tradeSizeSol * CONFIG.feePct - CONFIG.gasSol;
        state.currentPaperBankrollSol = Number((state.currentPaperBankrollSol + paperPnl).toFixed(4));
        state.currentRealBankrollSol = Number((state.currentRealBankrollSol + realPnl).toFixed(4));

        const closed = {
          ...tr,
          exitTimeIST: ist.str,
          exitMc: Math.round(curMc),
          holdMins: Math.round((now - tr.entryMs) / 60000),
          grossPct: Number((grossPct * 100).toFixed(1)),
          paperPnlSol: Number(paperPnl.toFixed(4)),
          realPnlSol: Number(realPnl.toFixed(4)),
          reason,
        };
        state.closedTrades.unshift(closed);
        const wins = state.closedTrades.filter((t) => t.realPnlSol > 0).length;
        const losses = state.closedTrades.length - wins;
        const icon = realPnl > 0 ? '🟢' : '🔴';
        addLog(`[EXIT] ${tr.id} ${tr.symbol} | ${reason} | Gross:${closed.grossPct >= 0 ? '+' : ''}${closed.grossPct}% | RealPnL:${realPnl >= 0 ? '+' : ''}${realPnl.toFixed(4)} SOL | Bankroll:${state.currentRealBankrollSol.toFixed(3)} SOL`);
        await sendTelegram(
          `${icon} <b>EXIT: ${tr.symbol} (${tr.id})</b>\n` +
          `Reason: <b>${reason}</b> (${closed.holdMins}m)\n` +
          `Entry: ${fmtUsd(tr.entryMc)} -> Exit: ${fmtUsd(curMc)} (Peak: ${tr.highestMult.toFixed(2)}x)\n` +
          `Real PnL (after 8% + gas): <b>${realPnl >= 0 ? '+' : ''}${realPnl.toFixed(4)} SOL</b>\n` +
          `Record: <b>${wins}W / ${losses}L</b> | Bankroll: <b>${state.currentRealBankrollSol.toFixed(3)} SOL</b>`
        );
      } else {
        remaining.push(tr);
      }
    }
    state.activeTrades = remaining;
    if (changed) syncRealtimeStreams();
    await saveState(changed);
  } finally {
    evalInFlight = false;
  }
}

// --- Auto-Reconnect Real-Time Streams (Helius WS + Optional Tatum gRPC) ---
let wsConn = null, wsKey = '', wsStatus = 'idle', wsRetryTimer = null;
let grpcClient = null, grpcReq = null, grpcKey = '', grpcStatus = process.env.TATUM_GRPC_KEY ? 'idle' : 'off', grpcRetryTimer = null;

function pbVarint(n) {
  const b = []; let v = BigInt(n);
  while (v >= 0x80n) { b.push(Number((v & 0x7fn) | 0x80n)); v >>= 7n; }
  b.push(Number(v)); return Buffer.from(b);
}
function pbBytes(num, buf) { return Buffer.concat([pbVarint((num << 3) | 2), pbVarint(buf.length), buf]); }
function pbUInt(num, val) { return Buffer.concat([pbVarint((num << 3) | 0), pbVarint(val)]); }
function buildGeyserSubFrame(cas) {
  const parts = [pbUInt(1, 0), pbUInt(2, 0)];
  for (const ca of cas) parts.push(pbBytes(3, Buffer.from(ca)));
  const subReq = Buffer.concat([pbBytes(3, Buffer.concat([pbBytes(1, Buffer.from('active')), pbBytes(2, Buffer.concat(parts))])), pbUInt(6, 0)]);
  const hdr = Buffer.alloc(5); hdr.writeUInt32BE(subReq.length, 1);
  return Buffer.concat([hdr, subReq]);
}
function stopHeliusWs() {
  if (wsRetryTimer) { clearTimeout(wsRetryTimer); wsRetryTimer = null; }
  if (wsConn) { try { wsConn.close(); } catch {} wsConn = null; }
  wsKey = ''; wsStatus = 'idle';
}
function stopTatumGrpc() {
  if (grpcRetryTimer) { clearTimeout(grpcRetryTimer); grpcRetryTimer = null; }
  if (grpcReq) { try { grpcReq.close(); } catch {} grpcReq = null; }
  if (grpcClient) { try { grpcClient.close(); } catch {} grpcClient = null; }
  grpcKey = ''; grpcStatus = process.env.TATUM_GRPC_KEY ? 'idle' : 'off';
}

function syncRealtimeStreams() {
  const activeCas = [...new Set(state.activeTrades.map((t) => t.ca).filter(Boolean))].sort();
  if (!activeCas.length) { stopHeliusWs(); stopTatumGrpc(); return; }
  const desiredKey = activeCas.join(',');
  const heliusHttp = RPC_URLS.find((u) => u.includes('helius'));
  if (heliusHttp && typeof WebSocket !== 'undefined' && wsKey !== desiredKey) {
    stopHeliusWs();
    wsKey = desiredKey; wsStatus = 'connecting';
    try {
      const ws = new WebSocket(heliusHttp.replace('https://', 'wss://'));
      wsConn = ws;
      ws.onopen = () => {
        if (wsConn !== ws) return;
        wsStatus = 'live';
        activeCas.forEach((ca, idx) => ws.send(JSON.stringify({ jsonrpc: '2.0', id: idx + 1, method: 'logsSubscribe', params: [{ mentions: [ca] }, { commitment: 'processed' }] })));
      };
      ws.onmessage = (ev) => { try { const d = JSON.parse(ev.data); if (d.method === 'logsNotification' && !d.params?.result?.value?.err) scheduleFastEval(350); } catch {} };
      const rec = () => {
        if (wsConn !== ws) return;
        wsConn = null; wsKey = ''; wsStatus = 'reconnecting';
        if (state.activeTrades.length > 0 && !wsRetryTimer) wsRetryTimer = setTimeout(() => { wsRetryTimer = null; syncRealtimeStreams(); }, 3000);
      };
      ws.onclose = rec; ws.onerror = rec;
    } catch { wsStatus = 'reconnecting'; }
  }
  const tatumKey = process.env.TATUM_GRPC_KEY?.trim();
  if (tatumKey && grpcKey !== desiredKey) {
    stopTatumGrpc();
    grpcKey = desiredKey; grpcStatus = 'connecting';
    try {
      const client = http2.connect('https://solana-mainnet-grpc.gateway.tatum.io');
      grpcClient = client;
      const req = client.request({ ':method': 'POST', ':path': '/geyser.Geyser/Subscribe', 'content-type': 'application/grpc', te: 'trailers', 'x-token': tatumKey });
      grpcReq = req;
      req.on('response', () => { if (grpcReq === req) grpcStatus = 'live'; });
      req.on('data', () => scheduleFastEval(250));
      const recG = () => {
        if (grpcClient !== client) return;
        stopTatumGrpc(); grpcStatus = 'reconnecting';
        if (state.activeTrades.length > 0 && !grpcRetryTimer) grpcRetryTimer = setTimeout(() => { grpcRetryTimer = null; syncRealtimeStreams(); }, 4000);
      };
      req.on('end', recG); req.on('error', recG); client.on('error', recG);
      req.write(buildGeyserSubFrame(activeCas));
    } catch { grpcStatus = 'reconnecting'; }
  }
}

let tradeSeq = 1;
async function traderLoop() {
  let lastScanMs = 0;
  tradeSeq = state.closedTrades.length + state.activeTrades.length + 1;
  syncRealtimeStreams();

  while (true) {
    try {
      const now = Date.now();
      const ist = getIstParts();

      if (state.activeTrades.length > 0) await evaluateActiveTrades();

      if (now - lastScanMs >= CONFIG.scanIntervalMs) {
        lastScanMs = now;
        state.lastScanIST = ist.str;

        // Clean checkedTgCas older than 6h
        for (const [k, v] of Object.entries(state.checkedTgCas || {})) {
          if (!v || now - (v.ts || 0) > 6 * 3600_000) delete state.checkedTgCas[k];
        }

        if (state.activeTrades.length < CONFIG.maxOpenTrades) {
          const calls = await fetchTelegramCalls();
          const newPumpCalls = calls.filter((c) => {
            if (CONFIG.pumpOnly && !c.ca.endsWith('pump')) return false;
            if (state.checkedTgCas[c.ca]) return false;
            if (state.activeTrades.some((t) => t.ca === c.ca)) return false;
            if (now - (state.enteredCas[c.ca] || 0) < CONFIG.cooldownMs) return false;
            return true;
          });
          state.lastScanCandidates = calls.length;

          for (const c of newPumpCalls) {
            if (state.activeTrades.length >= CONFIG.maxOpenTrades) break;
            const dex = await fetchDexPair(c.ca);
            const liqUsd = Number(dex?.liquidity?.usd || 0);
            const curMc = Math.round(Number(dex?.fdv || dex?.marketCap || c.tgMc || 0));
            const gradSec = dex?.pairCreatedAt ? Math.floor(dex.pairCreatedAt / 1000) : c.tgSec;
            const jupMap = await fetchJupiterPricesV3([c.ca]);
            const priceUsd = jupMap.get(c.ca) || Number(dex?.priceUsd || 0);

            if (!dex?.pairAddress || !priceUsd) {
              addLog(`[API RETRY] ${c.symbol}: pool/price unavailable, retrying next scan`);
              continue;
            }
            if (liqUsd < CONFIG.minLiqUsd) {
              state.checkedTgCas[c.ca] = { ts: now, status: 'SKIP_LIQ' };
              addLog(`[SKIP LIQ] ${c.symbol}: Liq=${fmtUsd(liqUsd)} (<${fmtUsd(CONFIG.minLiqUsd)}) [${dex._source || 'dex'}]`);
              continue;
            }

            const audit = await auditAntiBurner(c.ca, c.tgSec, gradSec);
            state.checkedTgCas[c.ca] = { ts: now, status: audit.ok ? 'PASS' : audit.reason, checked: audit.checked, fresh: audit.fresh };

            if (!audit.ok) {
              addLog(`[SKIP] ${c.symbol} (${fmtUsd(curMc)}): ${audit.reason}`);
              continue;
            }

            const tokenSupply = await fetchTokenSupply(c.ca);
            const entryMcExact = Math.round(priceUsd * tokenSupply);

            const id = `AB-${String(tradeSeq++).padStart(3, '0')}`;
            const tr = {
              id,
              ca: c.ca,
              poolAddress: dex.pairAddress,
              symbol: dex.baseToken?.symbol || c.symbol,
              tokenSupply: Math.round(tokenSupply),
              entryTimeIST: ist.str,
              entryMs: now,
              entryPriceUsd: priceUsd,
              entryMc: entryMcExact,
              liqUsd: Math.round(liqUsd),
              checkedBuyers: audit.checked,
              freshBurners: audit.fresh,
              highestMult: 1.0,
              highestMc: entryMcExact,
              lastPriceUsd: priceUsd,
              lastMc: entryMcExact,
              lastMult: 1.0,
              tp1Hit: false,
              realizedHalfMult: 0,
              moonPeakMult: 1.0,
            };
            state.activeTrades.push(tr);
            state.enteredCas[c.ca] = now;
            syncRealtimeStreams();
            addLog(`[BUY ${id}] ${tr.symbol} @ ${fmtUsd(tr.entryMc)} | Buyers:${audit.checked}(0 fresh <2h) | Liq:${fmtUsd(tr.liqUsd)}`);
            await saveState(true);
            await sendTelegram(
              `🟢 <b>PAPER BUY: ${tr.symbol} (${id})</b>\n` +
              `CA: <code>${tr.ca}</code>\n` +
              `Size: <b>${CONFIG.tradeSizeSol} SOL</b> | Entry MC: <b>${fmtUsd(tr.entryMc)}</b>\n` +
              `Anti-Burner: <b>${audit.checked}/${audit.checked} Old Wallets (&gt;2h, 0 Fresh)</b>\n` +
              `Liq: ${fmtUsd(tr.liqUsd)} | SL: -20% | 8m Stall: &lt;+15% | TP1: +50%`
            );
          }
        }
        await saveState(false);
      }
    } catch (err) {
      addLog(`Loop err: ${err.message}`);
    }
    await sleep(CONFIG.pricePollMs);
  }
}

function renderInnerHtml() {
  const ist = getIstParts();
  const wins = state.closedTrades.filter((t) => t.realPnlSol > 0).length;
  const losses = state.closedTrades.length - wins;
  const total = state.closedTrades.length;
  const wr = total ? ((wins / total) * 100).toFixed(1) : '0.0';
  const netReal = state.currentRealBankrollSol - state.initialBankrollSol;
  const netPaper = state.currentPaperBankrollSol - state.initialBankrollSol;

  const activeRows = state.activeTrades.map((t) => {
    const pct = ((t.lastMult - 1) * 100).toFixed(1);
    const col = t.lastMult >= 1 ? '#22c55e' : '#ef4444';
    return `<tr><td><b>${t.symbol}</b> <small>(${t.id})</small><br><small>Buyers:${t.checkedBuyers}(0 fresh) • Liq:${fmtUsd(t.liqUsd)}</small></td><td>${fmtUsd(t.entryMc)}<br><small>${t.entryTimeIST}</small></td><td>${fmtUsd(t.lastMc)}<br><b style="color:${col}">${pct >= 0 ? '+' : ''}${pct}%</b></td><td>${t.tp1Hit ? 'TP1 LOCKED' : 'Watching'}</td></tr>`;
  }).join('') || '<tr><td colspan="4" style="color:#94a3b8;text-align:center">No active trades right now — scanning @solearlytrending every 30s</td></tr>';

  const closedRows = state.closedTrades.slice(0, 30).map((t) => {
    const col = t.realPnlSol > 0 ? '#22c55e' : '#ef4444';
    return `<tr><td><b>${t.symbol}</b> <small>(${t.id})</small><br><small>${t.exitTimeIST}</small></td><td>${fmtUsd(t.entryMc)} -> ${fmtUsd(t.exitMc)}<br><small>${t.holdMins}m • ${t.reason} • Peak ${t.highestMult?.toFixed(2) || '?'}x</small></td><td style="color:${col}"><b>${t.realPnlSol >= 0 ? '+' : ''}${t.realPnlSol.toFixed(4)} SOL</b><br><small>(Gross ${t.grossPct >= 0 ? '+' : ''}${t.grossPct}%)</small></td></tr>`;
  }).join('') || '<tr><td colspan="3" style="color:#94a3b8;text-align:center">Waiting for first closed trade...</td></tr>';

  return `
  <h2>Solana Anti-Burner Paper Trader v7</h2>
  <span class="badge">24/7 LIVE • ${CONFIG.tradeSizeSol} SOL/TRADE • 8% SLIPPAGE + GAS</span>
  <div style="font-size:12px;color:#38bdf8;margin-top:6px">⚡ Feed: TG @solearlytrending (30s) • Prices: Jup v3 (3s) + Helius WS (${wsStatus}) • Last source: ${lastPriceSource} • Slots: ${state.activeTrades.length}/${CONFIG.maxOpenTrades}</div>
  <div style="font-size:12px;color:#94a3b8;margin-top:4px">Rule: ...pump ONLY • &gt;=10 Top Buyers &amp; 0 Fresh (&lt;2h) • SL -20% | 8m Stall &lt;+15% | 50%@+50% + Trail | TG Alerts: ${process.env.TELEGRAM_BOT_TOKEN ? 'ON' : 'OFF'}</div>
  <div style="font-size:12px;color:#94a3b8;margin-top:2px">Last scan: ${state.lastScanIST} IST • Now: ${ist.str} IST • SOL:$${lastSolUsd.toFixed(1)}</div>
  <div class="grid">
    <div class="card"><div class="lbl">Real Net PnL (After 8% + Gas)</div><div class="val" style="color:${netReal >= 0 ? '#22c55e' : '#ef4444'}">${netReal >= 0 ? '+' : ''}${netReal.toFixed(4)} SOL</div></div>
    <div class="card"><div class="lbl">Win Rate</div><div class="val">${wr}% (${wins}W / ${losses}L)</div></div>
    <div class="card"><div class="lbl">Real Bankroll</div><div class="val">${state.currentRealBankrollSol.toFixed(4)} SOL</div></div>
    <div class="card"><div class="lbl">Gross PnL (Before Fees)</div><div class="val">${netPaper >= 0 ? '+' : ''}${netPaper.toFixed(4)} SOL</div></div>
  </div>
  <h3>Active Trades (${state.activeTrades.length}/${CONFIG.maxOpenTrades})</h3>
  <table><tr><th>Coin</th><th>Entry</th><th>Live</th><th>Status</th></tr>${activeRows}</table>
  <h3>Closed Trades (${total})</h3>
  <table><tr><th>Coin</th><th>Trade</th><th>Real Net PnL</th></tr>${closedRows}</table>
  <h3>Recent Logs</h3><pre>${state.recentLogs.slice(0, 20).join('\n')}</pre>`;
}

function renderHtml() {
  return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Anti-Burner Paper v7</title>
  <style>body{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:16px;max-width:760px;margin:auto}h2{margin:0 0 6px} .badge{display:inline-block;padding:4px 10px;border-radius:99px;font-size:12px;font-weight:700;background:#14532d;color:#fff} .grid{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin:14px 0} .card{background:#1e293b;padding:12px;border-radius:10px} .lbl{font-size:12px;color:#94a3b8} .val{font-size:20px;font-weight:700;margin-top:4px} table{width:100%;border-collapse:collapse;background:#1e293b;border-radius:10px;overflow:hidden;margin-bottom:16px} th,td{padding:10px;border-bottom:1px solid #334155;text-align:left;font-size:13px} th{color:#94a3b8;font-size:11px;text-transform:uppercase} pre{background:#020617;padding:10px;border-radius:8px;font-size:11px;overflow-x:auto;color:#94a3b8}</style></head>
  <body><div id="app">${renderInnerHtml()}</div>
  <script>setInterval(async()=>{if(document.hidden)return;try{const r=await fetch('/?partial=1');if(r.ok)document.getElementById('app').innerHTML=await r.text();}catch{}},4000);</script>
  </body></html>`;
}

const server = http.createServer((req, res) => {
  if (req.url === '/?partial=1') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(renderInnerHtml());
    return;
  }
  if (req.url === '/health') {
    const wins = state.closedTrades.filter((t) => t.realPnlSol > 0).length;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      version: CONFIG.version,
      service: 'solana-golden-paper',
      istTime: getIstParts().str,
      tradeSizeSol: CONFIG.tradeSizeSol,
      tgAlertsOn: Boolean(process.env.TELEGRAM_BOT_TOKEN && process.env.TELEGRAM_CHAT_ID),
      wsStatus,
      lastPriceSource,
      realBankrollSol: state.currentRealBankrollSol,
      realNetPnlSol: Number((state.currentRealBankrollSol - state.initialBankrollSol).toFixed(4)),
      closedTrades: state.closedTrades.length,
      wins,
      openTrades: state.activeTrades.length,
      lastScanIST: state.lastScanIST,
    }));
    return;
  }
  if (req.url === '/ledger') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(state, null, 2));
    return;
  }
  if (req.url === '/selftest') {
    (async () => {
      try {
        const slot = await rpcCall('getSlot', []);
        const calls = await fetchTelegramCalls();
        const pumpCalls = calls.filter((c) => c.ca.endsWith('pump'));
        let auditSample = null;
        const sampleCa = pumpCalls[0]?.ca || '4p8HC2BvjEzdo1BpBL35Vn1CA9jpuf9nQq1BVFc2pump';
        const diag = [];
        const dex = await fetchDexPair(sampleCa, diag);
        if (pumpCalls[0]) {
          const gradSec = dex?.pairCreatedAt ? Math.floor(dex.pairCreatedAt / 1000) : pumpCalls[0].tgSec;
          const a = await auditAntiBurner(pumpCalls[0].ca, pumpCalls[0].tgSec, gradSec);
          auditSample = { symbol: pumpCalls[0].symbol, ca: pumpCalls[0].ca, liqUsd: Math.round(dex?.liquidity?.usd || 0), source: dex?._source || 'none', diag, ...a };
        } else {
          auditSample = { symbol: 'Satoshi(probe)', ca: sampleCa, liqUsd: Math.round(dex?.liquidity?.usd || 0), source: dex?._source || 'none', diag };
        }
        await saveState(true);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: Boolean(slot), version: CONFIG.version, rpcSlot: slot, tgCallsLast12m: calls.length, pumpCallsLast12m: pumpCalls.length, tgAlertsOn: Boolean(process.env.TELEGRAM_BOT_TOKEN && process.env.TELEGRAM_CHAT_ID), auditSample }));
      } catch (e) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: e.message }));
      }
    })();
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(renderHtml());
});

async function boot() {
  await loadState();
  await fetchJupiterPricesV3([]);
  addLog(`${CONFIG.version} booting on port ${PORT} (SOL=$${lastSolUsd.toFixed(1)}, size=${CONFIG.tradeSizeSol} SOL, TG=${process.env.TELEGRAM_BOT_TOKEN ? 'ON' : 'OFF'})`);
  server.listen(PORT, '0.0.0.0', () => {
    addLog(`Dashboard & /health live on port ${PORT}`);
  });
  traderLoop();
}

boot();
