import http from 'node:http';
import http2 from 'node:http2';
import fs from 'node:fs';
import path from 'node:path';

const PORT = Number(process.env.PORT || 10000);
const SYS_PROG = '11111111111111111111111111111111';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const IGNORED = new Set([
  'So11111111111111111111111111111111111111112',
  'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v',
  'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB',
  'JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN',
  'mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So',
  '3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh',
  '7vfCXTUXx5WJV5JADk17DUJ4ksgau7utNKj4b963voxs',
  'USD1ttGY1N17NEEHLmELoaybftRBUSErhqYiQzvEmuB',
]);

const CONFIG = {
  tradeSizeSol: 0.50,
  initialBankrollSol: 10.0,
  maxOpenTrades: 5,
  scanIntervalMs: 45_000,     // 45s fast scanner (cached non-hits save Helius credits!)
  pricePollMs: 3_000,         // 3s Jupiter v3 safety-net + sub-second WS/gRPC triggers!
  minAgeMin: 5,
  maxAgeMin: 35,              // Fresh only! Cuts out stale >40m dumps
  minMcUsd: 35_000,           // Catches $35K-$50K early cluster leaders
  maxMcUsd: 88_000,           // Cuts out >$100K late dumps
  minLiqUsd: 15_000,          // $15K+ liquidity floor
  minVol1hUsd: 20_000,
  minTop10Pct: 1.0,           // Blocks 0% / broken LP holder anomalies
  maxTop10Pct: 20.0,
  minUniqueSigners: 38,       // Anti-wash-bot: require >=38 distinct wallets in recent 80 txs
  pumpOnly: true,             // STRICT: ...pump LP-locked tokens ONLY (bans custom LP rugs!)
  dipMinPct: -35.0,           // Standalone Golden Rule 1: Shallow Dip (-20% to -35%)
  dipMaxPct: -20.0,
  clusterDipMinPct: -38.0,    // Cluster THE ONE dip range (-12% to -38%)
  clusterDipMaxPct: -12.0,
  clusterWindowMs: 90 * 60 * 1000, // 90m rolling Cluster Swarm detection
  maxMultFromLow: 2.5,        // Golden Rule 4: Entry < 2.5x from launch/2h low
  tp1Mult: 1.55,              // +55% Sell 50%
  slMult: 0.72,               // -28% Hard SL
  trailMult: 0.72,            // -28% Wider Trailing Stop on moonbag (lets 6x-7x runners breathe!)
  maxHoldMs: 90 * 60 * 1000,  // 90m max hold (frees wash-bot slots fast!)
  stallExitMs: 45 * 60 * 1000,// 45m early exit if stuck flat (<1.12x) without TP1
  feePct: 0.045,              // 4.5% real DEX fee + slippage
  gasSol: 0.0025,             // Solana priority + Jito tip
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
  const hour = shifted.getUTCHours();
  const min = shifted.getUTCMinutes();
  const str = shifted.toISOString().replace('T', ' ').slice(5, 19);
  return { hour, min, str, isAfternoonPause: hour >= 12 && hour < 18 };
}

function fmtUsd(n) {
  if (!n || n <= 0) return '$0';
  if (n >= 1_000_000) return `$${(n / 1_000_000).toFixed(2)}M`;
  if (n >= 1_000) return `$${(n / 1_000).toFixed(1)}K`;
  return `$${n.toFixed(0)}`;
}

const DATA_DIR = path.resolve('data');
const STATE_FILE = path.join(DATA_DIR, 'golden_ledger.json');
fs.mkdirSync(DATA_DIR, { recursive: true });

let state = {
  startedAtIST: getIstParts().str,
  initialBankrollSol: CONFIG.initialBankrollSol,
  currentRealBankrollSol: CONFIG.initialBankrollSol,
  currentPaperBankrollSol: CONFIG.initialBankrollSol,
  activeTrades: [],
  closedTrades: [],
  recentLogs: [],
  enteredCas: {}, // ca -> lastEntryMs
  clusterSeen: {}, // ca -> { ca, symbol, name, keywords, ts, mc }
  lastScanIST: '-',
  lastScanCandidates: 0,
};

const CLUSTER_STOP_WORDS = new Set([
  'the', 'and', 'for', 'with', 'this', 'that', 'from', 'your', 'you', 'are', 'was',
  'coin', 'token', 'sol', 'solana', 'pump', 'official', 'meme', 'memecoin', 'crypto',
  'first', 'real', 'just', 'make', 'world', 'super', 'mega', 'baby', 'mini', 'meta',
  'protocol', 'network', 'agent', 'labs', 'finance', 'capital', 'index', 'fund',
  'new', 'fun', 'buy', 'good', 'best', 'based', 'king', 'god', 'man', 'boy', 'girl',
  'dog', 'cat', 'inu', 'pepe', 'elon', 'trump', 'usd', 'usdc', 'ai', 'bot', 'app',
  'safe', 'btc', 'eth', 'big', 'hot', 'top', 'one', 'two', 'all', 'day',
]);

function extractClusterKeywords(name, symbol) {
  const clean = (s) => String(s || '').toLowerCase().replace(/&amp;|&lrm;/g, ' ').replace(/[^a-z0-9\s]/g, ' ').replace(/\s+/g, ' ').trim();
  const words = new Set();
  for (const w of `${clean(name)} ${clean(symbol)}`.split(' ')) {
    if (!w || w.length < 4 || CLUSTER_STOP_WORDS.has(w)) continue;
    let stem = w;
    if (stem.length >= 6 && stem.endsWith('tt')) stem = stem.slice(0, -1);
    if (stem.length >= 5 && stem.endsWith('s')) stem = stem.slice(0, -1);
    words.add(stem);
    if (w.length >= 6) words.add(w.slice(0, 5));
  }
  const symNorm = clean(symbol).replace(/\s+/g, '');
  if (symNorm.length >= 3 && !CLUSTER_STOP_WORDS.has(symNorm)) words.add(`SYM:${symNorm}`);
  return [...words];
}

function recordClusterCoins(items) {
  const now = Date.now();
  if (!state.clusterSeen || typeof state.clusterSeen !== 'object') state.clusterSeen = {};
  for (const [k, v] of Object.entries(state.clusterSeen)) {
    if (!v || now - (v.ts || 0) > CONFIG.clusterWindowMs) delete state.clusterSeen[k];
  }
  for (const it of items) {
    if (!it?.ca || IGNORED.has(it.ca)) continue;
    const ageMs = it.createdMs ? now - it.createdMs : 0;
    if (ageMs > CONFIG.clusterWindowMs) continue;
    const kw = extractClusterKeywords(it.name || it.symbol, it.symbol);
    if (!kw.length) continue;
    const prev = state.clusterSeen[it.ca];
    state.clusterSeen[it.ca] = {
      ca: it.ca,
      symbol: it.symbol || prev?.symbol || it.ca.slice(0, 6),
      name: it.name || prev?.name || it.symbol || '',
      keywords: [...new Set([...(prev?.keywords || []), ...kw])],
      ts: it.createdMs || prev?.ts || now,
      mc: Math.round(it.mc || prev?.mc || 0),
    };
  }
}

function getClusterStats(cand) {
  const now = Date.now();
  const kw = extractClusterKeywords(cand.name || cand.symbol, cand.symbol);
  if (!kw.length || !state.clusterSeen) return { clusterCount: 1, clusterLabel: '' };
  const peers = [];
  const kwHits = new Map();
  for (const item of Object.values(state.clusterSeen)) {
    if (!item || item.ca === cand.ca || now - (item.ts || 0) > CONFIG.clusterWindowMs) continue;
    const shared = kw.filter((k) => (item.keywords || []).includes(k));
    if (shared.length) {
      peers.push(item);
      for (const s of shared) if (!s.startsWith('SYM:')) kwHits.set(s, (kwHits.get(s) || 0) + 1);
    }
  }
  const topLabel = [...kwHits.entries()].sort((a, b) => b[1] - a[1])[0]?.[0] || cand.symbol || '';
  return { clusterCount: peers.length + 1, clusterLabel: String(topLabel).toUpperCase().slice(0, 14) };
}

function getActiveClustersSummary() {
  const now = Date.now();
  const list = Object.values(state.clusterSeen || {}).filter((x) => x && now - (x.ts || 0) <= CONFIG.clusterWindowMs);
  const kwCounts = new Map();
  for (const it of list) {
    for (const k of it.keywords || []) {
      if (!k.startsWith('SYM:')) {
        if (!kwCounts.has(k)) kwCounts.set(k, new Set());
        kwCounts.get(k).add(it.ca);
      }
    }
  }
  return [...kwCounts.entries()]
    .filter(([, cas]) => cas.size >= 2)
    .sort((a, b) => b[1].size - a[1].size)
    .slice(0, 4)
    .map(([k, cas]) => `${k.toUpperCase()}(x${cas.size})`);
}

function addLog(msg) {
  const line = `[${getIstParts().str} IST] ${msg}`;
  console.log(line);
  state.recentLogs.unshift(line);
  if (state.recentLogs.length > 40) state.recentLogs.length = 40;
}

async function loadState() {
  if (fs.existsSync(STATE_FILE)) {
    try {
      state = { ...state, ...JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')) };
      addLog('Loaded state from local disk.');
      return;
    } catch {}
  }
  const token = process.env.STATE_TOKEN;
  const repo = process.env.STATE_REPO;
  if (token && repo) {
    try {
      const r = await fetch(`https://api.github.com/repos/${repo}/contents/golden_ledger.json`, {
        headers: { Authorization: `token ${token}`, Accept: 'application/vnd.github+json' },
      });
      if (r.ok) {
        const j = await r.json();
        const raw = Buffer.from(j.content || '', 'base64').toString('utf8');
        if (raw) {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed.currentRealBankrollSol === 'number') {
            state = { ...state, ...parsed };
            addLog(`Restored state from private repo (${state.closedTrades.length} closed, ${state.activeTrades.length} active).`);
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
      const cur = await fetch(`https://api.github.com/repos/${repo}/contents/golden_ledger.json`, { headers: h });
      const sha = cur.ok ? (await cur.json()).sha : undefined;
      await fetch(`https://api.github.com/repos/${repo}/contents/golden_ledger.json`, {
        method: 'PUT',
        headers: h,
        body: JSON.stringify({
          message: `Update ledger ${getIstParts().str}`,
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

const safetyCache = new Map();
const ohlcvCache = new Map();

async function checkSafetyCached(ca) {
  const c = safetyCache.get(ca);
  if (c && Date.now() - c.ts < 600_000) return c;
  try {
    const [mintInfo, supplyRes, largestRes] = await Promise.all([
      rpcCall('getAccountInfo', [ca, { encoding: 'jsonParsed' }]),
      rpcCall('getTokenSupply', [ca]),
      rpcCall('getTokenLargestAccounts', [ca]),
    ]);
    const info = mintInfo?.value?.data?.parsed?.info || {};
    const mintOk = info.mintAuthority === null || info.mintAuthority === undefined;
    const freezeOk = info.freezeAuthority === null || info.freezeAuthority === undefined;
    if (!mintOk || !freezeOk) {
      const res = { ok: false, reason: 'Mint/Freeze not revoked', top10Pct: null, ts: Date.now() };
      safetyCache.set(ca, res);
      return res;
    }

    const totalUi = Number(supplyRes?.value?.uiAmount || 0);
    const topAccs = (largestRes?.value || []).slice(0, 15);
    let top10Pct = 0;
    if (topAccs.length && totalUi > 0) {
      const tokInfos = await rpcCall('getMultipleAccounts', [topAccs.map((a) => a.address), { encoding: 'jsonParsed' }]);
      const entries = [];
      const owners = [];
      for (let i = 0; i < topAccs.length; i++) {
        const amt = Number(topAccs[i].uiAmount || 0);
        const owner = tokInfos?.value?.[i]?.data?.parsed?.info?.owner || null;
        entries.push({ pct: (amt / totalUi) * 100, owner });
        if (owner) owners.push(owner);
      }
      const uniq = [...new Set(owners)];
      const ownerInfos = uniq.length ? await rpcCall('getMultipleAccounts', [uniq, { encoding: 'base64' }]) : null;
      const progMap = new Map();
      for (let i = 0; i < uniq.length; i++) progMap.set(uniq[i], ownerInfos?.value?.[i]?.owner || null);
      const humans = entries.filter((e) => !e.owner || !progMap.get(e.owner) || progMap.get(e.owner) === SYS_PROG);
      top10Pct = humans.slice(0, 10).reduce((s, x) => s + x.pct, 0);
    }

    const ok = top10Pct >= CONFIG.minTop10Pct && top10Pct <= CONFIG.maxTop10Pct;
    const reason = ok ? 'Safe' : (top10Pct < CONFIG.minTop10Pct ? `Top10 ${top10Pct.toFixed(1)}% < 1% (Anomaly)` : `Top10 ${top10Pct.toFixed(1)}% > 20%`);
    const res = { ok, reason, top10Pct: Number(top10Pct.toFixed(1)), ts: Date.now() };
    safetyCache.set(ca, res);
    return res;
  } catch {
    return { ok: false, reason: 'RPC check failed', top10Pct: null, ts: Date.now() };
  }
}

let lastSolUsd = 135.0;
let lastSolUsdFetchMs = 0;

async function getHeliusSwapPrices(ca, limit = 100, maxAgeSec = 0) {
  try {
    const txsRes = await rpcCall('getTransactionsForAddress', [
      ca,
      { transactionDetails: 'full', encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, limit, sortOrder: 'desc', filters: { status: 'succeeded' } },
    ]);
    const txs = txsRes?.data || [];
    const nowSec = Math.floor(Date.now() / 1000);
    const prices = [];
    const signers = new Set();
    let latestPoolWsol = 0;
    for (const tx of txs) {
      if (!tx || tx.meta?.err) continue;
      if (maxAgeSec > 0 && tx.blockTime && (nowSec - tx.blockTime) > maxAgeSec) continue;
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
      if (solAmt >= 0.005 && solAmt <= 100) {
        const pSol = (solAmt / tokDelta) * 1_000_000;
        if (pSol > 0 && pSol < 500) {
          prices.push(pSol);
          signers.add(fp);
        }
      }
    }
    return { prices, latestPoolWsol, uniqueSigners: signers.size };
  } catch {
    return { prices: [], latestPoolWsol: 0, uniqueSigners: 0 };
  }
}

async function fetch2hRange(ca, pairAddr, curPriceUsd = 0) {
  const c = ohlcvCache.get(ca);
  if (c && Date.now() - c.ts < 120_000) return c;

  // Tier 1: Helius RPC swaps FIRST (private API key -> zero shared-IP 429s!)
  const { prices, uniqueSigners } = await getHeliusSwapPrices(ca, 80, 0);
  if (prices.length >= 5 && curPriceUsd > 0) {
    const latestSlice = prices.slice(0, 5).sort((a, b) => a - b);
    const curSol = latestSlice[Math.floor(latestSlice.length / 2)];
    const sorted = [...prices].sort((a, b) => a - b);
    const lowSol = sorted[Math.floor(sorted.length * 0.08)];
    const highSol = sorted[Math.floor(sorted.length * 0.95)];
    if (curSol > 0 && lowSol > 0 && highSol > 0) {
      const highUsd = Math.max(curPriceUsd, curPriceUsd * (highSol / curSol));
      const lowUsd = Math.min(curPriceUsd, curPriceUsd * (lowSol / curSol));
      const res = { highUsd, lowUsd, uniqueSigners, source: 'helius_swaps', ts: Date.now() };
      ohlcvCache.set(ca, res);
      return res;
    }
  }

  // Tier 2: GeckoTerminal 1m OHLCV if Helius had <5 swaps
  try {
    await sleep(400);
    const r = await fetch(`https://api.geckoterminal.com/api/v2/networks/solana/pools/${pairAddr}/ohlcv/minute?aggregate=1&limit=120`, {
      headers: { Accept: 'application/json' },
      signal: AbortSignal.timeout(8000),
    });
    if (r.ok) {
      const j = await r.json();
      const list = j?.data?.attributes?.ohlcv_list || [];
      if (list.length) {
        const highUsd = Math.max(...list.map((x) => Number(x[2] || 0)));
        const lowUsd = Math.min(...list.filter((x) => Number(x[3]) > 0).map((x) => Number(x[3])));
        if (highUsd > 0 && lowUsd > 0) {
          const res = { highUsd, lowUsd, source: 'gecko', ts: Date.now() };
          ohlcvCache.set(ca, res);
          return res;
        }
      }
    }
  } catch {}
  return c || null;
}

function parseGeckoPoolsResponse(j, outMap) {
  const tokenMeta = new Map();
  for (const inc of j?.included || []) {
    if (inc.type === 'token' && inc.id) tokenMeta.set(inc.id, inc.attributes || {});
  }
  for (const item of j?.data || []) {
    const a = item.attributes || {};
    if (Number(a.quote_token_price_usd) > 10 && Number(a.quote_token_price_usd) < 500) {
      lastSolUsd = Number(a.quote_token_price_usd);
    }
    const baseId = item.relationships?.base_token?.data?.id || '';
    const ca = baseId.replace('solana_', '');
    if (!ca || ca.length < 32 || IGNORED.has(ca)) continue;
    if (CONFIG.pumpOnly && !ca.endsWith('pump')) continue;
    const tMeta = tokenMeta.get(baseId) || {};
    const poolAddr = a.address;
    const liq = Number(a.reserve_in_usd || 0);
    const cur = outMap.get(ca);
    if (cur && cur.liq >= liq) continue;

    outMap.set(ca, {
      ca,
      symbol: tMeta.symbol || a.name?.split('/')[0]?.trim() || ca.slice(0, 6),
      name: tMeta.name || a.name?.split('/')[0]?.trim() || tMeta.symbol || ca.slice(0, 6),
      pairAddress: poolAddr,
      priceUsd: Number(a.base_token_price_usd || 0),
      mc: Number(a.fdv_usd || a.market_cap_usd || 0),
      liq,
      vol1h: Number(a.volume_usd?.h1 || 0),
      vol24: Number(a.volume_usd?.h24 || 0),
      buys5: Number(a.transactions?.m5?.buys || 0),
      sells5: Number(a.transactions?.m5?.sells || 0),
      chg5m: Number(a.price_change_percentage?.m5 || 0),
      createdMs: a.pool_created_at ? new Date(a.pool_created_at).getTime() : 0,
    });
  }
}

let scanCycleIdx = 0;
const WSOL = 'So11111111111111111111111111111111111111112';
const PUMPSWAP_AMM = 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA';
const oldMintCache = new Set(); // skip known >4h old mints in future PumpSwap scans

function extractSwapPoints(txs, ca) {
  const pts = [];
  const signers = new Set();
  let volSol = 0, buys5 = 0, sells5 = 0, maxPoolWsol = 0;
  const nowSec = Math.floor(Date.now() / 1000);
  for (const tx of txs) {
    if (!tx || tx.meta?.err || !tx.blockTime) continue;
    const rawKeys = tx?.transaction?.message?.accountKeys || [];
    const fp = typeof rawKeys[0] === 'string' ? rawKeys[0] : rawKeys[0]?.pubkey;
    if (!fp) continue;
    for (const b of tx.meta?.postTokenBalances || []) {
      if (b.mint === WSOL && b.owner !== fp) {
        const amt = Number(b.uiTokenAmount?.uiAmount || 0);
        if (amt > maxPoolWsol && amt < 5000) maxPoolWsol = amt;
      }
    }
    const preT = (tx.meta?.preTokenBalances || []).filter((b) => b.owner === fp && b.mint === ca).reduce((s, b) => s + Number(b.uiTokenAmount?.uiAmount || 0), 0);
    const postT = (tx.meta?.postTokenBalances || []).filter((b) => b.owner === fp && b.mint === ca).reduce((s, b) => s + Number(b.uiTokenAmount?.uiAmount || 0), 0);
    const tokDelta = postT - preT;
    if (Math.abs(tokDelta) < 100) continue;
    let wPre = 0, wPost = 0;
    for (const b of tx.meta?.preTokenBalances || []) if (b.owner === fp && b.mint === WSOL) wPre += Number(b.uiTokenAmount?.uiAmount || 0);
    for (const b of tx.meta?.postTokenBalances || []) if (b.owner === fp && b.mint === WSOL) wPost += Number(b.uiTokenAmount?.uiAmount || 0);
    const nat = ((tx.meta?.postBalances?.[0] || 0) - (tx.meta?.preBalances?.[0] || 0)) / 1e9;
    const solAmt = Math.abs(wPost - wPre) > 0.01 ? Math.abs(wPost - wPre) : Math.abs(nat);
    if (solAmt < 0.005 || solAmt > 100) continue;
    const pSol = (solAmt / Math.abs(tokDelta)) * 1_000_000;
    if (pSol <= 0 || pSol >= 500) continue;
    pts.push({ t: tx.blockTime, pSol });
    signers.add(fp);
    volSol += solAmt;
    if (nowSec - tx.blockTime <= 300) {
      if (tokDelta > 0) buys5++; else sells5++;
    }
  }
  return { pts, volSol, buys5, sells5, maxPoolWsol, uniqueSigners: signers.size };
}

const recentInspectCache = new Map(); // ca -> { ts, data }
const birthSecCache = new Map();
const assetMetaCache = new Map();

async function inspectTokenViaHelius(ca) {
  const cached = recentInspectCache.get(ca);
  if (cached && Date.now() - cached.ts < 120_000) return cached.data;

  const nowSec = Math.floor(Date.now() / 1000);
  const [txsRes, birthRes, midRes, supplyRes, assetRes] = await Promise.all([
    rpcCall('getTransactionsForAddress', [
      ca,
      { transactionDetails: 'full', encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, limit: 80, sortOrder: 'desc', filters: { status: 'succeeded' } },
    ]),
    birthSecCache.has(ca)
      ? Promise.resolve(null)
      : rpcCall('getTransactionsForAddress', [
          ca,
          { transactionDetails: 'signatures', limit: 1, sortOrder: 'asc', filters: { status: 'succeeded' } },
        ]),
    rpcCall('getTransactionsForAddress', [
      ca,
      { transactionDetails: 'full', encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, limit: 50, sortOrder: 'asc', filters: { blockTime: { gte: nowSec - 5400, lte: nowSec - 300 }, status: 'succeeded' } },
    ]),
    rpcCall('getTokenSupply', [ca]),
    assetMetaCache.has(ca) ? Promise.resolve(null) : rpcCall('getAsset', { id: ca }).catch(() => null),
  ]);

  const birthSec = birthSecCache.get(ca) || birthRes?.data?.[0]?.blockTime || 0;
  if (birthSec) birthSecCache.set(ca, birthSec);
  if (birthSec && (nowSec - birthSec) / 60 > CONFIG.maxAgeMin) {
    oldMintCache.add(ca);
    return null; // >maxAgeMin old, skip fast & remember permanently
  }

  const recentParsed = extractSwapPoints(txsRes?.data || [], ca);
  if (recentParsed.pts.length < 4) {
    recentInspectCache.set(ca, { ts: Date.now(), data: null });
    return null;
  }
  const midParsed = extractSwapPoints(midRes?.data || [], ca);

  const createdMs = birthSec ? birthSec * 1000 : (recentParsed.pts[recentParsed.pts.length - 1]?.t || nowSec) * 1000;
  const totalSupplyUi = Number(supplyRes?.value?.uiAmount || 0);
  if (!totalSupplyUi) {
    recentInspectCache.set(ca, { ts: Date.now(), data: null });
    return null;
  }

  const curSlice = recentParsed.pts.slice(0, 5).map((x) => x.pSol).sort((a, b) => a - b);
  const curSolPer1M = curSlice[Math.floor(curSlice.length / 2)];
  const priceUsd = (curSolPer1M / 1_000_000) * lastSolUsd;
  const mc = priceUsd * totalSupplyUi;

  // Compute true hourly run-rate volume even if 80 recent txs spanned only 15 seconds!
  const oldestRecent = recentParsed.pts[recentParsed.pts.length - 1]?.t || nowSec;
  const newestRecent = recentParsed.pts[0]?.t || nowSec;
  const spanSec = Math.max(10, newestRecent - oldestRecent);
  const estVol1hUsd = Math.round((recentParsed.volSol * lastSolUsd) * Math.min(180, 3600 / spanSec));

  // Combine mid-window (last 90m) + recent prices for accurate 2h Peak & Low!
  const combinedPts = [...recentParsed.pts, ...midParsed.pts];
  const combinedSpan = combinedPts.length ? Math.max(...combinedPts.map((x) => x.t)) - Math.min(...combinedPts.map((x) => x.t)) : 0;
  const sortedAll = combinedPts.map((x) => x.pSol).sort((a, b) => a - b);
  const lowSol = sortedAll[Math.floor(sortedAll.length * 0.08)];
  const highSol = sortedAll[Math.floor(sortedAll.length * 0.95)];

  if (combinedSpan >= 300) {
    ohlcvCache.set(ca, {
      highUsd: Math.max(priceUsd, (highSol / 1_000_000) * lastSolUsd),
      lowUsd: Math.min(priceUsd, (lowSol / 1_000_000) * lastSolUsd),
      uniqueSigners: recentParsed.uniqueSigners,
      source: 'helius_amm_2h',
      ts: Date.now(),
    });
  }

  // Approximate 5m change using oldest point in recent slice vs cur
  const pRef = recentParsed.pts[recentParsed.pts.length - 1].pSol;
  const chg5m = pRef > 0 ? ((curSolPer1M - pRef) / pRef) * 100 : 0;
  if (assetRes?.content?.metadata) assetMetaCache.set(ca, assetRes.content.metadata);
  const meta = assetMetaCache.get(ca) || {};
  const symbol = meta.symbol || ca.slice(0, 6);
  const name = meta.name || symbol;
  const maxPoolWsol = Math.max(recentParsed.maxPoolWsol, midParsed.maxPoolWsol);
  const liq = maxPoolWsol > 0 ? Math.round(maxPoolWsol * 2 * lastSolUsd) : Math.round(mc * 0.15);

  const info = {
    ca,
    symbol,
    name,
    pairAddress: ca,
    priceUsd,
    mc,
    liq,
    vol1h: estVol1hUsd,
    vol24: estVol1hUsd,
    buys5: recentParsed.buys5,
    sells5: recentParsed.sells5,
    chg5m: Number(chg5m.toFixed(1)),
    uniqueSigners: recentParsed.uniqueSigners,
    createdMs,
  };
  recentInspectCache.set(ca, { ts: Date.now(), data: info });
  return info;
}

async function discoverPoolsFromHelius(maxTokens = 8) {
  const outMap = new Map();
  const r = await rpcCall('getTransactionsForAddress', [
    PUMPSWAP_AMM,
    { transactionDetails: 'full', encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, limit: 100, sortOrder: 'desc', filters: { status: 'succeeded' } },
  ]);
  const counts = new Map();
  for (const tx of r?.data || []) {
    const seenInTx = new Set();
    for (const b of tx.meta?.postTokenBalances || []) {
      const m = b.mint;
      if (m && m.length >= 32 && !IGNORED.has(m) && (!CONFIG.pumpOnly || m.endsWith('pump')) && !oldMintCache.has(m) && !seenInTx.has(m)) {
        seenInTx.add(m);
        counts.set(m, (counts.get(m) || 0) + 1);
      }
    }
  }
  const topMints = [...counts.entries()]
    .filter(([, cnt]) => cnt >= 2)
    .sort((a, b) => b[1] - a[1])
    .slice(0, maxTokens)
    .map(([m]) => m);

  for (const ca of topMints) {
    const info = await inspectTokenViaHelius(ca);
    if (info) outMap.set(ca, info);
  }
  return outMap;
}

async function fetchTelegramRecentCalls() {
  const out = [];
  const cutoffMs = Date.now() - CONFIG.clusterWindowMs;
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
      const nameM = text.match(/🔥\s*(?:&lrm;)?([^\n]+?)\s*New Trending/i);
      const name = nameM ? nameM[1].replace(/&lrm;|&amp;/g, '').trim() : ca.slice(0, 6);
      const mcM = text.match(/MC:\s*(?:&#036;|\$)([\d.]+)([KM]?)/i);
      const mc = mcM ? parseFloat(mcM[1]) * (mcM[2].toUpperCase() === 'K' ? 1000 : mcM[2].toUpperCase() === 'M' ? 1000000 : 1) : 0;
      out.push({ ca, symbol: name.slice(0, 14), name, createdMs: tgMs, mc });
    }
  } catch {}
  return out;
}

async function discoverPoolsFromGecko(diag = null) {
  if (Date.now() - lastSolUsdFetchMs > 60_000) {
    await fetchJupiterPricesV3([]);
    lastSolUsdFetchMs = Date.now();
  }
  const outMap = new Map();
  const urls = [
    'https://api.geckoterminal.com/api/v2/networks/solana/dexes/pumpswap/pools?page=1&include=base_token',
    'https://api.geckoterminal.com/api/v2/networks/solana/trending_pools?page=1&include=base_token',
    'https://api.geckoterminal.com/api/v2/networks/solana/new_pools?page=1&include=base_token',
  ];
  const primary = urls[scanCycleIdx % urls.length];
  scanCycleIdx++;
  try {
    const r = await fetch(primary, { headers: { Accept: 'application/json' }, signal: AbortSignal.timeout(7000) });
    if (diag) diag.push({ u: primary.slice(-36), status: r.status });
    if (r.ok) {
      parseGeckoPoolsResponse(await r.json(), outMap);
    }
  } catch (e) {
    if (diag) diag.push({ u: primary.slice(-36), err: e.message });
  }

  // Feed Telegram @solearlytrending recent calls into Cluster Memory + discover missing Cluster Leaders
  const tgRecent = await fetchTelegramRecentCalls();
  recordClusterCoins(tgRecent);

  // ALWAYS run Helius PumpSwap AMM live discovery too (covers the 5m-35m sweet spot Gecko misses!)
  const heliusMap = await discoverPoolsFromHelius(diag ? 6 : 10);
  for (const [k, v] of heliusMap.entries()) {
    if (!outMap.has(k)) outMap.set(k, v);
  }
  recordClusterCoins([...outMap.values()]);

  // Inspect up to 3 missing fresh ...pump TG coins in sweet-spot MC ($28K-$95K), clusters first!
  if (!diag) {
    const missingTg = tgRecent
      .filter((t) => (!CONFIG.pumpOnly || t.ca.endsWith('pump')) && !outMap.has(t.ca) && !oldMintCache.has(t.ca) && t.mc >= 28_000 && t.mc <= 95_000)
      .sort((a, b) => getClusterStats(b).clusterCount - getClusterStats(a).clusterCount)
      .slice(0, 3);
    for (const tc of missingTg) {
      const info = await inspectTokenViaHelius(tc.ca);
      if (info) outMap.set(tc.ca, info);
    }
    recordClusterCoins([...outMap.values()]);
  }

  if (diag) diag.push({ u: 'helius_pumpswap_amm', status: 200, pools: heliusMap.size, tg90m: tgRecent.length });
  return outMap;
}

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
      if (j?.[WSOL]?.usdPrice > 10 && j[WSOL].usdPrice < 500) lastSolUsd = Number(j[WSOL].usdPrice);
      for (const ca of cas) {
        const p = Number(j?.[ca]?.usdPrice || 0);
        if (p > 0) prices.set(ca, p);
      }
    } catch {}
  }
  return prices;
}

async function fetchActivePoolsFromGecko(poolAddrs, activeTradesList = []) {
  const byPool = new Map();
  const targetCas = activeTradesList.map((t) => t.ca).filter(Boolean);
  if (!poolAddrs.length && !targetCas.length) return byPool;

  // Tier 1: Jupiter Price v3 (~75ms, ZERO Helius credits!)
  const jupMap = await fetchJupiterPricesV3(targetCas);
  for (const t of activeTradesList) {
    const pUsd = jupMap.get(t.ca);
    if (pUsd > 0 && t.entryPriceUsd > 0) {
      byPool.set(t.poolAddress, {
        priceUsd: pUsd,
        mc: Math.round(t.entryMc * (pUsd / t.entryPriceUsd)),
        source: 'jup_v3',
      });
    }
  }

  // Tier 2: GeckoTerminal multi ONLY for any pool missing from Jupiter v3
  const missingPools = [...new Set(activeTradesList.filter((t) => !byPool.has(t.poolAddress)).map((t) => t.poolAddress).filter(Boolean))];
  if (!activeTradesList.length && poolAddrs.length) missingPools.push(...poolAddrs);
  for (let i = 0; i < missingPools.length; i += 20) {
    const chunk = missingPools.slice(i, i + 20).join(',');
    try {
      const r = await fetch(`https://api.geckoterminal.com/api/v2/networks/solana/pools/multi/${chunk}`, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(5000),
      });
      if (r.ok) {
        const j = await r.json();
        for (const item of j?.data || []) {
          const a = item.attributes || {};
          if (a.address && Number(a.base_token_price_usd) > 0) {
            byPool.set(a.address, {
              priceUsd: Number(a.base_token_price_usd),
              mc: Number(a.fdv_usd || a.market_cap_usd || 0),
              source: 'gecko_multi',
            });
          }
        }
      }
    } catch {}
  }

  // Tier 3: Helius direct swaps ONLY if both Jupiter & Gecko missed (last 12m swaps ONLY + LP Rug detection!)
  for (const t of activeTradesList) {
    if (byPool.has(t.poolAddress)) continue;
    const { prices, latestPoolWsol } = await getHeliusSwapPrices(t.ca, 30, 720);
    if (prices.length >= 1 && (latestPoolWsol === 0 || latestPoolWsol >= 1.5)) {
      const top3 = prices.slice(0, Math.min(5, prices.length)).sort((a, b) => a - b);
      const medSolPer1M = top3[Math.floor(top3.length / 2)];
      const estPriceUsd = (medSolPer1M / 1_000_000) * lastSolUsd;
      if (estPriceUsd > 0 && t.entryPriceUsd > 0) {
        byPool.set(t.poolAddress, {
          priceUsd: estPriceUsd,
          mc: Math.round(t.entryMc * (estPriceUsd / t.entryPriceUsd)),
          source: 'helius_live',
        });
      }
    } else if (Date.now() - t.entryMs >= 5 * 60_000) {
      byPool.set(t.poolAddress, {
        deadRug: true,
        priceUsd: t.entryPriceUsd * 0.01,
        mc: Math.round(t.entryMc * 0.01),
        source: 'lp_rug_check',
      });
    }
  }
  return byPool;
}

let evalInFlight = false;
let evalWakeTimer = null;
let lastPriceSource = 'idle';

function scheduleFastEval(delayMs = 350) {
  if (!state.activeTrades.length || evalWakeTimer) return;
  evalWakeTimer = setTimeout(() => {
    evalWakeTimer = null;
    evaluateActiveTrades();
  }, delayMs);
}

async function evaluateActiveTrades() {
  if (evalInFlight || state.activeTrades.length === 0) return;
  evalInFlight = true;
  try {
    const now = Date.now();
    const ist = getIstParts();
    const poolsMap = await fetchActivePoolsFromGecko(state.activeTrades.map((t) => t.poolAddress), state.activeTrades);
    const remaining = [];
    let changed = false;

    for (const tr of state.activeTrades) {
      const p = poolsMap.get(tr.poolAddress);
      if (!p || !p.priceUsd) {
        remaining.push(tr);
        continue;
      }
      lastPriceSource = p.source;
      if (p.deadRug) {
        tr.deadTicks = (tr.deadTicks || 0) + 1;
        if (tr.deadTicks < 3) {
          remaining.push(tr);
          continue;
        }
      } else {
        tr.deadTicks = 0;
      }

      const curPrice = p.priceUsd;
      const curMc = p.mc || tr.lastMc;
      const stepRatio = !p.deadRug && tr.lastPriceUsd > 0 ? curPrice / tr.lastPriceUsd : 1;
      if ((stepRatio >= 2.2 || stepRatio <= 0.45) && !tr.pendingExtreme) {
        tr.pendingExtreme = true;
        remaining.push(tr); // require 2 consecutive polls on >2.2x single-tick jumps/drops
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
        reason = 'LP-RUG/DEAD';
        grossReturnMult = tr.tp1Hit ? tr.realizedHalfMult + 0.5 * 0.01 : 0.01;
      } else if (!tr.tp1Hit) {
        if (mult <= CONFIG.slMult) {
          closedNow = true;
          reason = 'SL -28%';
          grossReturnMult = mult;
        } else if (mult >= CONFIG.tp1Mult) {
          tr.tp1Hit = true;
          tr.realizedHalfMult = 0.5 * CONFIG.tp1Mult;
          tr.moonPeakMult = mult;
          changed = true;
          addLog(`[TP1 +55%] ${tr.symbol} hit ${mult.toFixed(2)}x (${fmtUsd(curMc)})! Sold 50%, trailing moonbag (-28% wide trail).`);
          await sendTelegram(`🟡 <b>TP1 +55% HIT: ${tr.symbol}</b>\nSold 50% at ${fmtUsd(curMc)} (${mult.toFixed(2)}x). Initial locked!`);
        } else if (now - tr.entryMs >= CONFIG.stallExitMs && mult < 1.12) {
          closedNow = true;
          reason = '45m-Stall';
          grossReturnMult = mult;
        } else if (now - tr.entryMs >= CONFIG.maxHoldMs) {
          closedNow = true;
          reason = '90m-Timeout';
          grossReturnMult = mult;
        }
      } else {
        if (mult > tr.moonPeakMult) tr.moonPeakMult = mult;
        const trailFloor = Math.max(1.05, tr.moonPeakMult * CONFIG.trailMult);
        if (mult <= trailFloor) {
          closedNow = true;
          reason = `TP1(+55%)+Trail(${tr.moonPeakMult.toFixed(2)}xPk)`;
          grossReturnMult = tr.realizedHalfMult + 0.5 * mult;
        } else if (now - tr.entryMs >= CONFIG.maxHoldMs) {
          closedNow = true;
          reason = `TP1(+55%)+90mEnd`;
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
        const icon = realPnl > 0 ? '🟢' : '🔴';
        addLog(`[EXIT] ${tr.id} ${tr.symbol} | ${reason} | Gross:${closed.grossPct >= 0 ? '+' : ''}${closed.grossPct}% | RealPnL:${realPnl >= 0 ? '+' : ''}${realPnl.toFixed(3)} SOL | Bankroll:${state.currentRealBankrollSol.toFixed(3)} SOL`);
        await sendTelegram(`${icon} <b>EXIT: ${tr.symbol} (${tr.id})</b>\nReason: ${reason}\nEntry: ${fmtUsd(tr.entryMc)} -> Exit: ${fmtUsd(curMc)} (${closed.holdMins}m)\nReal PnL: <b>${realPnl >= 0 ? '+' : ''}${realPnl.toFixed(3)} SOL</b>\nBankroll: ${state.currentRealBankrollSol.toFixed(3)} SOL`);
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

// --- Auto-Reconnect Real-Time Streams (Helius WS + Optional Tatum Yellowstone gRPC) ---
let wsConn = null;
let wsKey = '';
let wsStatus = 'idle';
let wsRetryTimer = null;
let grpcClient = null;
let grpcReq = null;
let grpcKey = '';
let grpcStatus = process.env.TATUM_GRPC_KEY ? 'idle' : 'off';
let grpcRetryTimer = null;

function pbVarint(n) {
  const b = [];
  let v = BigInt(n);
  while (v >= 0x80n) { b.push(Number((v & 0x7fn) | 0x80n)); v >>= 7n; }
  b.push(Number(v));
  return Buffer.from(b);
}
function pbBytes(num, buf) { return Buffer.concat([pbVarint((num << 3) | 2), pbVarint(buf.length), buf]); }
function pbUInt(num, val) { return Buffer.concat([pbVarint((num << 3) | 0), pbVarint(val)]); }

function buildGeyserSubFrame(cas) {
  const parts = [pbUInt(1, 0), pbUInt(2, 0)];
  for (const ca of cas) parts.push(pbBytes(3, Buffer.from(ca)));
  const txFilter = Buffer.concat(parts);
  const txEntry = Buffer.concat([pbBytes(1, Buffer.from('active')), pbBytes(2, txFilter)]);
  const subReq = Buffer.concat([pbBytes(3, txEntry), pbUInt(6, 0)]);
  const hdr = Buffer.alloc(5);
  hdr.writeUInt32BE(subReq.length, 1);
  return Buffer.concat([hdr, subReq]);
}

function stopHeliusWs() {
  if (wsRetryTimer) { clearTimeout(wsRetryTimer); wsRetryTimer = null; }
  if (wsConn) { try { wsConn.close(); } catch {} wsConn = null; }
  wsKey = '';
  wsStatus = 'idle';
}

function stopTatumGrpc() {
  if (grpcRetryTimer) { clearTimeout(grpcRetryTimer); grpcRetryTimer = null; }
  if (grpcReq) { try { grpcReq.close(); } catch {} grpcReq = null; }
  if (grpcClient) { try { grpcClient.close(); } catch {} grpcClient = null; }
  grpcKey = '';
  grpcStatus = process.env.TATUM_GRPC_KEY ? 'idle' : 'off';
}

function syncRealtimeStreams() {
  const activeCas = [...new Set(state.activeTrades.map((t) => t.ca).filter(Boolean))].sort();
  if (activeCas.length === 0) {
    stopHeliusWs();
    stopTatumGrpc();
    return;
  }
  const desiredKey = activeCas.join(',');

  // 1. Helius WebSocket stream strictly for open trades (0 wasted firehose credits!)
  const heliusHttp = RPC_URLS.find((u) => u.includes('helius'));
  if (heliusHttp && typeof WebSocket !== 'undefined' && wsKey !== desiredKey) {
    stopHeliusWs();
    wsKey = desiredKey;
    wsStatus = 'connecting';
    const wsUrl = heliusHttp.replace('https://', 'wss://');
    try {
      const ws = new WebSocket(wsUrl);
      wsConn = ws;
      ws.onopen = () => {
        if (wsConn !== ws) return;
        wsStatus = 'live';
        activeCas.forEach((ca, idx) => {
          ws.send(JSON.stringify({ jsonrpc: '2.0', id: idx + 1, method: 'logsSubscribe', params: [{ mentions: [ca] }, { commitment: 'processed' }] }));
        });
      };
      ws.onmessage = (ev) => {
        try {
          const d = JSON.parse(ev.data);
          if (d.method === 'logsNotification' && !d.params?.result?.value?.err) {
            scheduleFastEval(350);
          }
        } catch {}
      };
      const scheduleReconnect = () => {
        if (wsConn !== ws) return;
        wsConn = null;
        wsKey = '';
        wsStatus = 'reconnecting';
        if (state.activeTrades.length > 0 && !wsRetryTimer) {
          wsRetryTimer = setTimeout(() => { wsRetryTimer = null; syncRealtimeStreams(); }, 3000);
        }
      };
      ws.onclose = scheduleReconnect;
      ws.onerror = scheduleReconnect;
    } catch {
      wsStatus = 'reconnecting';
    }
  }

  // 2. Optional Tatum Yellowstone gRPC stream (if TATUM_GRPC_KEY is set on Render)
  const tatumKey = process.env.TATUM_GRPC_KEY?.trim();
  if (tatumKey && grpcKey !== desiredKey) {
    stopTatumGrpc();
    grpcKey = desiredKey;
    grpcStatus = 'connecting';
    try {
      const client = http2.connect('https://solana-mainnet-grpc.gateway.tatum.io');
      grpcClient = client;
      const req = client.request({
        ':method': 'POST',
        ':path': '/geyser.Geyser/Subscribe',
        'content-type': 'application/grpc',
        'te': 'trailers',
        'x-token': tatumKey,
      });
      grpcReq = req;
      req.on('response', () => { if (grpcReq === req) grpcStatus = 'live'; });
      req.on('data', () => { scheduleFastEval(250); });
      const reconnectGrpc = () => {
        if (grpcClient !== client) return;
        stopTatumGrpc();
        grpcStatus = 'reconnecting';
        if (state.activeTrades.length > 0 && !grpcRetryTimer) {
          grpcRetryTimer = setTimeout(() => { grpcRetryTimer = null; syncRealtimeStreams(); }, 4000);
        }
      };
      req.on('end', reconnectGrpc);
      req.on('error', reconnectGrpc);
      client.on('error', reconnectGrpc);
      req.write(buildGeyserSubFrame(activeCas));
    } catch {
      grpcStatus = 'reconnecting';
    }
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

      // 1. Monitor active trades every 3s via Jupiter v3 (plus instant WS/gRPC triggers!)
      if (state.activeTrades.length > 0) {
        await evaluateActiveTrades();
      }

      // 2. Scan for new entries every 45s (only outside 12:00-18:00 IST!)
      if (now - lastScanMs >= CONFIG.scanIntervalMs) {
        lastScanMs = now;
        state.lastScanIST = ist.str;

        if (!ist.isAfternoonPause && state.activeTrades.length < CONFIG.maxOpenTrades) {
          const poolsMap = await discoverPoolsFromGecko();
          const qualified = [];

          for (const [ca, p] of poolsMap.entries()) {
            if (CONFIG.pumpOnly && !ca.endsWith('pump')) continue;
            const lastEntry = state.enteredCas[ca] || 0;
            if (now - lastEntry < CONFIG.cooldownMs) continue;
            if (state.activeTrades.some((t) => t.ca === ca)) continue;

            const ageMin = p.createdMs ? (now - p.createdMs) / 60000 : 9999;

            if (
              ageMin >= CONFIG.minAgeMin &&
              ageMin <= CONFIG.maxAgeMin &&
              p.mc >= CONFIG.minMcUsd &&
              p.mc <= CONFIG.maxMcUsd &&
              p.liq >= CONFIG.minLiqUsd &&
              p.vol1h >= CONFIG.minVol1hUsd &&
              p.buys5 >= Math.max(4, p.sells5 * 0.85) &&
              p.chg5m >= -8 &&
              p.chg5m <= 35
            ) {
              const cl = getClusterStats(p);
              qualified.push({ ...p, ageMin: Math.round(ageMin), clusterCount: cl.clusterCount, clusterLabel: cl.clusterLabel });
            }
          }

          state.lastScanCandidates = qualified.length;
          // Prioritize CLUSTER THE ONE coins (>=2 peers in 90m) FIRST, then highest 1h volume!
          qualified.sort((a, b) => {
            const ac = a.clusterCount >= 2 ? 1 : 0;
            const bc = b.clusterCount >= 2 ? 1 : 0;
            if (bc !== ac) return bc - ac;
            if (b.clusterCount !== a.clusterCount) return b.clusterCount - a.clusterCount;
            return b.vol1h - a.vol1h;
          });
          if (qualified.length > 0 || scanCycleIdx % 2 === 1) {
            const topNames = qualified.slice(0, 4).map((x) => `${x.clusterCount >= 2 ? '🔥' : ''}${x.symbol}(${x.ageMin}m,$${Math.round(x.mc / 1000)}K${x.clusterCount >= 2 ? ',x' + x.clusterCount : ''})`).join(', ');
            const youngest = [...poolsMap.values()]
              .filter((x) => x.createdMs)
              .sort((a, b) => b.createdMs - a.createdMs)
              .slice(0, 3)
              .map((x) => `${x.symbol}(${Math.round((now - x.createdMs) / 60000)}m,$${Math.round(x.mc / 1000)}K,L$${Math.round(x.liq / 1000)}K,V$${Math.round(x.vol1h / 1000)}K,${x.buys5}B/${x.sells5}S)`)
              .join(' | ');
            const activeCl = getActiveClustersSummary().join(', ');
            addLog(`Scan: ${poolsMap.size} pools -> ${qualified.length} qualified${topNames ? ' [' + topNames + ']' : ' | Youngest: ' + youngest}${activeCl ? ' | Clusters: ' + activeCl : ''}`);
          }

          for (const cand of qualified.slice(0, 6)) {
            if (state.activeTrades.length >= CONFIG.maxOpenTrades) break;
            const priceUsd = cand.priceUsd;
            if (!priceUsd) continue;

            const rng = await fetch2hRange(cand.ca, cand.pairAddress, priceUsd);
            if (!rng || !rng.highUsd || !rng.lowUsd) {
              addLog(`[SKIP NO-RANGE] ${cand.symbol}: couldn't fetch 2h range`);
              continue;
            }
            const dipPct = ((priceUsd - rng.highUsd) / rng.highUsd) * 100;
            const multFromLow = priceUsd / rng.lowUsd;
            const isCluster = cand.clusterCount >= 2;
            const dipMin = isCluster ? CONFIG.clusterDipMinPct : CONFIG.dipMinPct;
            const dipMax = isCluster ? CONFIG.clusterDipMaxPct : CONFIG.dipMaxPct;

            if (dipPct > dipMax || dipPct < dipMin) {
              addLog(`[SKIP DIP] ${cand.symbol}${isCluster ? '[CL x' + cand.clusterCount + ']' : ''}: dip ${dipPct.toFixed(1)}% (need ${dipMax}..${dipMin}%)`);
              continue;
            }
            if (multFromLow > CONFIG.maxMultFromLow) {
              addLog(`[SKIP >2.5x] ${cand.symbol}: ${multFromLow.toFixed(1)}x from 2h low`);
              continue;
            }

            const signers = cand.uniqueSigners ?? rng.uniqueSigners ?? 0;
            if (signers > 0 && signers < CONFIG.minUniqueSigners) {
              addLog(`[SKIP WASH] ${cand.symbol}: only ${signers} unique buyers (need >=${CONFIG.minUniqueSigners})`);
              continue;
            }

            // Rule 2 (Mint/Freeze + Top-10 1%..20%)
            const safe = await checkSafetyCached(cand.ca);
            if (!safe.ok) {
              addLog(`[SKIP SAFETY] ${cand.symbol}: ${safe.reason}`);
              continue;
            }

            const id = `GP-${String(tradeSeq++).padStart(3, '0')}`;
            const tr = {
              id,
              ca: cand.ca,
              poolAddress: cand.pairAddress,
              symbol: cand.symbol,
              isCluster,
              clusterSize: cand.clusterCount,
              clusterLabel: cand.clusterLabel,
              ageAtEntryMin: cand.ageMin,
              entryTimeIST: ist.str,
              entryMs: now,
              entryPriceUsd: priceUsd,
              entryMc: Math.round(cand.mc),
              liqUsd: Math.round(cand.liq),
              vol1hUsd: Math.round(cand.vol1h),
              top10Pct: safe.top10Pct,
              dipPctAtEntry: Number(dipPct.toFixed(1)),
              multFromLow: Number(multFromLow.toFixed(2)),
              highestMult: 1.0,
              highestMc: Math.round(cand.mc),
              lastPriceUsd: priceUsd,
              lastMc: Math.round(cand.mc),
              lastMult: 1.0,
              tp1Hit: false,
              realizedHalfMult: 0,
              moonPeakMult: 1.0,
            };
            state.activeTrades.push(tr);
            state.enteredCas[cand.ca] = now;
            syncRealtimeStreams();
            const tag = isCluster ? `CLUSTER(${cand.clusterLabel || 'SWARM'} x${cand.clusterCount})` : 'GOLDEN-DIP';
            addLog(`[ENTER ${tag}] ${id} ${tr.symbol} (${tr.ageAtEntryMin}m) @ ${fmtUsd(tr.entryMc)} | Dip:${tr.dipPctAtEntry}% | Top10:${tr.top10Pct}% | ${tr.multFromLow}x low (${rng.source})`);
            await saveState(true);
            await sendTelegram(`${isCluster ? '🔥' : '🔵'} <b>${tag} BUY: ${tr.symbol} (${id})</b>\nCA: <code>${tr.ca}</code>\nMC: ${fmtUsd(tr.entryMc)} | Age: ${tr.ageAtEntryMin}m | Dip: ${tr.dipPctAtEntry}%\nTop10: ${tr.top10Pct}% | Liq: ${fmtUsd(tr.liqUsd)}\nSL: ${fmtUsd(tr.entryMc * CONFIG.slMult)} | TP1: ${fmtUsd(tr.entryMc * CONFIG.tp1Mult)}`);
          }
        } else if (state.activeTrades.length >= CONFIG.maxOpenTrades && scanCycleIdx++ % 4 === 0) {
          addLog(`Monitor: ${state.activeTrades.length}/${CONFIG.maxOpenTrades} slots FULL — tracking live exits (${state.activeTrades.map((t) => `${t.symbol}:${((t.lastMult - 1) * 100).toFixed(0)}%`).join(', ')})`);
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
  const losses = state.closedTrades.filter((t) => t.realPnlSol <= 0).length;
  const total = state.closedTrades.length;
  const wr = total ? ((wins / total) * 100).toFixed(1) : '0.0';
  const netReal = state.currentRealBankrollSol - state.initialBankrollSol;
  const netPaper = state.currentPaperBankrollSol - state.initialBankrollSol;

  const activeRows = state.activeTrades.map((t) => {
    const pct = ((t.lastMult - 1) * 100).toFixed(1);
    const col = t.lastMult >= 1 ? '#22c55e' : '#ef4444';
    const clTag = t.isCluster ? ` <span style="background:#b45309;color:#fff;padding:1px 6px;border-radius:4px;font-size:10px">CLUSTER x${t.clusterSize || 2}</span>` : '';
    return `<tr><td><b>${t.symbol}</b> <small>(${t.id})</small>${clTag}<br><small>${t.ageAtEntryMin}m • Top10:${t.top10Pct}%</small></td><td>${fmtUsd(t.entryMc)}<br><small>Dip ${t.dipPctAtEntry}%</small></td><td>${fmtUsd(t.lastMc)}<br><b style="color:${col}">${pct >= 0 ? '+' : ''}${pct}%</b></td><td>${t.tp1Hit ? 'TP1 LOCKED' : 'Watching'}</td></tr>`;
  }).join('') || '<tr><td colspan="4" style="color:#94a3b8;text-align:center">No active trades right now</td></tr>';

  const closedRows = state.closedTrades.slice(0, 25).map((t) => {
    const col = t.realPnlSol > 0 ? '#22c55e' : '#ef4444';
    const clTag = t.isCluster ? ` <span style="background:#b45309;color:#fff;padding:1px 5px;border-radius:4px;font-size:10px">CL x${t.clusterSize || 2}</span>` : '';
    return `<tr><td><b>${t.symbol}</b> <small>(${t.id})</small>${clTag}<br><small>${t.exitTimeIST}</small></td><td>${fmtUsd(t.entryMc)} -> ${fmtUsd(t.exitMc)}<br><small>${t.holdMins}m • ${t.reason}</small></td><td style="color:${col}"><b>${t.realPnlSol >= 0 ? '+' : ''}${t.realPnlSol.toFixed(3)} SOL</b><br><small>(Gross ${t.grossPct >= 0 ? '+' : ''}${t.grossPct}%)</small></td></tr>`;
  }).join('') || '<tr><td colspan="3" style="color:#94a3b8;text-align:center">Waiting for first closed trade...</td></tr>';

  const activeClusters = getActiveClustersSummary().join(', ') || 'None in last 90m';

  return `
  <h2>Solana Pump-Only Realtime Cluster v5</h2>
  <span class="badge">${ist.isAfternoonPause ? 'AFTERNOON PAUSE (12-6 PM IST)' : 'PRIME WINDOW ACTIVE (6 PM - 12 PM IST)'}</span>
  <div style="font-size:12px;color:#38bdf8;margin-top:6px">⚡ Feed: Jup v3 (3s) + Helius WS (${wsStatus}) + gRPC (${grpcStatus}) • Last source: ${lastPriceSource} • Slots: ${state.activeTrades.length}/${CONFIG.maxOpenTrades}${state.activeTrades.length >= CONFIG.maxOpenTrades ? ' (FULL)' : ''}</div>
  <div style="font-size:12px;color:#94a3b8;margin-top:4px">Last scan: ${state.lastScanIST} IST • Now: ${ist.str} IST • SOL:$${lastSolUsd.toFixed(0)} • ...pump ONLY • Signers&gt;=38 • Top10 1-20%</div>
  <div style="font-size:12px;color:#fbbf24;margin-top:4px">🔥 Active 90m Clusters: ${activeClusters}</div>
  <div class="grid">
    <div class="card"><div class="lbl">Real-Sim Net PnL (After Fees)</div><div class="val" style="color:${netReal >= 0 ? '#22c55e' : '#ef4444'}">${netReal >= 0 ? '+' : ''}${netReal.toFixed(3)} SOL</div></div>
    <div class="card"><div class="lbl">Win Rate (After Fees)</div><div class="val">${wr}% (${wins}W / ${losses}L)</div></div>
    <div class="card"><div class="lbl">Current Real Bankroll</div><div class="val">${state.currentRealBankrollSol.toFixed(3)} SOL</div></div>
    <div class="card"><div class="lbl">Paper Gross PnL (No Fee)</div><div class="val">${netPaper >= 0 ? '+' : ''}${netPaper.toFixed(3)} SOL</div></div>
  </div>
  <h3>Active Trades (${state.activeTrades.length}/5)</h3>
  <table><tr><th>Coin</th><th>Entry</th><th>Live</th><th>Status</th></tr>${activeRows}</table>
  <h3>Closed Trades (${total})</h3>
  <table><tr><th>Coin</th><th>Trade</th><th>Real Net PnL</th></tr>${closedRows}</table>
  <h3>Recent Logs</h3><pre>${state.recentLogs.slice(0, 15).join('\n')}</pre>`;
}

function renderHtml() {
  const ist = getIstParts();
  return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Pump-Only Realtime Cluster v5</title>
  <style>body{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:16px;max-width:760px;margin:auto}h2{margin:0 0 6px} .badge{display:inline-block;padding:4px 10px;border-radius:99px;font-size:12px;font-weight:700;background:${ist.isAfternoonPause ? '#78350f' : '#14532d'};color:#fff} .grid{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin:14px 0} .card{background:#1e293b;padding:12px;border-radius:10px} .lbl{font-size:12px;color:#94a3b8} .val{font-size:20px;font-weight:700;margin-top:4px} table{width:100%;border-collapse:collapse;background:#1e293b;border-radius:10px;overflow:hidden;margin-bottom:16px} th,td{padding:10px;border-bottom:1px solid #334155;text-align:left;font-size:13px} th{color:#94a3b8;font-size:11px;text-transform:uppercase} pre{background:#020617;padding:10px;border-radius:8px;font-size:11px;overflow-x:auto;color:#94a3b8}</style></head>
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
    const ist = getIstParts();
    const wins = state.closedTrades.filter((t) => t.realPnlSol > 0).length;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      version: 'v5-pump-only-final',
      service: 'solana-golden-paper',
      istTime: ist.str,
      windowStatus: ist.isAfternoonPause ? 'AFTERNOON_PAUSE_12_18_IST' : 'PRIME_ACTIVE',
      wsStatus,
      grpcStatus,
      lastPriceSource,
      realBankrollSol: state.currentRealBankrollSol,
      realNetPnlSol: Number((state.currentRealBankrollSol - state.initialBankrollSol).toFixed(4)),
      closedTrades: state.closedTrades.length,
      wins,
      openTrades: state.activeTrades.length,
      activeClusters: getActiveClustersSummary(),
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
        const diag = [];
        const rpcHealth = await rpcCall('getSlot', []);
        const poolsMap = await discoverPoolsFromGecko(diag);
        const poolsList = [...poolsMap.values()].sort((a, b) => b.vol1h - a.vol1h);
        const first = poolsList.find((x) => x.mc >= CONFIG.minMcUsd && x.mc <= CONFIG.maxMcUsd) || poolsList[0];
        let rangeOk = false, rpcOk = false, multiOk = false, priceSource = 'none', sample = null;
        if (first) {
          const rng = await fetch2hRange(first.ca, first.pairAddress, first.priceUsd);
          const safe = await checkSafetyCached(first.ca);
          await sleep(200);
          const multi = await fetchActivePoolsFromGecko([first.pairAddress], [{ ca: first.ca, poolAddress: first.pairAddress, entryPriceUsd: first.priceUsd, entryMc: first.mc }]);
          rangeOk = Boolean(rng && rng.highUsd > 0 && rng.lowUsd > 0);
          rpcOk = Boolean(safe.top10Pct !== null || safe.reason === 'Mint/Freeze not revoked');
          multiOk = multi.has(first.pairAddress);
          priceSource = multi.get(first.pairAddress)?.source || 'none';
          sample = { symbol: first.symbol, caEndPump: first.ca.endsWith('pump'), mc: Math.round(first.mc), liq: Math.round(first.liq), uniqueSigners: first.uniqueSigners ?? rng?.uniqueSigners ?? null, rangeOk, rangeSource: rng?.source || 'none', safetyReason: safe.reason, top10Pct: safe.top10Pct, multiOk, priceSource };
        }
        await saveState(true);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: Boolean(poolsMap.size && rangeOk && rpcOk && multiOk), discoveredPools: poolsMap.size, rangeOk, rpcOk, multiOk, priceSource, wsSupported: typeof WebSocket !== 'undefined', rpcSlot: rpcHealth, diag, sample }));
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
  lastSolUsdFetchMs = Date.now();
  addLog(`Realtime Cluster Paper Trader v4 booting on port ${PORT} (SOL=$${lastSolUsd.toFixed(1)})...`);
  server.listen(PORT, '0.0.0.0', () => {
    addLog(`HTTP dashboard & /health live on port ${PORT}`);
  });
  traderLoop();
}

boot();
