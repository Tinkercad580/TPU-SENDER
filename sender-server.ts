// backend/tpu-sender/sender-server.ts — v30-no-quicknode
// npx ts-node --transpile-only backend/tpu-sender/sender-server.ts
// Changes from v29-blocksubscribe-bh:
//   1. Removed QuickNode entirely (WS slot feed, blockSubscribe BH fallback, RPC send provider)
//   2. Slot feeds: Helius(primary) + Chainstack(secondary) only
//   3. BH feed: blockSubscribe via Chainstack only
//   4. RPC send: Helius + Chainstack parallel only
//   5. All metrics/status/labels updated — no QuickNode references remain

import * as http from 'http';
import WebSocket = require('ws');
const { WebSocketServer } = WebSocket;
import { Client } from 'undici';
import { TpuClient } from './tpu-client';

// ── Config ────────────────────────────────────────────────────────────────────
const PORT = 7777;
// const HELIUS_API_KEY = 'c40730de-40d9-4570-84be-782ba735ed36';
// const CHAINSTACK_KEY = 'dcfd9473a9d476b27f5a2aeb40cd6c3b';


//MAINNET CONNECTION
const HELIUS_API_KEY = 'f7b0007e-48a8-4a20-9669-6f0e9729ceea';
const CHAINSTACK_KEY = '08987143c588421c26f51602af6e1557';



// HTTP RPC endpoints — used for sendTransaction parallel send
const HELIUS_HOST = 'https://mainnet.helius-rpc.com';
const HELIUS_RPC_PATH = `/?api-key=${HELIUS_API_KEY}`;
const CHAINSTACK_HOST = 'https://solana-mainnet.core.chainstack.com';
const CHAINSTACK_RPC_PATH = `/${CHAINSTACK_KEY}`;

// WS slot feeds — 2 providers, deduplicated
const WS_PRIMARY = `wss://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}`;
const WS_SECONDARY = `wss://solana-mainnet.core.chainstack.com/${CHAINSTACK_KEY}`;

// blockSubscribe WS BH feed — Chainstack only
// Helius does NOT support blockSubscribe (confirmed: "Method not found")
const WS_BH_PRIMARY = WS_SECONDARY; // Chainstack

// Timing constants
const BH_STALE_MS = 4_000;
const BH_WARN_MS = 490;
const BH_KEEPALIVE_MS = 30_000;  // keepalive for RPC send clients only
const METRICS_WINDOW = 1_000;
const WS_PING_INTERVAL = 20_000;
const WS_RECONNECT_CAP = 15_000;
const WS_ZOMBIE_MS = 20_000;
const WS_WATCHDOG_INTERVAL = 1_000;
// const BLAST_INTERVAL_MS    = 200;
// const BLAST_MAX_SLOTS      = 150;
// const BH_FRESH_SLOTS       = 1;

const BLAST_INTERVAL_MS = 50;  // ⬇ was 200ms — more sends per slot window
const BLAST_MAX_SLOTS = 150;
const BH_FRESH_SLOTS = 1;

// RPC send config
const MAX_INFLIGHT_RPC = 32;
const PROVIDER_ERROR_THRESHOLD = 5;
const PROVIDER_RECOVER_MS = 10_000;

// ── Helpers ───────────────────────────────────────────────────────────────────
function errStr(e: any): string {
  return e?.message || e?.code || e?.cause?.message || String(e) || 'unknown';
}
function hrtMs(): number { return Number(process.hrtime.bigint()) / 1_000_000; }
function log(level: string, msg: string, data?: object): void {
  process.nextTick(() =>
    process.stdout.write(
      JSON.stringify({ ts: new Date().toISOString(), level, msg, ...data }) + '\n'
    )
  );
}

// ── Token bucket rate limiter ─────────────────────────────────────────────────
class TokenBucket {
  private tokens: number;
  private lastRefill: number;
  constructor(
    private readonly ratePerSec: number,
    private readonly capacity: number
  ) {
    this.tokens = capacity;
    this.lastRefill = Date.now();
  }
  tryConsume(): boolean {
    const now = Date.now();
    const elapsed = (now - this.lastRefill) / 1_000;
    this.tokens = Math.min(this.capacity, this.tokens + elapsed * this.ratePerSec);
    this.lastRefill = now;
    if (this.tokens >= 1) { this.tokens -= 1; return true; }
    return false;
  }
}

// ── Provider health tracker ───────────────────────────────────────────────────
class ProviderHealth {
  private consecutiveErrors = 0;
  private disabledAt = 0;
  constructor(public readonly name: string) { }
  isHealthy(): boolean {
    if (this.disabledAt === 0) return true;
    if (Date.now() - this.disabledAt > PROVIDER_RECOVER_MS) {
      this.consecutiveErrors = 0;
      this.disabledAt = 0;
      return true;
    }
    return false;
  }
  recordSuccess(): void { this.consecutiveErrors = 0; this.disabledAt = 0; }
  recordError(): void {
    this.consecutiveErrors++;
    if (this.consecutiveErrors >= PROVIDER_ERROR_THRESHOLD && this.disabledAt === 0) {
      this.disabledAt = Date.now();
      log('WARN', `⚠️ Provider disabled after ${this.consecutiveErrors} errors`, {
        provider: this.name,
        recoverIn: `${PROVIDER_RECOVER_MS}ms`,
      });
    }
  }
}

// ── Metrics ───────────────────────────────────────────────────────────────────
const metrics = {
  totalSends: 0, totalBlastFires: 0, failures: 0,
  tpuSends: 0, tpuZeroReach: 0,
  avgTpuReached: 0,
  minSendMs: Infinity, avgSendMs: 0, p50SendMs: 0, p95SendMs: 0, p99SendMs: 0,
  sendLatencies: [] as number[],
  staleSlots: 0, maxBhAge: 0,
  startedAt: new Date().toISOString(),
  // WS stats — 2 feeds only
  wsPrimaryConnected: false, wsPrimarySlotFires: 0, wsPrimaryZombies: 0,
  wsSecondaryConnected: false, wsSecondarySlotFires: 0, wsSecondaryZombies: 0,
  // BH
  wsBhUpdates: 0, wsBhFetchAttempts: 0, wsBhErrors: 0, wsBhSkipped: 0,
  // HFT timing
  avgBhFetchMs: 0, minBhFetchMs: Infinity, maxBhFetchMs: 0,
  avgWsSlotToSendMs: 0,
  bhFetchLatencies: [] as number[],
  wsSlotToSendLatencies: [] as number[],
  bhProviderHits: { chainstack: 0 } as Record<string, number>,
  udpProbeOk: false,
  // Parallel RPC send stats
  rpcSendFired: 0, rpcSendErrors: 0,
  rpcSendHits: { helius: 0, chainstack: 0 } as Record<string, number>,
  rpcInflight: 0,
};

let lastSlotSource: 'primary' | 'secondary' | 'none' = 'none';

function recordSend(ms: number, tpuReached: number): void {
  metrics.totalSends++;
  metrics.tpuSends += tpuReached;
  if (tpuReached === 0) metrics.tpuZeroReach++;
  metrics.sendLatencies.push(ms);
  if (metrics.sendLatencies.length > METRICS_WINDOW) metrics.sendLatencies.shift();
  const s = [...metrics.sendLatencies].sort((a, b) => a - b);
  const len = s.length;
  metrics.avgSendMs = s.reduce((a, b) => a + b, 0) / len;
  metrics.p50SendMs = s[Math.floor(len * 0.50)] ?? ms;
  metrics.p95SendMs = s[Math.floor(len * 0.95)] ?? ms;
  metrics.p99SendMs = s[Math.floor(len * 0.99)] ?? ms;
  metrics.minSendMs = Math.min(metrics.minSendMs, ms);
  metrics.avgTpuReached = metrics.tpuSends / metrics.totalSends;
}
function recordBhFetch(ms: number): void {
  metrics.bhFetchLatencies.push(ms);
  if (metrics.bhFetchLatencies.length > 500) metrics.bhFetchLatencies.shift();
  metrics.avgBhFetchMs = metrics.bhFetchLatencies.reduce((a, b) => a + b, 0) / metrics.bhFetchLatencies.length;
  metrics.minBhFetchMs = Math.min(metrics.minBhFetchMs, ms);
  metrics.maxBhFetchMs = Math.max(metrics.maxBhFetchMs, ms);
}
function recordWsToSend(ms: number): void {
  metrics.wsSlotToSendLatencies.push(ms);
  if (metrics.wsSlotToSendLatencies.length > 500) metrics.wsSlotToSendLatencies.shift();
  metrics.avgWsSlotToSendMs = metrics.wsSlotToSendLatencies.reduce((a, b) => a + b, 0) / metrics.wsSlotToSendLatencies.length;
}

// ── TPU client ────────────────────────────────────────────────────────────────
const tpu = new TpuClient(
  CHAINSTACK_HOST, CHAINSTACK_RPC_PATH,   // nodeClient (getClusterNodes)
  HELIUS_HOST, HELIUS_RPC_PATH,           // rpcClient  (getSlotLeaders)
);

// ── Drain helpers ─────────────────────────────────────────────────────────────
async function drainStr(body: any): Promise<string> {
  const c: Buffer[] = [];
  for await (const chunk of body) c.push(chunk as Buffer);
  return c.length === 1 ? (c[0] as Buffer).toString() : Buffer.concat(c).toString();
}
function drainDiscard(body: any): void {
  (async () => { try { for await (const _ of body) { } } catch { } })();
}

// ── Parallel RPC send pool ────────────────────────────────────────────────────
// 2 persistent HTTP/1.1 clients (Helius + Chainstack). Fire-and-forget.
interface RpcSendProvider {
  name: string;
  client: Client;
  path: string;
  bucket: TokenBucket;
  health: ProviderHealth;
}

const rpcSendProviders: RpcSendProvider[] = [
  {
    name: 'helius',
    client: new Client(HELIUS_HOST, {
      pipelining: 4, keepAliveTimeout: 90_000, keepAliveMaxTimeout: 180_000,
      bodyTimeout: 3_000, headersTimeout: 2_000,
    }),
    path: HELIUS_RPC_PATH,
    bucket: new TokenBucket(40, 60),
    health: new ProviderHealth('helius'),
  },
  {
    name: 'chainstack',
    client: new Client(CHAINSTACK_HOST, {
      pipelining: 4, keepAliveTimeout: 90_000, keepAliveMaxTimeout: 180_000,
      bodyTimeout: 3_000, headersTimeout: 2_000,
    }),
    path: CHAINSTACK_RPC_PATH,
    bucket: new TokenBucket(40, 60),
    health: new ProviderHealth('chainstack'),
  },
];

// Shared JSON body builders for sendTransaction
const TX_PFX = '{"jsonrpc":"2.0","id":"s","method":"sendTransaction","params":["';
const TX_SFX = '",{"encoding":"base64","skipPreflight":true,"maxRetries":0,"preflightCommitment":"processed"}]}';

// Fire-and-forget parallel RPC send to ALL healthy providers simultaneously.
function rpcSendParallel(b64: string, sigShort: string): void {
  if (metrics.rpcInflight >= MAX_INFLIGHT_RPC) return;

  const body = TX_PFX + b64 + TX_SFX;
  const bodyBuf = Buffer.byteLength(body);
  const lenStr = String(bodyBuf);

  for (const p of rpcSendProviders) {
    if (!p.health.isHealthy()) continue;
    if (!p.bucket.tryConsume()) continue;

    metrics.rpcInflight++;
    metrics.rpcSendFired++;

    p.client.request({
      method: 'POST',
      path: p.path,
      headers: {
        'content-type': 'application/json',
        'content-length': lenStr,
      },
      body,
    }).then(({ body: rb, statusCode }) => {
      metrics.rpcInflight--;
      drainDiscard(rb);
      if (statusCode === 200 || statusCode === 429) {
        p.health.recordSuccess();
        metrics.rpcSendHits[p.name] = (metrics.rpcSendHits[p.name] ?? 0) + 1;
      } else {
        p.health.recordError();
      }
    }).catch(() => {
      metrics.rpcInflight--;
      metrics.rpcSendErrors++;
      p.health.recordError();
    });
  }
}

// ── BH constants ──────────────────────────────────────────────────────────────
const PING_BODY = '{"jsonrpc":"2.0","id":"p","method":"getSlot","params":[]}';
const PING_LEN = String(Buffer.byteLength(PING_BODY));
const SLOT_SUB = '{"jsonrpc":"2.0","id":"slot","method":"slotSubscribe","params":[]}';

// ── Blockhash state ───────────────────────────────────────────────────────────
let bh = { hash: '', lastValidBlockHeight: 0, slot: 0, fetchedAt: Date.now() };
let lastKnownSlot = 0;
let lastWsSlotFireAt = 0;
let lastBhWarnSlot = 0;
let lastWsSlotReceivedAt = 0;

// ── Pre-staged TX map ─────────────────────────────────────────────────────────
interface StagedEntry {
  b64: string;
  bytes: Buffer;
  stagedAt: number;
}
const stagedTx = new Map<string, StagedEntry>();
const STAGED_TTL_MS = 120_000;
setInterval(() => {
  const now = Date.now();
  for (const [sig, e] of Array.from(stagedTx)) {
    if (now - e.stagedAt > STAGED_TTL_MS) stagedTx.delete(sig);
  }
}, 30_000);

// ── Active blasts ─────────────────────────────────────────────────────────────
interface BlastEntry {
  rawTx: Buffer;
  b64: string;
  interval: NodeJS.Timeout;
  count: number;
  reached: number;
  startSlot: number;
  startedAt: number;
  wsSlotReceivedAt: number;
}
const activeBlasts = new Map<string, BlastEntry>();

// ── Local WS push server ──────────────────────────────────────────────────────
const localWsClients = new Set<WebSocket>();

function pushBhToClients(bhFetchMs?: number): void {
  if (localWsClients.size === 0) return;
  const msg = JSON.stringify({
    type: 'bh',
    blockhash: bh.hash,
    lastValidBlockHeight: bh.lastValidBlockHeight,
    slot: bh.slot,
    currentSlot: tpu.currentSlot || lastKnownSlot,
    age_ms: Date.now() - bh.fetchedAt,
    bhFetchMs: bhFetchMs !== undefined ? parseFloat(bhFetchMs.toFixed(3)) : null,
  });
  for (const ws of Array.from(localWsClients)) {
    if (ws.readyState === WebSocket.OPEN) {
      try { ws.send(msg); } catch { }
    }
  }
}

// ── blockSubscribe WS BH feed ─────────────────────────────────────────────────
// Chainstack only. Helius does NOT support blockSubscribe.
// encoding:'json' required — 'base64' with transactionDetails:'none' causes
// providers to silently drop blockNotification messages.
const BLOCK_SUB = JSON.stringify({
  jsonrpc: '2.0', id: 'block-sub',
  method: 'blockSubscribe',
  params: ['all', {
    commitment: 'confirmed',
    encoding: 'json',
    transactionDetails: 'none',
    showRewards: false,
    maxSupportedTransactionVersion: 0,
  }],
});

function startBlockSubscribeFeed(
  name: string,
  url: string,
  isPrimary: boolean,
  reconnectInit: number
): void {
  let reconnectMs = reconnectInit;
  let confirmed = false;
  let ws: WebSocket | null = null;
  let lastMsgAt = 0;
  let pingTimer: NodeJS.Timeout | null = null;

  function clearPing() {
    if (pingTimer) {
      clearInterval(pingTimer);
      pingTimer = null;
    }
  }

  function connect(): void {
    ws = new WebSocket(url, { handshakeTimeout: 10_000 });

    ws.on('open', () => {
      confirmed = false;
      reconnectMs = reconnectInit;
      lastMsgAt = Date.now();
      ws!.send(BLOCK_SUB);
      log('INFO', `🟢 blockSubscribe connected: ${name}`);

      clearPing();
      pingTimer = setInterval(() => {
        if (!ws || ws.readyState !== WebSocket.OPEN) return;
        try { ws.ping(); } catch { /* ignore */ }
      }, WS_PING_INTERVAL);
    });

    ws.on('message', (raw: Buffer) => {
      lastMsgAt = Date.now();
      try {
        const msg = JSON.parse(raw.toString()) as any;

        if (msg.id === 'block-sub' && msg.result !== undefined) {
          confirmed = true;
          log('INFO', `✅ blockSubscribe confirmed: ${name}`, { subId: msg.result });
          return;
        }

        if (msg.error) {
          log('WARN', `❌ blockSubscribe not supported on ${name}`, { err: msg.error });
          ws!.close();
          return;
        }

        if (msg.method !== 'blockNotification') return;

        const value = msg.params?.result?.value;
        const block = value?.block;
        const slot = (value?.slot ?? msg.params?.result?.context?.slot) as number;
        if (!block?.blockhash || !slot) {
          log('DEBUG', `${name} blockNotification missing data`, {
            hasValue: !!value,
            hasBlock: !!block,
            hasHash: !!block?.blockhash,
            slot,
            resultKeys: msg.params?.result ? Object.keys(msg.params.result) : [],
            blockKeys: block ? Object.keys(block) : [],
          });
          return;
        }

        const now = Date.now();
        const newBh = {
          hash: block.blockhash as string,
          lastValidBlockHeight: (block.blockHeight as number ?? 0) + 150,
          slot,
          fetchedAt: now,
        };

        if (slot < bh.slot) return; // older block — skip

        bh = newBh;
        metrics.wsBhUpdates++;
        metrics.bhProviderHits[name] = (metrics.bhProviderHits[name] ?? 0) + 1;

        if (slot > lastKnownSlot) {
          lastKnownSlot = slot;
          tpu.currentSlot = slot;
          tpu.refreshLeadersIfNeeded(slot).catch(() => { });
        }

        pushBhToClients(0); // 0ms — arrived via WS push
      } catch { /* ignore */ }
    });

    ws.on('error', (e: any) => {
      log('WARN', `⚠️ blockSubscribe WS error on ${name}`, { err: errStr(e) });
    });

    ws.on('close', (code: number) => {
      clearPing();
      log('WARN', `🔴 blockSubscribe WS closed on ${name} — reconnecting`, {
        code,
        reconnectIn: `${reconnectMs}ms`,
      });
      setTimeout(connect, reconnectMs);
      reconnectMs = Math.min(WS_RECONNECT_CAP, reconnectMs * 2);
    });

    const watchdog = setInterval(() => {
      if (!ws || ws.readyState !== WebSocket.OPEN) return;
      const silentMs = Date.now() - lastMsgAt;
      if (silentMs > WS_ZOMBIE_MS) {
        log('WARN', `🔁 blockSubscribe WS zombie on ${name} — terminating`, { silentMs });
        try { ws.terminate(); } catch { /* ignore */ }
      }
    }, WS_WATCHDOG_INTERVAL);

    process.on('exit', () => clearInterval(watchdog));
  }

  connect();
}

// ── Shared slot handler — deduplicates across WS feeds ───────────────────────
function handleSlotNotification(
  wsSlot: number,
  source: 'primary' | 'secondary'
): void {
  if (wsSlot <= lastKnownSlot) return;
  lastKnownSlot = wsSlot;

  const now = Date.now();
  lastWsSlotFireAt = now;
  lastWsSlotReceivedAt = now;
  lastSlotSource = source;

  tpu.currentSlot = wsSlot;
  tpu.refreshLeadersIfNeeded(wsSlot).catch(() => { });
  // BH is now pushed via blockSubscribe — no HTTP fetch needed here
}

// ── WS feed factory ───────────────────────────────────────────────────────────
function startWsFeed(
  name: string,
  url: string,
  source: 'primary' | 'secondary',
  setConnected: (v: boolean) => void,
  incSlotFires: () => void,
  incZombies: () => void,
  reconnectInit: number
): void {
  let reconnectMs = reconnectInit;
  let feedFirstFire = false;

  function connect(): void {
    const ws = new WebSocket(url, { handshakeTimeout: 10_000 });
    let lastFire = 0;
    let pingTimer: NodeJS.Timeout;
    let watchdogTimer: NodeJS.Timeout;

    ws.on('open', () => {
      setConnected(true);
      reconnectMs = reconnectInit;
      feedFirstFire = false;
      ws.send(SLOT_SUB);
      log('INFO', `🟢 WS feed connected: ${name}`);

      pingTimer = setInterval(
        () => { if (ws.readyState === WebSocket.OPEN) ws.ping(); },
        WS_PING_INTERVAL
      );
      watchdogTimer = setInterval(() => {
        if (!feedFirstFire) return;
        const silentMs = Date.now() - lastFire;
        if (silentMs > WS_ZOMBIE_MS && ws.readyState === WebSocket.OPEN) {
          incZombies();
          log('WARN', `🔁 ${name} WS zombie — terminating`, { silentMs });
          clearInterval(pingTimer);
          clearInterval(watchdogTimer);
          ws.terminate();
        }
      }, WS_WATCHDOG_INTERVAL);
    });

    ws.on('message', (raw: Buffer) => {
      try {
        const msg = JSON.parse(raw.toString()) as any;
        if (msg.method !== 'slotNotification') return;
        const wsSlot = msg.params?.result?.slot as number;
        if (!wsSlot) return;
        lastFire = Date.now();
        feedFirstFire = true;
        incSlotFires();
        handleSlotNotification(wsSlot, source);
      } catch { }
    });

    ws.on('pong', () => { });
    ws.on('close', (code) => {
      clearInterval(pingTimer);
      clearInterval(watchdogTimer);
      setConnected(false);
      log('WARN', `🔴 ${name} WS closed — reconnecting`, {
        code,
        reconnectIn: `${reconnectMs}ms`,
      });
      setTimeout(connect, reconnectMs);
      reconnectMs = Math.min(reconnectMs * 2, WS_RECONNECT_CAP);
    });
    ws.on('error', (e: any) =>
      log('WARN', `⚠️ ${name} WS error`, { err: errStr(e) })
    );
  }
  connect();
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────
function jsonRes(res: http.ServerResponse, status: number, data: object): void {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(body),
  });
  res.end(body);
}

function readBody(req: http.IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const cl = parseInt(req.headers['content-length'] ?? '0', 10);
    if (cl > 0) {
      const buf = Buffer.allocUnsafe(cl); let off = 0;
      req.on('data', (d: Buffer) => { d.copy(buf, off); off += d.length; });
      req.on('end', () => resolve(buf));
      req.on('error', reject);
    } else {
      const c: Buffer[] = [];
      req.on('data', (d: Buffer) => c.push(d));
      req.on('end', () => resolve(c.length === 1 ? c[0] : Buffer.concat(c)));
      req.on('error', reject);
    }
  });
}

function extractStr(buf: Buffer, key: string): string | null {
  const marker = Buffer.from(`"${key}":`);
  const i = buf.indexOf(marker);
  if (i === -1) return null;
  let j = i + marker.length;
  while (j < buf.length && (buf[j] === 0x20 || buf[j] === 0x09)) j++;
  if (buf[j] !== 0x22) return null;
  j++;
  const end = buf.indexOf(0x22, j);
  return end === -1 ? null : buf.slice(j, end).toString('ascii');
}

function extractNum(buf: Buffer, key: string): number {
  const m = buf.toString('ascii').match(new RegExp(`"${key}"\\s*:\\s*(\\d+)`));
  return m ? parseInt(m[1], 10) : 0;
}

// ── HTTP + local WS server ────────────────────────────────────────────────────
const server = http.createServer(async (req, res) => {
  const url = req.url ?? '/';
  const m = req.method ?? 'GET';

  // ── GET /status ────────────────────────────────────────────────────────────
  if (m === 'GET' && url === '/status') {
    const uptimeS = process.uptime();
    const fetchRate = uptimeS > 0 ? metrics.wsBhFetchAttempts / uptimeS : 0;
    const ts = tpu.stats();
    const memMB = (process.memoryUsage().heapUsed / 1024 / 1024).toFixed(1);
    return jsonRes(res, 200, {
      ok: true,
      version: 'v30-no-quicknode',
      uptime_s: uptimeS.toFixed(0),
      heapMB: memMB,
      submission: '2-way parallel RPC (Helius+Chainstack) + UDP TPU',
      blockhash: {
        hash: bh.hash.slice(0, 12) + '...',
        slot: bh.slot,
        age_ms: Date.now() - bh.fetchedAt,
      },
      tpu: {
        ...ts,
        udpProbeOk: metrics.udpProbeOk,
      },
      blast: {
        active: activeBlasts.size,
        totalFires: metrics.totalBlastFires,
        intervalMs: BLAST_INTERVAL_MS,
        maxSlots: BLAST_MAX_SLOTS,
        staged: stagedTx.size,
      },
      ws: {
        primary: {
          connected: metrics.wsPrimaryConnected ? '🟢' : '🔴',
          slotFires: metrics.wsPrimarySlotFires,
          zombies: metrics.wsPrimaryZombies,
          provider: 'Helius',
        },
        secondary: {
          connected: metrics.wsSecondaryConnected ? '🟢' : '🔴',
          slotFires: metrics.wsSecondarySlotFires,
          zombies: metrics.wsSecondaryZombies,
          provider: 'Chainstack',
        },
        lastSlotSource,
        msSinceLastSlot: lastWsSlotFireAt ? Date.now() - lastWsSlotFireAt : null,
        bhFetchAttempts: metrics.wsBhFetchAttempts,
        bhUpdates: metrics.wsBhUpdates,
        bhErrors: metrics.wsBhErrors,
        bhHitRate: metrics.wsBhFetchAttempts > 0
          ? ((metrics.wsBhUpdates / metrics.wsBhFetchAttempts) * 100).toFixed(1) + '%'
          : 'n/a',
        providerHits: metrics.bhProviderHits,
        zombieThresholdMs: WS_ZOMBIE_MS,
        localSubscribers: localWsClients.size,
      },
      rpcSend: {
        fired: metrics.rpcSendFired,
        errors: metrics.rpcSendErrors,
        hits: metrics.rpcSendHits,
        inflight: metrics.rpcInflight,
        maxInflight: MAX_INFLIGHT_RPC,
        providerHealth: rpcSendProviders.map(p => ({
          name: p.name,
          healthy: p.health.isHealthy(),
        })),
      },
      hftTiming: {
        avgBhFetchMs: metrics.avgBhFetchMs.toFixed(3),
        minBhFetchMs: metrics.minBhFetchMs === Infinity ? null : metrics.minBhFetchMs.toFixed(3),
        maxBhFetchMs: metrics.maxBhFetchMs.toFixed(3),
        avgWsSlotToSendMs: metrics.avgWsSlotToSendMs.toFixed(3),
      },
      rateBudget: {
        bhFetchPerSec: fetchRate.toFixed(2),
        bhPerProviderDay: Math.round(fetchRate * 86_400),
        rpcSendFiredTotal: metrics.rpcSendFired,
        safeForFreeRpc: fetchRate * 86_400 < 80_000,
      },
      perf: {
        totalSends: metrics.totalSends,
        totalBlastFires: metrics.totalBlastFires,
        failures: metrics.failures,
        tpuZeroReach: metrics.tpuZeroReach,
        avgTpuReached: metrics.avgTpuReached.toFixed(2),
        avgSendMs: metrics.avgSendMs.toFixed(3),
        p50SendMs: metrics.p50SendMs.toFixed(3),
        p95SendMs: metrics.p95SendMs.toFixed(3),
        p99SendMs: metrics.p99SendMs.toFixed(3),
        minSendMs: metrics.minSendMs === Infinity ? null : metrics.minSendMs.toFixed(3),
      },
    });
  }

  // ── GET /blockhash ─────────────────────────────────────────────────────────
  if (m === 'GET' && url === '/blockhash') {
    const age = Date.now() - bh.fetchedAt;
    if (age > BH_STALE_MS) return jsonRes(res, 503, { error: 'Blockhash stale', age_ms: age });
    if (age > BH_WARN_MS && bh.slot !== lastBhWarnSlot) {
      lastBhWarnSlot = bh.slot;
      log('WARN', 'BH aged past 1 slot', { age_ms: age, slot: bh.slot });
    }
    return jsonRes(res, 200, {
      blockhash: bh.hash,
      lastValidBlockHeight: bh.lastValidBlockHeight,
      slot: bh.slot,
      currentSlot: tpu.currentSlot || lastKnownSlot,
      age_ms: age,
    });
  }

  // ── POST /prestage ─────────────────────────────────────────────────────────
  if (m === 'POST' && url === '/prestage') {
    try {
      const buf = await readBody(req);
      const b64 = extractStr(buf, 'base64Tx');
      const sig = extractStr(buf, 'sig');
      if (!b64 || !sig) return jsonRes(res, 400, { ok: false, error: 'Missing base64Tx or sig' });
      const bytes = Buffer.from(b64, 'base64');
      if (bytes.length > 1232) return jsonRes(res, 400, { ok: false, error: 'TX too large' });
      stagedTx.set(sig, { b64, bytes, stagedAt: Date.now() });
      log('DEBUG', '📦 TX pre-staged', { sig: sig.slice(0, 12), bytes: bytes.length });
      return jsonRes(res, 200, { ok: true, staged: true, sig });
    } catch (e: any) {
      return jsonRes(res, 500, { ok: false, error: errStr(e) });
    }
  }

  // ── POST /send ─────────────────────────────────────────────────────────────
  if (m === 'POST' && url === '/send') {
    const reqReceivedAt = Date.now();
    const reqHrt = hrtMs();
    try {
      const buf = await readBody(req);
      const b64 = extractStr(buf, 'base64Tx');
      const sig = extractStr(buf, 'sig');
      if (!b64 || !sig) return jsonRes(res, 400, { ok: false, error: 'Missing base64Tx or sig' });

      const rawTxBytes = Buffer.from(b64, 'base64');
      if (rawTxBytes.length > 1232)
        return jsonRes(res, 400, { ok: false, error: `TX too large: ${rawTxBytes.length}B` });

      const clientSlot = extractNum(buf, 'clientSlot');
      const slotBehind = clientSlot > 0 ? Math.max(0, bh.slot - clientSlot) : 0;
      if (slotBehind > 0) metrics.staleSlots++;

      const bhAge = Date.now() - bh.fetchedAt;
      if (bhAge > metrics.maxBhAge) metrics.maxBhAge = bhAge;
      const useSlot = tpu.currentSlot || lastKnownSlot;

      const wsSlotToReqMs = lastWsSlotReceivedAt > 0
        ? reqReceivedAt - lastWsSlotReceivedAt : -1;

      const udpStartHrt = hrtMs();
      const tpuReached = await tpu.send(rawTxBytes, useSlot);
      const udpMs = hrtMs() - udpStartHrt;
      const totalSendMs = hrtMs() - reqHrt;

      rpcSendParallel(b64, sig.slice(0, 12));

      const wsSlotToSendMs = lastWsSlotReceivedAt > 0
        ? Date.now() - lastWsSlotReceivedAt : -1;
      if (wsSlotToSendMs > 0) recordWsToSend(wsSlotToSendMs);
      if (tpuReached === 0 && metrics.udpProbeOk) metrics.failures++;
      recordSend(totalSendMs, tpuReached);

      log('INFO', '⚡ /send', {
        sig: sig.slice(0, 12),
        udpMs: udpMs.toFixed(3),
        totalSendMs: totalSendMs.toFixed(3),
        tpuReached,
        slot: useSlot,
        bhAge_ms: bhAge,
        slotBehind,
        slotSource: lastSlotSource,
        wsSlotToReqMs: wsSlotToReqMs >= 0 ? wsSlotToReqMs.toFixed(3) : 'n/a',
        wsSlotToSendMs: wsSlotToSendMs >= 0 ? wsSlotToSendMs.toFixed(3) : 'n/a',
        avgBhFetchMs: metrics.avgBhFetchMs.toFixed(3),
        rpcParallelFired: true,
      });

      const respBody = JSON.stringify({
        ok: true, sig,
        udpMs: parseFloat(udpMs.toFixed(3)),
        totalSendMs: parseFloat(totalSendMs.toFixed(3)),
        tpuReached,
        slot: useSlot,
        bhAge_ms: bhAge,
        slotBehind,
        wsSlotToSendMs: wsSlotToSendMs >= 0 ? parseFloat(wsSlotToSendMs.toFixed(3)) : null,
      });
      res.writeHead(200, {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(respBody),
      });
      return res.end(respBody);
    } catch (e: any) {
      log('ERROR', '/send failed', { err: errStr(e) });
      return jsonRes(res, 500, { ok: false, error: errStr(e) });
    }
  }

  // ── POST /blast ────────────────────────────────────────────────────────────
  if (m === 'POST' && url === '/blast') {
    const blastReqAt = Date.now();
    try {
      const buf = await readBody(req);
      const sig = extractStr(buf, 'sig');
      if (!sig) return jsonRes(res, 400, { ok: false, error: 'Missing sig' });

      let b64: string;
      let rawTx: Buffer;

      const staged = stagedTx.get(sig);
      if (staged) {
        b64 = staged.b64;
        rawTx = staged.bytes;
        stagedTx.delete(sig);
        log('DEBUG', '📦 Blast using pre-staged TX', { sig: sig.slice(0, 12) });
      } else {
        const inlineB64 = extractStr(buf, 'base64Tx');
        if (!inlineB64) return jsonRes(res, 400, { ok: false, error: 'Missing base64Tx or prestaged sig' });
        b64 = inlineB64;
        rawTx = Buffer.from(b64, 'base64');
      }

      if (rawTx.length > 1232)
        return jsonRes(res, 400, { ok: false, error: 'TX too large' });

      if (activeBlasts.has(sig)) {
        clearInterval(activeBlasts.get(sig)!.interval);
        activeBlasts.delete(sig);
      }

      // const useSlot = tpu.currentSlot || lastKnownSlot;
      // const wsSlotReceivedAt = lastWsSlotReceivedAt;

      const useSlot = tpu.currentSlot || lastKnownSlot;
      const wsSlotReceivedAt = lastWsSlotReceivedAt;

      // ✅ ADD: Reject if BH is dangerously stale (>2 slots behind current)
      const bhSlotAge = useSlot - bh.slot;
      if (bhSlotAge > 2) {
        log('WARN', 'Blast rejected — BH too stale', { bhSlotAge, bhSlot: bh.slot, useSlot });
        return jsonRes(res, 503, { ok: false, error: 'BH too stale', bhSlotAge });
      }

      const entry: BlastEntry = {
        rawTx, b64,
        interval: null as any,
        count: 1,
        reached: 0,
        startSlot: useSlot,
        startedAt: blastReqAt,
        wsSlotReceivedAt,
      };

      // First fire: UDP + parallel RPC simultaneously
      const firstFireHrt = hrtMs();
      tpu.send(rawTx, useSlot, true).then(r => {
        const firstUdpMs = hrtMs() - firstFireHrt;
        recordSend(firstUdpMs, r);
        metrics.totalBlastFires++;
        entry.reached += r;
        log('DEBUG', '⚡ Blast first fire', {
          sig: sig.slice(0, 12),
          firstUdpMs: firstUdpMs.toFixed(3),
          tpuReached: r,
          wsToBlastMs: (blastReqAt - wsSlotReceivedAt).toFixed(3),
        });
      }).catch(() => { });
      rpcSendParallel(b64, sig.slice(0, 12));

      entry.interval = setInterval(() => {
        const e = activeBlasts.get(sig);
        if (!e) return;

        const curSlot = tpu.currentSlot || lastKnownSlot;
        const slotAge = curSlot - e.startSlot;

        if (slotAge > BLAST_MAX_SLOTS) {
          clearInterval(e.interval);
          activeBlasts.delete(sig);
          log('INFO', '⏱ Blast expired', {
            sig: sig.slice(0, 12),
            sends: e.count,
            slots: slotAge,
          });
          return;
        }

        const fireHrt = hrtMs();
        tpu.send(e.rawTx, curSlot, true).then(r => { // ✅ was false — now includes 
          const fireMs = hrtMs() - fireHrt;
          e.reached += r;
          recordSend(fireMs, r);
          metrics.totalBlastFires++;
        }).catch(() => { });

        rpcSendParallel(e.b64, sig.slice(0, 12));
        e.count++;
      }, BLAST_INTERVAL_MS);

      activeBlasts.set(sig, entry);

      const wsToBlastMs = wsSlotReceivedAt > 0 ? blastReqAt - wsSlotReceivedAt : -1;
      log('INFO', '🔄 Blast started', {
        sig: sig.slice(0, 12),
        slot: useSlot,
        slotSource: lastSlotSource,
        wsToBlastMs: wsToBlastMs >= 0 ? wsToBlastMs.toFixed(3) : 'n/a',
        bhAge_ms: Date.now() - bh.fetchedAt,
        usedPrestage: !!staged,
      });

      return jsonRes(res, 200, {
        ok: true, sig, blasting: true,
        slot: useSlot,
        intervalMs: BLAST_INTERVAL_MS,
        maxSlots: BLAST_MAX_SLOTS,
        wsToBlastMs: wsToBlastMs >= 0 ? parseFloat(wsToBlastMs.toFixed(3)) : null,
        usedPrestage: !!staged,
      });
    } catch (e: any) {
      log('ERROR', '/blast failed', { err: errStr(e) });
      return jsonRes(res, 500, { ok: false, error: errStr(e) });
    }
  }

  // ── DELETE /blast/:sig ─────────────────────────────────────────────────────
  if (m === 'DELETE' && url.startsWith('/blast/')) {
    const sig = decodeURIComponent(url.slice(7));
    if (!sig) return jsonRes(res, 400, { ok: false, error: 'Missing sig' });
    if (activeBlasts.has(sig)) {
      const entry = activeBlasts.get(sig)!;
      clearInterval(entry.interval);
      activeBlasts.delete(sig);
      const elapsedMs = Date.now() - entry.startedAt;
      const e2eMs = entry.wsSlotReceivedAt > 0
        ? Date.now() - entry.wsSlotReceivedAt : -1;
      log('INFO', '✅ Blast stopped', {
        sig: sig.slice(0, 12),
        sends: entry.count,
        reached: entry.reached,
        elapsedMs,
        e2eMs: e2eMs >= 0 ? e2eMs : 'n/a',
      });
      return jsonRes(res, 200, {
        ok: true, sig,
        totalSends: entry.count,
        totalReached: entry.reached,
        elapsedMs,
      });
    }
    return jsonRes(res, 404, { ok: false, error: 'No active blast for this sig' });
  }

  // ── GET /blast/status ──────────────────────────────────────────────────────
  if (m === 'GET' && url === '/blast/status') {
    const blasts: any[] = [];
    activeBlasts.forEach((v, k) => blasts.push({
      sig: k.slice(0, 20) + '...',
      sends: v.count,
      reached: v.reached,
      startSlot: v.startSlot,
      slotAge: (tpu.currentSlot || lastKnownSlot) - v.startSlot,
      elapsedMs: Date.now() - v.startedAt,
    }));
    return jsonRes(res, 200, { ok: true, active: blasts.length, blasts });
  }

  jsonRes(res, 404, { error: 'Not found' });
});

// ── Local WS push server ──────────────────────────────────────────────────────
const wssLocal = new WebSocketServer({ server });
wssLocal.on('connection', (ws) => {
  localWsClients.add(ws);
  log('DEBUG', '🔌 Local WS client connected', { total: localWsClients.size });
  if (bh.hash) {
    try {
      ws.send(JSON.stringify({
        type: 'bh',
        blockhash: bh.hash,
        lastValidBlockHeight: bh.lastValidBlockHeight,
        slot: bh.slot,
        currentSlot: tpu.currentSlot || lastKnownSlot,
        age_ms: Date.now() - bh.fetchedAt,
        bhFetchMs: null,
      }));
    } catch { }
  }
  ws.on('close', () => {
    localWsClients.delete(ws);
    log('DEBUG', '🔌 Local WS client disconnected', { total: localWsClients.size });
  });
  ws.on('error', () => { localWsClients.delete(ws); });
});

server.on('connection', s => {
  s.setNoDelay(true);
  s.setKeepAlive(true, 0);
});

// ── Startup ───────────────────────────────────────────────────────────────────
async function start(): Promise<void> {
  log('INFO', 'Starting sender-server v30-no-quicknode...');

  // Warm up RPC send clients — pre-establish TCP connections
  await Promise.all(
    rpcSendProviders.map(p =>
      p.client.request({
        method: 'POST', path: p.path,
        headers: { 'content-type': 'application/json', 'content-length': PING_LEN },
        body: PING_BODY,
      }).then(({ body }) => drainDiscard(body)).catch(() => { })
    )
  );

  // Prime BH once via HTTP — gives valid BH during the ~2s blockSubscribe warmup window.
  const BH_PRIME_BODY = '{"jsonrpc":"2.0","id":"bh-prime","method":"getLatestBlockhash","params":[{"commitment":"confirmed"}]}';
  const BH_PRIME_LEN = String(Buffer.byteLength(BH_PRIME_BODY));
  for (const p of rpcSendProviders) {
    try {
      const { body, statusCode } = await p.client.request({
        method: 'POST', path: p.path,
        headers: { 'content-type': 'application/json', 'content-length': BH_PRIME_LEN },
        body: BH_PRIME_BODY,
      });
      const j = JSON.parse(await drainStr(body)) as any;
      if (statusCode !== 200 || j.error || !j.result?.value?.blockhash) continue;
      const now = Date.now();
      bh = {
        hash: j.result.value.blockhash,
        lastValidBlockHeight: j.result.value.lastValidBlockHeight,
        slot: j.result.context.slot,
        fetchedAt: now,
      };
      lastKnownSlot = bh.slot;
      log('INFO', `🔑 BH primed via HTTP (one-time startup)`, {
        slot: bh.slot, provider: p.name, hash: bh.hash.slice(0, 12),
      });
      break;
    } catch (e: any) {
      log('WARN', `BH startup prime failed on ${p.name}`, { err: errStr(e) });
    }
  }

  // Start blockSubscribe BH feed — Chainstack only
  startBlockSubscribeFeed('chainstack', WS_BH_PRIMARY, true, 500);
  log('INFO', `📡 blockSubscribe BH feed started (chainstack only) — HTTP BH polling eliminated`);

  log('INFO', `Loading validator TPU addresses...`);
  await tpu.warmup();

  const ts = tpu.stats();
  log('INFO', '⚡ TPU loaded', {
    total: ts.nodeMapSize,
    withTpu: ts.nodeWithTpu,
    leaders: ts.leaderQueueSize,
    slot: ts.currentSlot,
    tpuCoverage: `${((ts.nodeWithTpu / ts.nodeMapSize) * 100).toFixed(1)}%`,
  });

  const probe = await tpu.probeUdp();
  metrics.udpProbeOk = probe.ok;
  if (probe.ok) log('INFO', '✅ UDP probe OK — UDP is primary path');
  else log('WARN', '⚠️ UDP probe FAILED — RPC parallel send is primary path', { err: probe.err });

  tpu.startBackgroundRefresh();
  log('INFO', '🔄 TPU background refresh running (nodes:28s | leaders: WS slot-driven)');

  // Start 2 WS slot feeds
  startWsFeed(
    'Helius(primary)', WS_PRIMARY, 'primary',
    v => { metrics.wsPrimaryConnected = v; },
    () => { metrics.wsPrimarySlotFires++; },
    () => { metrics.wsPrimaryZombies++; },
    500
  );
  startWsFeed(
    'Chainstack(secondary)', WS_SECONDARY, 'secondary',
    v => { metrics.wsSecondaryConnected = v; },
    () => { metrics.wsSecondarySlotFires++; },
    () => { metrics.wsSecondaryZombies++; },
    1_000
  );

  server.listen(PORT, '127.0.0.1', () => {
    log('INFO', 'Sender server v30-no-quicknode ready', {
      port: PORT,
      udpProbe: metrics.udpProbeOk ? 'OK' : 'FAILED',
      validators: ts.nodeMapSize,
      withTpu: ts.nodeWithTpu,
      fanout: 32,
      blast: `${BLAST_INTERVAL_MS}ms interval, ${BLAST_MAX_SLOTS} slot max`,
      zombieMs: WS_ZOMBIE_MS,
      wsFeed: 'Helius(primary) + Chainstack(secondary)',
      bhFeed: 'blockSubscribe: Chainstack only — HTTP polling eliminated',
      rpcSend: 'Helius + Chainstack parallel, token-bucket rate-limited',
      maxInflight: MAX_INFLIGHT_RPC,
      localWsPush: `ws://127.0.0.1:${PORT}`,
    });

    console.log(`\n🚀 Server        → http://127.0.0.1:${PORT}`);
    console.log(`⚡ TPU           : ${ts.nodeMapSize} validators | ${ts.nodeWithTpu} with TPU | fanout: 32`);
    console.log(`${metrics.udpProbeOk ? '✅ UDP OK' : '⚠️  RPC primary'}  |  blast: every ${BLAST_INTERVAL_MS}ms`);
    console.log(`📡 WS feeds     : Helius(primary) + Chainstack(secondary)`);
    console.log(`📡 BH feed      : blockSubscribe via Chainstack only`);
    console.log(`📤 RPC parallel : Helius + Chainstack (token-bucket limited, max ${MAX_INFLIGHT_RPC} inflight)`);
    console.log(`📦 Prestage     : POST /prestage → POST /blast (wsToBlastMs <5ms)`);
    console.log(`🔌 Local WS     : ws://127.0.0.1:${PORT}\n`);
  });
}

// ── Graceful shutdown ─────────────────────────────────────────────────────────
process.on('SIGINT', () => {
  log('INFO', 'Shutting down...');
  activeBlasts.forEach(v => clearInterval(v.interval));
  for (const ws of Array.from(localWsClients)) { try { ws.close(); } catch { } }
  wssLocal.close();
  server.close();
  rpcSendProviders.forEach(p => p.client.destroy());
  tpu.destroy();
  process.exit(0);
});

start().catch(e => {
  log('ERROR', 'Startup failed', { err: errStr(e) });
  process.exit(1);
});








// // backend/tpu-sender/sender-server.ts — v29-blocksubscribe-bh
// // npx ts-node --transpile-only backend/tpu-sender/sender-server.ts
// // Changes from v28-parallel-rpc-hft:
// //   1. Replaced bhClients HTTP pool (getLatestBlockhash polling) with blockSubscribe WS feeds
// //   2. Chainstack = primary BH feed, QuickNode = fallback (Helius does NOT support blockSubscribe)
// //   3. Removed MIN_BH_FETCH_INTERVAL_MS, SLOT_REFRESH_MUTEX_MS — not needed with WS push
// //   4. Removed refreshOnSlot() and primeBhOnStartup() — replaced by startBlockSubscribeFeed()
// //   5. handleSlotNotification() no longer triggers HTTP BH fetch — BH arrives via WS push
// //   6. Zero HTTP BH calls, zero polling, zero mutex needed

// import * as http from 'http';
// import WebSocket = require('ws');
// const { WebSocketServer } = WebSocket;
// import { Client } from 'undici';
// import { TpuClient } from './tpu-client';

// // ── Config ────────────────────────────────────────────────────────────────────
// const PORT = 7777;
// const HELIUS_API_KEY = 'c40730de-40d9-4570-84be-782ba735ed36';
// const CHAINSTACK_KEY = 'dcfd9473a9d476b27f5a2aeb40cd6c3b';
// const QUICKNODE_TOKEN = '45bcb7908a532249ea28d01ab64fae21ea391149';

// // HTTP RPC endpoints — used for sendTransaction parallel send
// const HELIUS_HOST = 'https://mainnet.helius-rpc.com';
// const HELIUS_RPC_PATH = `/?api-key=${HELIUS_API_KEY}`;
// const CHAINSTACK_HOST = 'https://solana-mainnet.core.chainstack.com';
// const CHAINSTACK_RPC_PATH = `/${CHAINSTACK_KEY}`;
// const QUICKNODE_HOST = 'https://holy-quiet-market.solana-mainnet.quiknode.pro';
// const QUICKNODE_RPC_PATH = `/${QUICKNODE_TOKEN}/`;

// // WS slot feeds — 3 providers, all run in parallel, deduplicated
// const WS_PRIMARY = `wss://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}`;
// const WS_SECONDARY = `wss://solana-mainnet.core.chainstack.com/${CHAINSTACK_KEY}`;
// const WS_TERTIARY = `wss://holy-quiet-market.solana-mainnet.quiknode.pro/${QUICKNODE_TOKEN}/`;

// // blockSubscribe WS feeds — Chainstack(primary) + QuickNode(fallback)
// // Helius does NOT support blockSubscribe (confirmed: "Method not found")
// const WS_BH_PRIMARY = WS_SECONDARY; // Chainstack
// const WS_BH_SECONDARY = WS_TERTIARY;  // QuickNode

// // Timing constants
// // MIN_BH_FETCH_INTERVAL_MS removed — blockSubscribe WS pushes BH directly, no polling needed
// // SLOT_REFRESH_MUTEX_MS removed — no concurrent HTTP BH fetches possible via WS push
// const BH_STALE_MS = 4_000;
// const BH_WARN_MS = 490;
// const BH_KEEPALIVE_MS = 30_000;  // keepalive for RPC send clients only (not BH)
// const METRICS_WINDOW = 1_000;
// const WS_PING_INTERVAL = 20_000;
// const WS_RECONNECT_CAP = 15_000;
// const WS_ZOMBIE_MS = 20_000;
// const WS_WATCHDOG_INTERVAL = 1_000;
// const BLAST_INTERVAL_MS = 200;
// const BLAST_MAX_SLOTS = 150;
// const BH_FRESH_SLOTS = 1;

// // RPC send config
// const MAX_INFLIGHT_RPC = 32;   // CPU/RAM guard — max concurrent sends across all providers
// const PROVIDER_ERROR_THRESHOLD = 5;    // skip provider after N consecutive errors
// const PROVIDER_RECOVER_MS = 10_000; // re-enable after this period

// // ── Helpers ───────────────────────────────────────────────────────────────────
// function errStr(e: any): string {
//   return e?.message || e?.code || e?.cause?.message || String(e) || 'unknown';
// }
// function hrtMs(): number { return Number(process.hrtime.bigint()) / 1_000_000; }
// function log(level: string, msg: string, data?: object): void {
//   process.nextTick(() =>
//     process.stdout.write(
//       JSON.stringify({ ts: new Date().toISOString(), level, msg, ...data }) + '\n'
//     )
//   );
// }

// // ── Token bucket rate limiter ─────────────────────────────────────────────────
// // Prevents hitting provider rate limits.
// // Each provider gets its own bucket. Default: 50 req/s (well under free-tier limits).
// class TokenBucket {
//   private tokens: number;
//   private lastRefill: number;
//   constructor(
//     private readonly ratePerSec: number,
//     private readonly capacity: number
//   ) {
//     this.tokens = capacity;
//     this.lastRefill = Date.now();
//   }
//   tryConsume(): boolean {
//     const now = Date.now();
//     const elapsed = (now - this.lastRefill) / 1_000;
//     this.tokens = Math.min(this.capacity, this.tokens + elapsed * this.ratePerSec);
//     this.lastRefill = now;
//     if (this.tokens >= 1) { this.tokens -= 1; return true; }
//     return false;
//   }
// }

// // ── Provider health tracker ───────────────────────────────────────────────────
// // Auto-skips a provider after PROVIDER_ERROR_THRESHOLD consecutive errors.
// // Re-enables automatically after PROVIDER_RECOVER_MS.
// class ProviderHealth {
//   private consecutiveErrors = 0;
//   private disabledAt = 0;
//   constructor(public readonly name: string) { }
//   isHealthy(): boolean {
//     if (this.disabledAt === 0) return true;
//     if (Date.now() - this.disabledAt > PROVIDER_RECOVER_MS) {
//       this.consecutiveErrors = 0;
//       this.disabledAt = 0;
//       return true;
//     }
//     return false;
//   }
//   recordSuccess(): void { this.consecutiveErrors = 0; this.disabledAt = 0; }
//   recordError(): void {
//     this.consecutiveErrors++;
//     if (this.consecutiveErrors >= PROVIDER_ERROR_THRESHOLD && this.disabledAt === 0) {
//       this.disabledAt = Date.now();
//       log('WARN', `⚠️ Provider disabled after ${this.consecutiveErrors} errors`, {
//         provider: this.name,
//         recoverIn: `${PROVIDER_RECOVER_MS}ms`,
//       });
//     }
//   }
// }

// // ── Metrics ───────────────────────────────────────────────────────────────────
// const metrics = {
//   totalSends: 0, totalBlastFires: 0, failures: 0,
//   tpuSends: 0, tpuZeroReach: 0,
//   avgTpuReached: 0,
//   minSendMs: Infinity, avgSendMs: 0, p50SendMs: 0, p95SendMs: 0, p99SendMs: 0,
//   sendLatencies: [] as number[],
//   staleSlots: 0, maxBhAge: 0,
//   startedAt: new Date().toISOString(),
//   // WS stats per feed
//   wsPrimaryConnected: false, wsPrimarySlotFires: 0, wsPrimaryZombies: 0,
//   wsSecondaryConnected: false, wsSecondarySlotFires: 0, wsSecondaryZombies: 0,
//   wsTertiaryConnected: false, wsTertiarySlotFires: 0, wsTertiaryZombies: 0,
//   // BH fetch
//   wsBhUpdates: 0, wsBhFetchAttempts: 0, wsBhErrors: 0, wsBhSkipped: 0,
//   // HFT timing
//   avgBhFetchMs: 0, minBhFetchMs: Infinity, maxBhFetchMs: 0,
//   avgWsSlotToSendMs: 0,
//   bhFetchLatencies: [] as number[],
//   wsSlotToSendLatencies: [] as number[],
//   bhProviderHits: { chainstack: 0, quicknode: 0 } as Record<string, number>,
//   udpProbeOk: false,
//   // Parallel RPC send stats
//   rpcSendFired: 0, rpcSendErrors: 0,
//   rpcSendHits: { helius: 0, chainstack: 0, quicknode: 0 } as Record<string, number>,
//   rpcInflight: 0,   // live counter — never exceeds MAX_INFLIGHT_RPC
// };

// let lastSlotSource: 'primary' | 'secondary' | 'tertiary' | 'none' = 'none';

// function recordSend(ms: number, tpuReached: number): void {
//   metrics.totalSends++;
//   metrics.tpuSends += tpuReached;
//   if (tpuReached === 0) metrics.tpuZeroReach++;
//   metrics.sendLatencies.push(ms);
//   if (metrics.sendLatencies.length > METRICS_WINDOW) metrics.sendLatencies.shift();
//   const s = [...metrics.sendLatencies].sort((a, b) => a - b);
//   const len = s.length;
//   metrics.avgSendMs = s.reduce((a, b) => a + b, 0) / len;
//   metrics.p50SendMs = s[Math.floor(len * 0.50)] ?? ms;
//   metrics.p95SendMs = s[Math.floor(len * 0.95)] ?? ms;
//   metrics.p99SendMs = s[Math.floor(len * 0.99)] ?? ms;
//   metrics.minSendMs = Math.min(metrics.minSendMs, ms);
//   metrics.avgTpuReached = metrics.tpuSends / metrics.totalSends;
// }
// function recordBhFetch(ms: number): void {
//   metrics.bhFetchLatencies.push(ms);
//   if (metrics.bhFetchLatencies.length > 500) metrics.bhFetchLatencies.shift();
//   metrics.avgBhFetchMs = metrics.bhFetchLatencies.reduce((a, b) => a + b, 0) / metrics.bhFetchLatencies.length;
//   metrics.minBhFetchMs = Math.min(metrics.minBhFetchMs, ms);
//   metrics.maxBhFetchMs = Math.max(metrics.maxBhFetchMs, ms);
// }
// function recordWsToSend(ms: number): void {
//   metrics.wsSlotToSendLatencies.push(ms);
//   if (metrics.wsSlotToSendLatencies.length > 500) metrics.wsSlotToSendLatencies.shift();
//   metrics.avgWsSlotToSendMs = metrics.wsSlotToSendLatencies.reduce((a, b) => a + b, 0) / metrics.wsSlotToSendLatencies.length;
// }

// // ── TPU client ────────────────────────────────────────────────────────────────
// const tpu = new TpuClient(
//   CHAINSTACK_HOST, CHAINSTACK_RPC_PATH,   // nodeClient (getClusterNodes)
//   HELIUS_HOST, HELIUS_RPC_PATH,       // rpcClient  (getSlotLeaders)
// );
// // ── Drain helpers ─────────────────────────────────────────────────────────────
// async function drainStr(body: any): Promise<string> {
//   const c: Buffer[] = [];
//   for await (const chunk of body) c.push(chunk as Buffer);
//   return c.length === 1 ? (c[0] as Buffer).toString() : Buffer.concat(c).toString();
// }
// function drainDiscard(body: any): void {
//   (async () => { try { for await (const _ of body) { } } catch { } })();
// }

// // ── Parallel RPC send pool ────────────────────────────────────────────────────
// // 3 persistent HTTP/1.1 clients, pipelined. Used to send TX via RPC in parallel
// // with every UDP blast tick. Fire-and-forget — never block the blast loop.
// interface RpcSendProvider {
//   name: string;
//   client: Client;
//   path: string;
//   bucket: TokenBucket;
//   health: ProviderHealth;
// }

// const rpcSendProviders: RpcSendProvider[] = [
//   {
//     name: 'helius',
//     client: new Client(HELIUS_HOST, {
//       pipelining: 4, keepAliveTimeout: 90_000, keepAliveMaxTimeout: 180_000,
//       bodyTimeout: 3_000, headersTimeout: 2_000,
//     }),
//     path: HELIUS_RPC_PATH,
//     bucket: new TokenBucket(40, 60),   // 40 req/s, burst 60 — well under staked limit
//     health: new ProviderHealth('helius'),
//   },
//   {
//     name: 'chainstack',
//     client: new Client(CHAINSTACK_HOST, {
//       pipelining: 4, keepAliveTimeout: 90_000, keepAliveMaxTimeout: 180_000,
//       bodyTimeout: 3_000, headersTimeout: 2_000,
//     }),
//     path: CHAINSTACK_RPC_PATH,
//     bucket: new TokenBucket(40, 60),
//     health: new ProviderHealth('chainstack'),
//   },
//   {
//     name: 'quicknode',
//     client: new Client(QUICKNODE_HOST, {
//       pipelining: 4, keepAliveTimeout: 90_000, keepAliveMaxTimeout: 180_000,
//       bodyTimeout: 3_000, headersTimeout: 2_000,
//     }),
//     path: QUICKNODE_RPC_PATH,
//     bucket: new TokenBucket(40, 60),
//     health: new ProviderHealth('quicknode'),
//   },
// ];

// // Shared JSON body builders for sendTransaction — pre-built prefix/suffix
// const TX_PFX = '{"jsonrpc":"2.0","id":"s","method":"sendTransaction","params":["';
// const TX_SFX = '",{"encoding":"base64","skipPreflight":true,"maxRetries":0,"preflightCommitment":"processed"}]}';

// // Fire-and-forget parallel RPC send to ALL healthy providers simultaneously.
// // Called on every blast tick alongside UDP. Never awaited, never blocks.
// // CPU/RAM guard: drops all sends if inflight count hits MAX_INFLIGHT_RPC.
// function rpcSendParallel(b64: string, sigShort: string): void {
//   if (metrics.rpcInflight >= MAX_INFLIGHT_RPC) return; // backpressure guard

//   const body = TX_PFX + b64 + TX_SFX;
//   const bodyBuf = Buffer.byteLength(body);
//   const lenStr = String(bodyBuf);

//   for (const p of rpcSendProviders) {
//     if (!p.health.isHealthy()) continue;  // skip degraded provider
//     if (!p.bucket.tryConsume()) continue;  // skip if rate limit exceeded

//     metrics.rpcInflight++;
//     metrics.rpcSendFired++;

//     p.client.request({
//       method: 'POST',
//       path: p.path,
//       headers: {
//         'content-type': 'application/json',
//         'content-length': lenStr,
//       },
//       body,
//     }).then(({ body: rb, statusCode }) => {
//       metrics.rpcInflight--;
//       drainDiscard(rb);
//       if (statusCode === 200 || statusCode === 429) {
//         // 429 = rate limited but delivered — still counts as a send attempt
//         p.health.recordSuccess();
//         metrics.rpcSendHits[p.name] = (metrics.rpcSendHits[p.name] ?? 0) + 1;
//       } else {
//         p.health.recordError();
//       }
//     }).catch(() => {
//       metrics.rpcInflight--;
//       metrics.rpcSendErrors++;
//       p.health.recordError();
//     });
//   }
// }

// // ── BH constants ──────────────────────────────────────────────────────────────
// const PING_BODY = '{"jsonrpc":"2.0","id":"p","method":"getSlot","params":[]}';
// const PING_LEN = String(Buffer.byteLength(PING_BODY));
// const SLOT_SUB = '{"jsonrpc":"2.0","id":"slot","method":"slotSubscribe","params":[]}';

// // ── Blockhash state ───────────────────────────────────────────────────────────
// let bh = { hash: '', lastValidBlockHeight: 0, slot: 0, fetchedAt: Date.now() };
// let lastKnownSlot = 0;
// let lastWsSlotFireAt = 0;
// let lastBhWarnSlot = 0;
// let lastWsSlotReceivedAt = 0;

// // ── Pre-staged TX map ─────────────────────────────────────────────────────────
// // /prestage stores TX here. /blast reads directly — zero wsToBlastMs.
// interface StagedEntry {
//   b64: string;
//   bytes: Buffer;
//   stagedAt: number;
// }
// const stagedTx = new Map<string, StagedEntry>();
// const STAGED_TTL_MS = 120_000; // auto-evict stale prestages after 2 min
// setInterval(() => {
//   const now = Date.now();
//   for (const [sig, e] of Array.from(stagedTx)) {
//     if (now - e.stagedAt > STAGED_TTL_MS) stagedTx.delete(sig);
//   }
// }, 30_000);

// // ── Active blasts ─────────────────────────────────────────────────────────────
// interface BlastEntry {
//   rawTx: Buffer;
//   b64: string;
//   interval: NodeJS.Timeout;
//   count: number;
//   reached: number;
//   startSlot: number;
//   startedAt: number;
//   wsSlotReceivedAt: number;
// }
// const activeBlasts = new Map<string, BlastEntry>();

// // ── Local WS push server ──────────────────────────────────────────────────────
// const localWsClients = new Set<WebSocket>();

// function pushBhToClients(bhFetchMs?: number): void {
//   if (localWsClients.size === 0) return;
//   const msg = JSON.stringify({
//     type: 'bh',
//     blockhash: bh.hash,
//     lastValidBlockHeight: bh.lastValidBlockHeight,
//     slot: bh.slot,
//     currentSlot: tpu.currentSlot || lastKnownSlot,
//     age_ms: Date.now() - bh.fetchedAt,
//     bhFetchMs: bhFetchMs !== undefined ? parseFloat(bhFetchMs.toFixed(3)) : null,
//   });
//   for (const ws of Array.from(localWsClients)) {
//     if (ws.readyState === WebSocket.OPEN) {
//       try { ws.send(msg); } catch { }
//     }
//   }
// }

// // ── blockSubscribe WS BH feed — replaces HTTP getLatestBlockhash polling ──────
// // Chainstack = primary, QuickNode = fallback. Helius does NOT support blockSubscribe.
// // BH is pushed directly via WS — zero HTTP calls, zero polling, zero mutex needed.
// // encoding:'json' required — 'base64' with transactionDetails:'none' causes
// // providers to silently drop blockNotification messages (zero fires observed)
// const BLOCK_SUB = JSON.stringify({
//   jsonrpc: '2.0', id: 'block-sub',
//   method: 'blockSubscribe',
//   params: ['all', {
//     commitment: 'confirmed',
//     encoding: 'json',
//     transactionDetails: 'none',
//     showRewards: false,
//     maxSupportedTransactionVersion: 0,
//   }],
// });

// // function startBlockSubscribeFeed(
// //   name: string,
// //   url: string,
// //   isPrimary: boolean,
// //   reconnectInit: number
// // ): void {
// //   let reconnectMs = reconnectInit;
// //   let confirmed = false;

// //   function connect(): void {
// //     const ws = new WebSocket(url, { handshakeTimeout: 10_000 });

// //     ws.on('open', () => {
// //       confirmed = false;
// //       reconnectMs = reconnectInit;
// //       ws.send(BLOCK_SUB);
// //       log('INFO', `🟢 blockSubscribe connected: ${name}`);
// //     });

// //     ws.on('message', (raw: Buffer) => {
// //       try {
// //         const msg = JSON.parse(raw.toString()) as any;

// //         // Subscription confirmation
// //         if (msg.id === 'block-sub' && msg.result !== undefined) {
// //           confirmed = true;
// //           log('INFO', `✅ blockSubscribe confirmed: ${name}`, { subId: msg.result });
// //           return;
// //         }

// //         if (msg.error) {
// //           log('WARN', `❌ blockSubscribe not supported on ${name}`, { err: msg.error });
// //           ws.close();
// //           return;
// //         }

// //         if (msg.method !== 'blockNotification') return;

// //         // With transactionDetails:'none' + encoding:'json', the notification shape is:
// //         // msg.params.result.value.block.blockhash
// //         // msg.params.result.value.slot   ← some providers put slot here
// //         // msg.params.result.context.slot ← other providers put slot here
// //         const value = msg.params?.result?.value;
// //         const block = value?.block;
// //         const slot = (value?.slot ?? msg.params?.result?.context?.slot) as number;

// //         if (!block?.blockhash || !slot) {
// //           // Debug log — helps identify exact shape on first fire
// //           log('DEBUG', `${name} blockNotification missing data`, {
// //             hasValue: !!value,
// //             hasBlock: !!block,
// //             hasHash: !!block?.blockhash,
// //             slot,
// //             resultKeys: msg.params?.result ? Object.keys(msg.params.result) : [],
// //             blockKeys: block ? Object.keys(block) : [],
// //           });
// //           return;
// //         }

// //         const now = Date.now();
// //         const newBh = {
// //           hash: block.blockhash as string,
// //           lastValidBlockHeight: (block.blockHeight as number ?? 0) + 150,
// //           slot,
// //           fetchedAt: now,
// //         };

// //         if (slot < bh.slot) return; // older block — skip

// //         bh = newBh;
// //         metrics.wsBhUpdates++;
// //         metrics.bhProviderHits[name] = (metrics.bhProviderHits[name] ?? 0) + 1;

// //         if (slot > lastKnownSlot) {
// //           lastKnownSlot = slot;
// //           tpu.currentSlot = slot;
// //           tpu.refreshLeadersIfNeeded(slot).catch(() => { });
// //         }

// //         // log('DEBUG', `📦 BH via blockSubscribe: ${name}`, {
// //         //   slot, hash: newBh.hash.slice(0, 12), lastValidBH: newBh.lastValidBlockHeight,
// //         // });

// //         pushBhToClients(0); // 0ms fetch time — arrived via WS push// 0ms fetch time — arrived via WS push
// //       } catch { }
// //     });

// //     ws.on('close', (code) => {
// //       log('WARN', `🔴 blockSubscribe closed: ${name}`, { code, reconnectIn: `${reconnectMs}ms` });
// //       setTimeout(connect, reconnectMs);
// //       reconnectMs = Math.min(reconnectMs * 2, WS_RECONNECT_CAP);
// //     });

// //     ws.on('error', (e: any) =>
// //       log('WARN', `⚠️ blockSubscribe error: ${name}`, { err: errStr(e) })
// //     );
// //   }

// //   connect();
// // }

// // ── Shared slot handler — deduplicates across all 3 WS feeds ─────────────────

// function startBlockSubscribeFeed(
//   name: string,
//   url: string,
//   isPrimary: boolean,
//   reconnectInit: number
// ): void {
//   let reconnectMs = reconnectInit;
//   let confirmed = false;
//   let ws: WebSocket | null = null;
//   let lastMsgAt = 0;
//   let pingTimer: NodeJS.Timeout | null = null;

//   function clearPing() {
//     if (pingTimer) {
//       clearInterval(pingTimer);
//       pingTimer = null;
//     }
//   }

//   function connect(): void {
//     ws = new WebSocket(url, { handshakeTimeout: 10_000 });

//     ws.on('open', () => {
//       confirmed = false;
//       reconnectMs = reconnectInit;
//       lastMsgAt = Date.now();
//       ws!.send(BLOCK_SUB);
//       log('INFO', `🟢 blockSubscribe connected: ${name}`);

//       // Start ping interval
//       clearPing();
//       pingTimer = setInterval(() => {
//         if (!ws || ws.readyState !== WebSocket.OPEN) return;
//         try {
//           ws.ping();
//         } catch {
//           /* ignore */
//         }
//       }, WS_PING_INTERVAL);
//     });

//     ws.on('message', (raw: Buffer) => {
//       lastMsgAt = Date.now();
//       try {
//         const msg = JSON.parse(raw.toString()) as any;

//         // Subscription confirmation
//         if (msg.id === 'block-sub' && msg.result !== undefined) {
//           confirmed = true;
//           log('INFO', `✅ blockSubscribe confirmed: ${name}`, {
//             subId: msg.result,
//           });
//           return;
//         }

//         if (msg.error) {
//           log('WARN', `❌ blockSubscribe not supported on ${name}`, {
//             err: msg.error,
//           });
//           ws!.close();
//           return;
//         }

//         if (msg.method !== 'blockNotification') return;

//         const value = msg.params?.result?.value;
//         const block = value?.block;
//         const slot = (value?.slot ?? msg.params?.result?.context?.slot) as number;
//         if (!block?.blockhash || !slot) {
//           log('DEBUG', `${name} blockNotification missing data`, {
//             hasValue: !!value,
//             hasBlock: !!block,
//             hasHash: !!block?.blockhash,
//             slot,
//             resultKeys: msg.params?.result ? Object.keys(msg.params.result) : [],
//             blockKeys: block ? Object.keys(block) : [],
//           });
//           return;
//         }

//         const now = Date.now();
//         const newBh = {
//           hash: block.blockhash as string,
//           lastValidBlockHeight: (block.blockHeight as number ?? 0) + 150,
//           slot,
//           fetchedAt: now,
//         };

//         if (slot < bh.slot) return; // older block — skip

//         bh = newBh;
//         metrics.wsBhUpdates++;
//         metrics.bhProviderHits[name] = (metrics.bhProviderHits[name] ?? 0) + 1;

//         if (slot > lastKnownSlot) {
//           lastKnownSlot = slot;
//           tpu.currentSlot = slot;
//           tpu.refreshLeadersIfNeeded(slot).catch(() => { });
//         }

//         // log('DEBUG', `📦 BH via blockSubscribe: ${name}`, {
//         //   slot, hash: newBh.hash.slice(0, 12), lastValidBH: newBh.lastValidBlockHeight,
//         // });

//         pushBhToClients(0); // 0ms fetch time — arrived via WS push
//       } catch {
//         /* ignore */
//       }
//     });

//     ws.on('error', (e: any) => {
//       log('WARN', `⚠️ blockSubscribe WS error on ${name}`, { err: errStr(e) });
//     });

//     ws.on('close', (code: number) => {
//       clearPing();
//       log('WARN', `🔴 blockSubscribe WS closed on ${name} — reconnecting`, {
//         code,
//         reconnectIn: `${reconnectMs}ms`,
//       });
//       setTimeout(connect, reconnectMs);
//       reconnectMs = Math.min(WS_RECONNECT_CAP, reconnectMs * 2);
//     });

//     const watchdog = setInterval(() => {
//       if (!ws || ws.readyState !== WebSocket.OPEN) return;
//       const silentMs = Date.now() - lastMsgAt;
//       if (silentMs > WS_ZOMBIE_MS) {
//         log('WARN', `🔁 blockSubscribe WS zombie on ${name} — terminating`, {
//           silentMs,
//         });
//         try {
//           ws.terminate();
//         } catch {
//           /* ignore */
//         }
//       }
//     }, WS_WATCHDOG_INTERVAL);

//     process.on('exit', () => clearInterval(watchdog));
//   }

//   connect();
// }

// function handleSlotNotification(
//   wsSlot: number,
//   source: 'primary' | 'secondary' | 'tertiary'
// ): void {
//   if (wsSlot <= lastKnownSlot) return;
//   lastKnownSlot = wsSlot;

//   const now = Date.now();
//   lastWsSlotFireAt = now;
//   lastWsSlotReceivedAt = now;
//   lastSlotSource = source;

//   tpu.currentSlot = wsSlot;
//   tpu.refreshLeadersIfNeeded(wsSlot).catch(() => { });
//   // BH is now pushed via blockSubscribe — no HTTP fetch needed here
// }

// // ── WS feed factory — builds a reconnecting, zombie-detecting WS slot feed ───
// function startWsFeed(
//   name: string,
//   url: string,
//   source: 'primary' | 'secondary' | 'tertiary',
//   setConnected: (v: boolean) => void,
//   incSlotFires: () => void,
//   incZombies: () => void,
//   reconnectInit: number
// ): void {
//   let reconnectMs = reconnectInit;
//   let feedFirstFire = false;

//   function connect(): void {
//     const ws = new WebSocket(url, { handshakeTimeout: 10_000 });
//     let lastFire = 0;
//     let pingTimer: NodeJS.Timeout;
//     let watchdogTimer: NodeJS.Timeout;

//     ws.on('open', () => {
//       setConnected(true);
//       reconnectMs = reconnectInit;
//       feedFirstFire = false;
//       ws.send(SLOT_SUB);
//       log('INFO', `🟢 WS feed connected: ${name}`);

//       pingTimer = setInterval(
//         () => { if (ws.readyState === WebSocket.OPEN) ws.ping(); },
//         WS_PING_INTERVAL
//       );
//       watchdogTimer = setInterval(() => {
//         if (!feedFirstFire) return;
//         const silentMs = Date.now() - lastFire;
//         if (silentMs > WS_ZOMBIE_MS && ws.readyState === WebSocket.OPEN) {
//           incZombies();
//           log('WARN', `🔁 ${name} WS zombie — terminating`, { silentMs });
//           clearInterval(pingTimer);
//           clearInterval(watchdogTimer);
//           ws.terminate();
//         }
//       }, WS_WATCHDOG_INTERVAL);
//     });

//     ws.on('message', (raw: Buffer) => {
//       try {
//         const msg = JSON.parse(raw.toString()) as any;
//         if (msg.method !== 'slotNotification') return;
//         const wsSlot = msg.params?.result?.slot as number;
//         if (!wsSlot) return;
//         lastFire = Date.now();
//         feedFirstFire = true;
//         incSlotFires();
//         handleSlotNotification(wsSlot, source);
//       } catch { }
//     });

//     ws.on('pong', () => { });
//     ws.on('close', (code) => {
//       clearInterval(pingTimer);
//       clearInterval(watchdogTimer);
//       setConnected(false);
//       log('WARN', `🔴 ${name} WS closed — reconnecting`, {
//         code,
//         reconnectIn: `${reconnectMs}ms`,
//       });
//       setTimeout(connect, reconnectMs);
//       reconnectMs = Math.min(reconnectMs * 2, WS_RECONNECT_CAP);
//     });
//     ws.on('error', (e: any) =>
//       log('WARN', `⚠️ ${name} WS error`, { err: errStr(e) })
//     );
//   }
//   connect();
// }

// // ── HTTP helpers ──────────────────────────────────────────────────────────────
// function jsonRes(res: http.ServerResponse, status: number, data: object): void {
//   const body = JSON.stringify(data);
//   res.writeHead(status, {
//     'Content-Type': 'application/json',
//     'Content-Length': Buffer.byteLength(body),
//   });
//   res.end(body);
// }

// function readBody(req: http.IncomingMessage): Promise<Buffer> {
//   return new Promise((resolve, reject) => {
//     const cl = parseInt(req.headers['content-length'] ?? '0', 10);
//     if (cl > 0) {
//       const buf = Buffer.allocUnsafe(cl); let off = 0;
//       req.on('data', (d: Buffer) => { d.copy(buf, off); off += d.length; });
//       req.on('end', () => resolve(buf));
//       req.on('error', reject);
//     } else {
//       const c: Buffer[] = [];
//       req.on('data', (d: Buffer) => c.push(d));
//       req.on('end', () => resolve(c.length === 1 ? c[0] : Buffer.concat(c)));
//       req.on('error', reject);
//     }
//   });
// }

// function extractStr(buf: Buffer, key: string): string | null {
//   const marker = Buffer.from(`"${key}":`);
//   const i = buf.indexOf(marker);
//   if (i === -1) return null;
//   let j = i + marker.length;
//   while (j < buf.length && (buf[j] === 0x20 || buf[j] === 0x09)) j++;
//   if (buf[j] !== 0x22) return null;
//   j++;
//   const end = buf.indexOf(0x22, j);
//   return end === -1 ? null : buf.slice(j, end).toString('ascii');
// }

// function extractNum(buf: Buffer, key: string): number {
//   const m = buf.toString('ascii').match(new RegExp(`"${key}"\\s*:\\s*(\\d+)`));
//   return m ? parseInt(m[1], 10) : 0;
// }

// // ── HTTP + local WS server ────────────────────────────────────────────────────
// const server = http.createServer(async (req, res) => {
//   const url = req.url ?? '/';
//   const m = req.method ?? 'GET';

//   // ── GET /status ────────────────────────────────────────────────────────────
//   if (m === 'GET' && url === '/status') {
//     const uptimeS = process.uptime();
//     const fetchRate = uptimeS > 0 ? metrics.wsBhFetchAttempts / uptimeS : 0;
//     const ts = tpu.stats();
//     const memMB = (process.memoryUsage().heapUsed / 1024 / 1024).toFixed(1);
//     return jsonRes(res, 200, {
//       ok: true,
//       version: 'v29-blocksubscribe-bh',
//       uptime_s: uptimeS.toFixed(0),
//       heapMB: memMB,
//       submission: '3-way parallel RPC (Helius+Chainstack+QuickNode) + UDP TPU',
//       blockhash: {
//         hash: bh.hash.slice(0, 12) + '...',
//         slot: bh.slot,
//         age_ms: Date.now() - bh.fetchedAt,
//       },
//       tpu: {
//         ...ts,
//         udpProbeOk: metrics.udpProbeOk,
//       },
//       blast: {
//         active: activeBlasts.size,
//         totalFires: metrics.totalBlastFires,
//         intervalMs: BLAST_INTERVAL_MS,
//         maxSlots: BLAST_MAX_SLOTS,
//         staged: stagedTx.size,
//       },
//       ws: {
//         primary: {
//           connected: metrics.wsPrimaryConnected ? '🟢' : '🔴',
//           slotFires: metrics.wsPrimarySlotFires,
//           zombies: metrics.wsPrimaryZombies,
//           provider: 'Helius',
//         },
//         secondary: {
//           connected: metrics.wsSecondaryConnected ? '🟢' : '🔴',
//           slotFires: metrics.wsSecondarySlotFires,
//           zombies: metrics.wsSecondaryZombies,
//           provider: 'Chainstack',
//         },
//         tertiary: {
//           connected: metrics.wsTertiaryConnected ? '🟢' : '🔴',
//           slotFires: metrics.wsTertiarySlotFires,
//           zombies: metrics.wsTertiaryZombies,
//           provider: 'QuickNode',
//         },
//         lastSlotSource,
//         msSinceLastSlot: lastWsSlotFireAt ? Date.now() - lastWsSlotFireAt : null,
//         bhFetchAttempts: metrics.wsBhFetchAttempts,
//         bhUpdates: metrics.wsBhUpdates,
//         bhErrors: metrics.wsBhErrors,
//         bhHitRate: metrics.wsBhFetchAttempts > 0
//           ? ((metrics.wsBhUpdates / metrics.wsBhFetchAttempts) * 100).toFixed(1) + '%'
//           : 'n/a',
//         providerHits: metrics.bhProviderHits,
//         zombieThresholdMs: WS_ZOMBIE_MS,
//         localSubscribers: localWsClients.size,
//       },
//       rpcSend: {
//         fired: metrics.rpcSendFired,
//         errors: metrics.rpcSendErrors,
//         hits: metrics.rpcSendHits,
//         inflight: metrics.rpcInflight,
//         maxInflight: MAX_INFLIGHT_RPC,
//         providerHealth: rpcSendProviders.map(p => ({
//           name: p.name,
//           healthy: p.health.isHealthy(),
//         })),
//       },
//       hftTiming: {
//         avgBhFetchMs: metrics.avgBhFetchMs.toFixed(3),
//         minBhFetchMs: metrics.minBhFetchMs === Infinity ? null : metrics.minBhFetchMs.toFixed(3),
//         maxBhFetchMs: metrics.maxBhFetchMs.toFixed(3),
//         avgWsSlotToSendMs: metrics.avgWsSlotToSendMs.toFixed(3),
//       },
//       rateBudget: {
//         bhFetchPerSec: fetchRate.toFixed(2),
//         bhPerProviderDay: Math.round(fetchRate * 86_400 / 2),
//         rpcSendFiredTotal: metrics.rpcSendFired,
//         safeForFreeRpc: fetchRate * 86_400 / 2 < 80_000,
//       },
//       perf: {
//         totalSends: metrics.totalSends,
//         totalBlastFires: metrics.totalBlastFires,
//         failures: metrics.failures,
//         tpuZeroReach: metrics.tpuZeroReach,
//         avgTpuReached: metrics.avgTpuReached.toFixed(2),
//         avgSendMs: metrics.avgSendMs.toFixed(3),
//         p50SendMs: metrics.p50SendMs.toFixed(3),
//         p95SendMs: metrics.p95SendMs.toFixed(3),
//         p99SendMs: metrics.p99SendMs.toFixed(3),
//         minSendMs: metrics.minSendMs === Infinity ? null : metrics.minSendMs.toFixed(3),
//       },
//     });
//   }

//   // ── GET /blockhash ─────────────────────────────────────────────────────────
//   if (m === 'GET' && url === '/blockhash') {
//     const age = Date.now() - bh.fetchedAt;
//     if (age > BH_STALE_MS) return jsonRes(res, 503, { error: 'Blockhash stale', age_ms: age });
//     if (age > BH_WARN_MS && bh.slot !== lastBhWarnSlot) {
//       lastBhWarnSlot = bh.slot;
//       log('WARN', 'BH aged past 1 slot', { age_ms: age, slot: bh.slot });
//     }
//     return jsonRes(res, 200, {
//       blockhash: bh.hash,
//       lastValidBlockHeight: bh.lastValidBlockHeight,
//       slot: bh.slot,
//       currentSlot: tpu.currentSlot || lastKnownSlot,
//       age_ms: age,
//     });
//   }

//   // ── POST /prestage ─────────────────────────────────────────────────────────
//   // Pre-load a TX before the arb opportunity is confirmed.
//   // /blast will use the staged TX directly — wsToBlastMs drops to <5ms.
//   // Call /prestage as soon as BH is received (before opportunity analysis).
//   if (m === 'POST' && url === '/prestage') {
//     try {
//       const buf = await readBody(req);
//       const b64 = extractStr(buf, 'base64Tx');
//       const sig = extractStr(buf, 'sig');
//       if (!b64 || !sig) return jsonRes(res, 400, { ok: false, error: 'Missing base64Tx or sig' });
//       const bytes = Buffer.from(b64, 'base64');
//       if (bytes.length > 1232) return jsonRes(res, 400, { ok: false, error: 'TX too large' });
//       stagedTx.set(sig, { b64, bytes, stagedAt: Date.now() });
//       log('DEBUG', '📦 TX pre-staged', { sig: sig.slice(0, 12), bytes: bytes.length });
//       return jsonRes(res, 200, { ok: true, staged: true, sig });
//     } catch (e: any) {
//       return jsonRes(res, 500, { ok: false, error: errStr(e) });
//     }
//   }

//   // ── POST /send ─────────────────────────────────────────────────────────────
//   if (m === 'POST' && url === '/send') {
//     const reqReceivedAt = Date.now();
//     const reqHrt = hrtMs();
//     try {
//       const buf = await readBody(req);
//       const b64 = extractStr(buf, 'base64Tx');
//       const sig = extractStr(buf, 'sig');
//       if (!b64 || !sig) return jsonRes(res, 400, { ok: false, error: 'Missing base64Tx or sig' });

//       const rawTxBytes = Buffer.from(b64, 'base64');
//       if (rawTxBytes.length > 1232)
//         return jsonRes(res, 400, { ok: false, error: `TX too large: ${rawTxBytes.length}B` });

//       const clientSlot = extractNum(buf, 'clientSlot');
//       const slotBehind = clientSlot > 0 ? Math.max(0, bh.slot - clientSlot) : 0;
//       if (slotBehind > 0) metrics.staleSlots++;

//       const bhAge = Date.now() - bh.fetchedAt;
//       if (bhAge > metrics.maxBhAge) metrics.maxBhAge = bhAge;
//       const useSlot = tpu.currentSlot || lastKnownSlot;

//       const wsSlotToReqMs = lastWsSlotReceivedAt > 0
//         ? reqReceivedAt - lastWsSlotReceivedAt : -1;

//       // UDP send
//       const udpStartHrt = hrtMs();
//       const tpuReached = await tpu.send(rawTxBytes, useSlot);
//       const udpMs = hrtMs() - udpStartHrt;
//       const totalSendMs = hrtMs() - reqHrt;

//       // Parallel RPC send — fires alongside UDP, fire-and-forget
//       rpcSendParallel(b64, sig.slice(0, 12));

//       const wsSlotToSendMs = lastWsSlotReceivedAt > 0
//         ? Date.now() - lastWsSlotReceivedAt : -1;
//       if (wsSlotToSendMs > 0) recordWsToSend(wsSlotToSendMs);
//       if (tpuReached === 0 && metrics.udpProbeOk) metrics.failures++;
//       recordSend(totalSendMs, tpuReached);

//       log('INFO', '⚡ /send', {
//         sig: sig.slice(0, 12),
//         udpMs: udpMs.toFixed(3),
//         totalSendMs: totalSendMs.toFixed(3),
//         tpuReached,
//         slot: useSlot,
//         bhAge_ms: bhAge,
//         slotBehind,
//         slotSource: lastSlotSource,
//         wsSlotToReqMs: wsSlotToReqMs >= 0 ? wsSlotToReqMs.toFixed(3) : 'n/a',
//         wsSlotToSendMs: wsSlotToSendMs >= 0 ? wsSlotToSendMs.toFixed(3) : 'n/a',
//         avgBhFetchMs: metrics.avgBhFetchMs.toFixed(3),
//         rpcParallelFired: true,
//       });

//       const respBody = JSON.stringify({
//         ok: true, sig,
//         udpMs: parseFloat(udpMs.toFixed(3)),
//         totalSendMs: parseFloat(totalSendMs.toFixed(3)),
//         tpuReached,
//         slot: useSlot,
//         bhAge_ms: bhAge,
//         slotBehind,
//         wsSlotToSendMs: wsSlotToSendMs >= 0 ? parseFloat(wsSlotToSendMs.toFixed(3)) : null,
//       });
//       res.writeHead(200, {
//         'Content-Type': 'application/json',
//         'Content-Length': Buffer.byteLength(respBody),
//       });
//       return res.end(respBody);
//     } catch (e: any) {
//       log('ERROR', '/send failed', { err: errStr(e) });
//       return jsonRes(res, 500, { ok: false, error: errStr(e) });
//     }
//   }

//   // ── POST /blast ────────────────────────────────────────────────────────────
//   if (m === 'POST' && url === '/blast') {
//     const blastReqAt = Date.now();
//     try {
//       const buf = await readBody(req);
//       const sig = extractStr(buf, 'sig');
//       if (!sig) return jsonRes(res, 400, { ok: false, error: 'Missing sig' });

//       // Try staged TX first (prestage path) — else fall back to inline b64
//       let b64: string;
//       let rawTx: Buffer;

//       const staged = stagedTx.get(sig);
//       if (staged) {
//         b64 = staged.b64;
//         rawTx = staged.bytes;
//         stagedTx.delete(sig); // consumed
//         log('DEBUG', '📦 Blast using pre-staged TX', { sig: sig.slice(0, 12) });
//       } else {
//         const inlineB64 = extractStr(buf, 'base64Tx');
//         if (!inlineB64) return jsonRes(res, 400, { ok: false, error: 'Missing base64Tx or prestaged sig' });
//         b64 = inlineB64;
//         rawTx = Buffer.from(b64, 'base64');
//       }

//       if (rawTx.length > 1232)
//         return jsonRes(res, 400, { ok: false, error: 'TX too large' });

//       // Clear any existing blast for this sig
//       if (activeBlasts.has(sig)) {
//         clearInterval(activeBlasts.get(sig)!.interval);
//         activeBlasts.delete(sig);
//       }

//       const useSlot = tpu.currentSlot || lastKnownSlot;
//       const wsSlotReceivedAt = lastWsSlotReceivedAt;

//       const entry: BlastEntry = {
//         rawTx, b64,
//         interval: null as any,
//         count: 1,
//         reached: 0,
//         startSlot: useSlot,
//         startedAt: blastReqAt,
//         wsSlotReceivedAt,
//       };

//       // First fire: UDP + parallel RPC simultaneously
//       // First fire: UDP + parallel RPC simultaneously
//       // First fire: UDP + parallel RPC simultaneously
//       const firstFireHrt = hrtMs();
//       tpu.send(rawTx, useSlot, true).then(r => {   // includeCurrent = true
//         const firstUdpMs = hrtMs() - firstFireHrt;
//         recordSend(firstUdpMs, r);
//         metrics.totalBlastFires++;
//         entry.reached += r;
//         log('DEBUG', '⚡ Blast first fire', {
//           sig: sig.slice(0, 12),
//           firstUdpMs: firstUdpMs.toFixed(3),
//           tpuReached: r,
//           wsToBlastMs: (blastReqAt - wsSlotReceivedAt).toFixed(3),
//         });
//       }).catch(() => { });
//       rpcSendParallel(b64, sig.slice(0, 12)); // 3-way RPC alongside first UDP fire


//       // Interval fires: UDP + parallel RPC every BLAST_INTERVAL_MS
//       entry.interval = setInterval(() => {
//         const e = activeBlasts.get(sig);
//         if (!e) return;

//         const curSlot = tpu.currentSlot || lastKnownSlot;
//         const slotAge = curSlot - e.startSlot;

//         if (slotAge > BLAST_MAX_SLOTS) {
//           clearInterval(e.interval);
//           activeBlasts.delete(sig);
//           log('INFO', '⏱ Blast expired', {
//             sig: sig.slice(0, 12),
//             sends: e.count,
//             slots: slotAge,
//           });
//           return;
//         }

//         const fireHrt = hrtMs();
//         tpu.send(e.rawTx, curSlot, false).then(r => {   // includeCurrent = false
//           const fireMs = hrtMs() - fireHrt;
//           e.reached += r;
//           recordSend(fireMs, r);
//           metrics.totalBlastFires++;
//         }).catch(() => { });

//         // RPC parallel send on EVERY blast interval tick
//         rpcSendParallel(e.b64, sig.slice(0, 12));

//         e.count++;
//       }, BLAST_INTERVAL_MS);

//       activeBlasts.set(sig, entry);

//       const wsToBlastMs = wsSlotReceivedAt > 0 ? blastReqAt - wsSlotReceivedAt : -1;
//       log('INFO', '🔄 Blast started', {
//         sig: sig.slice(0, 12),
//         slot: useSlot,
//         slotSource: lastSlotSource,
//         wsToBlastMs: wsToBlastMs >= 0 ? wsToBlastMs.toFixed(3) : 'n/a',
//         bhAge_ms: Date.now() - bh.fetchedAt,
//         usedPrestage: !!staged,
//       });

//       return jsonRes(res, 200, {
//         ok: true, sig, blasting: true,
//         slot: useSlot,
//         intervalMs: BLAST_INTERVAL_MS,
//         maxSlots: BLAST_MAX_SLOTS,
//         wsToBlastMs: wsToBlastMs >= 0 ? parseFloat(wsToBlastMs.toFixed(3)) : null,
//         usedPrestage: !!staged,
//       });
//     } catch (e: any) {
//       log('ERROR', '/blast failed', { err: errStr(e) });
//       return jsonRes(res, 500, { ok: false, error: errStr(e) });
//     }
//   }

//   // ── DELETE /blast/:sig ─────────────────────────────────────────────────────
//   if (m === 'DELETE' && url.startsWith('/blast/')) {
//     const sig = decodeURIComponent(url.slice(7));
//     if (!sig) return jsonRes(res, 400, { ok: false, error: 'Missing sig' });
//     if (activeBlasts.has(sig)) {
//       const entry = activeBlasts.get(sig)!;
//       clearInterval(entry.interval);
//       activeBlasts.delete(sig);
//       const elapsedMs = Date.now() - entry.startedAt;
//       const e2eMs = entry.wsSlotReceivedAt > 0
//         ? Date.now() - entry.wsSlotReceivedAt : -1;
//       log('INFO', '✅ Blast stopped', {
//         sig: sig.slice(0, 12),
//         sends: entry.count,
//         reached: entry.reached,
//         elapsedMs,
//         e2eMs: e2eMs >= 0 ? e2eMs : 'n/a',
//       });
//       return jsonRes(res, 200, {
//         ok: true, sig,
//         totalSends: entry.count,
//         totalReached: entry.reached,
//         elapsedMs,
//       });
//     }
//     return jsonRes(res, 404, { ok: false, error: 'No active blast for this sig' });
//   }

//   // ── GET /blast/status ──────────────────────────────────────────────────────
//   if (m === 'GET' && url === '/blast/status') {
//     const blasts: any[] = [];
//     activeBlasts.forEach((v, k) => blasts.push({
//       sig: k.slice(0, 20) + '...',
//       sends: v.count,
//       reached: v.reached,
//       startSlot: v.startSlot,
//       slotAge: (tpu.currentSlot || lastKnownSlot) - v.startSlot,
//       elapsedMs: Date.now() - v.startedAt,
//     }));
//     return jsonRes(res, 200, { ok: true, active: blasts.length, blasts });
//   }

//   jsonRes(res, 404, { error: 'Not found' });
// });

// // ── Local WS push server ──────────────────────────────────────────────────────
// const wssLocal = new WebSocketServer({ server });
// wssLocal.on('connection', (ws) => {
//   localWsClients.add(ws);
//   log('DEBUG', '🔌 Local WS client connected', { total: localWsClients.size });
//   if (bh.hash) {
//     try {
//       ws.send(JSON.stringify({
//         type: 'bh',
//         blockhash: bh.hash,
//         lastValidBlockHeight: bh.lastValidBlockHeight,
//         slot: bh.slot,
//         currentSlot: tpu.currentSlot || lastKnownSlot,
//         age_ms: Date.now() - bh.fetchedAt,
//         bhFetchMs: null,
//       }));
//     } catch { }
//   }
//   ws.on('close', () => {
//     localWsClients.delete(ws);
//     log('DEBUG', '🔌 Local WS client disconnected', { total: localWsClients.size });
//   });
//   ws.on('error', () => { localWsClients.delete(ws); });
// });

// server.on('connection', s => {
//   s.setNoDelay(true);
//   s.setKeepAlive(true, 0);
// });

// // ── Startup ───────────────────────────────────────────────────────────────────
// async function start(): Promise<void> {
//   log('INFO', 'Starting sender-server v29-blocksubscribe-bh...');

//   // Warm up RPC send clients — pre-establish TCP connections
//   await Promise.all(
//     rpcSendProviders.map(p =>
//       p.client.request({
//         method: 'POST', path: p.path,
//         headers: { 'content-type': 'application/json', 'content-length': PING_LEN },
//         body: PING_BODY,
//       }).then(({ body }) => drainDiscard(body)).catch(() => { })
//     )
//   );

//   // Start blockSubscribe BH feeds — pure WS, no HTTP polling
//   // Chainstack = primary (confirmed working), QuickNode = fallback
//   // Prime BH once via HTTP — gives valid BH during the ~2s blockSubscribe warmup window.
//   // After the first blockNotification fires, BH is maintained purely via WS push.
//   const BH_PRIME_BODY = '{"jsonrpc":"2.0","id":"bh-prime","method":"getLatestBlockhash","params":[{"commitment":"confirmed"}]}';
//   const BH_PRIME_LEN = String(Buffer.byteLength(BH_PRIME_BODY));
//   for (const p of rpcSendProviders) {
//     try {
//       const { body, statusCode } = await p.client.request({
//         method: 'POST', path: p.path,
//         headers: { 'content-type': 'application/json', 'content-length': BH_PRIME_LEN },
//         body: BH_PRIME_BODY,
//       });
//       const j = JSON.parse(await drainStr(body)) as any;
//       if (statusCode !== 200 || j.error || !j.result?.value?.blockhash) continue;
//       const now = Date.now();
//       bh = {
//         hash: j.result.value.blockhash,
//         lastValidBlockHeight: j.result.value.lastValidBlockHeight,
//         slot: j.result.context.slot,
//         fetchedAt: now,
//       };
//       lastKnownSlot = bh.slot;
//       log('INFO', `🔑 BH primed via HTTP (one-time startup)`, {
//         slot: bh.slot, provider: p.name, hash: bh.hash.slice(0, 12),
//       });
//       break; // one success is enough
//     } catch (e: any) {
//       log('WARN', `BH startup prime failed on ${p.name}`, { err: errStr(e) });
//     }
//   }

//   // Start blockSubscribe BH feeds — pure WS, no HTTP polling after startup
//   // Chainstack = primary (confirmed working), QuickNode = fallback
//   startBlockSubscribeFeed('chainstack', WS_BH_PRIMARY, true, 500);
//   startBlockSubscribeFeed('quicknode', WS_BH_SECONDARY, false, 1000);
//   log('INFO', `📡 blockSubscribe BH feeds started (chainstack + quicknode) — HTTP BH polling eliminated`);
//   log('INFO', `Loading validator TPU addresses...`);
//   await tpu.warmup();


//   const ts = tpu.stats();
//   log('INFO', '⚡ TPU loaded', {
//     total: ts.nodeMapSize,
//     withTpu: ts.nodeWithTpu,
//     leaders: ts.leaderQueueSize,
//     slot: ts.currentSlot,
//     tpuCoverage: `${((ts.nodeWithTpu / ts.nodeMapSize) * 100).toFixed(1)}%`,
//   });

//   const probe = await tpu.probeUdp();
//   metrics.udpProbeOk = probe.ok;
//   if (probe.ok) log('INFO', '✅ UDP probe OK — UDP is primary path');
//   else log('WARN', '⚠️ UDP probe FAILED — RPC parallel send is primary path', { err: probe.err });

//   tpu.startBackgroundRefresh();
//   log('INFO', '🔄 TPU background refresh running (nodes:28s | leaders: WS slot-driven)');

//   // Start 3 WS slot feeds — all run in parallel, slots deduplicated
//   startWsFeed(
//     'Helius(primary)', WS_PRIMARY, 'primary',
//     v => { metrics.wsPrimaryConnected = v; },
//     () => { metrics.wsPrimarySlotFires++; },
//     () => { metrics.wsPrimaryZombies++; },
//     500
//   );
//   startWsFeed(
//     'Chainstack(secondary)', WS_SECONDARY, 'secondary',
//     v => { metrics.wsSecondaryConnected = v; },
//     () => { metrics.wsSecondarySlotFires++; },
//     () => { metrics.wsSecondaryZombies++; },
//     1_000 // staggered from primary
//   );
//   startWsFeed(
//     'QuickNode(tertiary)', WS_TERTIARY, 'tertiary',
//     v => { metrics.wsTertiaryConnected = v; },
//     () => { metrics.wsTertiarySlotFires++; },
//     () => { metrics.wsTertiaryZombies++; },
//     1_500 // staggered from secondary
//   );

//   server.listen(PORT, '127.0.0.1', () => {
//     log('INFO', 'Sender server v29-blocksubscribe-bh ready', {
//       port: PORT,
//       udpProbe: metrics.udpProbeOk ? 'OK' : 'FAILED',
//       validators: ts.nodeMapSize,
//       withTpu: ts.nodeWithTpu,
//       fanout: 32,
//       blast: `${BLAST_INTERVAL_MS}ms interval, ${BLAST_MAX_SLOTS} slot max`,
//       zombieMs: WS_ZOMBIE_MS,
//       wsFeed: 'Helius(primary) + Chainstack(secondary) + QuickNode(tertiary)',
//       bhFeed: 'blockSubscribe: Chainstack(primary) + QuickNode(fallback) — HTTP polling eliminated',
//       rpcSend: 'Helius + Chainstack + QuickNode parallel, token-bucket rate-limited',
//       maxInflight: MAX_INFLIGHT_RPC,
//       localWsPush: `ws://127.0.0.1:${PORT}`,
//     });

//     console.log(`\n🚀 Server        → http://127.0.0.1:${PORT}`);
//     console.log(`⚡ TPU           : ${ts.nodeMapSize} validators | ${ts.nodeWithTpu} with TPU | fanout: 32`);
//     console.log(`${metrics.udpProbeOk ? '✅ UDP OK' : '⚠️  RPC primary'}  |  blast: every ${BLAST_INTERVAL_MS}ms`);
//     console.log(`📡 WS feeds     : Helius(primary) + Chainstack(secondary) + QuickNode(tertiary)`);
//     console.log(`📡 BH feed      : blockSubscribe via Chainstack(primary) + QuickNode(fallback)`);
//     console.log(`📤 RPC parallel : Helius + Chainstack + QuickNode (token-bucket limited, max ${MAX_INFLIGHT_RPC} inflight)`);
//     console.log(`📦 Prestage     : POST /prestage → POST /blast (wsToBlastMs <5ms)`);
//     console.log(`🔌 Local WS     : ws://127.0.0.1:${PORT}\n`);
//   });
// }

// // ── Graceful shutdown ─────────────────────────────────────────────────────────
// process.on('SIGINT', () => {
//   log('INFO', 'Shutting down...');
//   activeBlasts.forEach(v => clearInterval(v.interval));
//   for (const ws of Array.from(localWsClients)) { try { ws.close(); } catch { } }
//   wssLocal.close();
//   server.close();
//   // bhClients removed — replaced by blockSubscribe WS (auto-closes with process)
//   rpcSendProviders.forEach(p => p.client.destroy());
//   tpu.destroy();
//   process.exit(0);
// });

// start().catch(e => {
//   log('ERROR', 'Startup failed', { err: errStr(e) });
//   process.exit(1);
// });