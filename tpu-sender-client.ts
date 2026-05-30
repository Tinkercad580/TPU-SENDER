// backend/tpu-sender/tpu-sender-client.ts
import { Client } from 'undici';
import WebSocket from 'ws';


// const HELIUS_API_KEY = 'c40730de-40d9-4570-84be-782ba735ed36';

//MAINNET CONNECTION
const HELIUS_API_KEY = 'f7b0007e-48a8-4a20-9669-6f0e9729ceea';


const HELIUS_HOST = 'https://mainnet.helius-rpc.com';
const HELIUS_RPC_PATH = `/?api-key=${HELIUS_API_KEY}`;

// Helius WS — signatureSubscribe confirmation
const WS_CONFIRM_URL = `wss://mainnet.helius-rpc.com/?api-key=${HELIUS_API_KEY}`;

// Local WS push — sender-server pushes { type:'bh', ... } on every slot event.
const WS_LOCAL_URL = 'ws://127.0.0.1:7777';

function errStr(e: any): string {
  return e?.message || e?.code || e?.cause?.message || String(e) || 'unknown';
}

const serverClient = new Client('http://127.0.0.1:7777', {
  pipelining: 1,
  keepAliveTimeout: 60_000,
  keepAliveMaxTimeout: 120_000,
  bodyTimeout: 5_000,
  headersTimeout: 3_000,
});

const pollClient = new Client(HELIUS_HOST, {
  pipelining: 1,
  keepAliveTimeout: 30_000,
  keepAliveMaxTimeout: 60_000,
  bodyTimeout: 8_000,
  headersTimeout: 4_000,
});

async function drainStr(body: any): Promise<string> {
  const c: Buffer[] = [];
  for await (const chunk of body) c.push(chunk as Buffer);
  return c.length === 1 ? (c[0] as Buffer).toString() : Buffer.concat(c).toString();
}

async function heliusRpc(method: string, params: any[]): Promise<any> {
  const body = JSON.stringify({ jsonrpc: '2.0', id: method, method, params });
  const { body: rb, statusCode } = await pollClient.request({
    method: 'POST',
    path: HELIUS_RPC_PATH,
    headers: {
      'content-type': 'application/json',
      'content-length': String(Buffer.byteLength(body)),
    },
    body,
  });
  if (statusCode !== 200) throw new Error(`HTTP ${statusCode}`);
  const j = JSON.parse(await drainStr(rb)) as any;
  if (j.error) throw new Error(j.error.message);
  return j.result;
}

// ── BH WS types ───────────────────────────────────────────────────────────────
interface BhResponse {
  blockhash: string;
  lastValidBlockHeight: number;
  slot: number;
  currentSlot: number;
  age_ms: number;
  bhFetchMs: number | null;
}

// ── waitFreshBlockhash from sender-server WS ─────────────────────────────────
export async function waitFreshBlockhash(
  maxAge = 400,
  timeoutMs = 10_000
): Promise<BhResponse> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const ws = new WebSocket(WS_LOCAL_URL);

    const settle = (bh: BhResponse) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { ws.close(); } catch { }
      resolve(bh);
    };

    const fail = (reason: string) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { ws.close(); } catch { }
      reject(new Error(reason));
    };

    const timer = setTimeout(
      () => fail(`BH WS timeout after ${timeoutMs}ms — local sender-server WS did not deliver fresh BH`),
      timeoutMs
    );

    ws.on('message', (raw: Buffer) => {
      try {
        const msg = JSON.parse(raw.toString()) as any;
        if (msg.type !== 'bh' || !msg.blockhash) return;
        const bh: BhResponse = {
          blockhash: msg.blockhash,
          lastValidBlockHeight: msg.lastValidBlockHeight,
          slot: msg.slot,
          currentSlot: msg.currentSlot,
          age_ms: msg.age_ms,
          bhFetchMs: msg.bhFetchMs ?? null,
        };
        if (bh.age_ms < maxAge) settle(bh);
      } catch {
        /* ignore */
      }
    });

    ws.on('error', (e) => fail(`Local WS error: ${errStr(e)}`));
    ws.on('close', () => {
      if (!settled) fail('Local WS closed before fresh BH received');
    });
  });
}

export async function getFreshBlockhash(
  maxAge = 400,
  timeoutMs = 10_000
): Promise<BhResponse> {
  try {
    return await waitFreshBlockhash(maxAge, timeoutMs);
  } catch (e) {
    console.warn(
      ` ⚠️ WS BH push unavailable (${errStr(e)}) — falling back to HTTP /blockhash`
    );
    const { body } = await serverClient.request({ method: 'GET', path: '/blockhash' });
    const j = JSON.parse(await drainStr(body)) as any;
    if (j.error) throw new Error(j.error);
    return {
      blockhash: j.blockhash,
      lastValidBlockHeight: j.lastValidBlockHeight,
      slot: j.slot,
      currentSlot: j.currentSlot ?? j.slot,
      age_ms: j.age_ms,
      bhFetchMs: null,
    };
  }
}

// ── Blast API wrappers ───────────────────────────────────────────────────────
export interface BlastStartResponse {
  slot: number;
  wsToBlastMs: number | null;
}

export async function startBlast(
  b64: string,
  sig: string,
  clientSlot: number
): Promise<BlastStartResponse> {
  const body = `{"base64Tx":"${b64}","sig":"${sig}","clientSlot":${clientSlot}}`;
  const { body: rb, statusCode } = await serverClient.request({
    method: 'POST',
    path: '/blast',
    headers: {
      'content-type': 'application/json',
      'content-length': String(Buffer.byteLength(body)),
    },
    body,
  });
  if (statusCode !== 200) throw new Error(`Blast HTTP ${statusCode}`);
  const j = JSON.parse(await drainStr(rb)) as any;
  if (!j.ok) throw new Error(j.error ?? 'Blast start failed');
  return {
    slot: j.slot,
    wsToBlastMs: j.wsToBlastMs ?? null,
  };
}

export async function stopBlast(sig: string): Promise<{
  totalSends: number;
  totalReached: number;
  elapsedMs: number;
}> {
  const { body, statusCode } = await serverClient.request({
    method: 'DELETE',
    path: `/blast/${encodeURIComponent(sig)}`,
  });
  const j = JSON.parse(await drainStr(body)) as any;
  if (statusCode === 404) return { totalSends: 0, totalReached: 0, elapsedMs: 0 };
  return {
    totalSends: j.totalSends ?? 0,
    totalReached: j.totalReached ?? 0,
    elapsedMs: j.elapsedMs ?? 0,
  };
}

// ── WS confirmation — signatureSubscribe via Helius ─────────────────────────
export async function waitConfirm(
  sig: string,
  timeoutMs = 30_000
): Promise<boolean> {
  return new Promise(resolve => {
    let done = false;
    const done_ = (v: boolean) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try { ws.close(); } catch { }
      resolve(v);
    };

    const ws = new WebSocket(WS_CONFIRM_URL);
    const timer = setTimeout(() => done_(false), timeoutMs);

    ws.on('open', () => ws.send(JSON.stringify({
      jsonrpc: '2.0', id: 1,
      method: 'signatureSubscribe',
      params: [sig, { commitment: 'confirmed', enableReceivedNotification: false }],
    })));

    ws.on('message', (raw: Buffer) => {
      try {
        const msg = JSON.parse(raw.toString()) as any;
        if (msg.method !== 'signatureNotification') return;
        const err = msg.params?.result?.value?.err;
        if (err !== null && err !== undefined) {
          console.log(` ❌ TX on-chain error: ${JSON.stringify(err)}`);
        }
        done_(err === null || err === undefined);
      } catch { }
    });

    ws.on('error', () => done_(false));
    ws.on('close', () => done_(false));
  });
}

// ── Landed slot helper (optional) ────────────────────────────────────────────
export async function getLandedSlot(sig: string): Promise<number> {
  for (let i = 0; i < 3; i++) {
    try {
      const r = await heliusRpc('getTransaction', [sig, {
        encoding: 'json',
        maxSupportedTransactionVersion: 0,
        commitment: 'confirmed',
      }]);
      if (r?.slot) return r.slot as number;
    } catch (e) {
      if (i === 2) console.warn(` getLandedSlot failed: ${errStr(e)}`);
    }
    if (i < 2) await new Promise(r => setTimeout(r, 200));
  }
  return -1;
}