// backend/tpu-sender/test-sender.ts — transfer 0.00001 SOL to a specific wallet
// Run: npx ts-node --transpile-only backend/tpu-sender/test-sender.ts

import {
  TransactionMessage,
  VersionedTransaction,
  SystemProgram,
  Keypair,
  LAMPORTS_PER_SOL,
  ComputeBudgetProgram,
  PublicKey,
} from '@solana/web3.js';
import bs58 from 'bs58';
import * as fs from 'fs';
import * as path from 'path';
import { Client } from 'undici';

import {
  startBlast,
  stopBlast,
  waitConfirm,
  getLandedSlot,
} from './tpu-sender-client';

import {
  localBhFeed,
  startLocalBhFeed,
  getFreshBlockhashPersistent,
} from './bh-stream';

declare const fetch: any;

// ── CU settings ───────────────────────────────────────────────────────────────
const CU_LIMIT = 500;
const CU_PRICE_MICROLAMPORTS = 1_400_000;

if (CU_PRICE_MICROLAMPORTS < 1_000_000) {
  console.error('\n❌ CU_PRICE must be ≥ 1_000_000 microlamports\n');
  process.exit(1);
}

// ── Destination wallet ────────────────────────────────────────────────────────
const DEST_WALLET = new PublicKey(
  '5KsEhYr7924aPvpFN8ppFW3LwfeXTFX4EKijUGqJ7AkZ'
);

// ── Config ────────────────────────────────────────────────────────────────────
const HELIUS_API_KEY = 'c40730de-40d9-4570-84be-782ba735ed36';
const HELIUS_HOST = 'https://mainnet.helius-rpc.com';
const HELIUS_RPC_PATH = `/?api-key=${HELIUS_API_KEY}`;

// ── Error helper ──────────────────────────────────────────────────────────────
function errStr(e: any): string {
  return e?.message || e?.code || e?.cause?.message || String(e) || 'unknown';
}

// ── Wallet ────────────────────────────────────────────────────────────────────
function loadWallet(): Keypair {
  const raw = JSON.parse(
    fs.readFileSync(path.resolve(process.cwd(), 'test-wallet.json'), 'utf-8')
  );
  return Keypair.fromSecretKey(
    Uint8Array.from(Array.isArray(raw) ? raw : raw.secretKey)
  );
}

// ── Helius RPC (balance, blockheight, polling) ───────────────────────────────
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

async function getConfirmedBlockHeight(): Promise<number> {
  return heliusRpc('getBlockHeight', [{ commitment: 'confirmed' }]);
}

interface BhResponse {
  blockhash: string;
  lastValidBlockHeight: number;
  slot: number;
  currentSlot: number;
  age_ms: number;
  bhFetchMs: number | null;
}

// ── Build TX ──────────────────────────────────────────────────────────────────
function buildTx(
  keypair: Keypair,
  blockhash: string
): { b64: string; sig: string; bytes: number } {
  const transferAmount = 10_000;

  const instructions = [
    ComputeBudgetProgram.setComputeUnitLimit({ units: CU_LIMIT }),
    ComputeBudgetProgram.setComputeUnitPrice({ microLamports: CU_PRICE_MICROLAMPORTS }),
    SystemProgram.transfer({
      fromPubkey: keypair.publicKey,
      toPubkey: DEST_WALLET,
      lamports: transferAmount,
    }),
  ];

  console.log('\n📋 Transaction Instructions:');
  instructions.forEach((ix, i) => {
    console.log(`  [${i}] Program: ${ix.programId.toBase58()}`);
    console.log(`      Keys: ${ix.keys.length} accounts, data length: ${ix.data.length} bytes`);
    ix.keys.forEach((k, j) => {
      console.log(`        ${j}: ${k.pubkey.toBase58()} | signer=${k.isSigner} writable=${k.isWritable}`);
    });
  });

  const tx = new VersionedTransaction(
    new TransactionMessage({
      payerKey: keypair.publicKey,
      recentBlockhash: blockhash,
      instructions,
    }).compileToV0Message()
  );
  tx.sign([keypair]);
  const sig = bs58.encode(tx.signatures[0]);
  const ser = tx.serialize();
  return { b64: Buffer.from(ser).toString('base64'), sig, bytes: ser.length };
}

function costLamports(): number {
  return 5_000
    + Math.ceil(CU_LIMIT * CU_PRICE_MICROLAMPORTS / 1_000_000)
    + 10_000;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

// ── Main ──────────────────────────────────────────────────────────────────────
async function main(): Promise<void> {
  console.log('\n════════ test-sender — transfer 0.00001 SOL ════════');
  console.log('   Destination: 5KsEhYr7924aPvpFN8ppFW3LwfeXTFX4EKijUGqJ7AkZ\n');

  const keypair = loadWallet();
  console.log(`🔑 Wallet  : ${keypair.publicKey.toBase58()}`);

  try {
    startLocalBhFeed();
    console.log('🧠 Persistent local BH feed started');
  } catch (e: any) {
    console.warn(`⚠️ Failed to start persistent BH feed: ${errStr(e)}`);
  }

  let st: any;
  try {
    const res = await fetch('http://127.0.0.1:7777/status');
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    st = await res.json();
  } catch (e) {
    console.error(`\n❌ sender-server not reachable: ${errStr(e)}`);
    console.error('   Start it first: npx ts-node --transpile-only backend/tpu-sender/sender-server.ts\n');
    process.exit(1);
  }

  const tp = st.tpu ?? {};
  const ws = st.ws ?? {};
  const hft = st.hftTiming ?? {};
  const bl = st.blast ?? {};

  process.stdout.write('🔌 Warming connections... ');
  await Promise.all([
    heliusRpc('getSlot', []).catch(() => {}),
    getConfirmedBlockHeight().catch(() => 0),
    sleep(150),
  ]);
  console.log('done\n');

  const balResult = await heliusRpc('getBalance', [
    keypair.publicKey.toBase58(),
    { commitment: 'confirmed' },
  ]);
  const bal = balResult.value as number;
  const cost = costLamports();
  const txCap = Math.floor(bal / cost);

  console.log(`💰 Balance : ${(bal / LAMPORTS_PER_SOL).toFixed(6)} SOL  (${bal.toLocaleString()} lamports)`);
  console.log(`💸 Cost/TX : ~${cost.toLocaleString()} lamports  (~${txCap} TX capacity)`);

  if (txCap < 2) {
    console.error(`\n❌ Insufficient balance. Need ≥ ${(cost * 2 / LAMPORTS_PER_SOL).toFixed(5)} SOL\n`);
    process.exit(1);
  }

  console.log(`\n⚙️  CU price : ${CU_PRICE_MICROLAMPORTS.toLocaleString()} µlamports/CU  |  limit: ${CU_LIMIT} CU`);
  console.log(`🟢 Server   : ${st.version}  |  uptime: ${st.uptime_s}s`);

  const tpuCoverage = tp.nodeMapSize > 0
    ? ((tp.nodeWithTpu / tp.nodeMapSize) * 100).toFixed(1)
    : '?';
  console.log(`⚡ TPU      : ${tp.nodeMapSize ?? '?'} validators  |  ${tp.nodeWithTpu ?? '?'} with TPU (${tpuCoverage}%)`);
  console.log(`   Leaders  : ${tp.leaderQueueSize ?? '?'} queued  |  slot: ${tp.currentSlot ?? '?'}`);
  console.log(`   UDP      : ${tp.udpProbeOk ? '✅ OK' : '⚠️ probe failed — RPC assist active'}`);

  const wsPri = ws.primary ?? {};
  const wsSec = ws.secondary ?? {};
  console.log(`\n📡 WS Primary   : ${wsPri.connected ?? '?'}  slotFires: ${wsPri.slotFires ?? 0}  zombies: ${wsPri.zombies ?? 0}`);
  console.log(`📡 WS Secondary : ${wsSec.connected ?? '?'}  slotFires: ${wsSec.slotFires ?? 0}  zombies: ${wsSec.zombies ?? 0}`);
  console.log(`   Last source  : ${ws.lastSlotSource ?? '?'}  |  ms since last slot: ${ws.msSinceLastSlot ?? '?'}ms`);
  console.log(`   BH via WS    : ${ws.bhUpdates ?? 0} blockNotifications  |  providers: ${JSON.stringify(ws.providerHits ?? {})}`);

  if (hft.avgBhFetchMs !== undefined) {
    const bhFetchNote =
      parseFloat(hft.avgBhFetchMs) === 0
        ? '✅ 0ms (pure WS push)'
        : `${hft.avgBhFetchMs}ms`;
    console.log(`\n⏱  BH fetch : avg ${bhFetchNote}  |  WS→send avg: ${hft.avgWsSlotToSendMs}ms`);
  }

  console.log(`\n🔄 Blast    : every ${bl.intervalMs ?? 200}ms  |  max ${bl.maxSlots ?? 150} slots`);
  console.log('\n━━━━━━━━━━━━━━━━  TX Blast Test  ━━━━━━━━━━━━━━━━\n');

  process.stdout.write('⏳ Waiting for fresh blockhash (persistent BH cache)... ');
  const t0Fresh = performance.now();
  const freshBh: BhResponse = await getFreshBlockhashPersistent(400, 10_000);
  const freshMs = performance.now() - t0Fresh;

  console.log(
    `${freshMs.toFixed(1)}ms  |  age: ${freshBh.age_ms}ms  |  bh.slot: ${freshBh.slot}  |  currentSlot: ${freshBh.currentSlot}` +
    (freshBh.bhFetchMs !== null ? `  |  bhFetchMs: ${freshBh.bhFetchMs}ms` : '')
  );

  const { b64, sig, bytes } = buildTx(keypair, freshBh.blockhash);
  console.log(`\n🔑 Sig  : ${sig.slice(0, 28)}...  (${bytes}B)`);
  console.log(`   lastValidBlockHeight: ${freshBh.lastValidBlockHeight}`);

  let blastClientSlot = freshBh.currentSlot;
  try {
    const cachedBh = localBhFeed.getCached();
    if (
      cachedBh &&
      cachedBh.cachedAgeMs <= 1_000 &&
      cachedBh.currentSlot > 0
    ) {
      blastClientSlot = cachedBh.currentSlot;
      console.log(
        `   🧠 BH cache slot for blast: ${cachedBh.slot} | currentSlot: ${cachedBh.currentSlot} | age: ${cachedBh.cachedAgeMs}ms`
      );
    }
  } catch (e: any) {
    console.warn(`   ⚠️ Could not read localBhFeed cache: ${errStr(e)}`);
  }

  const t0 = performance.now();

  const { slot: blastStartSlot, wsToBlastMs } = await startBlast(b64, sig, blastClientSlot);
  const blastBhLag = blastStartSlot - freshBh.slot;

  console.log(
    `\n🔄 Blasting from slot ${blastStartSlot}` +
    `  (BH slot lag: ${blastBhLag})` +
    (wsToBlastMs !== null ? `  |  WS→blast: ${wsToBlastMs}ms` : '')
  );
  console.log('   Awaiting confirmation until blockhash expiry...\n');

  let confirmed = false;
  let landedSlot = -1;
  let expired = false;
  let blastStats = { totalSends: 0, totalReached: 0, elapsedMs: 0 };

  try {
    while (true) {
      const wsConfirmed = await waitConfirm(sig, 8_000);
      if (wsConfirmed) {
        confirmed = true;
        break;
      }

      landedSlot = await getLandedSlot(sig);
      if (landedSlot > 0) {
        confirmed = true;
        break;
      }

      const currentBlockHeight = await getConfirmedBlockHeight();
      console.log(
        `   ⏳ pending... blockHeight=${currentBlockHeight} / lastValid=${freshBh.lastValidBlockHeight}`
      );

      if (currentBlockHeight > freshBh.lastValidBlockHeight) {
        expired = true;
        break;
      }

      await sleep(150);
    }
  } finally {
    try {
      blastStats = await stopBlast(sig);
    } catch (e: any) {
      console.warn(`   ⚠️ stopBlast failed: ${errStr(e)}`);
    }
  }

  const confirmMs = performance.now() - t0;

  if (confirmed) {
    console.log(`   ✅ Confirmed / landed in ${confirmMs.toFixed(0)}ms`);
  } else if (expired) {
    console.log(`   ⏱ Blockhash expired before confirmation`);
  } else {
    console.log(`   ⏱ Not confirmed before exit condition`);
  }

  console.log(
    `   Blast: ${blastStats.totalSends} sends` +
    `  |  ${blastStats.totalReached} validators reached` +
    `  |  ${blastStats.elapsedMs}ms active`
  );

  if (confirmed) {
    console.log(`   🔗 https://solscan.io/tx/${sig}`);
  }

  console.log('\n━━━━━━━━━━━━━━━━  Slot Delta  ━━━━━━━━━━━━━━━━');
  if (landedSlot <= 0) {
    landedSlot = await getLandedSlot(sig);
  }

  if (landedSlot > 0) {
    const deltaBlast = landedSlot - blastStartSlot;
    const deltaBh = landedSlot - freshBh.slot;
    const label =
      deltaBlast <= 0 ? '🎯 ZERO-SLOT'
      : deltaBlast === 1 ? '✅ 1-slot'
      : deltaBlast === 2 ? '🟡 2-slot'
      : `⚠️ ${deltaBlast}-slot`;

    console.log(`\n   ${label}`);
    console.log(`   From blast : ${deltaBlast} slot(s)`);
    console.log(`   From BH    : ${deltaBh} slot(s)  (includes ${blastBhLag}-slot BH lag)`);
    console.log(`\n   BH slot ${freshBh.slot} → blast slot ${blastStartSlot} → landed slot ${landedSlot}`);
  } else {
    console.log('\n   ⚠️ Could not fetch landed slot — transaction likely dropped or expired');
  }

  let fin: any = {};
  try {
    const r = await fetch('http://127.0.0.1:7777/status');
    fin = await r.json();
  } catch {}

  const fp = fin.perf ?? {};
  const fws = fin.ws ?? {};
  const fhft = fin.hftTiming ?? {};

  console.log('\n━━━━━━━━━━━━━━━━  Server Stats  ━━━━━━━━━━━━━━━━');
  console.log(`   Blast fires : ${fp.totalBlastFires ?? '?'}  |  avg reached: ${fp.avgTpuReached ?? '?'} validators/send`);
  console.log(`   P50 / P95   : ${fp.p50SendMs ?? '?'}ms / ${fp.p95SendMs ?? '?'}ms`);
  console.log(`   WS Primary  : ${fws.primary?.connected ?? '?'} fires: ${fws.primary?.slotFires ?? 0} zombies: ${fws.primary?.zombies ?? 0}`);
  console.log(`   WS Secondary: ${fws.secondary?.connected ?? '?'} fires: ${fws.secondary?.slotFires ?? 0} zombies: ${fws.secondary?.zombies ?? 0}`);
  console.log(`   BH via WS   : ${fws.bhUpdates ?? 0} blockNotifications | providers: ${JSON.stringify(fws.providerHits ?? {})}`);
  if (fhft.avgBhFetchMs !== undefined) {
    console.log(`   BH fetch avg: ${fhft.avgBhFetchMs}ms | WS→send avg: ${fhft.avgWsSlotToSendMs}ms`);
  }

  console.log('\n════════════════════════════════════════\n');
  try { pollClient.destroy(); } catch {}
}

main().catch((e) => {
  console.error('\n❌', errStr(e));
  process.exit(1);
});