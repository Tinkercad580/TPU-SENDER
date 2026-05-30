// backend/tpu-sender/tpu-client.ts — v28-ws-hft (tuned)
// Changes from v26-final:
//   1. resolveAddrs() deduplicates by PUBKEY first — Solana assigns 4 consecutive
//      slots per validator, so raw slot iteration gives only N/4 unique validators.
//      Iterates until TPU_FANOUT_UNIQUE distinct pubkeys are collected.
//   2. LEADER_PREFETCH: 32 → 128  (covers 32 unique validators × 4 slots each)
//   3. TPU_FANOUT_UNIQUE = 32 distinct validators per send
//   4. LEADER_REFRESH_SLOTS: 3 → 1  (refresh every slot, event-driven from WS)
//   5. Dual HTTP clients: nodeClient (Chainstack) for getClusterNodes,
//      rpcClient (Helius) for getSlotLeaders + getSlot
//   6. refreshLeadersIfNeeded() — called from WS slot handler in sender-server,
//      replaces the 1.2s setInterval entirely
//   7. startBackgroundRefresh() only runs the 28s node refresh — leaders are WS-driven
//   8. stats() adds uniqueResolved, addrResolved, lastLeaderRefreshSlot, udpErrorsConnRefused fields
//   9. destroy() cleans up both HTTP clients
//  10. NEW: resolveAddrs/includeCurrent flag so first blast can include current leader

import * as dgram from 'dgram';
import { Client } from 'undici';

// ── Constants ─────────────────────────────────────────────────────────────────
const TPU_FANOUT_UNIQUE    = 32;   // unique validators to target per send
const LEADER_PREFETCH      = 128;  // slots to fetch (128 slots = ~32 unique validators × 4)
const NODE_REFRESH_MS      = 28_000;
const LEADER_REFRESH_SLOTS = 1;    // refresh leaders every 1 slot (WS-driven, not timer)

// ── Types ─────────────────────────────────────────────────────────────────────
export interface TpuStats {
  nodeMapSize:           number;
  nodeWithTpu:           number;
  leaderQueueSize:       number;
  scheduleBaseSlot:      number;
  currentSlot:           number;
  sends:                 number;
  udpErrors:             number;
  udpErrorsConnRefused:  number;
  leaderHits:            number;
  leaderMiss:            number;
  lastNodeRefreshMs:     number;
  lastLeaderRefreshMs:   number;
  lastLeaderRefreshSlot: number;
  lastResolvedAddrs:     string[];
  uniqueResolved:        number;
  addrResolved:          number;
  leaderRefreshMode:     string;
}

interface NodeInfo {
  tpu: string | null;
}

// ── TpuClient ─────────────────────────────────────────────────────────────────
export class TpuClient {
  // Chainstack — used only for getClusterNodes (heavy, 28s cadence)
  private nodeClient: Client;
  private nodePath:   string;

  // Helius — used for getSlotLeaders + getSlot (low-latency path)
  private rpcClient:  Client;
  private rpcPath:    string;

  private socket: dgram.Socket;

  private nodeMap             = new Map<string, NodeInfo>();
  private leaderSchedule:     string[]  = [];
  private leaderScheduleSlot  = 0;
  private lastLeaderRefreshSlot = 0;
  private nodeRefreshedAt     = 0;
  private leaderRefreshedAt   = 0;
  private lastResolvedAddrs:  string[] = [];
  private nodeWithTpu         = 0;
  private _uniqueResolved     = 0;
  private _addrResolved       = 0;

  // Exposed to sender-server for slot tracking
  currentSlot           = 0;
  sends                 = 0;
  udpErrors             = 0;
  udpErrorsConnRefused  = 0;
  leaderHits            = 0;
  leaderMiss            = 0;

  // ── Constructor ─────────────────────────────────────────────────────────────
  // sender-server.ts calls: new TpuClient(CHAINSTACK_HOST, CHAINSTACK_RPC_PATH, HELIUS_HOST, HELIUS_RPC_PATH)
  constructor(
    nodercHost: string, nodercPath: string,   // Chainstack — for getClusterNodes
    rpcHost:    string, rpcPath:    string,   // Helius    — for getSlotLeaders + getSlot
  ) {
    this.nodeClient = new Client(nodercHost, {
      pipelining:          0,
      keepAliveTimeout:    90_000,
      keepAliveMaxTimeout: 180_000,
      bodyTimeout:         8_000,    // getClusterNodes is a large response
      headersTimeout:      3_000,
    });
    this.nodePath = nodercPath;

    this.rpcClient = new Client(rpcHost, {
      pipelining:          2,
      keepAliveTimeout:    90_000,
      keepAliveMaxTimeout: 180_000,
      bodyTimeout:         4_000,
      headersTimeout:      2_000,
    });
    this.rpcPath = rpcPath;

    this.socket = dgram.createSocket({ type: 'udp4', reuseAddr: true });
    this.socket.on('error', () => {});
    this.socket.bind();
  }

  // ── Internal RPC helpers ──────────────────────────────────────────────────
  private async rpcCall(method: string, params: any[]): Promise<any> {
    const body = JSON.stringify({ jsonrpc: '2.0', id: method, method, params });
    const { body: rb, statusCode } = await this.rpcClient.request({
      method:  'POST',
      path:    this.rpcPath,
      headers: {
        'content-type':   'application/json',
        'content-length': String(Buffer.byteLength(body)),
      },
      body,
    });
    const c: Buffer[] = [];
    for await (const chunk of rb) c.push(chunk as Buffer);
    const j = JSON.parse(Buffer.concat(c).toString()) as any;
    if (statusCode !== 200 || j.error) throw new Error(j.error?.message ?? `HTTP ${statusCode}`);
    return j.result;
  }

  private async nodeRpcCall(method: string, params: any[]): Promise<any> {
    const body = JSON.stringify({ jsonrpc: '2.0', id: method, method, params });
    const { body: rb, statusCode } = await this.nodeClient.request({
      method:  'POST',
      path:    this.nodePath,
      headers: {
        'content-type':   'application/json',
        'content-length': String(Buffer.byteLength(body)),
      },
      body,
    });
    const c: Buffer[] = [];
    for await (const chunk of rb) c.push(chunk as Buffer);
    const j = JSON.parse(Buffer.concat(c).toString()) as any;
    if (statusCode !== 200 || j.error) throw new Error(j.error?.message ?? `HTTP ${statusCode}`);
    return j.result;
  }

  // ── Topology refresh ──────────────────────────────────────────────────────
  // getClusterNodes via Chainstack — only runs every 28s, large payload
  async refreshNodes(): Promise<void> {
    if (Date.now() - this.nodeRefreshedAt < NODE_REFRESH_MS) return;
    try {
      const nodes = await this.nodeRpcCall('getClusterNodes', []) as Array<{
        pubkey: string; tpu?: string | null;
      }>;
      this.nodeMap.clear();
      let withTpu = 0;
      for (const n of nodes) {
        this.nodeMap.set(n.pubkey, { tpu: n.tpu ?? null });
        if (n.tpu) withTpu++;
      }
      this.nodeWithTpu     = withTpu;
      this.nodeRefreshedAt = Date.now();
    } catch { /* stale cache is fine */ }
  }

  // getSlotLeaders via Helius — latency-sensitive, called from WS slot events
  async refreshLeaders(currentSlot: number): Promise<void> {
    try {
      const leaders = await this.rpcCall(
        'getSlotLeaders', [currentSlot, LEADER_PREFETCH]
      ) as string[];
      this.leaderSchedule        = leaders;
      this.leaderScheduleSlot    = currentSlot;
      this.lastLeaderRefreshSlot = currentSlot;
      this.leaderRefreshedAt     = Date.now();
    } catch { /* stale cache ok */ }
  }

  // Called from handleSlotNotification() in sender-server — replaces 1.2s setInterval.
  // Only fires an actual RPC call when the slot delta exceeds LEADER_REFRESH_SLOTS.
  async refreshLeadersIfNeeded(currentSlot: number): Promise<void> {
    if (currentSlot - this.lastLeaderRefreshSlot < LEADER_REFRESH_SLOTS) return;
    await this.refreshLeaders(currentSlot);
  }

  // Background refresh — nodes only (28s). Leaders are event-driven via refreshLeadersIfNeeded().
  // Call once after warmup(). Never adds a leader setInterval.
  startBackgroundRefresh(): void {
    setInterval(() => {
      this.refreshNodes().catch(() => {});
    }, NODE_REFRESH_MS);
    // NOTE: no leader setInterval here — driven by WS slot events in sender-server
  }

  // ── Address resolution ────────────────────────────────────────────────────
  // Core fix: deduplicate by PUBKEY first.
  // Solana assigns 4 consecutive slots per validator. Raw index-based fanout
  // hits the same validator 4× before moving on → only N/4 unique validators reached.
  // This version iterates until TPU_FANOUT_UNIQUE distinct pubkeys are collected.
  // NEW: includeCurrent flag lets caller decide whether to include current leader slot.
  private resolveAddrs(
    currentSlot: number,
    includeCurrent: boolean
  ): Array<{ host: string; port: number }> {
    if (this.leaderSchedule.length === 0) return [];

    const offset  = Math.max(0, currentSlot - this.leaderScheduleSlot);
    const startAt = includeCurrent ? offset : offset + 1;

    const seenPubkeys = new Set<string>();
    const seenAddrs   = new Set<string>();
    const addrs: Array<{ host: string; port: number }> = [];

    for (
      let i = startAt;
      i < this.leaderSchedule.length && seenPubkeys.size < TPU_FANOUT_UNIQUE;
      i++
    ) {
      const pubkey = this.leaderSchedule[i];
      if (!pubkey) continue;

      // Deduplicate by pubkey first — skip all repeated 4-slot blocks
      if (seenPubkeys.has(pubkey)) continue;
      seenPubkeys.add(pubkey);

      const node = this.nodeMap.get(pubkey);
      if (!node?.tpu) { this.leaderMiss++; continue; }

      const colonIdx = node.tpu.lastIndexOf(':');
      if (colonIdx === -1) continue;
      const host = node.tpu.slice(0, colonIdx);
      const port = parseInt(node.tpu.slice(colonIdx + 1), 10);
      if (!host || isNaN(port) || port < 1 || port > 65535) continue;

      // Also deduplicate by addr (different pubkeys can share a TPU IP in rare cases)
      const addrKey = `${host}:${port}`;
      if (seenAddrs.has(addrKey)) continue;
      seenAddrs.add(addrKey);

      addrs.push({ host, port });
      this.leaderHits++;
    }

    this._uniqueResolved   = seenPubkeys.size;
    this._addrResolved     = addrs.length;
    this.lastResolvedAddrs = addrs.map(a => `${a.host}:${a.port}`);
    return addrs;
  }

  // ── Send — pure fire-and-forget UDP ──────────────────────────────────────
  // NEW: includeCurrent controls whether current leader is in the fanout.
  async send(
    rawTxBytes: Buffer,
    currentSlot: number,
    includeCurrent = true
  ): Promise<number> {
    this.currentSlot = currentSlot;
    const addrs      = this.resolveAddrs(currentSlot, includeCurrent);
    if (addrs.length === 0) return 0;

    let reached = 0;
    await Promise.all(
      addrs.map(({ host, port }) =>
        new Promise<void>(resolve => {
          this.socket.send(rawTxBytes, port, host, err => {
            if (err) {
              this.udpErrors++;
              if ((err as any).code === 'ECONNREFUSED') this.udpErrorsConnRefused++;
            } else {
              this.sends++;
              reached++;
            }
            resolve();
          });
        })
      )
    );
    return reached;
  }

  // ── UDP egress probe ──────────────────────────────────────────────────────
  // Detects WSL2 / Windows Defender / firewall blocking outbound UDP
  async probeUdp(): Promise<{ ok: boolean; err: string | null }> {
    return new Promise(resolve => {
      this.socket.send(Buffer.from('probe'), 8003, '34.90.235.120', err =>
        resolve(err ? { ok: false, err: err.message } : { ok: true, err: null })
      );
    });
  }

  // ── Warmup — call once before startBackgroundRefresh() ───────────────────
  async warmup(): Promise<void> {
    const slot = await this.rpcCall(
      'getSlot', [{ commitment: 'processed' }]
    ).catch(() => 0) as number;
    this.currentSlot = slot;
    await Promise.all([
      this.refreshNodes(),
      this.refreshLeaders(slot),
    ]);
  }

  // ── Cleanup ───────────────────────────────────────────────────────────────
  destroy(): void {
    try { this.socket.close(); } catch {}
    this.rpcClient.destroy();
    this.nodeClient.destroy();
  }

  // ── Stats ─────────────────────────────────────────────────────────────────
  stats(): TpuStats {
    return {
      nodeMapSize:           this.nodeMap.size,
      nodeWithTpu:           this.nodeWithTpu,
      leaderQueueSize:       this.leaderSchedule.length,
      scheduleBaseSlot:      this.leaderScheduleSlot,
      currentSlot:           this.currentSlot,
      sends:                 this.sends,
      udpErrors:             this.udpErrors,
      udpErrorsConnRefused:  this.udpErrorsConnRefused,
      leaderHits:            this.leaderHits,
      leaderMiss:            this.leaderMiss,
      lastNodeRefreshMs:     Date.now() - this.nodeRefreshedAt,
      lastLeaderRefreshMs:   Date.now() - this.leaderRefreshedAt,
      lastLeaderRefreshSlot: this.lastLeaderRefreshSlot,
      lastResolvedAddrs:     this.lastResolvedAddrs,
      uniqueResolved:        this._uniqueResolved,
      addrResolved:          this._addrResolved,
      leaderRefreshMode:     'ws-slot-driven',
    };
  }
}