import { Client } from 'undici';
import WebSocket from 'ws';

const WS_LOCAL_URL = 'ws://127.0.0.1:7777';

function errStr(e: any): string {
    return e?.message || e?.code || e?.cause?.message || String(e) || 'unknown';
}

async function drainStr(body: any): Promise<string> {
    const c: Buffer[] = [];
    for await (const chunk of body) c.push(chunk as Buffer);
    return c.length === 1 ? c[0].toString() : Buffer.concat(c).toString();
}

const serverClient = new Client('http://127.0.0.1:7777', {
    pipelining: 1,
    keepAliveTimeout: 60_000,
    keepAliveMaxTimeout: 120_000,
    bodyTimeout: 5_000,
    headersTimeout: 3_000,
});

export interface BhResponse {
    blockhash: string;
    lastValidBlockHeight: number;
    slot: number;
    currentSlot: number;
    age_ms: number;
    bhFetchMs: number | null;
}

class LocalBhFeed {
    private ws: WebSocket | null = null;
    private reconnectTimer: NodeJS.Timeout | null = null;
    private latestBh: BhResponse | null = null;
    private latestUpdatedAt = 0;
    private connected = false;
    private started = false;
    private readonly reconnectMs = 1000;

    start(): void {
        if (this.started) return;
        this.started = true;
        this.connect();
    }

    private connect(): void {
        try {
            this.ws = new WebSocket(WS_LOCAL_URL, { handshakeTimeout: 5000 });

            this.ws.on('open', () => {
                this.connected = true;
                console.log('[BH-FEED] ✅ Local WS connected');
            });

            this.ws.on('message', (raw: Buffer) => {
                try {
                    const msg = JSON.parse(raw.toString()) as any;
                    if (msg.type !== 'bh' || !msg.blockhash) return;

                    this.latestBh = {
                        blockhash: msg.blockhash,
                        lastValidBlockHeight: msg.lastValidBlockHeight,
                        slot: msg.slot,
                        currentSlot: msg.currentSlot,
                        age_ms: msg.age_ms,
                        bhFetchMs: msg.bhFetchMs ?? null,
                    };
                    this.latestUpdatedAt = Date.now();
                } catch (e) {
                    console.warn('[BH-FEED] message parse error:', errStr(e));
                }
            });

            this.ws.on('close', () => {
                this.connected = false;
                console.warn('[BH-FEED] Local WS closed, reconnecting...');
                this.scheduleReconnect();
            });

            this.ws.on('error', (e) => {
                this.connected = false;
                console.warn('[BH-FEED] Local WS error:', errStr(e));
            });
        } catch (e) {
            console.warn('[BH-FEED] connect failed:', errStr(e));
            this.scheduleReconnect();
        }
    }

    private scheduleReconnect(): void {
        if (this.reconnectTimer) return;
        this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null;
            this.connect();
        }, this.reconnectMs);
    }

    getCached(): (BhResponse & { cachedAgeMs: number }) | null {
        if (!this.latestBh) return null;
        return {
            ...this.latestBh,
            cachedAgeMs: Date.now() - this.latestUpdatedAt,
        };
    }

    async getFresh(maxAge = 400, timeoutMs = 10_000): Promise<BhResponse> {
        const start = Date.now();

        while (Date.now() - start < timeoutMs) {
            const cached = this.getCached();
            if (cached && cached.cachedAgeMs <= maxAge) {
                return {
                    blockhash: cached.blockhash,
                    lastValidBlockHeight: cached.lastValidBlockHeight,
                    slot: cached.slot,
                    currentSlot: cached.currentSlot,
                    age_ms: cached.cachedAgeMs,
                    bhFetchMs: cached.bhFetchMs,
                };
            }

            await new Promise((r) => setTimeout(r, 10));
        }

        const { body, statusCode } = await serverClient.request({
            method: 'GET',
            path: '/blockhash',
        });

        if (statusCode !== 200) {
            throw new Error(`HTTP ${statusCode} from /blockhash`);
        }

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

    isConnected(): boolean {
        return this.connected;
    }

    stop(): void {
        try { this.ws?.close(); } catch { }
        this.ws = null;
        this.connected = false;
        if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
        this.started = false;
    }
}

export const localBhFeed = new LocalBhFeed();

export function startLocalBhFeed(): void {
    localBhFeed.start();
}

export async function getFreshBlockhashPersistent(
    maxAge = 400,
    timeoutMs = 10_000
): Promise<BhResponse> {
    return localBhFeed.getFresh(maxAge, timeoutMs);
}