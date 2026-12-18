import type { AdapterWsFrame, RelayEvent } from "./types";

export async function fetchWithTimeout(
  url: string,
  init: { method?: string; headers?: Record<string, string>; body?: string } = {},
  timeoutMs = 1500,
): Promise<Response> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...init, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

export async function postJson(url: string, body: unknown, timeoutMs = 1500): Promise<Response> {
  return fetchWithTimeout(
    url,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
    timeoutMs,
  );
}

export interface TransportCallbacks {
  onOpen: () => void;
  onEvent: (event: RelayEvent) => void;
}

/**
 * Bidirectional WebSocket transport to `relay node` (`/ws/events?adapter=paseo-relay`)
 * with exponential-backoff reconnect and HTTP fallback when disconnected.
 */
export class RelayTransport {
  private readonly nodeUrl: string;
  private readonly callbacks: TransportCallbacks;
  private ws: WebSocket | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private backoffMs = 1000;
  private stopped = false;

  constructor(nodeUrl: string, callbacks: TransportCallbacks) {
    this.nodeUrl = nodeUrl;
    this.callbacks = callbacks;
  }

  start(): void {
    this.stopped = false;
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.ws = null;
    }
  }

  /**
   * Send a control frame over the live WebSocket if open; returns false when disconnected
   * so callers can transparently fall back to HTTP.
   */
  sendFrame(frame: AdapterWsFrame): boolean {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      return false;
    }
    try {
      this.ws.send(JSON.stringify(frame));
      return true;
    } catch {
      return false;
    }
  }

  private connect(): void {
    if (this.stopped) return;
    const wsUrl = `${this.nodeUrl.replace(/^https:/, "wss:").replace(/^http:/, "ws:")}/ws/events?adapter=paseo-relay`;

    try {
      const ws = new WebSocket(wsUrl);
      this.ws = ws;

      ws.addEventListener("open", () => {
        this.backoffMs = 1000;
        console.log(`[paseo-relay] connected to ${wsUrl}`);
        this.callbacks.onOpen();
      });

      ws.addEventListener("message", (ev) => {
        const text = typeof ev.data === "string" ? ev.data : String(ev.data);
        try {
          const event = JSON.parse(text) as RelayEvent;
          this.callbacks.onEvent(event);
        } catch {
          // ignore malformed frames
        }
      });

      ws.addEventListener("close", () => {
        this.ws = null;
        this.scheduleReconnect();
      });

      ws.addEventListener("error", () => {
        // close event will trigger reconnect
      });
    } catch {
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect(): void {
    if (this.stopped || this.reconnectTimer) return;
    const delay = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, 15_000);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }
}
