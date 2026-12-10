import type { IncomingMessage, ServerResponse } from 'node:http';

export class HttpError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

export async function readBody(req: IncomingMessage, limit = 256 * 1024 * 1024): Promise<Buffer> {
  const parts: Buffer[] = [];
  let size = 0;
  for await (const part of req) {
    size += (part as Buffer).length;
    if (size > limit) throw new HttpError(413, 'request body too large');
    parts.push(part as Buffer);
  }
  return Buffer.concat(parts);
}

export async function readJson<T>(req: IncomingMessage): Promise<T> {
  const body = await readBody(req, 16 * 1024 * 1024);
  if (body.length === 0) return {} as T;
  try {
    return JSON.parse(body.toString('utf8')) as T;
  } catch {
    throw new HttpError(400, 'invalid JSON body');
  }
}

export function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(text),
  });
  res.end(text);
}

export type Handler = (
  req: IncomingMessage,
  res: ServerResponse,
  params: string[],
  url: URL,
) => Promise<void> | void;

/** A tiny method + path router. `:name` segments become positional params. */
export class Router {
  private routes: { method: string; re: RegExp; handler: Handler }[] = [];

  add(method: string, pattern: string, handler: Handler): this {
    const re = new RegExp('^' + pattern.replace(/:[a-zA-Z]+/g, '([^/]+)') + '$');
    this.routes.push({ method, re, handler });
    return this;
  }

  /** Returns false when no route matched. */
  async handle(req: IncomingMessage, res: ServerResponse): Promise<boolean> {
    const url = new URL(req.url ?? '/', 'http://localhost');
    for (const route of this.routes) {
      if (route.method !== req.method) continue;
      const match = route.re.exec(url.pathname);
      if (!match) continue;
      try {
        await route.handler(req, res, match.slice(1).map(decodeURIComponent), url);
      } catch (err) {
        const status = err instanceof HttpError ? err.status : 500;
        if (!res.headersSent) sendJson(res, status, { error: (err as Error).message });
        else res.destroy(err as Error);
      }
      return true;
    }
    return false;
  }
}

export async function requestJson<T>(url: string, init: RequestInit = {}, timeoutMs = 10_000): Promise<T> {
  const res = await fetch(url, { ...init, signal: AbortSignal.timeout(timeoutMs) });
  const text = await res.text();
  if (!res.ok) {
    let message = text;
    try {
      message = (JSON.parse(text) as { error?: string }).error ?? text;
    } catch {
      // not JSON; keep the raw text
    }
    throw new HttpError(res.status, `${init.method ?? 'GET'} ${url} failed (${res.status}): ${message}`);
  }
  return (text ? JSON.parse(text) : {}) as T;
}

export function jsonInit(method: string, body: unknown): RequestInit {
  return {
    method,
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  };
}

/** Node's fetch accepts Buffers as a body; the DOM typings are just stricter than the runtime. */
export function bytesBody(data: Uint8Array): BodyInit {
  return data as unknown as BodyInit;
}
