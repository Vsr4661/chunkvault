import { createHmac, randomBytes, scrypt, timingSafeEqual } from 'node:crypto';
import { promisify } from 'node:util';

const scryptAsync = promisify(scrypt) as (password: string, salt: Buffer, keylen: number) => Promise<Buffer>;

/** Passwords are stored as `scrypt$<salt>$<hash>`; scrypt is deliberately slow to resist brute force. */
export async function hashPassword(password: string): Promise<string> {
  const salt = randomBytes(16);
  const hash = await scryptAsync(password, salt, 32);
  return `scrypt$${salt.toString('base64url')}$${hash.toString('base64url')}`;
}

export async function verifyPassword(password: string, stored: string): Promise<boolean> {
  const [scheme, salt, hash] = stored.split('$');
  if (scheme !== 'scrypt' || !salt || !hash) return false;
  const expected = Buffer.from(hash, 'base64url');
  const actual = await scryptAsync(password, Buffer.from(salt, 'base64url'), expected.length);
  return timingSafeEqual(actual, expected);
}

function hmac(secret: string, data: string): string {
  return createHmac('sha256', secret).update(data).digest('base64url');
}

export function safeEqual(a: string, b: string): boolean {
  const x = Buffer.from(a);
  const y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}

/** A stateless signed token: base64url(JSON payload) + "." + HMAC. Used for login sessions. */
export function signToken(secret: string, payload: Record<string, unknown>, ttlMs: number): string {
  const body = Buffer.from(JSON.stringify({ ...payload, exp: Date.now() + ttlMs })).toString('base64url');
  return `${body}.${hmac(secret, `session:${body}`)}`;
}

export function verifyToken<T extends Record<string, unknown>>(secret: string, token: string): (T & { exp: number }) | null {
  const [body, sig] = token.split('.');
  if (!body || !sig || !safeEqual(sig, hmac(secret, `session:${body}`))) return null;
  try {
    const payload = JSON.parse(Buffer.from(body, 'base64url').toString('utf8')) as T & { exp: number };
    return payload.exp > Date.now() ? payload : null;
  } catch {
    return null;
  }
}

/**
 * Capability tokens, like S3 presigned URLs: proof that the metadata server
 * authorised one operation on one object until a deadline. Storage nodes check
 * them with the shared cluster secret, without calling the metadata server.
 *
 * Format: `<expiry ms>.<hmac(scope:object:expiry)>`
 */
export function signGrant(secret: string, scope: string, object: string, ttlMs: number): string {
  const exp = Date.now() + ttlMs;
  return `${exp}.${hmac(secret, `${scope}:${object}:${exp}`)}`;
}

export function verifyGrant(secret: string, scope: string, object: string, grant: string | undefined | null): boolean {
  if (!grant) return false;
  const [expText, sig] = grant.split('.');
  const exp = Number(expText);
  if (!sig || !Number.isFinite(exp) || exp < Date.now()) return false;
  return safeEqual(sig, hmac(secret, `${scope}:${object}:${exp}`));
}

export function randomToken(bytes = 18): string {
  return randomBytes(bytes).toString('base64url');
}

/**
 * Proof of upload. A storage node returns this after it has stored and
 * hash-verified a chunk sent under `grant`. The metadata server only lets a
 * user commit a chunk they do not already own if they present a valid
 * receipt, so knowing a chunk's hash is not enough to claim its content.
 */
export function receiptFor(secret: string, chunkId: string, grant: string): string {
  return hmac(secret, `receipt:${chunkId}:${grant}`);
}
