/**
 * Constant-time string comparison for shared secrets (webhook keys, admin
 * tokens). Both sides are hashed first so neither the content nor the length
 * of the expected value leaks through timing. An empty expected value never
 * matches: an unset secret must not let an empty one in.
 */
import { createHash, timingSafeEqual } from 'node:crypto';

export function secretEquals(provided: string | null | undefined, expected: string | null | undefined): boolean {
  if (!expected || typeof provided !== 'string') return false;
  const a = createHash('sha256').update(provided, 'utf8').digest();
  const b = createHash('sha256').update(expected, 'utf8').digest();
  return timingSafeEqual(a, b);
}

/**
 * Read a request body into memory, refusing once it passes `max` bytes —
 * whether or not the client sent a Content-Length (a chunked upload has none,
 * and arrayBuffer() would buffer all of it). Null = too large.
 */
export async function readBodyCapped(req: Request, max: number): Promise<ArrayBuffer | null> {
  if (!req.body) return new ArrayBuffer(0);
  const reader = req.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > max) {
      await reader.cancel().catch(() => undefined);
      return null;
    }
    chunks.push(value);
  }
  const out = new Uint8Array(total);
  let off = 0;
  for (const ch of chunks) {
    out.set(ch, off);
    off += ch.byteLength;
  }
  return out.buffer;
}
