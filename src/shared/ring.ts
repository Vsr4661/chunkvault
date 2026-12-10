import { createHash } from 'node:crypto';

function position(key: string): number {
  return createHash('md5').update(key).digest().readUInt32BE(0);
}

/**
 * Consistent hash ring with virtual nodes.
 *
 * Each node is placed on the ring `vnodes` times so load spreads evenly.
 * A chunk's replicas are the first N distinct nodes found walking clockwise
 * from the chunk's position. Adding or removing a node only moves the chunks
 * next to it, instead of reshuffling everything like `hash % nodeCount` would.
 */
export class HashRing {
  private readonly points: { pos: number; id: string }[];

  constructor(nodeIds: string[], vnodes = 64) {
    this.points = nodeIds
      .flatMap((id) => Array.from({ length: vnodes }, (_, i) => ({ pos: position(`${id}#${i}`), id })))
      .sort((a, b) => a.pos - b.pos);
  }

  /** Up to `n` distinct node ids for `key`, in preference order. */
  pick(key: string, n: number): string[] {
    const out: string[] = [];
    if (this.points.length === 0) return out;
    const target = position(key);
    let lo = 0;
    let hi = this.points.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (this.points[mid]!.pos < target) lo = mid + 1;
      else hi = mid;
    }
    for (let i = 0; i < this.points.length && out.length < n; i++) {
      const id = this.points[(lo + i) % this.points.length]!.id;
      if (!out.includes(id)) out.push(id);
    }
    return out;
  }
}
