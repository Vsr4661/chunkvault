/**
 * Zone-aware replica selection.
 *
 * `preference` is the hash ring's order for a chunk. We walk it twice: first
 * taking only nodes in zones that do not hold a copy yet, then filling any
 * remaining slots in ring order. With 3 zones and 3 replicas, every chunk
 * survives the loss of a whole zone (rack, power circuit, availability zone).
 * With a single zone this reduces to plain ring order.
 */
export function chooseReplicas(
  preference: string[],
  count: number,
  zoneOf: (id: string) => string,
  existing: string[] = [],
): string[] {
  const out: string[] = [];
  const usedZones = new Set(existing.map(zoneOf));
  const taken = new Set(existing);
  for (const id of preference) {
    if (out.length >= count) break;
    if (taken.has(id) || usedZones.has(zoneOf(id))) continue;
    out.push(id);
    usedZones.add(zoneOf(id));
  }
  for (const id of preference) {
    if (out.length >= count) break;
    if (taken.has(id) || out.includes(id)) continue;
    out.push(id);
  }
  return out;
}
