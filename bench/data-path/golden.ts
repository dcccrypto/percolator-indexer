/** digests of a replay: one sha256 per table and per API answer (key order and the additive fields markAgeMs / indexed_at ignored) */
import crypto from "node:crypto";
const canon = (o: unknown): unknown => (Array.isArray(o) ? o.map(canon) : o && typeof o === "object" ? Object.fromEntries(Object.entries(o as Record<string, unknown>).filter(([k]) => k !== "markAgeMs" && k !== "indexedAt" && k !== "indexed_at").sort(([a], [b]) => (a < b ? -1 : 1)).map(([k, v]) => [k, canon(v)])) : o);
const sha = (o: unknown) => crypto.createHash("sha256").update(JSON.stringify(canon(o))).digest("hex").slice(0, 16);
export function digests(result: { label: string; tables: Record<string, unknown>; answers: Record<string, unknown> }[]) {
  return Object.fromEntries(result.map((r) => [r.label, {
    tables: Object.fromEntries(Object.entries(r.tables).map(([k, v]) => [k, { rows: (v as unknown[]).length, sha: sha(v) }])),
    answers: Object.fromEntries(Object.entries(r.answers).map(([k, v]) => [k, sha(v)])),
  }]));
}
