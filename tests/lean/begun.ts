/** The beginning of a hand-made history: the Dex, these markets and these portfolios are created in it (proof.ts gives no figure for a history whose beginning is not recorded). */
import type { LocalLeanStore } from "../../src/lean/local-store.js";

export async function begun(store: LocalLeanStore, markets: string[], portfolios: string[], owner: string, slot = 1): Promise<void> {
  const e = (kind: string, o: object) => ({ signature: "begun", ix_index: 0, inner_index: 0, kind, slab_address: null, actor: null, subject: null, amount: null, slot, block_time: null, detail: {}, ...o });
  await store.deps().insertLeanEvents([e("dex_init", {}), ...markets.map((m, i) => e("market_created", { slab_address: m, ix_index: i + 1 })), ...portfolios.map((p, i) => e("portfolio_open", { subject: p, actor: owner, ix_index: 100 + i }))] as never);
}
