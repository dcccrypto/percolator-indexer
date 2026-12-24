/**
 * The rewrite's PropAMM quote, restated from percolator-lean `Percolator/PropAmm/{Quote,Discount,Records}.lean`: its answer is a pure function of
 * the request (in the transaction's inner instructions) and the context's settings. Used when the context account was overwritten by a later trade
 * (ingest.ts proves first that the settings did not change since).
 */
import { RwReqOff, RwReqRow, u64 } from "./layout.js";

export const PROP_AMM_CTX_SIZE = 272;
export const PropAmmOff = { seq: 8, quotesBase: 16, quoteStride: 16, owner: 144, halfSpreadBps: 176, impactBps: 184, maxFillQty: 192 } as const;
/** instruction tag of a quote (the only one that leaves the settings alone) */
export const PROP_AMM_QUOTE = 2;

const BPS = 10_000n, POS = 1_000_000n;
const min = (a: bigint, b: bigint) => (a < b ? a : b);

/** the context as this request leaves it, given the settings in `ctx`; null when the bytes or the request are not a PropAMM's */
export function propAmmAnswer(ctx: Uint8Array | null | undefined, request: Uint8Array): Uint8Array | null {
  if (!ctx || ctx.length !== PROP_AMM_CTX_SIZE) return null;
  const count = request[RwReqOff.count];
  if (request[0] !== PROP_AMM_QUOTE || count < 1 || count > 8 || request.length < RwReqOff.rowsBase + RwReqOff.rowStride * count) return null;
  const rows = Array.from({ length: count }, (_, j) => {
    const o = RwReqOff.rowsBase + RwReqOff.rowStride * j;
    return { buys: request[o + RwReqRow.takerBuys], qty: u64(request, o + RwReqRow.qty), mark: u64(request, o + RwReqRow.mark), band: u64(request, o + 32) };
  });
  const spread = u64(ctx, PropAmmOff.halfSpreadBps), impact = u64(ctx, PropAmmOff.impactBps), maxFill = u64(ctx, PropAmmOff.maxFillQty);
  const value = (side: boolean, buys: number) => rows.filter((r) => (r.buys === buys) === side).reduce((s, r) => s + min(r.qty, maxFill) * r.mark, 0n);
  const out = Uint8Array.from(ctx);
  const view = new DataView(out.buffer);
  view.setBigUint64(PropAmmOff.seq, u64(request, RwReqOff.number), true);
  rows.forEach((r, j) => {
    const mine = value(true, r.buys), other = value(false, r.buys), half = spread / 2n;
    const discounted = mine === 0n || other === 0n ? spread : spread - (mine <= other ? half : min(half, (other * half) / mine));
    const qty = min(r.qty, maxFill);
    const delta = (r.mark * min(discounted + (qty * impact) / POS, r.band)) / BPS;
    const price = r.buys !== 0 ? r.mark + delta : r.mark > delta ? r.mark - delta : 1n;
    view.setBigUint64(PropAmmOff.quotesBase + j * PropAmmOff.quoteStride, price, true);
    view.setBigUint64(PropAmmOff.quotesBase + j * PropAmmOff.quoteStride + 8, qty, true);
  });
  return out;
}
