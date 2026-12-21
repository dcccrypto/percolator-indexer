/**
 * Owner-unknown drops are recoverable (audit I-1, N2 residual): a transaction whose dex-less instruction (relay crank, account close, market
 * activation, LP vault op) could not be attributed because the owning creation row was not recorded yet is NOT marked seen, so a later pass
 * reads it again and decodes it with the rows recorded by then. Every writer dedupes on its own key, so a repeat records nothing twice.
 * The re-read is bounded: after `max` passes the transaction is marked seen like any other (the history never had the owning row).
 */
export function ownerUnknownGate(max: number): { keepOpen(signature: string, unknownCount: number): boolean } {
  const tries = new Map<string, number>();
  return {
    keepOpen(signature, unknownCount) {
      if (unknownCount <= 0 || max <= 0) { tries.delete(signature); return false; }
      const n = (tries.get(signature) ?? 0) + 1;
      if (n > max) { tries.delete(signature); return false; }
      tries.set(signature, n);
      return true;
    },
  };
}
