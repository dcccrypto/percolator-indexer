/**
 * Two-process SQLite lock contention tests against a single database file, reproducing the AWS devnet
 * `pass failed: database is locked` failure where Litestream v0.5.21 holds a write barrier
 * (`INSERT INTO _litestream_lock`) during its periodic passive checkpoint / snapshot beside `indexer`.
 */
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { PublicKey } from "@solana/web3.js";
import { programsFromJson, type RpcCall } from "../../src/lean/ingest.js";
import { RW_MARKET_SIZE, RwMktOff } from "../../src/lean/layout.js";
import { Indexer } from "../../src/lean/live.js";
import { LocalLeanStore } from "../../src/lean/local-store.js";
import { MarketData } from "../../src/lean/marketData.js";

process.env.NETWORK ??= "devnet";

const pk = (n: number) => {
  const b = new Uint8Array(32);
  b[0] = n & 0xff;
  b[1] = (n >> 8) & 0xff;
  b[31] = 1;
  return new PublicKey(b).toBase58();
};

const CORE = pk(1), DEX = pk(2), MKT = pk(3), ORACLE = pk(4), RELAY = pk(5), RELAY_CFG = pk(6), SRC = pk(7), PAYER = pk(8);
process.env.PROGRAM_ID ??= CORE;

function tmpDb(): { dir: string; file: string; cleanup: () => void } {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lean-lock-"));
  const file = path.join(dir, "lean.sqlite");
  return { dir, file, cleanup: () => fs.rmSync(dir, { recursive: true, force: true }) };
}

const B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
function b58(bytes: Uint8Array): string {
  let n = BigInt("0x" + (Buffer.from(bytes).toString("hex") || "0")), out = "";
  while (n > 0n) { out = B58[Number(n % 58n)] + out; n /= 58n; }
  for (const b of bytes) { if (b !== 0) break; out = "1" + out; }
  return out;
}

/** Build a parsed RPC tx whose decode queries `positionContext.ownsAccount` (SELECT) before writing (INSERT). */
function parsedCrankTx(slot: number, priceE6: bigint, blockTime = 1_800_000_000) {
  const upd = new Uint8Array(18);
  const dv = new DataView(upd.buffer);
  upd[0] = 4; // Core Op 4 UpdatePrice
  dv.setBigUint64(1, priceE6, true);
  upd[9] = 0;
  dv.setBigUint64(10, 0n, true);
  return {
    slot,
    blockTime,
    meta: { err: null, logMessages: [], preTokenBalances: [], postTokenBalances: [], innerInstructions: [{ index: 0, instructions: [{ programId: CORE, accounts: [MKT, ORACLE], data: b58(upd) }] }] },
    transaction: {
      message: {
        accountKeys: [
          { pubkey: PAYER, signer: true, writable: true },
          { pubkey: RELAY_CFG, signer: false, writable: true },
          { pubkey: MKT, signer: false, writable: true },
          { pubkey: SRC, signer: false, writable: false },
          { pubkey: ORACLE, signer: false, writable: false },
          { pubkey: CORE, signer: false, writable: false },
          { pubkey: RELAY, signer: false, writable: false },
        ],
        instructions: [{ programId: RELAY, accounts: [RELAY_CFG, MKT, SRC, ORACLE, CORE, PAYER], data: b58(new Uint8Array([3])) }],
      },
    },
  };
}

function marketAccountBytes(oracleSlot: bigint, markPrice: bigint): Uint8Array {
  const b = new Uint8Array(RW_MARKET_SIZE);
  b.set(Buffer.from("MKTP"), 0);
  b.set(new PublicKey(DEX).toBytes(), RwMktOff.dex);
  b.set(new PublicKey(ORACLE).toBytes(), RwMktOff.oracleAuth);
  const dv = new DataView(b.buffer);
  dv.setBigUint64(RwMktOff.markPrice, markPrice, true);
  dv.setBigUint64(RwMktOff.lastOracleSlot, oracleSlot, true);
  b[RwMktOff.status] = 0;
  return b;
}

/**
 * Spawn a second Node process on the SAME SQLite file that mimics Litestream v0.5.21's checkpoint write barrier
 * (`db.go:3165-3229`): takes the WAL write lock via `INSERT INTO _litestream_lock`, holds it for `holdMs`,
 * rolls back, and commits `_litestream_seq`. Resolves once the lock is actively held.
 */
function startLitestreamBarrier(dbFile: string, holdMs: number): Promise<{ done: Promise<void> }> {
  const script = `
    const { DatabaseSync } = require("node:sqlite");
    const db = new DatabaseSync(process.argv[1]);
    db.exec("PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;");
    db.exec("CREATE TABLE IF NOT EXISTS _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER); CREATE TABLE IF NOT EXISTS _litestream_lock (id INTEGER);");
    db.exec("BEGIN; INSERT INTO _litestream_lock (id) VALUES (1);");
    process.stdout.write("LOCKED\\n");
    setTimeout(() => {
      db.exec("ROLLBACK;");
      db.exec("INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) ON CONFLICT(id) DO UPDATE SET seq = seq + 1;");
      db.close();
      process.stdout.write("DONE\\n");
    }, Number(process.argv[2]));
  `;
  const child = spawn(process.execPath, ["-e", script, dbFile, String(holdMs)], { stdio: ["ignore", "pipe", "pipe"] });
  return new Promise((resolve, reject) => {
    let err = "";
    let started = false;
    const done = new Promise<void>((resDone, rejDone) => {
      child.stderr.on("data", (d) => { err += String(d); });
      child.stdout.on("data", (d) => {
        const s = String(d);
        if (!started && s.includes("LOCKED")) {
          started = true;
          resolve({ done });
        }
      });
      child.on("error", (e) => { if (!started) reject(e); rejDone(e); });
      child.on("exit", (code) => {
        if (code !== 0) {
          const e = new Error(`barrier child exited ${code}: ${err}`);
          if (!started) reject(e);
          rejDone(e);
        } else {
          resDone();
        }
      });
    });
  });
}

/** Seed a store with a known market_created event so `ownsAccount(MKT)` matches via SELECT inside transactions. */
function seedStore(dbFile: string): LocalLeanStore {
  const store = new LocalLeanStore(dbFile);
  store.db.prepare(
    "INSERT OR IGNORE INTO lean_events (signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time, row) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
  ).run("seedCreate", 0, 0, "market_created", MKT, PAYER, MKT, null, 100, "2026-12-30T00:00:00.000Z", JSON.stringify({ kind: "market_created", slab_address: MKT }));
  store.markSeen("seedCreate", 100);
  store.setMeta("backfilled", "2026-12-30T00:00:00.000Z");
  store.setMeta(`listed:${RELAY}`, "100");
  return store;
}

describe("two-process SQLite lock contention (Litestream beside indexer)", () => {
  it("Indexer.pass() waits out a 150ms Litestream write barrier instead of failing in 0ms on deferred read->write upgrade", async () => {
    const { file, cleanup } = tmpDb();
    const store = seedStore(file);
    try {
      const programs = programsFromJson({ core: CORE, feedRelay: RELAY, dex: DEX, coreRules: "rewrite-v1" });
      const txs = new Map<string, ReturnType<typeof parsedCrankTx>>([["crankSig1", parsedCrankTx(200, 100_000_000n)]]);
      const rpc: RpcCall = async (method, params) => {
        if (method === "getSignaturesForAddress") {
          return [
            { signature: "crankSig1", slot: 200, err: null },
            { signature: "seedCreate", slot: 100, err: null },
          ];
        }
        if (method === "getTransaction") return txs.get(params[0] as string) ?? null;
        throw new Error(`unexpected rpc ${method}`);
      };
      const logs: string[] = [];
      const indexer = new Indexer({ store, rpc, programs, sources: [RELAY], pollMs: 60_000, log: (l) => logs.push(l) });
      // Warm dynamic import used inside ingestLean so the 150ms barrier overlaps store.transaction() directly.
      await import("../../src/services/leanRecorder.js");

      const barrier = await startLitestreamBarrier(file, 150);
      const report = await indexer.pass();
      await barrier.done;

      expect(logs.filter((l) => l.includes("pass failed"))).toEqual([]);
      expect(report).not.toBeNull();
      expect(report!.events).toBe(1);
      expect(store.seen("crankSig1")).toBe(true);
    } finally {
      store.db.close();
      cleanup();
    }
  }, 15_000);

  it("LocalLeanStore.dropTransaction() waits out a 150ms Litestream write barrier", async () => {
    const { file, cleanup } = tmpDb();
    const store = seedStore(file);
    try {
      store.db.prepare(
        "INSERT INTO lean_events (signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time, row) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
      ).run("dropSig1", 0, 0, "relay_crank", MKT, PAYER, MKT, "0", 205, "2026-12-30T00:01:00.000Z", JSON.stringify({ kind: "relay_crank" }));
      store.markSeen("dropSig1", 205);

      const barrier = await startLitestreamBarrier(file, 150);
      const changed = store.dropTransaction("dropSig1");
      await barrier.done;

      expect(changed).toBeGreaterThanOrEqual(2);
      expect(store.seen("dropSig1")).toBe(false);
    } finally {
      store.db.close();
      cleanup();
    }
  }, 15_000);

  it("LocalLeanStore.rereadFastFills() waits out a 150ms Litestream write barrier", async () => {
    const { file, cleanup } = tmpDb();
    const store = seedStore(file);
    try {
      store.db.prepare(
        "INSERT INTO lean_events (signature, ix_index, inner_index, kind, slab_address, actor, subject, amount, slot, block_time, row) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
      ).run("ffSig1", 0, 0, "unresolved_fill", MKT, null, null, null, 210, "2026-12-30T00:02:00.000Z", JSON.stringify({ kind: "unresolved_fill", detail: { reason: "Core Trade under RiskController op 14 missing" } }));
      store.markSeen("ffSig1", 210);

      const barrier = await startLitestreamBarrier(file, 150);
      const n = store.rereadFastFills();
      await barrier.done;

      expect(n).toBe(1);
      expect(store.seen("ffSig1")).toBe(false);
    } finally {
      store.db.close();
      cleanup();
    }
  }, 15_000);

  it("Indexer.pass() and MarketData.flush() ride out a 1300ms checkpoint barrier (exceeding old 1000ms busy_timeout)", async () => {
    const { file, cleanup } = tmpDb();
    const store = seedStore(file);
    try {
      const programs = programsFromJson({ core: CORE, feedRelay: RELAY, dex: DEX, coreRules: "rewrite-v1" });
      const data = new MarketData(store.db, {}, [{ market: MKT }], () => 1_800_000_000_000);
      const txs = new Map<string, ReturnType<typeof parsedCrankTx>>([["crankLong1", parsedCrankTx(300, 105_000_000n)]]);
      const rpc: RpcCall = async (method, params) => {
        if (method === "getSignaturesForAddress") {
          return [
            { signature: "crankLong1", slot: 300, err: null },
            { signature: "seedCreate", slot: 100, err: null },
          ];
        }
        if (method === "getTransaction") return txs.get(params[0] as string) ?? null;
        throw new Error(`unexpected rpc ${method}`);
      };
      const logs: string[] = [];
      const indexer = new Indexer({ store, rpc, programs, sources: [RELAY], pollMs: 60_000, log: (l) => logs.push(l) });

      // First: pass() under a 1300ms barrier
      const b1 = await startLitestreamBarrier(file, 1300);
      const report = await indexer.pass();
      await b1.done;
      expect(logs.filter((l) => l.includes("pass failed"))).toEqual([]);
      expect(report).not.toBeNull();
      expect(store.seen("crankLong1")).toBe(true);

      // Second: MarketData.flush() under a 1300ms barrier
      data.apply(MKT, { data: marketAccountBytes(300n, 105_000_000n), owner: CORE }, 300);
      const b2 = await startLitestreamBarrier(file, 1300);
      expect(() => data.flush()).not.toThrow();
      await b2.done;
    } finally {
      store.db.close();
      cleanup();
    }
  }, 20_000);

  it("sustained two-process contention: 15 passes + flushes alongside repeated Litestream barrier/checkpoint/seq cycles", async () => {
    const { file, cleanup } = tmpDb();
    const store = seedStore(file);
    const loopScript = `
      const { DatabaseSync } = require("node:sqlite");
      const db = new DatabaseSync(process.argv[1]);
      db.exec("PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;");
      db.exec("CREATE TABLE IF NOT EXISTS _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER); CREATE TABLE IF NOT EXISTS _litestream_lock (id INTEGER);");
      let stop = false;
      process.on("SIGTERM", () => { stop = true; });
      process.stdout.write("READY\\n");
      const step = () => {
        if (stop) { db.close(); process.exit(0); }
        try {
          db.exec("BEGIN IMMEDIATE; INSERT INTO _litestream_lock (id) VALUES (1);");
          setTimeout(() => {
            try {
              db.exec("ROLLBACK;");
              db.exec("PRAGMA wal_checkpoint(PASSIVE);");
              db.exec("INSERT INTO _litestream_seq (id, seq) VALUES (1, 1) ON CONFLICT(id) DO UPDATE SET seq = seq + 1;");
            } catch {}
            setTimeout(step, 10);
          }, 30);
        } catch {
          setTimeout(step, 10);
        }
      };
      step();
    `;
    const child = spawn(process.execPath, ["-e", loopScript, file], { stdio: ["ignore", "pipe", "pipe"] });
    try {
      await new Promise<void>((resolve, reject) => {
        child.stdout.on("data", (d) => { if (String(d).includes("READY")) resolve(); });
        child.on("error", reject);
      });
      const programs = programsFromJson({ core: CORE, feedRelay: RELAY, dex: DEX, coreRules: "rewrite-v1" });
      const data = new MarketData(store.db, {}, [{ market: MKT }], () => 1_800_000_000_000);
      const sigList: { signature: string; slot: number; err: null }[] = [{ signature: "seedCreate", slot: 100, err: null }];
      const txs = new Map<string, ReturnType<typeof parsedCrankTx>>();
      const rpc: RpcCall = async (method, params) => {
        if (method === "getSignaturesForAddress") return [...sigList];
        if (method === "getTransaction") return txs.get(params[0] as string) ?? null;
        throw new Error(`unexpected rpc ${method}`);
      };
      const logs: string[] = [];
      const indexer = new Indexer({ store, rpc, programs, sources: [RELAY], pollMs: 60_000, log: (l) => logs.push(l) });

      for (let i = 1; i <= 15; i++) {
        const sig = `loopSig${i}`;
        const slot = 400 + i;
        txs.set(sig, parsedCrankTx(slot, 100_000_000n + BigInt(i) * 1000n));
        sigList.unshift({ signature: sig, slot, err: null });
        const rep = await indexer.pass();
        expect(rep, `pass ${i} failed: ${logs.join("; ")}`).not.toBeNull();
        data.apply(MKT, { data: marketAccountBytes(BigInt(slot), 100_000_000n + BigInt(i) * 1000n), owner: CORE }, slot);
        data.flush();
        await new Promise((r) => setTimeout(r, 15));
      }
      expect(logs.filter((l) => l.includes("pass failed"))).toEqual([]);
      for (let i = 1; i <= 15; i++) expect(store.seen(`loopSig${i}`)).toBe(true);
    } finally {
      child.kill("SIGTERM");
      await new Promise((r) => child.once("exit", r));
      store.db.close();
      cleanup();
    }
  }, 20_000);
});
