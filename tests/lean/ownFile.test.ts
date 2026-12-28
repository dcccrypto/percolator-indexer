/**
 * The indexer writes only into files that it made itself (local-store.ts, `DECODER`): a file of another decoder is refused at the start and stays as it is, byte for byte.
 * fixtures/older-file.sql is the file that 66326597 and 70b2c310 (#596) write alike from three recorded devnet transactions, as SQL.
 */
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { DECODER, LocalLeanStore } from "../../src/lean/local-store.js";

const OLD = fs.readFileSync(path.join(__dirname, "fixtures/older-file.sql"), "utf8"), ROOT = path.join(__dirname, "../..");
const dir = () => fs.mkdtempSync(path.join(os.tmpdir(), "lean-own-"));
/** everything beside the file too; `-shm`, SQLite's index of a -wal, is made anew by every reader */
const bytes = (file: string, but = "none") => Object.fromEntries(fs.readdirSync(path.dirname(file)).filter((f) => !f.endsWith(but)).map((f) => [f, createHash("sha256").update(fs.readFileSync(path.join(path.dirname(file), f))).digest("hex")]));
const copy = (file: string, ...ends: string[]) => { const to = path.join(dir(), "x.sqlite"); for (const e of ["", ...ends]) if (fs.existsSync(file + e)) fs.copyFileSync(file + e, to + e); return to; };
const older = (file: string) => { const db = new DatabaseSync(file); db.exec(`PRAGMA journal_mode=WAL; BEGIN; ${OLD} COMMIT;`); return db; };
/** a file of this decoder with some transactions on record, still open */
const own = (file = path.join(dir(), "x.sqlite"), n = 3) => { const s = new LocalLeanStore(file); for (let i = 0; i < n; i++) write(s, i); return s; };
const write = (s: LocalLeanStore, i: number) => { s.db.exec("BEGIN"); s.markSeen(`sig${i}`, i); s.setMeta("last", String(i)); s.db.exec("COMMIT"); };
const last = (s: LocalLeanStore) => { const n = Number(s.db.prepare("SELECT COUNT(*) n FROM seen").get()!.n); expect(s.getMeta("last")).toBe(n ? String(n - 1) : null); return n; };
const opens = (file: string) => { const s = new LocalLeanStore(file); expect(s.getMeta("decoder")).toBe(DECODER); const n = last(s); write(s, n); expect(last(s)).toBe(n + 1); s.db.close(); return n; };
const REFUSED = /^the database file was not made by this version of the indexer \(its decoder: (none|0|unknown, a -wal without its file); this one's: \d+\): refusing, it was left as it is; start with a new --db file, the history is read again from the chain$/;

describe("a file of another decoder is refused, and nothing is written to it", () => {
  const kinds: [string, (file: string) => DatabaseSync][] = [
    ["of 66326597 or #596", older],
    ["of 66326597 or #596, before its first row", (f) => { const db = older(f); db.exec("DELETE FROM trades; DELETE FROM lean_events; DELETE FROM seen; DELETE FROM seats"); return db; }],
    ["with another mark", (f) => { const { db } = own(f); db.exec("UPDATE meta SET v='0' WHERE k='decoder'"); return db; }],
    ["without a mark", (f) => { const { db } = own(f); db.exec("DELETE FROM meta WHERE k='decoder'"); return db; }],
    ["of 66326597 or #596 with the tables of Litestream, as on AWS", (f) => { const db = older(f); db.exec("CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER); CREATE TABLE _litestream_lock (id INTEGER)"); return db; }],
    ["of some other program", (f) => { const db = new DatabaseSync(f); db.exec("PRAGMA journal_mode=WAL; CREATE TABLE notes (a); INSERT INTO notes VALUES (1)"); return db; }],
  ];
  it.each(kinds)("%s", (_, make) => {
    const file = path.join(dir(), "x.sqlite"), db = make(file);
    // its writer is still there, or was killed: the newest rows are in the -wal
    const killed = copy(file, "-wal", "-shm"), noShm = copy(file, "-wal");
    db.close();
    for (const f of [killed, noShm]) {
      const before = bytes(f, "-shm"); expect(Object.keys(before)).toEqual(["x.sqlite", "x.sqlite-wal"]);
      for (let i = 0; i < 2; i++) expect(() => new LocalLeanStore(f)).toThrow(REFUSED);
      expect(bytes(f, "-shm")).toEqual(before);
    }
    // it was closed: one file, and no other beside it afterwards
    const before = bytes(file); expect(Object.keys(before)).toEqual(["x.sqlite"]);
    expect(() => new LocalLeanStore(file)).toThrow(REFUSED);
    fs.symlinkSync(killed, path.join(path.dirname(file), "link")); expect(() => new LocalLeanStore(path.join(path.dirname(file), "link"))).toThrow(REFUSED);
    fs.unlinkSync(path.join(path.dirname(file), "link"));
    expect(bytes(file)).toEqual(before);
    // the program that wrote it goes on as if nothing had been
    const back = new DatabaseSync(killed), whole = new DatabaseSync(file); const all = (d: DatabaseSync) => d.prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY 1").all().map((t) => [t.name, d.prepare(`SELECT * FROM "${t.name}"`).all()]);
    expect(back.prepare("PRAGMA integrity_check").get()).toEqual({ integrity_check: "ok" }); expect(all(back)).toEqual(all(whole));
    back.close(); whole.close();
  });

  it("a -wal whose file was moved away is not deleted", () => {
    const f = path.join(dir(), "x.sqlite"), db = older(f), left = copy(f, "-wal"); db.close();
    fs.unlinkSync(left); const before = bytes(left);
    expect(() => new LocalLeanStore(left)).toThrow(REFUSED);
    expect(bytes(left)).toEqual(before);
    fs.writeFileSync(left, ""); expect(() => new LocalLeanStore(left)).toThrow(REFUSED); // also with an empty file in its place
    expect(bytes(left)["x.sqlite-wal"]).toBe(before["x.sqlite-wal"]);
  });

  it("something that is no database", () => {
    const f = path.join(dir(), "x.sqlite"); fs.writeFileSync(f, "not a database\n"); const before = bytes(f);
    expect(() => new LocalLeanStore(f)).toThrow(/not a database/); expect(bytes(f)).toEqual(before);
  });
});

describe("its own file", () => {
  it("is made where there is none, or an empty one, with its mark, and is opened again", () => {
    const none = path.join(dir(), "x.sqlite"), empty = path.join(dir(), "x.sqlite"), bare = path.join(dir(), "x.sqlite");
    const copied = path.join(dir(), "x.sqlite"); // Litestream was first
    { const db = new DatabaseSync(copied); db.exec("PRAGMA journal_mode=WAL; CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER); CREATE TABLE _litestream_lock (id INTEGER); INSERT INTO _litestream_seq VALUES (1, 1)"); db.close(); }
    fs.writeFileSync(empty, ""); { const db = new DatabaseSync(bare); db.exec("PRAGMA journal_mode=WAL"); db.close(); }
    for (const f of [none, empty, bare, copied]) for (let n = 0; n < 3; n++) expect(opens(f)).toBe(n);
  });

  it("opens after a kill at any moment of making it: whole or not begun", () => {
    const kill = "const { DatabaseSync } = await import('node:sqlite'), { LocalLeanStore } = await import('./src/lean/local-store.ts'), run = DatabaseSync.prototype.exec; let n = 0; const at = Number(process.argv[2]);"
      + "DatabaseSync.prototype.exec = function (sql) { if (n++ === at) process.kill(process.pid, 'SIGKILL'); return run.call(this, sql); }; new LocalLeanStore(process.argv[1]); console.log('made');";
    let made = false;
    for (let at = 0; !made && at < 9; at++) { // before each command of the constructor
      const f = path.join(dir(), "x.sqlite"), r = spawnSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", kill, f, String(at)], { cwd: ROOT, encoding: "utf8" });
      made = /made/.test(r.stdout); expect(made ? r.status : r.signal, r.stderr).toBe(made ? 0 : "SIGKILL");
      expect(opens(f)).toBe(0); expect(opens(f)).toBe(1);
    }
    expect(made).toBe(true);
  }, 60_000);

  it("opens after a kill at any byte of what was written, and holds what was written up to there", () => {
    const s = own(), file = s.db.location()!, wal = fs.readFileSync(`${file}-wal`), seen = new Set<number>(); let before = 0;
    for (let at = 0; at < wal.length + 1030; at += 1030) { // four cuts in each page of the -wal
      const f = copy(file); fs.writeFileSync(`${f}-wal`, wal.subarray(0, at));
      const n = opens(f); seen.add(n); expect(n).toBeGreaterThanOrEqual(before); before = n;
    }
    expect([...seen]).toEqual([0, 1, 2, 3]);
    s.db.close();
  });

  it("opens when the kill came while the -wal was being written into the file", () => {
    const s = own(), file = s.db.location()!, wal = copy(file, "-wal");
    s.db.exec("PRAGMA wal_checkpoint"); const done = fs.readFileSync(file); s.db.close();
    for (let pages = 1; pages * 4096 <= done.length; pages++) { const f = copy(wal, "-wal"); fs.writeFileSync(f, done.subarray(0, pages * 4096)); expect(opens(f)).toBe(3); }
  });

  it("a copy taken at any time while it is written opens, with what was on record then; the file alone with what SQLite had moved into it", () => {
    const s = own(undefined, 0), file = s.db.location()!, moved: number[] = [];
    for (let i = 0; i < 60; i++) {
      write(s, i); if (i % 25 === 24) s.db.exec("PRAGMA wal_checkpoint");
      expect(opens(copy(file, "-wal"))).toBe(i + 1);
      const alone = opens(copy(file)); expect(alone).toBeLessThanOrEqual(i + 1); moved.push(alone);
      const to = path.join(dir(), "x.sqlite"); s.db.exec(`VACUUM INTO '${to}'`); expect(opens(to)).toBe(i + 1);
    }
    expect([...new Set(moved)]).toEqual([0, 25, 50]);
    s.db.close();
  });

  it("the mark belongs to what the decoder writes: change it with that", () => {
    const hash = createHash("sha256"); for (const f of ["decode", "decodeRewrite", "events", "ingest", "local-store"]) hash.update(fs.readFileSync(path.join(ROOT, `src/lean/${f}.ts`)));
    // Is this red, then one of these files is not what it was. Do rows or tables come out otherwise? Then DECODER gets a new number, and files made before are refused. Then the new hash goes here.
    expect([DECODER, hash.digest("hex").slice(0, 16)]).toEqual(["1", "5c5bb970f107a9c7"]);
  });
});
