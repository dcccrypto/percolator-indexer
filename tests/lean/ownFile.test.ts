/**
 * The indexer opens a file that carries this decoder's mark, and makes one where nothing lies (local-store.ts, `ownFile`); everything else is refused and stays as it is, byte for byte.
 * fixtures/older-file.sql is the file that 66326597 and 70b2c310 (#596) write alike from three recorded devnet transactions, as SQL.
 */
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it, vi } from "vitest";
import { DECODER, LocalLeanStore, ownFile } from "../../src/lean/local-store.js";

const OLD = fs.readFileSync(path.join(__dirname, "fixtures/older-file.sql"), "utf8"), ROOT = path.join(__dirname, "../..");
const dir = () => fs.mkdtempSync(path.join(os.tmpdir(), "lean-own-"));
const copy = (file: string, ...ends: string[]) => { const to = path.join(dir(), "x.sqlite"); for (const e of ["", ...ends]) if (fs.existsSync(file + e)) fs.copyFileSync(file + e, to + e); return to; };
const older = (file: string) => { const db = new DatabaseSync(file); db.exec(`PRAGMA journal_mode=WAL; BEGIN; ${OLD} COMMIT;`); return db; };
/** a file of this decoder with some transactions on record, still open */
const own = (file = path.join(dir(), "x.sqlite"), n = 3) => { const s = new LocalLeanStore(file); for (let i = 0; i < n; i++) write(s, i); return s; };
const write = (s: LocalLeanStore, i: number) => { s.db.exec("BEGIN"); s.markSeen(`sig${i}`, i); s.setMeta("last", String(i)); s.db.exec("COMMIT"); };
const last = (s: LocalLeanStore) => { const n = Number(s.db.prepare("SELECT COUNT(*) n FROM seen").get()!.n); expect(s.getMeta("last")).toBe(n ? String(n - 1) : null); return n; };
const opens = (file: string) => { const s = new LocalLeanStore(file); expect(s.getMeta("decoder")).toBe(DECODER); const n = last(s); write(s, n); expect(last(s)).toBe(n + 1); s.db.close(); return n; };
const REFUSED = /^refusing the database ".*", and nothing there was touched: it is neither a file that this version of the indexer made nor a path where nothing lies yet \(.+\); give a new --db path, the history is read again from the chain$/;
const LITE = "CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER); CREATE TABLE _litestream_lock (id INTEGER); INSERT INTO _litestream_seq VALUES (1, 1);";
/** what lies at the path before the start, all of it: names, bytes, times, second names */
const all = (d: string) => Object.fromEntries(fs.readdirSync(d).sort().map((f) => { const at = path.join(d, f), st = fs.lstatSync(at); return [f, `${st.isSymbolicLink() ? fs.readlinkSync(at) : createHash("sha256").update(fs.readFileSync(at)).digest("hex")} ${st.mtimeMs} ${st.nlink}`]; }));

describe("one rule: a file with this decoder's mark is opened, a path where nothing lies gets one, everything else is refused and stays as it is", () => {
  type Make = (file: string) => void;
  const made = (act: (file: string) => DatabaseSync, stop = true): Make => (file) => { // `stop` false: killed, the newest rows are in the -wal
    const f = path.join(dir(), "x.sqlite"), db = act(f); if (stop) db.close(); for (const e of ["", "-wal", "-shm"]) if (fs.existsSync(f + e)) fs.copyFileSync(f + e, file + e); if (!stop) db.close(); };
  const states: Record<string, Make> = {
    nothing: () => {},
    "an empty file": (f) => fs.writeFileSync(f, ""),
    "our file": made((f) => own(f).db), "our file, its last rows in the -wal": made((f) => own(f).db, false),
    "another mark": made((f) => { const { db } = own(f); db.exec("UPDATE meta SET v='0' WHERE k='decoder'"); return db; }), "another mark in the -wal": made((f) => { const { db } = own(f); db.exec("PRAGMA wal_checkpoint; UPDATE meta SET v='0' WHERE k='decoder'"); return db; }, false),
    "no mark": made((f) => { const { db } = own(f); db.exec("DELETE FROM meta WHERE k='decoder'"); return db; }),
    "66326597's": made(older), "66326597's, all of it in the -wal": made(older, false), "66326597's with Litestream's tables": made((f) => { const db = older(f); db.exec(LITE); return db; }),
    "another program's": made((f) => { const db = new DatabaseSync(f); db.exec("PRAGMA journal_mode=WAL; CREATE TABLE notes (a); INSERT INTO notes VALUES (1)"); return db; }), "no database": (f) => fs.writeFileSync(f, "notes ".repeat(2000)),
    "Litestream's tables only": made((f) => { const db = new DatabaseSync(f); db.exec(`PRAGMA journal_mode=WAL; ${LITE}`); return db; }), "Litestream's tables only, in the -wal": made((f) => { const db = new DatabaseSync(f); db.exec(`PRAGMA journal_mode=WAL; ${LITE}`); return db; }, false),
  };
  /** a -wal and a -journal that SQLite would write over or play back: an older version's rows are in both */
  const wal = (() => { const f = path.join(dir(), "x.sqlite"), db = older(f), b = fs.readFileSync(`${f}-wal`); db.close(); return b; })();
  const journal = (() => {
    const f = path.join(dir(), "x.sqlite"), db = new DatabaseSync(f); db.exec(`BEGIN; ${OLD} COMMIT;`);
    const drop = db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite%'").all().map((r) => `DROP TABLE "${r.name}";`).join(" ");
    db.exec(`PRAGMA cache_size=1; BEGIN; ${drop} CREATE TABLE big (b); INSERT INTO big VALUES (zeroblob(9000000)); DROP TABLE big;`); const b = fs.readFileSync(`${f}-journal`); db.exec("COMMIT"); db.close(); expect(b.length).toBeGreaterThan(4096); return b;
  })();
  const beside: Record<string, Record<string, Buffer | string>> = { nothing: {}, "a -wal": { "-wal": wal }, "a -journal": { "-journal": journal }, "a -shm": { "-shm": "x".repeat(32768) }, "all three": { "-wal": wal, "-journal": journal, "-shm": "x".repeat(32768) }, "empty ones": { "-wal": "", "-journal": "", "-shm": "" } };
  for (const [state, lay] of Object.entries(states)) for (const [what, files] of Object.entries(beside)) for (const link of [false, true])
    it(`${state}, beside it ${what}, ${link ? "through a link" : "plain"}`, () => {
      const real = path.join(fs.realpathSync(dir()), "x.sqlite"), given = link ? path.join(fs.realpathSync(dir()), "link") : real; lay(real); if (link) fs.symlinkSync(real, given);
      for (const [end, b] of Object.entries(files)) if (!fs.existsSync(real + end) || end === "-journal") fs.writeFileSync(real + end, b); // its own -wal and -shm stay
      const open = state.startsWith("our file") && !(what === "a -journal" || what === "all three") && !(what === "a -wal" && state === "our file"), fresh = state === "nothing" && what === "nothing" && !link, d = path.dirname(real), before = all(d), beforeLink = all(path.dirname(given));
      if (open || fresh) { const n = open ? 3 : 0; expect(ownFile(given)).toBe(real); if (open) expect(all(d)).toEqual(before); expect(opens(given)).toBe(n); expect(opens(given)).toBe(n + 1); expect(fs.readdirSync(d)).toContain("x.sqlite"); return; }
      for (const start of [() => ownFile(given), () => new LocalLeanStore(given)]) { expect(start).toThrow(REFUSED); expect(all(d)).toEqual(before); expect(all(path.dirname(given))).toEqual(beforeLink); }
    });

  it("another start is first with the new file: its file stays, and is opened", () => {
    const d = fs.realpathSync(dir()), f = path.join(d, "x.sqlite"), folder = fs.mkdtempSync, late = vi.spyOn(fs, "mkdtempSync").mockImplementationOnce((name) => { own(f).db.close(); return folder(name); }); // that one looks and makes with the real one
    try { expect(ownFile(f)).toBe(f); } finally { late.mockRestore(); } expect(fs.readdirSync(d)).toEqual(["x.sqlite"]); expect(opens(f)).toBe(3);
  });
  it("a folder, a folder that is not there, a pipe, and an empty path", () => {
    const d = fs.realpathSync(dir()); fs.mkdirSync(path.join(d, "f")); const before = fs.readdirSync(d);
    for (const f of [d, `${d}/f`, `${d}/.`, `${d}/f/..`, `${d}/none/x.sqlite`, "", undefined as never]) expect(() => new LocalLeanStore(f)).toThrow(REFUSED);
    expect(fs.readdirSync(d)).toEqual(before);
    spawnSync("mkfifo", [`${d}/pipe`]); expect(() => new LocalLeanStore(`${d}/pipe`)).toThrow(REFUSED); // and does not wait for somebody to write into it
  });
  it("init makes the file, writes nothing when it is there, and refuses like the service", () => {
    const d = fs.realpathSync(dir()), f = path.join(d, "x.sqlite"), run = (...a: string[]) => spawnSync(process.execPath, ["--import", "tsx", "src/lean/init.ts", ...a], { cwd: ROOT, encoding: "utf8", env: { PATH: process.env.PATH } });
    expect(run("--db", f)).toMatchObject({ status: 0, stdout: `database: ${f}\n` }); expect(fs.readdirSync(d)).toEqual(["x.sqlite"]); const before = all(d); expect(run("--db", f).status).toBe(0); expect(all(d)).toEqual(before);
    { const db = new DatabaseSync(f); db.exec(LITE); db.close(); } expect(opens(f)).toBe(0); // Litestream comes after it
    fs.writeFileSync(`${d}/y`, ""); const no = run("--db", `${d}/y`); expect(no.status).toBe(1); expect(no.stderr.trim()).toMatch(REFUSED); expect(run().status).toBe(1);
  }, 30_000);
});

describe("its own file", () => {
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

  it("opens when the kill came while the -wal was being written into the file, after any page of it", () => {
    const s = own(undefined, 0), file = s.db.location()!, page = 4096, x = path.join(dir(), "x.sqlite"); let states = 0;
    for (let round = 0; round < 40; round++) {
      write(s, round); for (let i = 0; i < 9; i++) s.setMeta(`${i} ${round}`.repeat(20), "x".repeat(60)); if (round === 5) s.db.exec(LITE); // rows, a table of tables and an index that grow
      const before = fs.readFileSync(file), wal = fs.readFileSync(`${file}-wal`); s.db.exec("PRAGMA wal_checkpoint(TRUNCATE)"); const after = fs.readFileSync(file), half = Buffer.alloc(after.length); before.copy(half); let end = before.length;
      for (let at = 0; at < after.length; at += page) if (!after.subarray(at, at + page).equals(half.subarray(at, at + page)) || at >= before.length) {
        after.copy(half, at, at, at + page); end = Math.max(end, at + page); fs.writeFileSync(x, half.subarray(0, end)); fs.writeFileSync(`${x}-wal`, wal); expect(ownFile(x)).toBe(fs.realpathSync(x)); if (states++ % 25 === 0) { const f = copy(x, "-wal"); expect(opens(f)).toBe(round + 1); }
      }
    }
    expect(states).toBeGreaterThan(200); s.db.close();
  }, 60_000);

  it("a copy made by VACUUM INTO while it is written, or of the file and its -wal when it was stopped, opens with what was on record then", () => {
    const s = own(undefined, 0), file = s.db.location()!;
    for (let i = 0; i < 60; i++) {
      write(s, i); if (i % 25 === 24) s.db.exec("PRAGMA wal_checkpoint");
      const to = path.join(dir(), "x.sqlite"); s.db.exec(`VACUUM INTO '${to}'`); expect(opens(to)).toBe(i + 1);
    }
    expect(opens(copy(file, "-wal"))).toBe(60); // stopped by a signal: the newest rows are still in the -wal
    s.db.close(); expect(fs.readdirSync(path.dirname(file))).toEqual(["x.sqlite"]); expect(opens(copy(file))).toBe(60);
  });

  it("by a relative path, through links, and with signs in its name that mean something in an address", () => {
    const d = fs.realpathSync(dir()), rel = path.relative(process.cwd(), d); expect(rel.startsWith("..")).toBe(true);
    fs.mkdirSync(path.join(d, "real")); fs.symlinkSync("real", path.join(d, "folder")); fs.symlinkSync("folder/a.sqlite", path.join(d, "file"));
    [`${d}/real/a.sqlite`, `${d}/folder/a.sqlite`, `${d}/file`, `${rel}/real/a.sqlite`, `./${rel}/folder/./a.sqlite`, `${d}//real/a.sqlite`].forEach((f, n) => expect(opens(f)).toBe(n));
    for (const name of ["a?mode=ro", "a#b", "a%2Fb", "file:a", "a b", "..a", "a.."]) for (let n = 0; n < 2; n++) expect(opens(`${d}/${name}`)).toBe(n);
    expect(fs.readdirSync(path.join(d, "real"))).toEqual(["a.sqlite"]);
  });

  it("the mark belongs to what the decoder writes: change it with that", () => {
    const hash = createHash("sha256"); for (const f of ["decode", "decodeRewrite", "events", "ingest", "local-store", "tx", "seats", "layout", "propAmm", "live", "marketData", "../services/leanRecorder"]) hash.update(fs.readFileSync(path.join(ROOT, `src/lean/${f}.ts`)));
    // Is this red, then one of these files is not what it was. Do rows or tables come out otherwise? Then DECODER gets a new number, and files made before are refused. Then the new hash goes here.
    expect([DECODER, hash.digest("hex").slice(0, 16)]).toEqual(["1", "07667e58cfabfd69"]);
  });
});
