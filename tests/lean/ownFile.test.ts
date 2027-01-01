/**
 * The indexer opens a file that carries this decoder's mark, and makes one where nothing lies (local-store.ts, `ownFile`); everything else is refused and stays as it is, byte for byte.
 * fixtures/older-file.sql is the file that 66326597 and 70b2c310 (#596) write alike from three recorded devnet transactions, as SQL.
 */
import { spawn, spawnSync } from "node:child_process";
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
const REFUSED = /^refusing the --db file, nothing was touched \(.+: .*\): give a new path, the history is read again from the chain$/;
const BUSY = /^refusing the --db file, nothing was touched \(.+: .*\): another process is using it, try again$/;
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
    "another mark": made((f) => { const { db } = own(f); db.exec("UPDATE meta SET v='1' WHERE k='decoder'"); return db; }), "another mark in the -wal": made((f) => { const s = own(f), { db } = s; db.exec("PRAGMA wal_checkpoint; PRAGMA wal_autocheckpoint=0"); s.setMeta("long", "x".repeat(3 << 20)); db.exec("UPDATE meta SET v='0' WHERE k='decoder'"); return db; }, false),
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
  it("a folder, a folder that is not there, and an empty path", () => {
    const d = fs.realpathSync(dir()); fs.mkdirSync(path.join(d, "f")); const before = fs.readdirSync(d);
    for (const f of [d, `${d}/f`, `${d}/.`, `${d}/f/..`, `${d}/none/x.sqlite`, "", undefined as never]) expect(() => new LocalLeanStore(f)).toThrow(REFUSED);
    expect(fs.readdirSync(d)).toEqual(before);
  });
  it("init makes the file, writes nothing when it is there, and refuses like the service", () => {
    const d = fs.realpathSync(dir()), f = path.join(d, "x.sqlite"), run = (...a: string[]) => spawnSync(process.execPath, ["--import", "tsx", "src/lean/init.ts", ...a], { cwd: ROOT, encoding: "utf8", timeout: 15_000, env: { PATH: process.env.PATH, NODE_NO_WARNINGS: "1" } });
    expect(run("--db", f)).toMatchObject({ status: 0, stdout: `database: ${f}\n` }); expect(fs.readdirSync(d)).toEqual(["x.sqlite"]); const before = all(d); expect(run("--db", f).status).toBe(0); expect(all(d)).toEqual(before);
    { const db = new DatabaseSync(f); db.exec(LITE); db.close(); } expect(opens(f)).toBe(0); // Litestream comes after it
    fs.writeFileSync(`${d}/y`, ""); const no = run("--db", `${d}/y`); expect(no.status).toBe(1); expect(no.stderr.trim()).toMatch(REFUSED); expect(run().status).toBe(1);
    spawnSync("mkfifo", [`${d}/pipe`]); expect(run("--db", `${d}/pipe`).status).toBe(1); // and does not wait for somebody to write into it
  }, 30_000);
});

describe("a file that another process is using", () => {
  /** another process, its code gets the path as `f`; it goes on until it is stopped, or says "end" */
  const beside = async (f: string, code: string) => {
    const p = spawn(process.execPath, ["--no-warnings", "--input-type=module", "-e", `import fs from "node:fs"; import { DatabaseSync } from "node:sqlite"; const f = process.argv[1], wait = (ms) => new Promise((r) => setTimeout(r, ms)); ${code}`, f], { stdio: ["ignore", "pipe", "inherit"] });
    await new Promise((r) => p.stdout.once("data", r)); return { stop: () => new Promise((r) => { p.once("exit", r); p.kill("SIGKILL"); }) };
  };
  const init = (f: string) => new Promise<{ status: number | null; stderr: string }>((done) => { const p = spawn(process.execPath, ["--import", "tsx", "src/lean/init.ts", "--db", f], { cwd: ROOT, timeout: 10_000, killSignal: "SIGKILL", env: { PATH: process.env.PATH, NODE_NO_WARNINGS: "1" } }); let stderr = ""; p.stderr.on("data", (b) => { stderr += b; }); p.once("exit", (status) => done({ status, stderr })); });

  it("the look ends when the -wal is cut while it is read", async () => {
    for (const ms of [0, 3, 5, 7]) { // after the look has begun
      const f = path.join(fs.realpathSync(dir()), "x.sqlite"); own(f).db.close(); fs.writeFileSync(`${f}-wal`, Buffer.alloc(64 << 20, 1));
      const cut = await beside(f, `console.log("up"); const d = f.replace("/x.sqlite", ""); while (!fs.readdirSync(d).some((x) => x.includes(".look-"))); for (const t = Date.now() + ${ms}; Date.now() < t; ); fs.truncateSync(f + "-wal", 0); await wait(60_000);`);
      expect(await init(f)).toEqual({ status: 0, stderr: "" }); await expect.poll(() => fs.statSync(`${f}-wal`).size, { timeout: 5_000 }).toBe(0); await cut.stop(); expect(opens(f)).toBe(3); // the cut can come after the look
    }
  }, 60_000);
  it("and when its -wal is a pipe or a folder: refused", async () => {
    for (const lay of [(f: string) => spawnSync("mkfifo", [f]), (f: string) => fs.mkdirSync(f)]) { const f = path.join(dir(), "x.sqlite"); own(f).db.close(); lay(`${f}-wal`); const r = await init(f); expect(r.status).toBe(1); expect(r.stderr.trim()).toMatch(REFUSED); }
  }, 30_000);
  it("its own file, held for good: after three seconds it says that another process is using it, never that a new path is needed; held for a moment only, or let go: it opens", async () => {
    const f = path.join(dir(), "x.sqlite"), hold = (ms: number) => `const db = new DatabaseSync(f); db.exec("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE; INSERT INTO meta VALUES ('held${ms}', 1); COMMIT"); console.log("up"); await wait(${ms}); db.close();`; own(f).db.close();
    const long = await beside(f, hold(60_000)), t0 = Date.now(); expect(() => new LocalLeanStore(f)).toThrow(BUSY); expect(Date.now() - t0).toBeGreaterThan(2_900); expect(Date.now() - t0).toBeLessThan(5_000); await long.stop(); expect(ownFile(f)).toBe(fs.realpathSync(f));
    const short = await beside(f, hold(500)); expect(ownFile(f)).toBe(fs.realpathSync(f)); await short.stop(); expect(opens(f)).toBe(3);
  }, 30_000);
  it("its own file, written to while the look reads it, so that the copies do not fit together: it looks again", () => {
    const f = path.join(fs.realpathSync(dir()), "x.sqlite"), s = own(f); s.db.exec("PRAGMA wal_checkpoint(RESTART)"); const torn = vi.spyOn(fs, "linkSync"); for (let n = 3; n < 6; n++) torn.mockImplementationOnce(() => { write(s, n); throw new Error("database disk image is malformed"); });
    try { expect(ownFile(f)).toBe(f); expect(torn).toHaveBeenCalledTimes(4); } finally { torn.mockRestore(); } s.db.close(); expect(opens(f)).toBe(6);
  });
  it("its own file, held at the first look and written to behind the second one's back: a look counts only when it was not held and nobody wrote meanwhile", () => {
    for (const first of ["held", "written to"]) {
      const f = path.join(fs.realpathSync(dir()), "x.sqlite"), s = own(f), looks = vi.spyOn(fs, "linkSync"); let n = 3;
      if (first === "held") looks.mockImplementationOnce(() => { throw Object.assign(new Error("database is locked"), { errcode: 5 }); }); else looks.mockImplementationOnce(() => { throw new Error("database disk image is malformed"); });
      looks.mockImplementationOnce(() => { write(s, n++); throw new Error("database disk image is malformed"); });
      try { expect(ownFile(f)).toBe(f); expect(looks).toHaveBeenCalledTimes(3); } finally { looks.mockRestore(); } s.db.close(); expect(opens(f)).toBe(4);
    }
  });
  it("its own file, held at the first look, and the second one fails at the same bytes: that is one look, so there is a third", () => {
    const f = path.join(fs.realpathSync(dir()), "x.sqlite"), s = own(f), looks = vi.spyOn(fs, "linkSync");
    for (const e of [Object.assign(new Error("database is locked"), { errcode: 5 }), new Error("database disk image is malformed")]) looks.mockImplementationOnce(() => { throw e; });
    try { expect(ownFile(f)).toBe(f); expect(looks).toHaveBeenCalledTimes(3); } finally { looks.mockRestore(); } s.db.close(); expect(opens(f)).toBe(3);
  });
  it("a file that is not its own, and one look at it takes longer than three seconds: a new path, for nobody is using it", () => {
    const f = path.join(dir(), "x.sqlite"); fs.writeFileSync(f, "notes ".repeat(2000)); const real = fs.linkSync, slow = vi.spyOn(fs, "linkSync").mockImplementation((a, b) => { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 3_100); real(a, b); });
    try { expect(() => ownFile(f)).toThrow(REFUSED); expect(slow).toHaveBeenCalledTimes(2); } finally { slow.mockRestore(); }
  }, 30_000);
  it("a file that is not its own and is written to between every two looks, never during one: in use, after three seconds", () => {
    const f = path.join(dir(), "x.sqlite"), from = Date.now(); fs.writeFileSync(f, "notes ".repeat(2000));
    const between = vi.spyOn(Atomics, "wait").mockImplementation((() => { if (Date.now() - from > 8_000) throw new Error("it still looks"); fs.appendFileSync(f, "more "); return "timed-out"; }) as never);
    try { expect(() => ownFile(f)).toThrow(BUSY); expect(Date.now() - from).toBeGreaterThan(2_900); } finally { between.mockRestore(); }
  }, 20_000);
  it("the look reads a -wal to the end that it had then, however fast it grows", () => {
    const f = path.join(fs.realpathSync(dir()), "x.sqlite"), s = own(f), wal = `${f}-wal`, had = fs.statSync(wal).size, real = fs.readSync; let read = 0; expect(had).toBeGreaterThan(0);
    const grows = vi.spyOn(fs, "readSync").mockImplementation(((...a: Parameters<typeof fs.readSync>) => { const n = real(...a); read += n; if (read < 100 * had) fs.appendFileSync(wal, Buffer.alloc(had)); return n; }) as never);
    try { ownFile(f); expect(read).toBe(had); } finally { grows.mockRestore(); s.db.close(); }
  });
  it("its own file, while another process writes into it and cuts its -wal after every fifth write: every look opens it", async () => {
    const f = path.join(dir(), "x.sqlite"), s = own(f); s.db.exec("BEGIN"); for (let k = 0; k < 60_000; k++) s.setMeta(`k${k}`, "y".repeat(300)); s.db.exec("COMMIT"); s.db.close();
    const w = await beside(f, `const db = new DatabaseSync(f); db.exec("PRAGMA busy_timeout=5000; PRAGMA wal_autocheckpoint=0"); const ins = db.prepare("INSERT OR REPLACE INTO meta VALUES (?,?)"); console.log("up");
      for (let i = 1; ; i++) { db.exec("BEGIN"); for (let k = 0; k < 40; k++) ins.run("k" + (Math.random() * 60000 | 0), "x".repeat(300)); db.exec("COMMIT"); if (i % 5 === 0) try { db.exec("PRAGMA wal_checkpoint(TRUNCATE)"); } catch {} }`);
    try { for (const end = Date.now() + 8_000; Date.now() < end; await new Promise((r) => setTimeout(r, 10))) expect(ownFile(f)).toBe(fs.realpathSync(f)); } finally { await w.stop(); }
  }, 30_000);
  it("a file that is not its own and goes on changing: in use; once it stands still: a new path", async () => {
    const f = path.join(dir(), "x.sqlite"); fs.writeFileSync(f, "notes ".repeat(2000)); const w = await beside(f, `console.log("up"); for (;;) { fs.appendFileSync(f, "more "); await wait(5); }`);
    expect(() => ownFile(f)).toThrow(BUSY); await w.stop(); expect(() => ownFile(f)).toThrow(REFUSED);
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
    expect([DECODER, hash.digest("hex").slice(0, 16)]).toEqual(["2", "23a8ba47e15fd199"]);
  });
});
