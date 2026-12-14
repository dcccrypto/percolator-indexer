// Gaps left by tradesAssetIndexRange.killers.test.ts (mutation run J-20261214, base 2f59d14). On a real PG16 each
// of these refuses or rewrites asset_index 32768..65535 (a u16 the trade writer sends), yet that file stays green:
//   S11  ALTER TABLE "public"."trades" ADD CONSTRAINT ... CHECK (asset_index < 32768)   (quoted schema.table)
//   S15  BEFORE INSERT trigger on trades that RAISEs when NEW.asset_index > 32767
//   S16  BEFORE INSERT trigger on trades that sets NEW.asset_index := LEAST(.., 32767)  (silently files the fill
//        under another asset leg)
// Static like the sibling file (no DB in CI): identifiers are unquoted before matching, and trigger/rule bodies on
// trades must not refuse or rewrite asset_index (reading it, e.g. a rollup, is fine).
import { readFileSync, readdirSync } from "node:fs";
import { describe, expect, it } from "vitest";

const U16_MAX = 65535;

/** Drops `--` and nested block comments outside single-quoted strings, then unquotes "ident" -> ident. */
function normalize(sql: string): string {
  let out = "";
  let i = 0;
  while (i < sql.length) {
    const c = sql[i];
    if (c === "-" && sql[i + 1] === "-") {
      while (i < sql.length && sql[i] !== "\n") i++;
      continue;
    }
    if (c === "/" && sql[i + 1] === "*") {
      let depth = 1;
      i += 2;
      while (i < sql.length && depth > 0) {
        if (sql[i] === "/" && sql[i + 1] === "*") (depth++, (i += 2));
        else if (sql[i] === "*" && sql[i + 1] === "/") (depth--, (i += 2));
        else i++;
      }
      out += " ";
      continue;
    }
    if (c === "'") {
      let j = i + 1;
      while (j < sql.length && !(sql[j] === "'" && sql[j + 1] !== "'")) j += sql[j] === "'" ? 2 : 1;
      out += sql.slice(i, j + 1);
      i = j + 1;
      continue;
    }
    out += c;
    i++;
  }
  return out.replace(/"([A-Za-z_][A-Za-z0-9_]*)"/g, "$1");
}

const TRADES = String.raw`(?:public\s*\.\s*)?trades\b`;

/** Text inside the parentheses opening at `open`, or null when unbalanced. */
function balanced(s: string, open: number): string | null {
  let depth = 0;
  for (let k = open; k < s.length; k++) {
    if (s[k] === "(") depth++;
    else if (s[k] === ")" && --depth === 0) return s.slice(open + 1, k);
  }
  return null;
}

/** CHECK expressions naming asset_index on trades that are still live after every later DROP CONSTRAINT (an unnamed
 *  CHECK gets Postgres' generated name trades_asset_index_check), in any identifier quoting. */
function tradesChecks(sqls: string[]): string[] {
  let live: { name: string; expr: string }[] = [];
  const re = new RegExp(String.raw`(?:CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?${TRADES}\s*\(|ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?${TRADES})`, "gi");
  for (const sql of sqls) {
    for (const m of sql.matchAll(re)) {
      const start = m.index! + m[0].length;
      const stmt = m[0].endsWith("(") ? (balanced(sql, start - 1) ?? sql.slice(start)) : sql.slice(start, sql.indexOf(";", start) < 0 ? undefined : sql.indexOf(";", start));
      for (const d of stmt.matchAll(/DROP\s+CONSTRAINT\s+(?:IF\s+EXISTS\s+)?(\w+)/gi)) live = live.filter((c) => c.name !== d[1].toLowerCase());
      for (const c of stmt.matchAll(/(?:CONSTRAINT\s+(\w+)\s+)?CHECK\s*\(/gi)) {
        const expr = balanced(stmt, c.index! + c[0].length - 1);
        if (expr === null) throw new Error(`unbalanced CHECK on trades: ${stmt.slice(c.index!, c.index! + 120)}`);
        if (/\basset_index\b/i.test(expr)) live.push({ name: c[1]?.toLowerCase() ?? "trades_asset_index_check", expr: expr.trim() });
      }
    }
  }
  return live.map((c) => c.expr);
}

/** Compiles a CHECK on asset_index to a JS predicate. Fails closed: any token outside the known set throws. */
function compile(expr: string): (x: number) => boolean {
  const src = expr.replace(/::\s*\w+/g, "");
  if (/[^\w\s().,<>=!-]/.test(src)) throw new Error(`CHECK this guard cannot read: ${expr}`);
  for (const w of src.match(/[A-Za-z_]\w*/g) ?? [])
    if (!/^(?:asset_index|trades|public|AND|OR|NOT|BETWEEN|IN|IS|NULL)$/i.test(w)) throw new Error(`CHECK names "${w}": ${expr}`);
  let js = src
    .replace(/(?:public\s*\.\s*)?(?:trades\s*\.\s*)?asset_index/gi, "x")
    .replace(/\bx\s+NOT\s+BETWEEN\s+(-?\d+)\s+AND\s+(-?\d+)/gi, "!(x >= $1 && x <= $2)")
    .replace(/\bx\s+BETWEEN\s+(-?\d+)\s+AND\s+(-?\d+)/gi, "(x >= $1 && x <= $2)")
    .replace(/\bx\s+NOT\s+IN\s*\(([^)]*)\)/gi, "![$1].includes(x)")
    .replace(/\bx\s+IN\s*\(([^)]*)\)/gi, "[$1].includes(x)")
    .replace(/\bx\s+IS\s+NOT\s+NULL\b/gi, "true")
    .replace(/\bx\s+IS\s+NULL\b/gi, "false");
  // SQL NOT binds looser than a comparison, JS ! tighter: only NOT (...) maps 1:1.
  if (/\bNOT\s+(?!\s*\()/i.test(js)) throw new Error(`CHECK this guard cannot read (bare NOT): ${expr}`);
  js = js
    .replace(/<>|!=/g, "!==")
    .replace(/(?<![<>!=])=(?!=)/g, "===")
    .replace(/\bAND\b/gi, "&&")
    .replace(/\bOR\b/gi, "||")
    .replace(/\bNOT\b/gi, "!");
  if (/[A-Za-z_]\w*/.test(js.replace(/\bx\b|\btrue\b|\bfalse\b|\.includes\b/g, ""))) throw new Error(`CHECK this guard cannot read: ${expr}`);
  js = js.replace(/(?<![\d.])0+(\d)/g, "$1"); // SQL 0100 is 100; JS sloppy mode would read it as octal
  // eslint-disable-next-line @typescript-eslint/no-implied-eval
  const f = new Function("x", `return (${js});`) as (x: number) => unknown;
  return (x) => {
    const v = f(x);
    if (typeof v !== "boolean") throw new Error(`CHECK is not a boolean: ${expr}`);
    return v;
  };
}

/** "expr refuses N (first f)" for each CHECK that refuses some u16, scanning all 65536 values. */
function refusing(exprs: string[]): string[] {
  return exprs.flatMap((e) => {
    const ok = compile(e);
    const bad: number[] = [];
    for (let v = 0; v <= U16_MAX; v++) if (!ok(v)) bad.push(v);
    return bad.length ? [`${e} refuses ${bad.length} (first ${bad[0]})`] : [];
  });
}

/** Live triggers on trades (in migration order, after DROP TRIGGER / DROP FUNCTION, last CREATE OR REPLACE wins)
 *  whose function can refuse or rewrite asset_index: it assigns NEW.asset_index, or names asset_index and RAISEs or
 *  RETURNs NULL (drops the row). A trigger that only reads it (a rollup) passes. Plus any rule rewriting writes. */
function triggerHits(sqls: string[]): string[] {
  const all = sqls.join("\n;\n");
  const fn = String.raw`(?:public\s*\.\s*)?(\w+)`;
  const ev = new RegExp(
    [
      String.raw`CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+${fn}\s*\([^;]*?\bAS\s+(\$\w*\$)([\s\S]*?)\2`,
      String.raw`DROP\s+FUNCTION\s+(?:IF\s+EXISTS\s+)?${fn}`,
      String.raw`CREATE\s+(?:OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?TRIGGER\s+(\w+)[^;]*?\bON\s+${TRADES}[^;]*?EXECUTE\s+(?:FUNCTION|PROCEDURE)\s+${fn}`,
      String.raw`DROP\s+TRIGGER\s+(?:IF\s+EXISTS\s+)?(\w+)\s+ON\s+${TRADES}`,
      String.raw`CREATE\s+(?:OR\s+REPLACE\s+)?RULE\s+(\w+)[^;]*?\bON\s+(?:INSERT|UPDATE)\s+TO\s+${TRADES}`,
    ].map((r) => `(?:${r})`).join("|"),
    "gi",
  );
  const bodies = new Map<string, string>();
  const triggers = new Map<string, string>();
  const rules: string[] = [];
  for (const m of all.matchAll(ev)) {
    if (m[1]) bodies.set(m[1].toLowerCase(), m[3]);
    else if (m[4]) bodies.delete(m[4].toLowerCase());
    else if (m[5]) triggers.set(m[5].toLowerCase(), m[6].toLowerCase());
    else if (m[7]) triggers.delete(m[7].toLowerCase());
    else if (m[8]) rules.push(`rule ${m[8]} rewrites writes to trades`);
  }
  const hits: string[] = [];
  for (const [t, f] of triggers) {
    const body = bodies.get(f);
    if (body === undefined) hits.push(`trigger ${t} on trades runs ${f} whose body is not in the migrations`);
    else if (/\bNEW\s*\.\s*asset_index\s*:?=(?!=)/i.test(body) || (/\basset_index\b/i.test(body) && /\bRAISE\b|\bRETURN\s+NULL\b|\bINTO\s+NEW\b|\bNEW\s*:=|::\s*(?:smallint|int2)\b/i.test(body)))
      hits.push(`trigger ${t} on trades: ${f} can refuse or rewrite asset_index`);
  }
  return [...hits, ...rules];
}

const migDir = new URL("../../supabase/migrations/", import.meta.url);
const sqls = readdirSync(migDir)
  .filter((f) => f.endsWith(".sql"))
  .sort()
  .map((f) => normalize(readFileSync(new URL(f, migDir), "utf8")));

describe("trades.asset_index range: forms the sibling killers file does not read", () => {
  it("no CHECK on trades, in any identifier quoting, refuses a u16 (0..65535)", () => {
    expect(refusing(tradesChecks(sqls))).toEqual([]);
  });

  it("no trigger or rule on trades refuses or rewrites asset_index", () => {
    expect(triggerHits(sqls)).toEqual([]);
  });
});

describe("the gap guards fire on the surviving mutants and stay quiet on safe forms", () => {
  const checks = (...s: string[]) => refusing(tradesChecks(s.map(normalize)));
  const trig = (...s: string[]) => triggerHits(s.map(normalize));

  it("S11: quoted \"public\".\"trades\" CHECK is read and evaluated", () => {
    expect(checks('ALTER TABLE "public"."trades" ADD CONSTRAINT c CHECK (asset_index < 32768);')).toEqual([
      "asset_index < 32768 refuses 32768 (first 32768)",
    ]);
    expect(checks('ALTER TABLE ONLY "public" . "trades" ADD CHECK ("asset_index" <= 65534) NOT VALID;')).toEqual([
      "asset_index <= 65534 refuses 1 (first 65535)",
    ]);
    expect(checks("ALTER TABLE public.trades ADD CONSTRAINT u CHECK (asset_index BETWEEN 0 AND 65535);")).toEqual([]);
    expect(checks("ALTER TABLE public.trades ADD CHECK (asset_index NOT IN (7, 9));")).toEqual([
      "asset_index NOT IN (7, 9) refuses 2 (first 7)",
    ]);
    expect(checks("ALTER TABLE public.trades ADD CHECK (asset_index IS NOT NULL AND asset_index <> 0);")).toEqual([
      "asset_index IS NOT NULL AND asset_index <> 0 refuses 1 (first 0)",
    ]);
    expect(checks("ALTER TABLE public.trades_archive ADD CHECK (asset_index < 10);")).toEqual([]);
    expect(checks("-- ALTER TABLE \"public\".\"trades\" ADD CHECK (asset_index < 10);")).toEqual([]);
    expect(() => checks("ALTER TABLE public.trades ADD CHECK (asset_index < leg_index);")).toThrow(/names "leg_index"/);
  });

  const guardFn = (body: string) =>
    `CREATE OR REPLACE FUNCTION public.trades_ai() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body} RETURN NEW; END $$;`;
  const onTrades = 'CREATE TRIGGER trades_ai BEFORE INSERT OR UPDATE ON "public"."trades" FOR EACH ROW EXECUTE FUNCTION trades_ai();';

  it("S15/S16: a trigger on trades that refuses or clamps asset_index is caught", () => {
    expect(trig(guardFn("IF NEW.asset_index > 32767 THEN RAISE EXCEPTION 'range'; END IF;"), onTrades)).toEqual([
      "trigger trades_ai on trades: trades_ai can refuse or rewrite asset_index",
    ]); // S15
    expect(trig(guardFn("NEW.asset_index := LEAST(NEW.asset_index, 32767);"), onTrades)).toEqual([
      "trigger trades_ai on trades: trades_ai can refuse or rewrite asset_index",
    ]); // S16
    for (const b of ["PERFORM NEW.asset_index::smallint;", "SELECT LEAST(NEW.asset_index, 32767) INTO NEW.asset_index;"])
      expect(trig(guardFn(b), onTrades), b).toEqual(["trigger trades_ai on trades: trades_ai can refuse or rewrite asset_index"]);
    expect(trig(onTrades)).toEqual(["trigger trades_ai on trades runs trades_ai whose body is not in the migrations"]);
    expect(trig("CREATE RULE r AS ON INSERT TO public.trades DO INSTEAD NOTHING;")).toEqual(["rule r rewrites writes to trades"]);
  });

  it("a trigger on trades that never names asset_index, or one on another table, passes", () => {
    expect(trig(guardFn("NEW.created_at := now();"), onTrades)).toEqual([]);
    expect(
      trig(
        guardFn("IF NEW.asset_index > 1 THEN RAISE EXCEPTION 'x'; END IF;"),
        "CREATE TRIGGER t BEFORE INSERT ON public.v22_events FOR EACH ROW EXECUTE FUNCTION trades_ai();",
      ),
    ).toEqual([]);
    // a rollup trigger that only reads asset_index is fine
    expect(trig(guardFn("INSERT INTO trade_rollup (asset_index) VALUES (NEW.asset_index);"), onTrades)).toEqual([]);
  });

  it("later DROP CONSTRAINT / DROP TRIGGER / CREATE OR REPLACE clear an earlier hit (same as the sibling file)", () => {
    const narrow = 'ALTER TABLE public.trades ADD CONSTRAINT trades_asset_index_mut CHECK (asset_index BETWEEN 0 AND 32767);';
    expect(checks(narrow, 'ALTER TABLE "public"."trades" DROP CONSTRAINT IF EXISTS trades_asset_index_mut;')).toEqual([]);
    expect(checks("ALTER TABLE trades ADD CHECK (asset_index < 100);", "ALTER TABLE trades DROP CONSTRAINT trades_asset_index_check;")).toEqual([]);
    const clamp = guardFn("NEW.asset_index := LEAST(NEW.asset_index, 32767);");
    expect(trig(clamp, onTrades, "DROP TRIGGER trades_ai ON public.trades;")).toEqual([]);
    expect(trig(clamp, onTrades, guardFn("NEW.created_at := now();"))).toEqual([]);
  });

  it("a single-quoted function body is not read, so its trigger fails closed; SQL leading-zero numbers are decimal", () => {
    expect(
      trig(
        "CREATE FUNCTION public.clampit() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN NEW.asset_index := 0; RETURN NEW; END';",
        "CREATE FUNCTION public.other() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;",
        'CREATE TRIGGER c BEFORE INSERT ON public.trades FOR EACH ROW EXECUTE FUNCTION clampit();',
      ),
    ).toEqual(["trigger c on trades runs clampit whose body is not in the migrations"]);
    expect(checks("ALTER TABLE trades ADD CHECK (asset_index < 0100000);")).toEqual([]);
    expect(checks("ALTER TABLE trades ADD CHECK (NOT  (asset_index > 65535));")).toEqual([]);
  });
});
