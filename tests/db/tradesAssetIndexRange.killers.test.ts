// Killers for tradesAssetIndexRange.test.ts. That test reads the migration SQL with regexes
// after stripping only `--` comments, so three real breakages pass it while a real Postgres
// keeps trades.asset_index too narrow for a u16 (32768..65535 refused):
//   M07  the widening ALTER commented out with /* ... */
//   M08  the widening ALTER kept only as text in a DO block that never runs it
//        (DO $m$ BEGIN IF false THEN EXECUTE '... TYPE integer'; END IF; END $m$;)
//   M10  a later CHECK on asset_index that caps it below 65535 (e.g. BETWEEN 0 AND 32767)
// These checks stay static (no live DB in CI): a small lexer drops every comment and separates
// dollar-quoted bodies from top-level DDL, DDL inside bodies that touches asset_index is refused,
// and every CHECK on trades.asset_index is evaluated against the values the program can send.
import { readFileSync, readdirSync } from "node:fs";
import { describe, expect, it } from "vitest";

type Lexed = { top: string; full: string; bodies: string[] };

/** Drops `--` and nested `/* *\/` comments (outside strings). `top` blanks dollar-quoted bodies,
 *  `full` keeps them (with their own comments dropped), `bodies` lists them, nested ones included. */
function lex(sql: string): Lexed {
  let top = "";
  let full = "";
  const bodies: string[] = [];
  let i = 0;
  while (i < sql.length) {
    const c = sql[i];
    const n = sql[i + 1];
    if (c === "-" && n === "-") {
      while (i < sql.length && sql[i] !== "\n") i++;
      continue;
    }
    if (c === "/" && n === "*") {
      let depth = 1;
      i += 2;
      while (i < sql.length && depth > 0) {
        if (sql[i] === "/" && sql[i + 1] === "*") (depth++, (i += 2));
        else if (sql[i] === "*" && sql[i + 1] === "/") (depth--, (i += 2));
        else i++;
      }
      top += " ";
      full += " ";
      continue;
    }
    if (c === "'" || c === '"') {
      let j = i + 1;
      while (j < sql.length) {
        if (sql[j] === c && sql[j + 1] === c) j += 2;
        else if (sql[j] === c) break;
        else j++;
      }
      const s = sql.slice(i, j + 1);
      top += s;
      full += s;
      i = j + 1;
      continue;
    }
    const tag =
      c === "$" ? /^\$([A-Za-z_][A-Za-z0-9_]*)?\$/.exec(sql.slice(i)) : null;
    if (tag && !/[A-Za-z0-9_]/.test(sql[i - 1] ?? "")) {
      const end = sql.indexOf(tag[0], i + tag[0].length);
      const stop = end < 0 ? sql.length : end;
      const inner = lex(sql.slice(i + tag[0].length, stop));
      bodies.push(inner.full, ...inner.bodies);
      top += `${tag[0]} ${tag[0]}`;
      full += `${tag[0]}${inner.full}${tag[0]}`;
      i = end < 0 ? sql.length : end + tag[0].length;
      continue;
    }
    top += c;
    full += c;
    i++;
  }
  return { top, full, bodies };
}

/** Last declared type of trades.asset_index in top-level (always-run) DDL. */
function topLevelAssetIndexType(tops: string[]): string {
  let t: string | null = null;
  for (const sql of tops) {
    const ct =
      /CREATE TABLE (?:IF NOT EXISTS )?(?:public\.)?"?trades"?\s*\(([\s\S]*?)\n\);/i.exec(
        sql,
      );
    if (ct) {
      const m = /^\s*"?asset_index"?\s+(\w+)/im.exec(ct[1]);
      if (m) t = m[1].toLowerCase();
    }
    for (const stmt of sql.matchAll(
      /ALTER TABLE (?:IF EXISTS )?(?:ONLY )?(?:public\.)?"?trades"?\s[^;]*/gi,
    )) {
      for (const m of stmt[0].matchAll(
        /ADD COLUMN(?: IF NOT EXISTS)?\s+"?asset_index"?\s+(\w+)/gi,
      ))
        t = m[1].toLowerCase();
      for (const m of stmt[0].matchAll(
        /ALTER COLUMN\s+"?asset_index"?\s+(?:SET DATA )?TYPE\s+(\w+)/gi,
      ))
        t = m[1].toLowerCase();
    }
  }
  if (!t) throw new Error("trades.asset_index not found in top-level DDL");
  return t;
}

/** Statements inside a body that change asset_index's type or add it, static or via EXECUTE. */
function bodyTouches(body: string): string[] {
  const hits: string[] = [];
  for (const m of body.matchAll(
    /ALTER COLUMN\s+"?asset_index"?\s+(?:SET DATA )?TYPE\b[^;]*/gi,
  ))
    hits.push(m[0].trim());
  for (const m of body.matchAll(
    /ADD COLUMN(?: IF NOT EXISTS)?\s+"?asset_index"?\b[^;]*/gi,
  ))
    hits.push(m[0].trim());
  return hits;
}

/** Text inside the parentheses that open at `open`, or null when unbalanced. */
function balanced(s: string, open: number): string | null {
  let depth = 0;
  for (let k = open; k < s.length; k++) {
    if (s[k] === "(") depth++;
    else if (s[k] === ")" && --depth === 0) return s.slice(open + 1, k);
  }
  return null;
}

type Check = { name: string; expr: string }; // unnamed CHECKs get Postgres' generated name

/** CHECKs that apply to trades and mention asset_index, after DROP CONSTRAINT. Reads `full`
 *  text: a CHECK inside a DO block or an EXECUTE string may run, so it counts too. */
function tradesAssetIndexChecks(fulls: string[]): Check[] {
  let live: Check[] = [];
  const re =
    /(?:CREATE TABLE (?:IF NOT EXISTS )?(?:public\.)?"?trades"?\s*\(|ALTER TABLE (?:IF EXISTS )?(?:ONLY )?(?:public\.)?"?trades"?\s)/gi;
  for (const sql of fulls) {
    for (const m of sql.matchAll(re)) {
      const start = m.index! + m[0].length;
      const stmt = m[0].endsWith("(")
        ? (balanced(sql, start - 1) ?? sql.slice(start))
        : sql.slice(
            start,
            sql.indexOf(";", start) < 0 ? undefined : sql.indexOf(";", start),
          );
      for (const d of stmt.matchAll(
        /DROP CONSTRAINT\s+(?:IF EXISTS\s+)?"?(\w+)"?/gi,
      ))
        live = live.filter((c) => c.name !== d[1].toLowerCase());
      for (const c of stmt.matchAll(
        /(?:CONSTRAINT\s+"?(\w+)"?\s+)?CHECK\s*\(/gi,
      )) {
        const expr = balanced(stmt, c.index! + c[0].length - 1);
        if (expr === null)
          throw new Error(
            `unbalanced CHECK on trades: ${stmt.slice(c.index!, c.index! + 120)}`,
          );
        if (/\basset_index\b/i.test(expr))
          live.push({
            name: c[1]?.toLowerCase() ?? "trades_asset_index_check",
            expr: expr.trim(),
          });
      }
    }
  }
  return live;
}

/** Compiles a CHECK into a test of asset_index = x. Throws on any form it does not know, so an unfamiliar
 *  CHECK fails loudly instead of passing unread. Knows: numbers, asset_index, comparisons,
 *  [NOT] BETWEEN, [NOT] IN (...), IS [NOT] NULL, AND/OR/NOT, parentheses, ::type casts. */
function compileCheck(expr: string): (x: number) => boolean {
  const toks = expr
    .replace(/::\s*\w+/g, "")
    .match(/\s*(-?\d+(?:\.\d+)?|(?:"?\w+"?\.)*"?\w+"?|<=|>=|<>|!=|[<>=(),])/g)!
    .map((t) => t.trim());
  if (
    toks.join("").replace(/\s/g, "") !==
    expr.replace(/::\s*\w+/g, "").replace(/\s/g, "")
  ) {
    throw new Error(`CHECK has a form this guard cannot read: ${expr}`);
  }
  return (x) => {
    let p = 0;
    const peek = (): string => (toks[p] ?? "").toUpperCase();
    const eat = (t: string): void => {
      if (peek() !== t)
        throw new Error(
          `CHECK has a form this guard cannot read (want ${t} at "${toks[p]}"): ${expr}`,
        );
      p++;
    };
    type V = number | boolean | null;
    const operand = (): V => {
      const t = toks[p++];
      if (t === undefined) throw new Error(`CHECK ended early: ${expr}`);
      if (t === "(") {
        const v = or();
        eat(")");
        return v;
      }
      if (/^-?\d/.test(t)) return Number(t);
      if (/^(?:"?\w+"?\.)*"?asset_index"?$/i.test(t)) return x;
      if (/^NULL$/i.test(t)) return null;
      throw new Error(
        `CHECK names something other than asset_index ("${t}"): ${expr}`,
      );
    };
    const num = (v: V): number => {
      if (typeof v !== "number")
        throw new Error(`CHECK compares a non-number: ${expr}`);
      return v;
    };
    const cmp = (): V => {
      const a = operand();
      let neg = false;
      if (
        peek() === "NOT" &&
        ["BETWEEN", "IN"].includes((toks[p + 1] ?? "").toUpperCase())
      )
        ((neg = true), p++);
      const op = peek();
      if (op === "BETWEEN") {
        p++;
        const lo = num(operand());
        eat("AND");
        const hi = num(operand());
        return (num(a) >= lo && num(a) <= hi) !== neg;
      }
      if (op === "IN") {
        p++;
        eat("(");
        const list = [num(operand())];
        while (peek() === ",") (p++, list.push(num(operand())));
        eat(")");
        return list.includes(num(a)) !== neg;
      }
      if (op === "IS") {
        p++;
        const not = peek() === "NOT" ? (p++, true) : false;
        eat("NULL");
        return (a === null) !== not;
      }
      const ops: Record<string, (l: number, r: number) => boolean> = {
        "<": (l, r) => l < r,
        "<=": (l, r) => l <= r,
        ">": (l, r) => l > r,
        ">=": (l, r) => l >= r,
        "=": (l, r) => l === r,
        "<>": (l, r) => l !== r,
        "!=": (l, r) => l !== r,
      };
      if (ops[op]) {
        p++;
        return ops[op](num(a), num(operand()));
      }
      return a;
    };
    const not = (): V => (peek() === "NOT" ? (p++, !not()) : cmp());
    const and = (): V => {
      let v = not();
      while (peek() === "AND")
        (p++, (v = (not() as boolean) && (v as boolean)));
      return v;
    };
    function or(): V {
      let v = and();
      while (peek() === "OR") (p++, (v = (and() as boolean) || (v as boolean)));
      return v;
    }
    const v = or();
    if (p !== toks.length)
      throw new Error(
        `CHECK has trailing text this guard cannot read ("${toks[p]}"): ${expr}`,
      );
    if (typeof v !== "boolean")
      throw new Error(`CHECK is not a boolean: ${expr}`);
    return v;
  };
}

const U16_MAX = 65535;
const MAX_BY_TYPE: Record<string, number> = {
  smallint: 32767,
  int2: 32767,
  integer: 2 ** 31 - 1,
  int: 2 ** 31 - 1,
  int4: 2 ** 31 - 1,
  bigint: Number.MAX_SAFE_INTEGER,
  int8: Number.MAX_SAFE_INTEGER,
};
/** Deterministic PRNG (mulberry32) so the sampled values are the same every run. */
function seeded(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Values worth testing for one CHECK: u16 edges, 15/16-bit edges, every number the CHECK names
 *  +-1 (where a threshold, IN list or <> hole can flip), plus a seeded sample of 64 u16s. */
function probePoints(expr: string): number[] {
  const pts = new Set<number>([0, 1, 32767, 32768, U16_MAX]);
  for (const m of expr.matchAll(/\d+/g))
    for (const d of [-1, 0, 1]) pts.add(Number(m[0]) + d);
  const rnd = seeded(0xa551);
  for (let i = 0; i < 64; i++) pts.add(Math.floor(rnd() * (U16_MAX + 1)));
  return [...pts].filter((v) => v >= 0 && v <= U16_MAX).sort((a, b) => a - b);
}

/** CHECKs that refuse any u16 (every value the trade writer can send), as "expr refuses N (first f)".
 *  `exhaustive` scans all 65536 values (the real migrations, one hole case); otherwise it probes
 *  probePoints() and N counts probed values only. */
function refusing(checks: Check[], exhaustive = false): string[] {
  return checks.flatMap((c) => {
    const ok = compileCheck(c.expr);
    const bad: number[] = [];
    if (exhaustive) {
      for (let v = 0; v <= U16_MAX; v++) if (!ok(v)) bad.push(v);
    } else {
      for (const v of probePoints(c.expr)) if (!ok(v)) bad.push(v);
    }
    return bad.length
      ? [
          exhaustive
            ? `${c.expr} refuses ${bad.length} (first ${bad[0]})`
            : `${c.expr} refuses (first ${bad[0]})`,
        ]
      : [];
  });
}

const migDir = new URL("../../supabase/migrations/", import.meta.url);
const lexed = readdirSync(migDir)
  .filter((f) => f.endsWith(".sql"))
  .sort()
  .map((f) => ({ file: f, ...lex(readFileSync(new URL(f, migDir), "utf8")) }));

describe("trades.asset_index range: only DDL that really runs counts (killers)", () => {
  it("top-level DDL, comments of both kinds removed and DO/function bodies ignored, leaves a type >= u16 max", () => {
    const t = topLevelAssetIndexType(lexed.map((l) => l.top));
    expect(MAX_BY_TYPE).toHaveProperty(t);
    expect(MAX_BY_TYPE[t]).toBeGreaterThanOrEqual(U16_MAX);
  });

  it("no DO/function body or EXECUTE string touches asset_index's type (it may never run)", () => {
    const hits = lexed.flatMap((l) =>
      l.bodies.flatMap((b) => bodyTouches(b).map((h) => `${l.file}: ${h}`)),
    );
    expect(hits).toEqual([]);
  });

  it("no CHECK on trades.asset_index refuses a value the program can send (0..65535)", () => {
    expect(
      refusing(tradesAssetIndexChecks(lexed.map((l) => l.full)), true),
    ).toEqual([]);
  });
});

describe("the guards see what the shipped text test cannot", () => {
  const base =
    "CREATE TABLE IF NOT EXISTS trades (\n  id uuid,\n  asset_index SMALLINT NOT NULL DEFAULT 0\n);\n";
  const widen =
    "ALTER TABLE public.trades ALTER COLUMN asset_index TYPE integer;";
  const typeOf = (...files: string[]): string =>
    topLevelAssetIndexType(files.map((f) => lex(f).top));

  it("a widening ALTER counts only when it is live top-level DDL", () => {
    expect(typeOf(base, widen)).toBe("integer");
    expect(typeOf(base, `/* ${widen} */`)).toBe("smallint"); // M07
    expect(typeOf(base, `/* outer /* nested */ ${widen} */`)).toBe("smallint");
    expect(typeOf(base, `-- ${widen}`)).toBe("smallint");
    expect(typeOf(base, `SELECT '/*';\n${widen}\nSELECT '*/';`)).toBe(
      "integer",
    ); // comment markers inside strings are text
    const dead = `DO $m$ BEGIN IF false THEN EXECUTE '${widen.replace(/;$/, "")}'; END IF; END $m$;`;
    expect(typeOf(base, dead)).toBe("smallint"); // M08
    expect(lex(dead).bodies.flatMap(bodyTouches).length).toBeGreaterThan(0);
    expect(
      lex(`DO $$ BEGIN ${widen} END $$;`).bodies.flatMap(bodyTouches),
    ).toHaveLength(1);
    expect(
      lex(
        "DO $$ BEGIN EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY;', t); END $$;",
      ).bodies.flatMap(bodyTouches),
    ).toEqual([]);
    // index DDL naming asset_index in a guarded body/EXECUTE is fine; only type/add-column changes are refused
    expect(
      lex(
        "DO $$ BEGIN IF to_regclass('public.idx_x') IS NULL THEN EXECUTE format('CREATE INDEX idx_x ON public.trades (asset_index, id)'); END IF; END $$;",
      ).bodies.flatMap(bodyTouches),
    ).toEqual([]);
    expect(
      typeOf(
        base,
        'ALTER TABLE "trades" ALTER COLUMN "asset_index" TYPE integer;',
      ),
    ).toBe("integer");
  });

  it("CHECKs are found in CREATE TABLE, ALTER TABLE and DO bodies, and evaluated", () => {
    const checks = (...files: string[]) =>
      tradesAssetIndexChecks(files.map((f) => lex(f).full));
    const m10 =
      "ALTER TABLE public.trades ADD CONSTRAINT trades_asset_index_mut CHECK (asset_index BETWEEN 0 AND 32767);";
    expect(refusing(checks(base, widen, m10))).toEqual([
      "asset_index BETWEEN 0 AND 32767 refuses (first 32768)",
    ]); // M10
    expect(
      refusing(
        checks(
          base,
          "ALTER TABLE trades ADD CONSTRAINT u16 CHECK (asset_index BETWEEN 0 AND 65535);",
        ),
      ),
    ).toEqual([]);
    expect(
      refusing(
        checks(
          base,
          "ALTER TABLE trades ADD CHECK (asset_index < 4037 OR asset_index = 65535) NOT VALID;",
        ),
      ),
    ).toEqual([
      "asset_index < 4037 OR asset_index = 65535 refuses (first 4037)",
    ]);
    expect(
      refusing(
        checks(
          "CREATE TABLE trades (\n  asset_index integer CHECK (asset_index >= 0 AND asset_index <= 100)\n);",
        ),
      ),
    ).toEqual([
      "asset_index >= 0 AND asset_index <= 100 refuses (first 101)",
    ]);
    expect(
      refusing(
        checks(
          base,
          `DO $$ BEGIN ALTER TABLE public.trades ADD CONSTRAINT c CHECK (NOT (asset_index > 40000)); END $$;`,
        ),
      ),
    ).toEqual(["NOT (asset_index > 40000) refuses (first 40001)"]);
    // every u16 is checked, not a sample: one hole in the middle is caught
    expect(
      refusing(
        checks(base, "ALTER TABLE trades ADD CHECK (asset_index <> 1000);"),
        true,
      ),
    ).toEqual(["asset_index <> 1000 refuses 1 (first 1000)"]);
    expect(
      refusing(
        checks(
          base,
          'ALTER TABLE "trades" ADD CONSTRAINT d CHECK ("asset_index" < 5);',
        ),
      ),
    ).toEqual(['"asset_index" < 5 refuses (first 5)']);
    // an unnamed CHECK is dropped by the name Postgres generates for it
    expect(
      refusing(
        checks(
          base,
          "ALTER TABLE trades ADD CHECK (asset_index < 100);",
          "ALTER TABLE trades DROP CONSTRAINT trades_asset_index_check;",
        ),
      ),
    ).toEqual([]);
    expect(
      refusing(
        checks(
          base,
          m10,
          "ALTER TABLE public.trades DROP CONSTRAINT IF EXISTS trades_asset_index_mut;",
        ),
      ),
    ).toEqual([]);
    expect(
      refusing(
        checks(base, "ALTER TABLE v22_events ADD CHECK (asset_index < 10);"),
      ),
    ).toEqual([]);
    expect(() =>
      refusing(
        checks(base, "ALTER TABLE trades ADD CHECK (asset_index < leg_index);"),
      ),
    ).toThrow(/other than asset_index/);
  });
});
