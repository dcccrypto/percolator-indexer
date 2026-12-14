/**
 * Static CI guard: every markets.keeper_status value src/ can write is inside the final
 * markets_keeper_status_check set, and every value in that set has a writer.
 *
 * A value outside the CHECK makes Postgres reject the markets insert with 23514 (the market is
 * then never registered by this indexer). A value in the CHECK that nothing writes is a dead
 * status: a reader that waits for it waits forever.
 *
 * - CHECK set: supabase/migrations in file order, comments stripped, last definition wins
 *   (DROP CONSTRAINT without a re-add leaves no CHECK, which fails here).
 * - Writers: src/ files, parsed and type-checked with the TypeScript compiler, so a
 *   constant, an imported constant, a typed union parameter or a spread row type all resolve to
 *   their string literals. A write whose type is wide (`string`, `any`) or NULL fails as
 *   unresolvable: this guard cannot prove it is inside the CHECK.
 * - Reads (`x.keeper_status === "..."`, `.eq("keeper_status", ...)`, PostgREST/SQL text) and
 *   typed unions (`keeper_status: "a" | "b"` fields, `*KeeperStatus*` type aliases) must also be
 *   inside the CHECK.
 * - Writers outside this repo count only when a migration states them (EXTERNAL_WRITERS). The
 *   column DEFAULT counts as a writer (rows inserted without keeper_status).
 *
 * Real-Postgres behaviour of the same writes is IDX-REPORT-KEEPERSTATUSWRITERSREALPG; this file
 * is the static guard only.
 */
import { readFileSync, readdirSync } from "node:fs";
import { join, posix } from "node:path";
import ts from "typescript";
import { beforeAll, describe, expect, it } from "vitest";

const ROOT = join(__dirname, "..", "..");
const MIGRATIONS = join(ROOT, "supabase", "migrations");

/**
 * keeper_status values written by code outside this repo. Each entry must be stated in the
 * migrations' own text (anchor), so the list cannot drift from the schema's documentation.
 */
const EXTERNAL_WRITERS: Record<string, { who: string; anchor: RegExp }> = {
  active: {
    who: "the app's authenticated registration endpoint (percolator-launch)",
    anchor: /only the authenticated registration endpoint sets 'active'/,
  },
};

// ---------------------------------------------------------------------------------------------
// Migrations: final CHECK set and column DEFAULT for markets.keeper_status
// ---------------------------------------------------------------------------------------------

type SchemaState = { check: Set<string> | null; checkFrom: string | null; dflt: string | null; dfltFrom: string | null };

/** Remove `--` line comments and `/* *\/` blocks, keeping single-quoted literals intact. */
function stripSqlComments(sql: string): string {
  return sql.replace(/'(?:[^']|'')*'|--[^\n]*|\/\*[\s\S]*?\*\//g, (m) => (m.startsWith("'") ? m : " "));
}

function parseInList(body: string, where: string): string[] {
  const vals: string[] = [];
  const rest = body.replace(/'((?:[^']|'')*)'(?:::\w+)?/g, (_m, v: string) => {
    vals.push(v.replace(/''/g, "'"));
    return "";
  });
  if (vals.length === 0 || rest.replace(/[\s,]/g, "") !== "") {
    throw new Error(`${where}: cannot parse keeper_status IN list: (${body})`);
  }
  return vals;
}

/** Apply migration files (name, sql) in the given order; later definitions replace earlier ones. */
function parseKeeperStatusSchema(files: { name: string; sql: string }[]): SchemaState {
  const st: SchemaState = { check: null, checkFrom: null, dflt: null, dfltFrom: null };
  for (const { name, sql: raw } of files) {
    const sql = stripSqlComments(raw);
    type Ev = { at: number; apply: () => void };
    const evs: Ev[] = [];
    for (const m of sql.matchAll(/DROP\s+CONSTRAINT\s+(?:IF\s+EXISTS\s+)?"?markets_keeper_status_check"?/gi)) {
      evs.push({ at: m.index!, apply: () => ((st.check = null), (st.checkFrom = name)) });
    }
    for (const m of sql.matchAll(/DROP\s+COLUMN\s+(?:IF\s+EXISTS\s+)?"?keeper_status"?/gi)) {
      evs.push({ at: m.index!, apply: () => Object.assign(st, { check: null, checkFrom: name, dflt: null, dfltFrom: name }) });
    }
    // Every CHECK (...) whose body mentions keeper_status. Balanced-paren scan for the body.
    for (const m of sql.matchAll(/\bCHECK\s*\(/gi)) {
      let depth = 1;
      let i = m.index! + m[0].length;
      for (; i < sql.length && depth > 0; i++) {
        if (sql[i] === "'") {
          i = sql.indexOf("'", i + 1);
          while (i !== -1 && sql[i + 1] === "'") i = sql.indexOf("'", i + 2);
          if (i === -1) throw new Error(`${name}: unterminated string in CHECK`);
          continue;
        }
        if (sql[i] === "(") depth++;
        else if (sql[i] === ")") depth--;
      }
      const body = sql.slice(m.index! + m[0].length, i - 1);
      if (!/\bkeeper_status\b/i.test(body)) continue;
      const inList = /^\s*\(?\s*"?keeper_status"?\s*\)?\s+IN\s*\(([\s\S]*)\)\s*$/i.exec(body);
      if (!inList) throw new Error(`${name}: unparsed keeper_status CHECK (${body.trim()})`);
      const vals = parseInList(inList[1], name);
      evs.push({ at: m.index!, apply: () => ((st.check = new Set(vals)), (st.checkFrom = name)) });
    }
    for (const m of sql.matchAll(/\bkeeper_status"?\s+(?:TEXT|VARCHAR(?:\s*\(\s*\d+\s*\))?|CHARACTER\s+VARYING)\b[^,;]*?\bDEFAULT\s+'((?:[^']|'')*)'/gi)) {
      evs.push({ at: m.index!, apply: () => ((st.dflt = m[1]), (st.dfltFrom = name)) });
    }
    for (const m of sql.matchAll(/ALTER\s+COLUMN\s+"?keeper_status"?\s+(?:SET\s+DEFAULT\s+'((?:[^']|'')*)'|DROP\s+DEFAULT)/gi)) {
      evs.push({ at: m.index!, apply: () => ((st.dflt = m[1] ?? null), (st.dfltFrom = name)) });
    }
    evs.sort((a, b) => a.at - b.at).forEach((e) => e.apply());
  }
  return st;
}

// ---------------------------------------------------------------------------------------------
// src: writers, readers and typed unions of keeper_status
// ---------------------------------------------------------------------------------------------

type Kind = "write" | "read" | "typed" | "text";
type Site = { kind: Kind; file: string; line: number; value: string };
type Unresolved = { file: string; line: number; why: string };
type Scan = { sites: Site[]; unresolved: Unresolved[] };

const COLUMN = "keeper_status";
const WRITE_CALLS = new Set(["insert", "upsert", "update"]);
const FILTER_CALLS = new Set(["eq", "neq", "in", "is", "not", "filter"]);
/** A file that can hold a keeper_status write, read or type. */
const CANDIDATE = /keeper_?status|\.\s*(?:insert|upsert|update)\s*[<(]|\[\s*["'`](?:insert|upsert|update)["'`]\s*\]/i;

function propName(n: ts.PropertyName | ts.Expression | undefined): string | undefined {
  if (!n) return undefined;
  if (ts.isIdentifier(n) || ts.isStringLiteral(n) || ts.isNoSubstitutionTemplateLiteral(n)) return n.text;
  if (ts.isComputedPropertyName(n)) return propName(n.expression);
  return undefined;
}

function isColumnAccess(e: ts.Expression): boolean {
  while (ts.isParenthesizedExpression(e) || ts.isNonNullExpression(e) || ts.isAsExpression(e)) e = e.expression;
  if (ts.isPropertyAccessExpression(e)) return e.name.text === COLUMN;
  if (ts.isElementAccessExpression(e)) return propName(e.argumentExpression) === COLUMN;
  return false;
}

/** Literal values from embedded PostgREST filters / SQL text. */
function textValues(s: string): string[] {
  const out: string[] = [];
  for (const m of s.matchAll(/keeper_status\s*(?:=|<>|!=)\s*'([^']*)'/gi)) out.push(m[1]);
  for (const m of s.matchAll(/keeper_status\s+(?:NOT\s+)?IN\s*\(([^)]*)\)/gi)) {
    for (const v of m[1].matchAll(/'([^']*)'/g)) out.push(v[1]);
  }
  for (const m of s.matchAll(/keeper_status[.=](?:not\.)?(?:eq|neq)\.([A-Za-z0-9_-]+)/g)) out.push(m[1]);
  for (const m of s.matchAll(/keeper_status[.=](?:not\.)?in\.\(([^)]*)\)/g)) {
    for (const v of m[1].split(",")) out.push(v.trim().replace(/^"|"$/g, ""));
  }
  return out;
}

/**
 * Minimal lib: the real one costs seconds to parse, but without a global Array the checker
 * types `T[]` as `{}`, and a batch `.insert(rows)` would lose its element type.
 */
const LIB = `interface Array<T> { length: number; [n: number]: T; slice(s?: number, e?: number): T[];
  map<U>(f: (v: T, i: number) => U): U[]; filter(f: (v: T, i: number) => unknown): T[]; concat(...x: (T | T[])[]): T[] }
interface ReadonlyArray<T> { readonly length: number; readonly [n: number]: T; slice(s?: number, e?: number): T[];
  map<U>(f: (v: T, i: number) => U): U[]; filter(f: (v: T, i: number) => unknown): T[]; concat(...x: (T | T[])[]): T[] }
type Partial<T> = { [P in keyof T]?: T[P] }; type Required<T> = { [P in keyof T]-?: T[P] };
type Readonly<T> = { readonly [P in keyof T]: T[P] }; type Pick<T, K extends keyof T> = { [P in K]: T[P] };
type Exclude<T, U> = T extends U ? never : T; type Omit<T, K extends keyof any> = Pick<T, Exclude<keyof T, K>>;
type Record<K extends keyof any, T> = { [P in K]: T };
interface Boolean {} interface Function {} interface CallableFunction {} interface NewableFunction {}
interface IArguments {} interface Number {} interface Object {} interface RegExp {} interface String {}
interface Promise<T> {} interface TemplateStringsArray extends ReadonlyArray<string> {}`;

/**
 * Type-check `files` (path -> source) in memory with LIB and no node_modules. Writes typed
 * `any` are unresolvable.
 */
function scanSources(files: Map<string, string>): Scan {
  const options: ts.CompilerOptions = {
    noEmit: true,
    strict: true,
    allowJs: true,
    types: [],
    target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.ESNext,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
  };
  // Roots: files that name the column (or a KeeperStatus type) or call insert/upsert/update;
  // only they can carry a keeper_status value. Their direct relative imports load too, so an
  // imported constant or type resolves. Anything further away, or a lib method LIB lacks, is
  // `any`: an explicit `keeper_status: X` of it fails as unresolvable; an `any` payload row is
  // skipped (the object literal that set its keeper_status is checked where it is built).
  const roots = [...files].filter(([, text]) => CANDIDATE.test(text)).map(([name]) => name);
  files = new Map(files).set("/lib.d.ts", LIB);
  const loaded = new Set([...roots, "/lib.d.ts"]);
  for (const r of roots) {
    for (const { fileName: spec } of ts.preProcessFile(files.get(r)!, true, true).importedFiles) {
      if (!spec.startsWith(".")) continue;
      const base = posix.resolve(posix.dirname(r), spec).replace(/\.[cm]?js$/, "");
      const hit = [".ts", ".tsx", ".mts", ".cts", ".js", ".mjs", "/index.ts"].map((e) => base + e).find((c) => files.has(c));
      if (hit) loaded.add(hit);
    }
  }
  const parsed = new Map<string, ts.SourceFile>();
  const host: ts.CompilerHost = {
    getSourceFile: (name, lang) => {
      const text = loaded.has(name) ? files.get(name) : undefined;
      if (text === undefined) return undefined;
      let sf = parsed.get(name);
      if (!sf) parsed.set(name, (sf = ts.createSourceFile(name, text, lang, true)));
      return sf;
    },
    fileExists: (name) => loaded.has(name),
    readFile: (name) => (loaded.has(name) ? files.get(name) : undefined),
    directoryExists: () => true,
    getDirectories: () => [],
    getDefaultLibFileName: () => "/lib.d.ts",
    writeFile: () => {},
    getCurrentDirectory: () => "/",
    getCanonicalFileName: (f) => f,
    useCaseSensitiveFileNames: () => true,
    getNewLine: () => "\n",
  };
  const program = ts.createProgram(roots, options, host);
  const checker = program.getTypeChecker();
  const sites: Site[] = [];
  const unresolved: Unresolved[] = [];
  const seen = new Set<string>();

  for (const sf of program.getSourceFiles()) {
    if (!roots.includes(sf.fileName)) continue;
    const file = sf.fileName.replace(/^\//, "");
    const lineOf = (n: ts.Node) => sf.getLineAndCharacterOfPosition(n.getStart(sf)).line + 1;
    const add = (kind: Kind, n: ts.Node, value: string) => {
      const key = `${kind}|${file}|${lineOf(n)}|${value}`;
      if (!seen.has(key)) seen.add(key), sites.push({ kind, file, line: lineOf(n), value });
    };
    const bad = (n: ts.Node, why: string) => {
      const key = `bad|${file}|${lineOf(n)}|${why}`;
      if (!seen.has(key)) seen.add(key), unresolved.push({ file, line: lineOf(n), why });
    };

    /** Record every literal in `t`; anything else is unresolvable. `undefined` = column omitted. */
    const fromType = (kind: Kind, n: ts.Node, t: ts.Type, strictWide: boolean) => {
      for (const p of t.isUnion() ? t.types : [t]) {
        if (p.isStringLiteral()) add(kind, n, p.value);
        else if (p.flags & (ts.TypeFlags.Undefined | ts.TypeFlags.Void | ts.TypeFlags.Never)) continue;
        else if (strictWide) bad(n, `${kind} of type ${p.flags & ts.TypeFlags.Null ? "null" : checker.typeToString(p)}`);
      }
    };
    /**
     * keeper_status carried into an insert/upsert/update payload by something other than an
     * explicit property (those are visited on their own: an object literal's type widens them).
     * Array literals: each element. Object literals: each spread. Anything else: its type
     * (a widened `string` there is unresolvable; type the variable or use `as const`).
     */
    const payload = (n: ts.Node, arg: ts.Expression) => {
      while (ts.isParenthesizedExpression(arg) || ts.isAsExpression(arg) || ts.isSatisfiesExpression(arg)) arg = arg.expression;
      if (ts.isArrayLiteralExpression(arg)) return arg.elements.forEach((e) => payload(n, ts.isSpreadElement(e) ? e.expression : e));
      if (ts.isObjectLiteralExpression(arg)) {
        for (const p of arg.properties) if (ts.isSpreadAssignment(p)) payloadType(p, checker.getTypeAtLocation(p.expression));
        return;
      }
      payloadType(n, checker.getTypeAtLocation(arg));
    };
    const payloadType = (n: ts.Node, t: ts.Type) => {
      for (const part of t.isUnion() ? t.types : [t]) {
        if (part.flags & ts.TypeFlags.Any) continue;
        const el = checker.getIndexTypeOfType(part, ts.IndexKind.Number) ?? part;
        // A union element type ((A | B)[]) has no keeper_status unless every member does.
        for (const row of el.isUnion() ? el.types : [el]) {
          const sym = checker.getPropertyOfType(row, COLUMN);
          if (sym) fromType("write", n, checker.getTypeOfSymbolAtLocation(sym, n), true);
        }
      }
    };

    const visit = (n: ts.Node): void => {
      // { keeper_status: X } / { keeper_status } in any object literal.
      // .match({ keeper_status: X }) is a filter: a read.
      if (ts.isPropertyAssignment(n) && propName(n.name) === COLUMN) {
        const call = n.parent.parent;
        const isMatch = ts.isCallExpression(call) && ts.isPropertyAccessExpression(call.expression) && call.expression.name.text === "match";
        fromType(isMatch ? "read" : "write", n, checker.getTypeAtLocation(n.initializer), !isMatch);
      } else if (ts.isShorthandPropertyAssignment(n) && n.name.text === COLUMN) {
        const sym = checker.getShorthandAssignmentValueSymbol(n);
        if (sym) fromType("write", n, checker.getTypeOfSymbolAtLocation(sym, n), true);
        else bad(n, "shorthand keeper_status with no symbol");
      }
      // row.keeper_status = X / row["keeper_status"] = X
      else if (ts.isBinaryExpression(n) && n.operatorToken.kind === ts.SyntaxKind.EqualsToken && isColumnAccess(n.left)) {
        fromType("write", n, checker.getTypeAtLocation(n.right), true);
      }
      // x.keeper_status === "..." (either side)
      else if (
        ts.isBinaryExpression(n) &&
        [ts.SyntaxKind.EqualsEqualsEqualsToken, ts.SyntaxKind.ExclamationEqualsEqualsToken, ts.SyntaxKind.EqualsEqualsToken, ts.SyntaxKind.ExclamationEqualsToken].includes(n.operatorToken.kind)
      ) {
        if (isColumnAccess(n.left)) fromType("read", n, checker.getTypeAtLocation(n.right), false);
        if (isColumnAccess(n.right)) fromType("read", n, checker.getTypeAtLocation(n.left), false);
      } else if (ts.isSwitchStatement(n) && isColumnAccess(n.expression)) {
        for (const c of n.caseBlock.clauses) if (ts.isCaseClause(c)) fromType("read", c, checker.getTypeAtLocation(c.expression), false);
      }
      // keeper_status: "a" | "b" fields; type KeeperStatus = ...
      else if ((ts.isPropertySignature(n) || ts.isPropertyDeclaration(n)) && propName(n.name) === COLUMN && n.type) {
        fromType("typed", n, checker.getTypeFromTypeNode(n.type), false);
      } else if (ts.isTypeAliasDeclaration(n) && /keeper_?status/i.test(n.name.text)) {
        fromType("typed", n, checker.getTypeFromTypeNode(n.type), false);
      } else if (ts.isCallExpression(n) && ts.isPropertyAccessExpression(n.expression)) {
        const method = n.expression.name.text;
        // .insert(payload) / .upsert(payload) / .update(payload): a spread or a typed row variable.
        if (WRITE_CALLS.has(method) && n.arguments[0]) payload(n, n.arguments[0]);
        // .eq("keeper_status", X) / .in("keeper_status", [..]) / .filter("keeper_status", "eq", X)
        if (FILTER_CALLS.has(method) && n.arguments.length >= 2 && propName(n.arguments[0]) === COLUMN) {
          for (const a of n.arguments.slice(1)) {
            if (ts.isArrayLiteralExpression(a)) a.elements.forEach((e) => fromType("read", e, checker.getTypeAtLocation(e), false));
            else fromType("read", a, checker.getTypeAtLocation(a), false);
          }
        }
      }
      // PostgREST filter strings / SQL text naming the column.
      if ((ts.isStringLiteral(n) || ts.isNoSubstitutionTemplateLiteral(n) || ts.isTemplateHead(n) || ts.isTemplateMiddle(n) || ts.isTemplateTail(n)) && n.text.includes(COLUMN)) {
        for (const v of textValues(n.text)) add("text", n, v);
      }
      ts.forEachChild(n, visit);
    };
    visit(sf);
  }
  // A filter's ("eq", "in", "is") operator literal is not a status: drop read sites that are only that.
  return { sites: sites.filter((s) => !(s.kind === "read" && /^(eq|neq|in|is|not)$/.test(s.value))), unresolved };
}

// ---------------------------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------------------------

const migrationFiles = readdirSync(MIGRATIONS)
  .filter((f) => f.endsWith(".sql"))
  .sort()
  .map((name) => ({ name, sql: readFileSync(join(MIGRATIONS, name), "utf8") }));

// A directory walk, not `git ls-files`: spawning git cost 120-800 ms (the slowest step of this
// file under load). It sees untracked files too, which can only make the guard stricter.
const tracked = (readdirSync(join(ROOT, "src"), { recursive: true, withFileTypes: true }) as import("node:fs").Dirent[])
  .filter((d) => d.isFile())
  .map((d) => posix.join(posix.relative(ROOT, d.parentPath).split("\\").join("/"), d.name))
  .sort();
const SCANNED_EXT = /\.(?:[cm]?ts|tsx|[cm]?js|jsx)$/;
const srcFiles = new Map<string, string>();
const unscanned: string[] = [];
for (const rel of tracked) {
  const text = readFileSync(join(ROOT, rel), "utf8");
  if (SCANNED_EXT.test(rel)) srcFiles.set(`/${rel}`, text);
  else if (text.includes(COLUMN)) unscanned.push(rel);
}

const fmt = (s: Site) => `${s.file}:${s.line} ${s.kind} '${s.value}'`;

describe("markets.keeper_status: src values vs the migrations CHECK", () => {
  // In beforeAll, so a parse error is a named failure and the scan time shows in the test time.
  let schema: SchemaState;
  let scan: Scan;
  let check: Set<string>;
  beforeAll(() => {
    schema = parseKeeperStatusSchema(migrationFiles);
    scan = scanSources(srcFiles);
    check = schema.check ?? new Set<string>();
  });

  it("the migrations end with a keeper_status CHECK and a DEFAULT inside it", () => {
    expect(schema.check, "no markets_keeper_status_check after the last migration").not.toBeNull();
    expect(schema.dflt, "no keeper_status column DEFAULT").not.toBeNull();
    expect(check.has(schema.dflt!), `DEFAULT '${schema.dflt}' (${schema.dfltFrom}) outside CHECK (${schema.checkFrom})`).toBe(true);
  });

  it("scans every src file that names keeper_status, and finds the known writer", () => {
    expect(tracked.length).toBeGreaterThan(0);
    expect(unscanned, "tracked src files naming keeper_status this guard cannot parse").toEqual([]);
    const writes = scan.sites.filter((s) => s.kind === "write");
    expect(writes.some((s) => s.file === "src/db/insertMarketRow.ts")).toBe(true);
  });

  it("every write resolves to string literals (no wide string / any / NULL writer)", () => {
    expect(scan.unresolved.map((u) => `${u.file}:${u.line} ${u.why}`)).toEqual([]);
  });

  it("every value src writes, reads, types or embeds is inside the CHECK set", () => {
    const outside = scan.sites.filter((s) => !check.has(s.value)).map(fmt);
    expect(outside, `CHECK (${schema.checkFrom}) = ${[...check].join(",")}`).toEqual([]);
  });

  it("every CHECK value has a writer (src, column DEFAULT, or a migration-documented external writer)", () => {
    const allSql = migrationFiles.map((f) => f.sql).join("\n");
    for (const [v, ext] of Object.entries(EXTERNAL_WRITERS)) {
      expect(ext.anchor.test(allSql), `external writer '${v}' (${ext.who}) no longer stated in supabase/migrations`).toBe(true);
    }
    const written = new Set<string>([
      ...scan.sites.filter((s) => s.kind === "write").map((s) => s.value),
      ...(schema.dflt === null ? [] : [schema.dflt]),
      ...Object.keys(EXTERNAL_WRITERS),
    ]);
    expect([...check].filter((v) => !written.has(v)), "dead keeper_status values (in the CHECK, written by nothing)").toEqual([]);
  });
});

// ---------------------------------------------------------------------------------------------
// The guard catches what it claims to (synthetic inputs)
// ---------------------------------------------------------------------------------------------

describe("keeper_status guard self-checks", () => {
  const m = (name: string, sql: string) => ({ name, sql });

  it("migrations: last definition wins, comments ignored, DROP without re-add leaves none, DEFAULT tracked", () => {
    const base = m("1.sql", "ALTER TABLE markets ADD COLUMN keeper_status TEXT NOT NULL DEFAULT 'retired';");
    const c1 = m("2.sql", "ALTER TABLE markets ADD CONSTRAINT markets_keeper_status_check CHECK (keeper_status IN ('active','retired'));");
    const c2 = m(
      "3.sql",
      "-- CHECK (keeper_status IN ('ghost'))\nALTER TABLE markets DROP CONSTRAINT IF EXISTS markets_keeper_status_check;\n" +
        "ALTER TABLE markets ADD CONSTRAINT markets_keeper_status_check CHECK (keeper_status IN ('active', 'retired', 'pending'));",
    );
    const s = parseKeeperStatusSchema([base, c1, c2]);
    expect([...s.check!].sort()).toEqual(["active", "pending", "retired"]);
    expect(s.checkFrom).toBe("3.sql");
    expect(s.dflt).toBe("retired");
    expect(parseKeeperStatusSchema([base, c2, c1]).check).toEqual(new Set(["active", "retired"]));
    expect(parseKeeperStatusSchema([base, c2, m("4.sql", "ALTER TABLE markets DROP CONSTRAINT markets_keeper_status_check;")]).check).toBeNull();
    expect(parseKeeperStatusSchema([base, m("5.sql", "ALTER TABLE markets ALTER COLUMN keeper_status SET DEFAULT 'pending';")]).dflt).toBe("pending");
    expect(() => parseKeeperStatusSchema([m("6.sql", "ALTER TABLE markets ADD CHECK (keeper_status = ANY (ARRAY['a']));")])).toThrow(/unparsed/);
  });

  it("src: constants, imports, unions, spreads, assignments, reads and filter text all resolve", () => {
    const files = new Map<string, string>([
      ["/src/status.ts", `export const FROZEN = "frozen";\nexport type KeeperStatus = "active" | "paused";`],
      [
        "/src/w.ts",
        [
          `import { FROZEN, type KeeperStatus } from "./status.js";`,
          `declare const db: any;`,
          `export function a() { return db.from("markets").insert({ keeper_status: FROZEN }); }`,
          `export function b(s: "x1" | "x2") { return db.from("markets").update({ keeper_status: s }); }`,
          `export function c(row: { slab: string; keeper_status: "spread1" }) { return db.from("markets").upsert([{ ...row }]); }`,
          `export function d(r: { keeper_status: string }) { r.keeper_status = "assigned"; }`,
          `export function e(r: { keeper_status: string }) { return r.keeper_status === "readme"; }`,
          `export function f() { return db.from("markets").select("*").eq("keeper_status", "filtered").or("keeper_status.eq.texted"); }`,
          `export function g(k: KeeperStatus) { const keeper_status = k; return { keeper_status }; }`,
          `export function h(s: string) { return db.from("markets").insert({ keeper_status: s }); }`,
          `export function i() { return db.from("markets").insert({ keeper_status: null }); }`,
          `export function j(rows: { keeper_status: string }[]) { return db.from("markets").upsert(rows); }`,
          `export function k(rows: readonly { keeper_status: "batch1" }[]) { return db.from("markets").insert(rows); }`,
          `export function l() { return db.from("markets").select("*").match({ keeper_status: "matched" }); }`,
          `export function m(rows: { keeper_status: string }[]) { return db.from("markets").upsert(rows.slice(0, 500)); }`,
          `export function n(r: Partial<{ keeper_status: string }>, u: ({ keeper_status: "u1" } | { slab: string })[]) { db.from("markets").update(r); return db.from("markets").upsert(u); }`,
        ].join("\n"),
      ],
    ]);
    const { sites, unresolved } = scanSources(files);
    const by = (k: Kind) => sites.filter((s) => s.kind === k).map((s) => s.value).sort();
    expect(by("write")).toEqual(["active", "assigned", "batch1", "frozen", "paused", "spread1", "u1", "x1", "x2"]);
    expect(by("read")).toEqual(["filtered", "matched", "readme"]);
    expect(by("text")).toEqual(["texted"]);
    expect(by("typed")).toEqual(["active", "batch1", "paused", "spread1", "u1"]);
    expect(unresolved.map((u) => `${u.line} ${u.why}`)).toEqual(["10 write of type string", "11 write of type null", "12 write of type string", "15 write of type string", "16 write of type string"]);
    expect(sites.find((s) => s.value === "frozen")).toMatchObject({ file: "src/w.ts", line: 3 });
  });
});
