/**
 * KPI views (supabase/migrations/20261214150000_kpi_views.sql) against a real Postgres with every migration applied.
 *
 * Seeds one small fixture (markets, fills, LP deposits) and asserts each view / function's numbers, which were worked out
 * by hand from the fixture below (not by running the SQL). The cluster runs in Asia/Tokyo so that a day or week bucket
 * taken in the session time zone instead of UTC changes a number (12-23 15:00Z is already 12-24 in Tokyo).
 *
 * Needs Postgres server binaries: KPI_PG_BIN, Homebrew postgresql@16, or Debian/Ubuntu /usr/lib/postgresql/<n>/bin (CI installs them).
 * Skips itself when none is found, except under CI where a missing Postgres fails the test instead.
 *
 * FIXTURE (network devnet unless noted; a fill's notional is size/1e6 * price; "nc" = non-creator)
 *   S1 creator C1, created 12-22 10:00Z   C1 self 500 | A 12-23 1000, B 12-23 1000, D 12-24 1000, A x7 on 12-26 100 each
 *                                          | B 2027-01-10 100 | A 12-25 fill with no price | liquidation marker for A (no size)
 *   S2 creator C1, created 12-23          C1 self x2 on 12-23, 1000 each
 *   S3 creator C2, created 11-03          A 12-20 200, C1 12-22 100 | C2 self 12-21 2000
 *   S4 creator C2, created 12-29          C2 self 12-29 2000 | A 12-30 09:00Z 2000
 *   S5 creator C3, indexer_excluded       A 12-24 1000 (must appear nowhere)
 *   S7 MAINNET creator C9, created 12-22  MT 12-23 1000
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";

const debianBins = (): string[] => {
  try {
    return fs.readdirSync("/usr/lib/postgresql").sort((x, y) => Number(y) - Number(x)).map((v) => `/usr/lib/postgresql/${v}/bin`);
  } catch {
    return [];
  }
};
const candidates = [process.env.KPI_PG_BIN, "/opt/homebrew/opt/postgresql@16/bin", ...debianBins()].filter((p): p is string => !!p);
const BIN = candidates.find((p) => fs.existsSync(path.join(p, "initdb"))) ?? "";
const HAVE_PG = BIN !== "";
const MIGRATIONS = path.join(__dirname, "..", "..", "supabase", "migrations");
const KPI_MIGRATION = "20261214150000_kpi_views.sql";

let data = "", sock = "", port = 0;
const run = (cmd: string, args: string[], input?: string) =>
  spawnSync(path.join(BIN, cmd), args, { input, encoding: "utf8", env: { ...process.env, LC_ALL: "C", LANG: "C" } });
const psql = (q: string) => {
  const r = run("psql", ["-X", "-q", "-At", "-h", sock, "-p", String(port), "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1"], q + ";\n");
  return { out: r.stdout ?? "", err: r.stderr ?? "", ok: r.status === 0 };
};
const must = (q: string) => { const r = psql(q); if (!r.ok) throw new Error(`${q.slice(0, 120)}: ${r.err}`); return r.out.trim(); };
/** Rows of a query as JSON objects (numeric columns come back as numbers, dates as 'YYYY-MM-DD'). */
const rows = (q: string): Array<Record<string, unknown>> =>
  JSON.parse(must(`SELECT coalesce(json_agg(t), '[]'::json) FROM (${q}) t`));

const AS_OF = "'2026-12-30 12:00:00Z'";
const lit = (v: string | number | null) => (v === null ? "NULL" : typeof v === "number" ? String(v) : `'${v}'`);

type Fill = [slab: string, trader: string, at: string, size: number | null, price: number | null, extra?: { liq?: boolean; net?: string }];
let sigN = 0;
const F = (slab: string, trader: string, at: string, units: number, price: number | null): Fill => [slab, trader, at, units * 1_000_000, price];
const FILLS: Fill[] = [
  F("S1", "C1", "2026-12-22 11:00:00Z", 50, 10),
  F("S1", "A", "2026-12-23 10:00:00Z", 100, 10),
  F("S1", "B", "2026-12-23 15:00:00Z", 100, 10),
  F("S1", "D", "2026-12-24 09:00:00Z", 100, 10),
  ...[8, 9, 10, 11, 12, 13, 14].map((h) => F("S1", "A", `2026-12-26 ${String(h).padStart(2, "0")}:00:00Z`, 10, 10)),
  F("S1", "B", "2027-01-10 10:00:00Z", 10, 10),
  ["S1", "A", "2026-12-25 10:00:00Z", null, null, { liq: true }], // liquidation marker: no size, never a fill
  F("S1", "A", "2026-12-25 11:00:00Z", 5, null), // a fill with no price: counts as a fill, adds 0 notional
  F("S2", "C1", "2026-12-23 12:00:00Z", 100, 10),
  F("S2", "C1", "2026-12-23 13:00:00Z", 100, 10),
  F("S3", "A", "2026-12-20 10:00:00Z", 10, 20),
  F("S3", "C2", "2026-12-21 10:00:00Z", 100, 20),
  F("S3", "C1", "2026-12-22 10:00:00Z", 5, 20),
  F("S4", "C2", "2026-12-29 12:00:00Z", 50, 40),
  F("S4", "A", "2026-12-30 09:00:00Z", 50, 40),
  F("S5", "A", "2026-12-24 10:00:00Z", 100, 10),
  ["S7", "MT", "2026-12-23 10:00:00Z", 100_000_000, 10, { net: "mainnet" }],
];
const MARKETS: Array<[slab: string, creator: string, at: string, net: string, excluded: boolean]> = [
  ["S1", "C1", "2026-12-22 10:00:00Z", "devnet", false],
  ["S2", "C1", "2026-12-23 10:00:00Z", "devnet", false],
  ["S3", "C2", "2026-11-03 10:00:00Z", "devnet", false],
  ["S4", "C2", "2026-12-29 10:00:00Z", "devnet", false],
  ["S5", "C3", "2026-12-22 10:00:00Z", "devnet", true],
  ["S7", "C9", "2026-12-22 10:00:00Z", "mainnet", false],
];
// (kind, wallet, block_time | null, created_at)
const LP: Array<[string, string, string | null, string]> = [
  ["deposit", "U1", "2026-12-22 10:00:00Z", "2026-12-22 10:00:05Z"],
  ["deposit", "U1", "2026-12-23 10:00:00Z", "2026-12-23 10:00:05Z"],
  ["deposit", "U2", "2026-12-24 10:00:00Z", "2026-12-24 10:00:05Z"],
  ["deposit", "U5", null, "2026-12-23 11:00:00Z"], // no block_time: falls back to created_at
  ["request_redeem", "U4", "2026-12-24 12:00:00Z", "2026-12-24 12:00:05Z"], // not a deposit
  ["deposit", "U3", "2026-12-29 10:00:00Z", "2026-12-29 10:00:05Z"],
  ["deposit", "U1", "2026-12-30 10:00:00Z", "2026-12-30 10:00:05Z"],
];

const seed = () => {
  must(MARKETS.map(([slab, creator, at, net, excl]) =>
    `INSERT INTO markets (slab_address, mint_address, deployer, network, indexer_excluded, created_at) VALUES ('${slab}', 'Mint', '${creator}', '${net}', ${excl}, '${at}')`).join(";\n"));
  must(FILLS.map(([slab, trader, at, size, price, extra]) => {
    const net = extra?.net ?? "devnet";
    const side = size === null ? "NULL" : "'long'";
    return `INSERT INTO trades (slab_address, trader, side, size, price, tx_signature, network, is_liquidation, created_at) VALUES ` +
      `('${slab}', '${trader}', ${side}, ${lit(size)}, ${lit(price)}, 'sig-${++sigN}', '${net}', ${extra?.liq ? "true" : "false"}, '${at}')`;
  }).join(";\n"));
  must(LP.map(([kind, wallet, bt, ca], i) =>
    `INSERT INTO lp_vault_events (signature, ix_index, network, kind, program_id, registry, user_wallet, collateral_atoms, slot, block_time, created_at) VALUES ` +
    `('lp-${i}', 0, 'devnet', '${kind}', 'Prog', 'Reg', '${wallet}', 1000000, ${100 + i}, ${lit(bt)}, '${ca}')`).join(";\n"));
};

describe.skipIf(!HAVE_PG && !process.env.CI)("KPI views (real Postgres, all migrations, fixture)", () => {
  beforeAll(async () => {
    if (!HAVE_PG) throw new Error("CI run without Postgres binaries (set KPI_PG_BIN)");
    data = fs.mkdtempSync(path.join(os.tmpdir(), "kpi-pg-"));
    sock = fs.mkdtempSync("/tmp/kpis-");
    port = await new Promise<number>((r) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => { const p = (s.address() as net.AddressInfo).port; s.close(() => r(p)); }); });
    const cluster = path.join(data, "pg");
    let r = run("initdb", ["-D", cluster, "-U", "postgres", "-A", "trust", "--wal-segsize=1"]);
    if (r.status !== 0) throw new Error(`initdb: ${r.stderr}`);
    r = run("pg_ctl", ["-D", cluster, "-w", "-l", path.join(data, "log"), "-o", `-p ${port} -k ${sock} -c listen_addresses='' -c fsync=off -c timezone=Asia/Tokyo`, "start"]);
    if (r.status !== 0) throw new Error(`pg_ctl: ${r.stderr}`);
    must(`CREATE ROLE anon NOLOGIN NOINHERIT; CREATE ROLE authenticated NOLOGIN NOINHERIT;
      CREATE ROLE service_role NOLOGIN NOINHERIT BYPASSRLS; CREATE PUBLICATION supabase_realtime`);
    const files = fs.readdirSync(MIGRATIONS).filter((f) => f.endsWith(".sql")).sort();
    expect(files).toContain(KPI_MIGRATION);
    const m = run("psql", ["-X", "-q", "-h", sock, "-p", String(port), "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
      ...files.flatMap((f) => ["-f", path.join(MIGRATIONS, f)])]);
    if (m.status !== 0) throw new Error(`migrations: ${m.stderr}`);
    seed();
  }, 180_000);

  afterAll(() => {
    if (data) run("pg_ctl", ["-D", path.join(data, "pg"), "-m", "immediate", "stop"]);
    for (const d of [data, sock]) if (d) fs.rmSync(d, { recursive: true, force: true });
  });

  it("kpi_fills keeps real fills only: no liquidation markers, no excluded markets, creator flag set", () => {
    const r = rows(`SELECT count(*)::int AS n, count(*) FILTER (WHERE is_creator_fill)::int AS creator_n,
      count(*) FILTER (WHERE slab_address = 'S5')::int AS excluded_n FROM kpi_fills WHERE network = 'devnet'`);
    // S1 13 (1 creator, A/B/D 3, A x7, B later, priceless), S2 2, S3 3, S4 2 = 20 fills; creator fills 1 + 2 + 1 + 1 = 5
    expect(r).toEqual([{ n: 20, creator_n: 5, excluded_n: 0 }]);
  });

  it("markets launched per week, raw and qualified (30-day window), with the still-open ones as pending", () => {
    const r = rows(`SELECT week::text AS week, markets_created, markets_launched, markets_pending
      FROM kpi_markets_launched_weekly(p_as_of => ${AS_OF}) WHERE network = 'devnet' ORDER BY week`);
    expect(r).toEqual([
      { week: "2026-11-02", markets_created: 1, markets_launched: 0, markets_pending: 0 }, // S3: first nc fill 47 days after creation
      { week: "2026-12-21", markets_created: 2, markets_launched: 1, markets_pending: 1 }, // S1 yes; S2 creator-only, window still open
      { week: "2026-12-28", markets_created: 1, markets_launched: 1, markets_pending: 0 }, // S4
    ]);
  });

  it("the launch window is a parameter: 60 days qualifies S3", () => {
    const r = rows(`SELECT week::text AS week, markets_launched FROM kpi_markets_launched_weekly('60 days', ${AS_OF}) WHERE network = 'devnet' ORDER BY week`);
    expect(r[0]).toEqual({ week: "2026-11-02", markets_launched: 1 });
  });

  it("weeks are grouped per network", () => {
    const r = rows(`SELECT week::text AS week, markets_created, markets_launched FROM kpi_markets_launched_weekly(p_as_of => ${AS_OF}) WHERE network = 'mainnet'`);
    expect(r).toEqual([{ week: "2026-12-21", markets_created: 1, markets_launched: 1 }]);
  });

  it("creators per week (S5's creator is excluded; C2 is new only in November)", () => {
    const r = rows(`SELECT week::text AS week, creators, new_creators FROM kpi_creators_weekly WHERE network = 'devnet' ORDER BY week`);
    expect(r).toEqual([
      { week: "2026-11-02", creators: 1, new_creators: 1 },
      { week: "2026-12-21", creators: 1, new_creators: 1 },
      { week: "2026-12-28", creators: 1, new_creators: 0 },
    ]);
  });

  it("traders per week: non-creator fills only, S5 ignored, new = first fill ever", () => {
    const r = rows(`SELECT week::text AS week, traders, new_traders FROM kpi_traders_weekly WHERE network = 'devnet' ORDER BY week`);
    expect(r).toEqual([
      { week: "2026-12-14", traders: 1, new_traders: 1 }, // A (S3 on 12-20)
      { week: "2026-12-21", traders: 4, new_traders: 3 }, // A, B, D, C1 ; new B, D, C1
      { week: "2026-12-28", traders: 1, new_traders: 0 }, // A on S4
      { week: "2027-01-04", traders: 1, new_traders: 0 }, // B again
    ]);
  });

  it("D7 return by first-fill week: matured cohorts only, a return is a fill on a later UTC day within 7 days", () => {
    const r = rows(`SELECT cohort_week::text AS cohort_week, cohort_traders, matured_traders, returned_traders, return_rate::float8 AS return_rate
      FROM kpi_trader_return(7, ${AS_OF}) WHERE network = 'devnet' ORDER BY cohort_week`);
    expect(r).toEqual([
      { cohort_week: "2026-12-14", cohort_traders: 1, matured_traders: 1, returned_traders: 1, return_rate: 1 }, // A came back 12-23
      { cohort_week: "2026-12-21", cohort_traders: 3, matured_traders: 1, returned_traders: 0, return_rate: 0 }, // only C1 (12-22) matured; B/D not yet
    ]);
  });

  it("D30 return at a later as-of: B's fill on 2027-01-10 counts, and at 12-30 no cohort has matured (rate NULL, not 0)", () => {
    const later = rows(`SELECT cohort_week::text AS cohort_week, cohort_traders, matured_traders, returned_traders, return_rate::float8 AS return_rate
      FROM kpi_trader_return(30, '2027-01-25 12:00:00Z') WHERE network = 'devnet' ORDER BY cohort_week`);
    expect(later).toEqual([
      { cohort_week: "2026-12-14", cohort_traders: 1, matured_traders: 1, returned_traders: 1, return_rate: 1 },
      { cohort_week: "2026-12-21", cohort_traders: 3, matured_traders: 3, returned_traders: 1, return_rate: 1 / 3 },
    ]);
    const now = rows(`SELECT matured_traders, return_rate FROM kpi_trader_return(30, ${AS_OF}) WHERE network = 'devnet'`);
    expect(now.length).toBeGreaterThan(0);
    expect(now.every((x) => x.matured_traders === 0 && x.return_rate === null)).toBe(true);
  });

  it("D7 / D30 convenience views exist with the function's columns (they evaluate at now(), so only the shape is checked)", () => {
    const cols = "network, cohort_week, cohort_traders, matured_traders, returned_traders, return_rate";
    expect(rows(`SELECT ${cols} FROM kpi_trader_return_d7 LIMIT 0`)).toEqual([]);
    expect(rows(`SELECT ${cols} FROM kpi_trader_return_d30 LIMIT 0`)).toEqual([]);
  });

  it("30-day notional per market, creator self-trades split out; fills after the as-of are ignored", () => {
    const r = rows(`SELECT slab_address, fills, traders, notional_usd::float8 AS notional_usd, creator_fills, creator_notional_usd::float8 AS creator_notional_usd
      FROM kpi_market_activity('30 days', ${AS_OF}) WHERE network = 'devnet' ORDER BY slab_address`);
    expect(r).toEqual([
      { slab_address: "S1", fills: 11, traders: 3, notional_usd: 3700, creator_fills: 1, creator_notional_usd: 500 }, // priceless fill counts as a fill (11), adds 0
      { slab_address: "S2", fills: 0, traders: 0, notional_usd: 0, creator_fills: 2, creator_notional_usd: 2000 },
      { slab_address: "S3", fills: 2, traders: 2, notional_usd: 300, creator_fills: 1, creator_notional_usd: 2000 },
      { slab_address: "S4", fills: 1, traders: 1, notional_usd: 2000, creator_fills: 1, creator_notional_usd: 2000 },
    ]);
  });

  it("the no-argument 30-day view has the function's columns (it evaluates at now(), so only the shape is checked)", () => {
    expect(rows(`SELECT network, slab_address, creator, fills, traders, notional_usd, creator_fills, creator_notional_usd FROM kpi_market_notional_30d LIMIT 0`)).toEqual([]);
  });

  it("active markets use the default thresholds (>=10 fills, >=3 traders, >=2500 notional): only S1", () => {
    const r = rows(`SELECT slab_address, fills, traders, notional_usd::float8 AS notional_usd FROM kpi_active_markets(p_as_of => ${AS_OF}) WHERE network = 'devnet'`);
    expect(r).toEqual([{ slab_address: "S1", fills: 11, traders: 3, notional_usd: 3700 }]);
  });

  it.each([
    ["fills 12", "p_min_fills => 12", []],
    ["fills 11 (inclusive)", "p_min_fills => 11", ["S1"]],
    ["traders 4", "p_min_traders => 4", []],
    ["notional 3700 (inclusive)", "p_min_notional => 3700", ["S1"]],
    ["notional 3700.01", "p_min_notional => 3700.01", []],
    ["all lowered to S3's own numbers", "p_min_fills => 2, p_min_traders => 2, p_min_notional => 300", ["S1", "S3"]],
  ])("active markets thresholds are parameters: %s", (_n, args, want) => {
    const r = rows(`SELECT slab_address FROM kpi_active_markets(${args}, p_as_of => ${AS_OF}) WHERE network = 'devnet' ORDER BY slab_address`);
    expect(r.map((x) => x.slab_address)).toEqual(want);
  });

  it("the active-market window is a parameter: over 7 days S1 has 10 fills and 2700 notional", () => {
    expect(rows(`SELECT slab_address FROM kpi_active_markets(p_min_fills => 11, p_window => '7 days', p_as_of => ${AS_OF}) WHERE network = 'devnet'`)).toEqual([]);
    const r = rows(`SELECT slab_address, fills, traders, notional_usd::float8 AS notional_usd
      FROM kpi_active_markets(p_window => '7 days', p_as_of => ${AS_OF}) WHERE network = 'devnet'`);
    expect(r).toEqual([{ slab_address: "S1", fills: 10, traders: 3, notional_usd: 2700 }]);
  });

  it("daily volume: notional excluding creator self-trades, plus the all-in figure and fill counts (UTC days)", () => {
    const r = rows(`SELECT day::text AS day, fills, notional_usd::float8 AS notional_usd, fills_incl_creator, notional_usd_incl_creator::float8 AS notional_usd_incl_creator
      FROM kpi_volume_daily WHERE network = 'devnet' ORDER BY day`);
    expect(r).toEqual([
      { day: "2026-12-20", fills: 1, notional_usd: 200, fills_incl_creator: 1, notional_usd_incl_creator: 200 },
      { day: "2026-12-21", fills: 0, notional_usd: 0, fills_incl_creator: 1, notional_usd_incl_creator: 2000 },
      { day: "2026-12-22", fills: 1, notional_usd: 100, fills_incl_creator: 2, notional_usd_incl_creator: 600 }, // S3 C1 100 + S1 creator self 500
      { day: "2026-12-23", fills: 2, notional_usd: 2000, fills_incl_creator: 4, notional_usd_incl_creator: 4000 },
      { day: "2026-12-24", fills: 1, notional_usd: 1000, fills_incl_creator: 1, notional_usd_incl_creator: 1000 },
      { day: "2026-12-25", fills: 1, notional_usd: 0, fills_incl_creator: 1, notional_usd_incl_creator: 0 }, // the priceless fill
      { day: "2026-12-26", fills: 7, notional_usd: 700, fills_incl_creator: 7, notional_usd_incl_creator: 700 },
      { day: "2026-12-29", fills: 0, notional_usd: 0, fills_incl_creator: 1, notional_usd_incl_creator: 2000 },
      { day: "2026-12-30", fills: 1, notional_usd: 2000, fills_incl_creator: 1, notional_usd_incl_creator: 2000 },
      { day: "2027-01-10", fills: 1, notional_usd: 100, fills_incl_creator: 1, notional_usd_incl_creator: 100 },
    ]);
  });

  it("rolling and cumulative volume on a dense daily series (7-day and 30-day windows)", () => {
    const pick = (days: number, day: string) =>
      rows(`SELECT notional_usd::float8 AS daily, rolling_notional_usd::float8 AS rolling, cumulative_notional_usd::float8 AS cumulative
        FROM kpi_volume_series(${days}) WHERE network = 'devnet' AND day = '${day}'`)[0];
    expect(pick(7, "2026-12-26")).toEqual({ daily: 700, rolling: 4000, cumulative: 4000 });
    expect(pick(7, "2026-12-27")).toEqual({ daily: 0, rolling: 3800, cumulative: 4000 }); // no fills that day; 12-20 left the window
    expect(pick(7, "2026-12-30")).toEqual({ daily: 2000, rolling: 3700, cumulative: 6000 });
    expect(pick(30, "2026-12-30")).toEqual({ daily: 2000, rolling: 6000, cumulative: 6000 });
    expect(pick(30, "2027-01-10")).toEqual({ daily: 100, rolling: 6100, cumulative: 6100 });
    // 2026-12-20 .. 2027-01-10 inclusive: one row per day
    expect(rows(`SELECT count(*)::int AS n FROM kpi_volume_series(30) WHERE network = 'devnet'`)).toEqual([{ n: 22 }]);
  });

  it("LP depositors per week: deposits only, block_time falls back to created_at, new = first deposit ever", () => {
    const r = rows(`SELECT week::text AS week, depositors, new_depositors, deposits FROM kpi_lp_depositors_weekly WHERE network = 'devnet' ORDER BY week`);
    expect(r).toEqual([
      { week: "2026-12-21", depositors: 3, new_depositors: 3, deposits: 4 }, // U1 x2, U2, U5
      { week: "2026-12-28", depositors: 2, new_depositors: 1, deposits: 2 }, // U3, U1 again
    ]);
  });

  it("only service_role can read the KPI objects", () => {
    const priv = (role: string) => must(`SELECT has_table_privilege('${role}', 'kpi_fills', 'SELECT')||','||has_table_privilege('${role}', 'kpi_volume_daily', 'SELECT')||','||
      has_function_privilege('${role}', 'kpi_active_markets(integer,integer,numeric,interval,timestamptz)', 'EXECUTE')`);
    expect(priv("service_role")).toBe("true,true,true");
    expect(priv("anon")).toBe("false,false,false");
    expect(priv("authenticated")).toBe("false,false,false");
    // end to end under the real roles: security_invoker views still read the base tables for service_role, anon is refused
    expect(psql(`SET ROLE service_role; SELECT count(*) FROM kpi_fills; SELECT count(*) FROM kpi_volume_series(30); SELECT count(*) FROM kpi_lp_depositors_weekly`).ok).toBe(true);
    expect(psql(`SET ROLE anon; SELECT count(*) FROM kpi_fills`).ok).toBe(false);
    expect(psql(`SET ROLE anon; SELECT count(*) FROM kpi_active_markets()`).ok).toBe(false);
  });
});
