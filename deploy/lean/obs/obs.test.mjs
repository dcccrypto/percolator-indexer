// node --test deploy/lean/obs/obs.test.mjs : runs obs.mjs in child processes against a local fake Sentry. No network, no dependencies.
import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const OBS = process.env.OBS_PATH || path.join(path.dirname(fileURLToPath(import.meta.url)), "obs.mjs");   // OBS_PATH: mutation runs
const KEY = "pubkey0123456789abcdef";   // the secret under test: must reach only the fake Sentry's auth header

async function withSentry(fn) {
  const got = [];
  const srv = http.createServer((req, res) => { let b = ""; req.on("data", (c) => (b += c)); req.on("end", () => { got.push({ url: req.url, auth: req.headers["x-sentry-auth"], body: b }); res.end("{}"); }); });
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  const port = srv.address().port;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "obs-"));
  const dsnFile = path.join(dir, "sentry-dsn");
  fs.writeFileSync(dsnFile, `http://${KEY}@127.0.0.1:${port}/42\n`, { mode: 0o400 });
  try { return await fn({ got, dsnFile, dir }); } finally { srv.close(); fs.rmSync(dir, { recursive: true, force: true }); }
}
const events = (got) => got.flatMap((g) => g.body.trim().split("\n").filter((l, i) => i === 2).map((l) => JSON.parse(l)));
function run(code, env, args = []) {
  return new Promise((resolve) => {
    const p = spawn(process.execPath, ["--import", OBS, ...args, "-e", code], { env: { PATH: process.env.PATH, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    let out = "", err = ""; p.stdout.on("data", (d) => (out += d)); p.stderr.on("data", (d) => (err += d));
    p.on("close", (rc) => resolve({ rc, out, err }));
  });
}
const base = (f, extra = {}) => ({ SENTRY_DSN_FILE: f, OBS_COMPONENT: "keeper", OBS_ENV: "devnet", OBS_RELEASE_SHA: "abc123", LEAN_ROLE: "relay", ...extra });

test("DSN comes from the file; it is not in the environment, argv, stdout or stderr", () => withSentry(async ({ got, dsnFile }) => {
  const r = await run("console.log(JSON.stringify(process.env)+process.argv.join(' ')); console.error('boom api_key=SUPERSECRETVALUE1234');", base(dsnFile));
  assert.equal(r.rc, 0);
  assert.ok(!r.out.includes(KEY) && !r.err.includes(KEY), "DSN key leaked to the process output");
  assert.ok(!r.out.includes("SENTRY_DSN\""), "no SENTRY_DSN variable");
  assert.ok(r.err.includes("boom api_key="), "the service's own console.error output is unchanged");
  assert.ok(got.length >= 2, "started marker and the error line were sent");
  assert.ok(got.every((g) => g.auth.includes(`sentry_key=${KEY}`) && g.url === "/api/42/envelope/"));
  assert.ok(got.every((g) => !g.body.includes(KEY)), "the key is not in any payload");
  const text = JSON.stringify(events(got));
  assert.ok(!text.includes("SUPERSECRETVALUE1234"), "api_key= value scrubbed");
  const ev = events(got).find((e) => e.level === "error");
  assert.equal(ev.tags.component, "keeper"); assert.equal(ev.tags.role, "relay"); assert.equal(ev.release, "percolator-keeper@abc123");
}));

test("a crash still crashes (exit code kept) and the fatal event is delivered before exit", () => withSentry(async ({ got, dsnFile }) => {
  const r = await run("setTimeout(()=>{throw new Error('fatal at bs58 ' + 'a'.repeat(5))},50)", base(dsnFile));
  assert.notEqual(r.rc, 0);
  assert.ok(events(got).some((e) => e.level === "fatal" && e.exception.values[0].value.startsWith("fatal at bs58")), "fatal event received");
}));

test("an unhandled rejection still crashes and is reported", () => withSentry(async ({ got, dsnFile }) => {
  const r = await run("Promise.reject(new Error('rej1'))", base(dsnFile));
  assert.notEqual(r.rc, 0);
  assert.ok(events(got).some((e) => JSON.stringify(e).includes("rej1")));
}));

test("ALARM lines are reported, ordinary logs are not", () => withSentry(async ({ got, dsnFile }) => {
  await run("console.log('all fine'); console.log('ALARM: stuck 12'); setTimeout(()=>{},100)", base(dsnFile));
  const t = events(got).map((e) => JSON.stringify(e)).join("\n");
  assert.ok(t.includes("ALARM: stuck")); assert.ok(!t.includes("all fine"));
}));

test("per-fingerprint throttle: 20 identical errors send 3 (plus the start marker)", () => withSentry(async ({ got, dsnFile }) => {
  await run("for (let i=0;i<20;i++) console.error('same error'); setTimeout(()=>{},200)", base(dsnFile));
  assert.equal(events(got).filter((e) => e.level === "error").length, 3);
}));

test("OBS_ENTRY_MATCH: a process whose entry does not match stays inert", () => withSentry(async ({ got, dsnFile }) => {
  const r = await run("console.error('x'); setTimeout(()=>{},100)", base(dsnFile, { OBS_ENTRY_MATCH: "lean-keeper" }));
  assert.equal(r.rc, 0); assert.equal(got.length, 0);
}));

test("no file, empty file, bad DSN, remote http DSN: inert, nothing printed about the content", () => withSentry(async ({ got, dir }) => {
  for (const [name, content] of [["empty", ""], ["bad", "not a dsn KEYLEAKCHECK"], ["remote-http", "http://k@example.com/1"]]) {
    const f = path.join(dir, name); fs.writeFileSync(f, content);
    const r = await run("console.error('e')", base(f));
    assert.equal(r.rc, 0); assert.ok(r.err.includes("obs: inert") && !r.err.includes("KEYLEAKCHECK") && !r.err.includes("example.com"), name);
  }
  const r = await run("console.error('e')", base(path.join(dir, "missing")));
  assert.equal(r.rc, 0); assert.ok(r.err.includes("obs: inert"));
  const n = await run("console.error('e')", { OBS_COMPONENT: "keeper" });
  assert.equal(n.rc, 0); assert.equal(n.err.trim(), "e");
  assert.equal(got.length, 0);
}));

test("an unreachable Sentry host never blocks or breaks the service", () => withSentry(async ({ dir }) => {
  const f = path.join(dir, "dead"); fs.writeFileSync(f, `http://${KEY}@127.0.0.1:9/1\n`);
  const t0 = Date.now(); const r = await run("console.error('e'); setTimeout(()=>process.exit(3),100)", base(f));
  assert.equal(r.rc, 3); assert.ok(Date.now() - t0 < 5000);
}));

test("OBS_START_MARKER=0: no started event, errors still reported", () => withSentry(async ({ got, dsnFile }) => {
  await run("console.error('after start'); setTimeout(()=>{},100)", base(dsnFile, { OBS_START_MARKER: "0" }));
  const t = events(got);
  assert.ok(!t.some((e) => e.level === "info"), "no started marker");
  assert.ok(t.some((e) => JSON.stringify(e).includes("after start")));
}));

test("the blocking sender at death gets the key on stdin, never in its argv", () => withSentry(async ({ got, dsnFile, dir }) => {
  const spy = path.join(dir, "spy.mjs");
  fs.writeFileSync(spy, "import cp from 'node:child_process'; import { syncBuiltinESMExports } from 'node:module'; const o = cp.spawnSync; cp.spawnSync = (...a) => { process.stdout.write('SPAWNARGS ' + JSON.stringify(a[1]) + '\\n'); return o(...a); }; syncBuiltinESMExports();\n");
  const r = await run("setTimeout(()=>{throw new Error('die')},50)", base(dsnFile), ["--import", spy]);
  const m = /SPAWNARGS (.*)/.exec(r.out);
  assert.ok(m, "the blocking sender ran (spy saw its argv)");   // live bindings: the spy's patch reaches obs.mjs through syncBuiltinESMExports
  assert.ok(!m[1].includes(KEY), "the key is not in the sender's argv");
  assert.ok(events(got).some((e) => e.level === "fatal"));
}));
