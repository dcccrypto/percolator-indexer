// Offline clock-step check of the real RpcLimiter. Two clocks: `mono` drives the timers (sleep), `wall` is what the
// limiter reads (Date.now). A machine sleep on macOS moves wall forward while mono-based timers may or may not advance;
// both variants are run. An NTP step moves only wall. Reports the min/median start gap (mono) around the step and the
// longest stall, for 1 caller (TradeIndexer today: sequential) and 4 concurrent callers.
const WT = "/Users/khubair/agent-work/wt/J-20261212-IDX-REPORT-RPCLIMITERFREEDEVNET";
const { RpcLimiter } = await import(WT + "/src/lib/rpcLimiter.ts");

type Ev = { at: number; fn: () => void };
function makeSim() {
  let mono = 0; let wall = 1_800_000_000_000;
  const q: Ev[] = [];
  const sleep = (ms: number) => new Promise<void>((r) => { q.push({ at: mono + Math.max(0, ms), fn: r }); });
  const flush = () => new Promise<void>((r) => setImmediate(r));
  return {
    now: () => wall, sleep, get mono() { return mono; },
    step(byWall: number, timersAdvance: boolean) { wall += byWall; if (timersAdvance) mono += byWall; },
    async run(until: number, onTick: (m: number) => void) {
      while (mono < until) {
        await flush(); await flush();
        onTick(mono);
        q.sort((a, b) => a.at - b.at);
        const next = q.length ? q[0].at : mono + 1;
        const tgt = Math.min(next, mono + 1);
        wall += tgt - mono; mono = tgt;
        while (q.length && q[0].at <= mono) q.shift()!.fn();
      }
    },
  };
}

async function scenario(name: string, interval: number, callers: number, stepAt: number, byWall: number, timersAdvance: boolean) {
  const sim = makeSim();
  const lim = new RpcLimiter({ minIntervalMs: interval, now: sim.now, sleep: sim.sleep });
  const starts: number[] = [];
  const SERVICE = 80; // ms per call
  let stop = false;
  for (let c = 0; c < callers; c++) (async () => { while (!stop) await lim.run(async () => { starts.push(sim.mono); await sim.sleep(SERVICE); }); })();
  let stepped = false;
  await sim.run(stepAt + 20_000 + (timersAdvance ? Math.max(0, byWall) : 0), (m) => { if (!stepped && m >= stepAt) { stepped = true; sim.step(byWall, timersAdvance); } });
  stop = true;
  const winStart = (timersAdvance ? stepAt + byWall : stepAt) - 2000;
  const s = starts.filter((t) => t >= winStart && t <= winStart + 12_000);
  const gaps = s.slice(1).map((t, i) => t - s[i]).sort((a, b) => a - b);
  const all = starts.slice(1).map((t, i) => t - starts[i]);
  const inOneSec = Math.max(...s.map((t) => s.filter((u) => u >= t && u < t + 1000).length));
  return { name, interval, callers, step: `${byWall > 0 ? "+" : ""}${byWall / 1000}s`, timersAdvance, minGap: gaps[0], medGap: gaps[Math.floor(gaps.length / 2)], maxStall: Math.max(...all), maxStartsIn1s: inOneSec, cap1s: Math.ceil(1000 / interval) };
}

const rows = [];
for (const callers of [1, 4]) {
  rows.push(await scenario("baseline", 125, callers, 5000, 0, false));
  rows.push(await scenario("sleep wake, timers paused", 125, callers, 5000, 60_000, false));
  rows.push(await scenario("sleep wake, timers advance", 125, callers, 5000, 60_000, true));
  rows.push(await scenario("NTP step back", 125, callers, 5000, -60_000, false));
}
console.table(rows);
