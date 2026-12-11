// Custom vitest 4 reporter: per test file, write collect (import) vs test time and states.
// Output path: env SDKIMP_OUT (JSON).
import fs from 'node:fs';

export default class CollectReporter {
  onInit(ctx) { this.ctx = ctx; this.t0 = performance.now(); }
  onTestRunEnd(testModules) {
    const files = [];
    for (const m of testModules) {
      const d = m.diagnostic();
      let pass = 0, fail = 0, skip = 0, testSum = 0;
      for (const t of m.children.allTests()) {
        const r = t.result();
        if (r.state === 'passed') pass++; else if (r.state === 'failed') fail++; else skip++;
        testSum += t.diagnostic()?.duration ?? 0;
      }
      const imports = Object.entries(d.importDurations || {}).filter(([k]) => /@percolatorct|@solana\/web3|@sentry\/node/.test(k))
        .map(([k, v]) => ({ k, self: v.selfTime, total: v.totalTime, external: v.external }));
      files.push({
        file: m.moduleId.replace(/^.*?\/tests\//, 'tests/'),
        state: m.state(),
        env: d.environmentSetupDuration, prepare: d.prepareDuration,
        collect: d.collectDuration, setup: d.setupDuration, duration: d.duration,
        testSum, pass, fail, skip, imports,
      });
    }
    const out = process.env.SDKIMP_OUT;
    if (out) fs.writeFileSync(out, JSON.stringify({ wallMs: performance.now() - this.t0, files }, null, 1));
  }
}
