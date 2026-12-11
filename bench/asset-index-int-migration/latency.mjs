// Summarise load-writer.log / load-reader.log: every "<epoch>[|...]" result line followed by "Time: N ms".
// Prints statements, max, p50, p99, count >= 1 s, for the whole loop and for the migration window.
import { readFileSync } from "node:fs";
for (const dir of process.argv.slice(2)) {
  const t = Object.fromEntries(readFileSync(`${dir}/mig-times.txt`, "utf8").trim().split("\n").map((l) => l.split("=")).map(([k, v]) => [k, Number(v)]));
  for (const who of ["writer", "reader"]) {
    const lines = readFileSync(`${dir}/load-${who}.log`, "utf8").split("\n");
    const st = [];
    for (let i = 0; i + 1 < lines.length; i++) {
      const m = /^Time: ([\d.]+) ms/.exec(lines[i + 1]);
      if (m && /^\d+\.\d+/.test(lines[i])) st.push({ end: parseFloat(lines[i]), ms: parseFloat(m[1]) });
    }
    const errs = lines.filter((l) => /ERROR/.test(l)).length;
    const win = st.filter((s) => s.end >= t.mig_start && s.end - s.ms / 1000 <= t.mig_end);
    const sum = (a) => {
      const v = a.map((s) => s.ms).sort((x, y) => x - y);
      const q = (p) => (v.length ? v[Math.min(v.length - 1, Math.floor(p * v.length))].toFixed(1) : "-");
      return `n=${v.length} p50=${q(0.5)}ms p99=${q(0.99)}ms max=${v.length ? v[v.length - 1].toFixed(1) : "-"}ms >=1s=${v.filter((x) => x >= 1000).length}`;
    };
    console.log(`${dir} ${who}: all ${sum(st)} | migration window (${(t.mig_end - t.mig_start).toFixed(1)} s) ${sum(win)} | errors=${errs}`);
  }
}
