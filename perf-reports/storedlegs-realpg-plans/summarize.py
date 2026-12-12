#!/usr/bin/env python3
"""summarize.py <out/LABEL> -> markdown table per case x mode: p50/p95 exec ms, plan ms, buffers, scans, heap fetches."""
import re, sys, os, statistics as st

def pct(xs, p):
    xs = sorted(xs)
    if not xs: return float('nan')
    k = (len(xs) - 1) * p / 100
    f = int(k); c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)

def runs(path):
    txt = open(path).read()
    parts = re.split(r'^\s*== run.*$', txt, flags=re.M)[1:]
    out = []
    for p in parts:
        ex = re.search(r'Execution Time: ([\d.]+)', p)
        if not ex: continue
        pl = re.search(r'Planning Time: ([\d.]+)', p)
        buf = re.search(r'Buffers: shared ([^\n]*)', p)  # first = top node (cumulative)
        hit = int((re.search(r'hit=(\d+)', buf.group(1)) or [0, 0])[1]) if buf else 0
        rd = int((re.search(r'read=(\d+)', buf.group(1)) or [0, 0])[1]) if buf else 0
        scans = sorted(set(re.findall(r'((?:Parallel )?(?:Index Only Scan|Index Scan|Bitmap Index Scan|Seq Scan)(?: Backward)?(?: using \w+| on \w+))', p)))
        hf = sum(int(x) for x in re.findall(r'Heap Fetches: (\d+)', p))
        rem = sum(int(x) for x in re.findall(r'Rows Removed by Filter: (\d+)', p))
        generic = bool(re.search(r'(?:= |<> |> |ANY \()\$\d', p))
        sort = re.findall(r'Sort Method: ([^\n]+)', p)
        out.append(dict(ex=float(ex.group(1)), pl=float(pl.group(1)) if pl else 0.0, hit=hit, read=rd,
                        scans=scans, hf=hf, rem=rem, generic=generic, sort=sort))
    return out

def main(d):
    rows = []
    cases = sorted({f.split('-', 1)[1][:-4] for f in os.listdir(d) if f.endswith('.txt')})
    print(f"| read | mode | n | exec p50 ms | exec p95 ms | plan p50 ms | buffers hit/read (median) | scans (index used) | heap fetches (max) | rows removed by filter (max) | generic plan runs |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for c in cases:
        for mode in ('cold', 'warm'):
            f = os.path.join(d, f'{mode}-{c}.txt')
            if not os.path.exists(f): continue
            r = runs(f)
            if not r: print(f"| {c} | {mode} | 0 | ERROR see {f} |"); continue
            ex = [x['ex'] for x in r]
            scans = sorted({s for x in r for s in x['scans']})
            print(f"| {c} | {mode} | {len(r)} | {pct(ex,50):.3f} | {pct(ex,95):.3f} | {pct([x['pl'] for x in r],50):.3f} | "
                  f"{int(st.median([x['hit'] for x in r]))}/{int(st.median([x['read'] for x in r]))} | {'; '.join(scans)} | "
                  f"{max(x['hf'] for x in r)} | {max(x['rem'] for x in r)} | {sum(x['generic'] for x in r)}/{len(r)} |")

main(sys.argv[1])
