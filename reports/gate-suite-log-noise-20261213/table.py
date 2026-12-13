#!/usr/bin/env python3
"""Render the markdown table: shape | counts per run | emitting tests (file:line) | expected?"""
import json, re, subprocess, sys

REPO = '/Users/khubair/agent-work/wt/J-20261213-IDX-REPORT-GATESUITESTMTTIMEOUTNOISE'
gate = json.load(open('/tmp/gsn/gate5.json'))
local = json.load(open(sys.argv[1])) if len(sys.argv) > 1 else {}
runs = list(gate.items()) + list(local.items())

# (substring of shape, verdict, why). First match wins.
CLASS = [
    ("reading 'status'", 'NO (U1)', 'mock `recordV22LogEvents: vi.fn()` returns undefined; src reads `.status` and the catch logs it'),
    ('event-stream stale', 'yes', 'HUNG-RPC fake-timer silence test'),
    ('socket closed; reconnecting', 'yes', 'HUNG-RPC reconnect test'),
    ('reconnect failed', 'yes', 'injected `socket refused`'),
    ('Webhook items rejected', 'yes', 'shape-drift poison items, asserts 200 + rest processed'),
    ('invalid transaction format', 'yes', 'shape-drift poison key, asserts 400'),
    ('does not tile a known VERSION', 'yes', 'unknown-length account fixtures, asserts skipped'),
    ('SKIPPED account with an unknown layout', 'yes', 'unknown VERSION / bad magic / short fixtures, asserts null/0'),
    ('slab not in known set', 'yes', 'unknown-slab fixture, asserts no row'),
    ('no slab-resolved price', 'yes', 'price fallback returns null/throws by design'),
    ('slab price fallback failed', 'yes', 'injected `rpc down`'),
    ('v2.2 events UNKNOWN', 'partly (U4)', '1 test asserts truncated logs; 5 poll fixtures simply carry no v2.2 logs on a v2.2 market (first-per-file, relog-throttled)'),
    ('skipped_signatures table write failed', 'yes', 'test sets SKIPPED_SIGNATURES_FILE and asserts the file fallback'),
    ('SKIPPED unreadable transaction', 'yes', 'injected unreadable tx (version 2 / non-Error throw)'),
    ('LP-vault cursor advanced past skipped', 'yes', 'X-1 unreadable-tx tests'),
    ('v22_events write FAILED', 'yes', 'injected (connection reset / blip / 57014) via fake upsert; asserts 500 / hold'),
    ('v22_events table is missing', 'yes', 'injected 42P01, asserts counted drop'),
    ('fill write failed; holding the cursor', 'yes', 'H1 persistent write failure, asserts hold'),
    ('v22 log event write failed; holding', 'yes', 'asserts cursor held'),
    ('poison row', 'yes', 'H1 asserts skip after MAX holds'),
    ('Webhook processing error', 'yes', 'asserts 500 for retry'),
    ('matcher context read failed', 'yes', 'injected transient RPC error, asserts hold/500'),
    ('stored-leg lookup failed; falling back :: SUPABASE', 'NO (U2)', 'getSupabase not stubbed in webhook.v22-log-events; prefetch falls back to per-tx path'),
    ('select is not a function', 'NO (U2)', 'fake supabase in v22-events-write-failure lacks .select; prefetch falls back'),
    ('trade_indexer_cursor unavailable', 'NO (U3)', 'getSupabase not stubbed in matcher-fill-poll; in-memory cursor fallback'),
    ('HELIUS_WEBHOOK_SECRET', 'NO (U5)', 'module-load warn when a test imports routes/webhook without the env; 1 per importing file'),
    ('insertTradeRows failed', 'yes', 'injected `db down`'),
    ('handler failed', 'yes', 'injected `db down` / `parser exploded`'),
    ('lot_exp unreadable', 'yes', 'cold lot cache tests, asserts no row + retry'),
    ('BatchTradeCpi without a decodable', 'yes', 'F1 fixture without matcher ix'),
    ('without innerInstructions', 'yes', 'E1 fixture without inner ixs'),
    ('Unrecognised TRADECPI_UNVERIFIED_SIZE', 'yes', 'asserts bogus -> request'),
    ('liquidation parse failed', 'yes', 'injected `bad ix`'),
    ('recordSkippedSignatures failed', 'yes', 'injected `sink down`'),
    ('eventBus emit failed', 'yes', 'injected `listener blew up`'),
    ('v22 event decode failed — fills still indexed :: Error', 'yes', 'injected `v22 table missing`'),
    ('v22 log-event recording failed', 'yes', 'injected `boom`'),
    ('v22 log events skipped for a transaction (trades unaffected) :: Error', 'yes', 'injected `adapter bug`'),
    ('Invalid signature format', 'yes', 'malformed-signature test'),
    ('liquidation marker write failed', 'yes', 'injected `boom`'),
]


def classify(k):
    for sub, v, why in CLASS:
        if sub in k:
            return v, why
    return '??', ''


def first_line(f, test):
    """file:line of the it()/test() whose title is the last ' > ' segment."""
    title = test.split(' > ')[-1]
    if title.startswith('<'):
        return f
    try:
        out = subprocess.run(['grep', '-nF', title[:60], f], cwd=REPO, capture_output=True, text=True).stdout
        ln = out.split(':', 1)[0] if out else '?'
    except Exception:
        ln = '?'
    return f'{f}:{ln}'


keys = set()
for _, v in runs:
    keys |= set(v['shapes'])
rows = []
for k in keys:
    counts = [v['shapes'].get(k, {}).get('count', 0) for _, v in runs]
    tests = {}
    for _, v in runs:
        for t, c in v['shapes'].get(k, {}).get('tests', {}).items():
            tests[t] = max(tests.get(t, 0), c)
    files = {}
    for t in tests:
        f, _, rest = t.partition(' > ')
        files.setdefault(f, []).append(rest)
    where = '; '.join(f'{first_line(f, ts[0])} ({len(ts)} test{"s" if len(ts) > 1 else ""})' for f, ts in sorted(files.items()))
    v, why = classify(k)
    rows.append((-sum(counts), k, counts, where, v, why))
rows.sort()
hdr = ' / '.join(n.split('/')[-2][19:24] if 'gate' in n else n.split('/')[-1][:10] for n, _ in runs)
print(f'| # | log line (normalised) | count per run ({hdr}) | emitting test (file:line of first test) | expected | why |')
print('|---|---|---|---|---|---|')
for i, (_, k, c, w, v, why) in enumerate(rows, 1):
    k = k.replace('|', '\\|')[:150]
    print(f'| {i} | `{k}` | {"/".join(map(str, c))} | {w} | {v} | {why} |')
tot = [sum(v['shapes'][k]['count'] for k in v['shapes']) for _, v in runs]
print(f'\nTotal ERROR+WARN lines per run: {"/".join(map(str, tot))}; distinct shapes: {len(rows)}')
