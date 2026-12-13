#!/usr/bin/env python3
"""Attribute every ERROR/WARN line in vitest suite logs to the test that printed it.

usage: attr.py out.json log1 [log2 ...]
Each log line is attributed to the most recent 'stdout | file > test' / 'stderr | file > test'
header. Lines are normalised to a 'shape': level + tag + message + error text (digits -> N,
hex/base58 ids -> ID) so the same line from different runs counts together.
"""
import json, re, sys
from collections import defaultdict

HDR = re.compile(r'^(stdout|stderr) \| (\S+)(?: > (.*))?$')
LOG = re.compile(r'^\[[^\]]+\] (ERROR|WARN) +\[([^\]]+)\] (.*)$')
OTHER = re.compile(r'(ERROR|WARN|Error:|Unhandled|unhandled)', re.I)


def norm_err(s):
    s = re.sub(r'/(var|tmp|private)[^"\s,]*', '<path>', s)
    s = re.sub(r'\b[1-9A-HJ-NP-Za-km-z]{32,44}\b', 'ID', s)
    s = re.sub(r'\d+', 'N', s)
    return s[:160]


def shape(level, tag, rest):
    msg, _, js = rest.partition(' {')
    err = ''
    if js:
        try:
            d = json.loads('{' + js)
            e = d.get('err', d.get('error', d.get('code', '')))
            if isinstance(e, dict):
                e = json.dumps(e, sort_keys=True)
            err = norm_err(str(e)) if e else ''
        except Exception:
            err = norm_err(js)
    return f'{level} [{tag}] {msg.strip()}' + (f' :: {err}' if err else '')


def main():
    out, logs = sys.argv[1], sys.argv[2:]
    res = {}
    for lg in logs:
        cur = None
        shapes = defaultdict(lambda: {'count': 0, 'tests': defaultdict(int)})
        unattributed = []
        files_line = None
        for line in open(lg, errors='replace'):
            line = line.rstrip('\n')
            m = HDR.match(line)
            if m:
                cur = (m.group(1), m.group(2), m.group(3) or '<module load / collect>')
                continue
            if re.match(r'^ +[✓×↓] ', line):
                cur = None
            if line.startswith(' Test Files'):
                files_line = line.strip()
            m = LOG.match(line)
            if m:
                sh = shape(*m.groups())
                shapes[sh]['count'] += 1
                key = f'{cur[1]} > {cur[2]}' if cur else '<no header>'
                shapes[sh]['tests'][key] += 1
                continue
            if not line.strip():
                cur = None if cur is None else cur  # blank lines end a block but keep attribution
                continue
            if OTHER.search(line) and not line.lstrip().startswith(('✓', '↓', '×')):
                unattributed.append((f'{cur[1]} > {cur[2]}' if cur else '<no header>', line[:200]))
        res[lg] = {'files': files_line,
                   'shapes': {k: {'count': v['count'], 'tests': dict(v['tests'])} for k, v in shapes.items()},
                   'other': unattributed}
    json.dump(res, open(out, 'w'), indent=1)
    allshapes = defaultdict(lambda: [0] * len(logs))
    for i, lg in enumerate(logs):
        for k, v in res[lg]['shapes'].items():
            allshapes[k][i] = v['count']
    for k in sorted(allshapes, key=lambda k: -sum(allshapes[k])):
        print(allshapes[k], k)
    for lg in logs:
        print(lg, res[lg]['files'], 'other-lines:', len(res[lg]['other']))


main()
