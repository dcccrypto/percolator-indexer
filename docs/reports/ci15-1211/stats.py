import json, glob, statistics, collections
from datetime import datetime
def t(s): return datetime.fromisoformat(s.replace('Z', '+00:00'))
def pct(v, p):
    v = sorted(v); k = (len(v)-1)*p; f = int(k); c = min(f+1, len(v)-1)
    return v[f] + (v[c]-v[f])*(k-f)
jobs = collections.defaultdict(list); steps = collections.defaultdict(list); concl = collections.Counter()
fails = []
for f in sorted(glob.glob('data/job_*.json')):
    d = json.load(open(f))
    for j in d['jobs']:
        concl[(j['name'], j['conclusion'])] += 1
        if j.get('startedAt') and j.get('completedAt') and not j['startedAt'].startswith('0001'):
            jobs[j['name']].append((t(j['completedAt'])-t(j['startedAt'])).total_seconds())
        for s in j.get('steps', []):
            if s.get('startedAt') and s.get('completedAt') and not s['startedAt'].startswith('0001'):
                steps[(j['name'], s['name'])].append((t(s['completedAt'])-t(s['startedAt'])).total_seconds())
            if s['conclusion'] in ('failure', 'cancelled'):
                fails.append((d['databaseId'], j['name'], s['name'], s['conclusion'], j['databaseId']))
print('job conclusions', dict(concl))
for k, v in jobs.items():
    print(f'JOB {k}: n={len(v)} median={statistics.median(v):.0f}s p95={pct(v,.95):.0f}s max={max(v):.0f}s')
for k, v in steps.items():
    print(f'STEP {k[0]} / {k[1]}: n={len(v)} median={statistics.median(v):.0f}s p95={pct(v,.95):.0f}s max={max(v):.0f}s')
print('FAILED STEPS', fails)
