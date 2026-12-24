#!/usr/bin/env python3
"""python3 -I bench/data-path/replay-compare.py old.json new.json  (additive differences ignored: markAgeMs, indexed_at)"""
import json,sys
old=json.load(open(sys.argv[1])); new=json.load(open(sys.argv[2]))
def strip(o):
    if isinstance(o,dict): return {k:strip(v) for k,v in o.items() if k not in ('markAgeMs','indexedAt','indexed_at')}
    if isinstance(o,list): return [strip(x) for x in o]
    return o
bad=0
for a,b in zip(old,new):
    print('==',a['label'])
    for t in a['tables']:
        ta,tb=strip(a['tables'][t]),strip(b['tables'][t])
        ok=ta==tb; bad+=not ok
        print('  table %-13s %5d rows  %s'%(t,len(ta),'IDENTICAL' if ok else 'DIFF'))
        if not ok:
            for i,(x,y) in enumerate(zip(ta,tb)):
                if x!=y: print('   first diff at',i,str(x)[:300],'|',str(y)[:300]); break
    nd=0
    for p in a['answers']:
        x,y=strip(a['answers'][p]),strip(b['answers'][p])
        if x!=y:
            nd+=1
            if nd<=5: print('  ANSWER DIFF',p,str(x)[:240],'|',str(y)[:240])
    bad+=nd
    print('  API answers compared: %d, different: %d'%(len(a['answers']),nd))
sys.exit(1 if bad else 0)
