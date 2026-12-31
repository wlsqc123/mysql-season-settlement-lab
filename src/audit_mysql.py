"""Read-only cross-check of MySQL suite evidence, independent of the launcher."""
import sys,csv,hashlib,json
from pathlib import Path
from collections import Counter
def check(p):
    v=json.loads((p/'verdict.json').read_bytes())
    m=json.loads((p/'manifest.json').read_bytes())
    n,b,f=m['N'],m['B'],m['Fault']
    assert v['Engine']==m['Engine']=='mysql' and v['Replica'] and v['GTID'] and v['Status']=='PASS' and v['Rows']==n
    prefix = f"pause={m['PauseMS']}/" if m.get('PauseMS', 0) > 0 else ""
    h=hashlib.sha256(f"{prefix}{n}/{b}/{m['Path']}/{m['Seed']}/v1".encode())
    for name in ('input.csv','expected.csv','plan.csv'): h.update((p/name).read_bytes())
    assert h.hexdigest()==m['Fingerprint']
    a=(p/'primary-audit.tsv').read_bytes()
    assert a==(p/'replica-audit.tsv').read_bytes()
    t={k:vals for k,*vals in csv.reader(a.decode('utf-8-sig').splitlines(),delimiter='\t')}
    pub=bool(n and f not in ('F6','F7'))
    assert t['phase']==['PUBLISHED' if pub else ('EMPTY' if not n else 'REJECTED'),str(int(pub))]
    assert v['Published']==pub and v['Injected']==bool(f)
    total=10*n+90*(n//10)
    paid=n if pub and m['Pay'] else 0
    assert v['Paid']==paid
    def pair(key,*values): assert list(map(int,t[key]))==list(values), (key,t[key],values)
    pair('candidate',n,total)
    pair('result',*( (0,0) if m['Path']=='A' else (n,total+int(f=='F6')) ))
    pair('chunks',*( (0,0) if m['Path']=='A' else ((n+b-1)//b,n) ))
    pair('ledger',paid,total if paid else 0)
    pair('accounts',n if m['Pay'] else 0,total if paid else 0)
    pair('wrong_balance',0)
    ev=[json.loads(line) for line in (p/'events.jsonl').read_bytes().splitlines()]
    if f:
        assert sum(x.get('Phase')==f for x in ev)==1
        if f not in ('F6','F7'):
            r,=[x for x in ev if 'after_kill' in x]
            want={'F1':100,'F2':100,'F3':200,'F4':203,'F5':203}[f]
            if n==100000:
                assert f in ('F2','F3') and b in (100,1000)
                want=50000-(b if f=='F2' else 0)
                assert r['done_chunks']==want//b
            assert r['after_kill']==v['AtCrash']==want and r['active_run']==int(f=='F5') and v['Attempts']==2
            if f=='F5': assert v['Replay'] and any(x.get('Phase')=='REPLAYED' for x in ev)
            else: assert v['Skipped']==want and v['AddedAfter']==n-want
    writes=0
    if m['RPS']:
        with (p/'requests.csv').open() as fi,(p/'plan.csv').open() as plan:
            seq=csv.reader(plan)
            counts=Counter()
            for i,x in enumerate(csv.DictReader(fi)):
                assert next(seq)==[x['id'],x['gid'],x['write']] and int(x['id'])==i
                assert int(x['due_ns'])==i*10**9//m['RPS'] and x['status']=='OK'
                writes+=int(x['write'])
                counts[x['phase']]+=1
            assert sum(counts.values())==v['Load']['requests'] and not v['Load']['errors']
            if p.parent.name=='Matrix':
                assert counts['warm']==3000 and counts['base']>=3000 and counts['tail']>=1499 and counts['run']>0
    pair('activity',n,writes)
    return v['Paid']
if __name__=='__main__':
    if not __debug__: raise RuntimeError('Assertions required')
    d=Path(sys.argv[1])
    done=Counter()
    paid=0
    files = sorted(d.glob('*/*/replica-audit.tsv')) + sorted(d.glob('*/replica-audit.tsv'))
    if not files:
        raise SystemExit("No MySQL audit files found")
    for a in files:
        try: paid+=check(a.parent)
        except Exception:
            print('ERROR',a.parent)
            raise
        done[a.parent.parent.name]+=1
    print(dict(done),'paid',paid)
    if (d/'completed.txt').exists():
        counts=dict(Smoke=2,Boundary=7,Faults=18,Diagnose=1,Matrix=30)
        assert done=={s:counts[s] for s in (d/'completed.txt').read_text().strip().split(',')}
