"""Recompute percentiles from scheduled arrival, and audit local DBs read-only."""
import csv, json, math, sqlite3, sys
from collections import Counter, defaultdict
from pathlib import Path

def audit(p,m):
    n=m['N']
    d=sqlite3.connect((p/'local.db').resolve().as_uri()+'?mode=ro',uri=True)
    try:
        rows=list(d.execute('SELECT gid,score,reached FROM st_input'))
        assert len(rows)==n
        rows.sort(key=lambda x:(-x[1],x[2],x[0]))
        gold={g:(i,100 if i<=n//10 else 10) for i,(g,_,_) in enumerate(rows,1)}
        table='st_candidate' if m['Path']=='A' else 'st_result'
        data={g:(r,a) for g,r,a in d.execute('SELECT gid,rnk,amount FROM '+table+' WHERE run_id=1')}
        reject=m['Fault']=='F6'
        if reject:
            rank,amt=gold[1]
            gold[1]=(rank,amt+1)
        assert data==gold, 'unexpected result set'
        assert d.execute('SELECT active_run FROM st_publication WHERE season=1').fetchone()==(int(n>0 and not reject),)
        if table=='st_result':
            b=m['B']
            assert list(d.execute('SELECT k,lo,hi,done FROM st_chunk ORDER BY k'))==[(j//b,j+1,min(j+b,n),min(b,n-j)) for j in range(0,n,b)]
        paid=m['Pay'] and not reject
        ledger=sorted(('S:1:G:%d:R:1'%g,g+1000000,a) for g,(_,a) in gold.items()) if paid else []
        for t in ('payout_ledger','payout_requests','st_claim'):
            assert sorted(d.execute('SELECT * FROM '+t))==ledger,t
        balances=sorted((g+1000000,1000+(a if paid else 0)) for g,(_,a) in gold.items()) if m['Pay'] else []
        assert sorted(d.execute('SELECT * FROM accounts'))==balances,'balance'
        return len(data),len(ledger),d.execute('SELECT coalesce(sum(counter),0) FROM st_activity').fetchone()[0]
    finally:
        d.close()

def report(root):
    if not __debug__: raise RuntimeError('enable assertions')
    files=sorted(root.rglob('manifest.json'))
    if not files: raise ValueError('No manifests')
    errors=[]
    with (root/'summary.csv').open('w',newline='') as f,(root/'latency.csv').open('w',newline='') as l:
        out=csv.writer(f)
        lat=csv.writer(l)
        out.writerow('trial engine status path n batch fault persisted added paid replay published terminal_ms recovery_ms requests errors audit_rows audit_paid counter_minus_ok_writes'.split())
        lat.writerow('trial phase operation ok errors p50_ms p95_ms p99_ms statuses'.split())
        for file in files:
            p=file.parent
            trial=p.relative_to(root).as_posix()
            try:
                m=json.loads(file.read_text())
                v=json.loads((p/'verdict.json').read_text())
                ok=bad=writes=0
                groups=defaultdict(list)
                if m['RPS'] and m['N']:
                    load=v['Load'] or json.loads((p/'traffic.json').read_text())
                    with (p/'requests.csv').open() as src:
                        for i,r in enumerate(csv.DictReader(src)):
                            assert int(r['id'])==i and int(r['due_ns'])==i*10**9//m['RPS']
                            groups[r['phase'],int(r['write'])].append(r)
                    for (phase,w),rs in sorted(groups.items()):
                        ts=sorted(int(r['end_ns'])-int(r['due_ns']) for r in rs if r['status']=='OK')
                        k=len(ts)
                        ok+=k
                        bad+=len(rs)-k
                        writes+=w*k
                        pct=[round(ts[math.ceil(q*k/100)-1]/1e6,4) if k else '' for q in (50,95,99)]
                        lat.writerow([trial,phase,('read','write')[w],k,len(rs)-k,*pct,dict(Counter(r['status'] for r in rs))])
                        if k: assert abs(pct[1]-load[f'{phase}_{w}_p95_ms'])<0.0001
                    assert (ok+bad,bad)==(load['requests'],load['errors'])
                check=['','','']
                if m['Engine']=='sqlite':
                    a,b,c=audit(p,m)
                    check=[a,b,c-writes]
                    if not bad: assert c==writes
                out.writerow([trial,m['Engine'],v['Status'],m['Path'],m['N'],m['B'],m['Fault'],v['AtCrash'],v['AddedAfter'],v['Paid'],v['Replay'],v['Published'],v['PublishMS'],v['RecoveryMS'],ok+bad,bad,*check])
            except Exception as e:
                errors.append((trial,repr(e)))
    print(len(files),'trials, audit exceptions:',errors)
    if errors: raise SystemExit(1)

if __name__=='__main__': report(Path(sys.argv[1]))
