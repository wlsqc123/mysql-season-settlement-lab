"""Reuse only audited, matching trials. Never modify the prior run."""
from pathlib import Path
import json, shutil, sys
from audit_mysql import check

def collect(dst, dry=False):
    if not __debug__: raise RuntimeError('Assertions required')
    used={}
    for suite in sorted(Path('evidence').glob('mysql-suite-*'),reverse=True):
        if (suite/'Matrix').resolve()==dst.resolve(): continue
        for batch in ('A','B','C10','C100','C1000','C10000'):
            for i in range(1,6):
                label=f'{batch}-{i}'
                p=suite/'Matrix'/label
                if label in used or not (p/'replica-audit.tsv').exists(): continue
                try:
                    m=json.loads((p/'manifest.json').read_bytes())
                    b=1 if batch=='A' else 100000 if batch=='B' else int(batch[1:])
                    expected=dict(Path=batch[0],B=b,N=100000,Seed=20261230,RPS=50,Workers=12,Warm=60,Base=60,Tail=30,PauseMS=0,Observe=False,Fault='',Pay=False,Engine='mysql')
                    assert all(m.get(k)==v for k,v in expected.items())
                    assert (p/'mysql.tsv').read_bytes().startswith(b'8.4.13\t1\t1\tREPEATABLE-READ\t134217728')
                    check(p)
                except (AssertionError,ValueError,KeyError,OSError) as e:
                    print('Not reusable',p,e)
                    continue
                used[label]=m['Dir']
                if not dry: shutil.copytree(p,dst/label)
    print('Reused',len(used),'remaining',30-len(used),sorted(used))
    if not dry: (dst/'reused.json').write_text(json.dumps(used,indent=2))

if __name__=='__main__': collect(Path(sys.argv[1]),'--dry' in sys.argv)
