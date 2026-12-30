"""Tamper only with new temporary copies of a paid SQLite smoke fixture."""
import json, shutil, sqlite3, subprocess, sys, tempfile
from pathlib import Path

def check(source):
    with tempfile.TemporaryDirectory() as tmp:
        d=Path(tmp)/'copy'
        shutil.copytree(source,d)
        manifest=d/'manifest.json'
        m=json.loads(manifest.read_text())
        assert m['Engine']=='sqlite' and m['Pay'] and not m['Fault']
        m['Dir']=str(d)
        manifest.write_text(json.dumps(m))
        def verify():
            return subprocess.run(['bin/settlelab.exe','verify',str(d)],capture_output=True,text=True)
        if verify().returncode: raise RuntimeError('baseline failed')
        for sql,reason in [
            ('UPDATE accounts SET balance=balance+10 WHERE account_id=1000001','ledger mismatch'),
            ('UPDATE st_chunk SET done=0 WHERE k=0','incomplete chunks'),
            ('DELETE FROM payout_ledger WHERE account_id=1000001','count payout_ledger'),
            ('UPDATE st_publication SET active_run=0 WHERE season=1','no publication'),
            ('UPDATE st_result SET amount=amount+1 WHERE gid=1 AND run_id=1','rank mismatch')]:
            shutil.copyfile(source/'local.db',d/'local.db')
            conn=sqlite3.connect(d/'local.db')
            with conn:
                if conn.execute(sql).rowcount!=1: raise RuntimeError(sql)
            conn.close()
            r=verify()
            if not r.returncode or reason not in r.stderr: raise RuntimeError(r.stderr)
            print('detected:',reason)

if __name__=='__main__': check(Path(sys.argv[1]))
