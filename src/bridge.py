"""Local fallback only. One SQLite connection per Go database/sql connection."""
import json,sqlite3,sys
db=sqlite3.connect(sys.argv[1],timeout=4,isolation_level=None)
db.execute('pragma synchronous=FULL')
try:
    for line in sys.stdin:
        try:
            q,args=json.loads(line)
            cur=db.execute(q,args or [])
            reply=[cur.rowcount,cur.fetchall(),""]
        except sqlite3.Error as exc:
            reply=[0,[],str(exc)]
        print(json.dumps(reply,separators=(',',':')),flush=True)
finally:
    db.close()  # EOF on worker death rolls back any uncommitted writes
