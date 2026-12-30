"""Independent, deterministic input and ranking oracle. All numbers are synthetic."""
import sys,random,csv,pathlib,hashlib,json
path=pathlib.Path(sys.argv[1])
n,seed=map(int,sys.argv[2:4])
assert 0<=n<=1000000
r=random.Random(seed)
rows=[(i*2+1,10 if i%5==0 else r.randrange(20000),100 if i%5==0 else r.randrange(10000)) for i in range(n)]
for name,data in [('input',rows),('expected',[(g,k,100 if 10*k<=n else 10) for k,(g,_,_) in enumerate(sorted(rows,key=lambda x:(-x[1],x[2],x[0])),1)])]:
    with (path/(name+'.csv')).open('w',newline='') as f:
        csv.writer(f).writerows(sorted(data))
