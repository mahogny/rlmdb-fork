# mb.py reps rounds only name=exe ...: interleaved, best of all rounds, ratio to the first
import subprocess,sys,os
reps,rounds,only=sys.argv[1:4]; ex=[a.split('=') for a in sys.argv[4:]]; best={}
for r in range(int(rounds)):
    for n,x in (ex if r%2==0 else ex[::-1]):
        out=subprocess.run([x,f'tmp-{os.getpid()}-{n}',reps]+([] if only=='all' else [only]),capture_output=True,text=True).stdout
        for l in out.splitlines():
            k,v=l.rsplit(' ',1); 
            try: best.setdefault(k,{}); best[k][n]=min(best[k].get(n,1e18),float(v))
            except ValueError: print(n,l)
print(f"{'':15}"+''.join(f'{n:>9}' for n,_ in ex)+'   ratio')
for k,v in best.items(): print(f'{k:15}'+''.join(f'{v[n]:9.1f}' for n,_ in ex)+'   '+' '.join(f'{v[n]/v[ex[0][0]]:.2f}' for n,_ in ex[1:]))
