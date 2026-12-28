"""Real number of drops per run: the counter restarts with every discovery pass, and only the 1st and every 100th drop is logged.
Usage: drops.py <out dir>. Prints per run the last logged counter of each pass, and what never arrived."""
import glob,os,re,sys
rows=[]
for f in glob.glob(sys.argv[1]+'/*-*-*.log'):
    b,p,r=os.path.basename(f)[:-4].split('-'); passes=[]
    for line in open(f,encoding='utf-8',errors='replace'):
        m=re.search(r'time="[^"]*T(\S+)Z".*total drops: (\d+)',line)
        if not m: continue
        t,n=m[1],int(m[2])
        if not passes or n<=passes[-1][2]: passes.append([t,t,n])
        else: passes[-1][1:]=[t,n]
    o=open(f[:-4]+'.txt',encoding='utf-8').read()
    m=re.search(r'missing (\d+), in ([\d.]+) s',o)
    if not m: continue
    rows.append((int(p),b,int(r),passes,int(m[1]),float(m[2])))
for p,b,r,ps,miss,sec in sorted(rows,key=lambda x:(x[0],x[2],x[1])):
    print(f"CPU={p} run {r} {b:4} drops at least {sum(x[2] for x in ps):6}  passes {[(x[0],x[2]) for x in ps]}  never arrived {miss}, last new object after {sec} s")
