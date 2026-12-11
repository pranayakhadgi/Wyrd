import csv,statistics as s,collections,math,json
d=collections.defaultdict(list);meta={};to={}
for r in csv.DictReader(open('cp-runs.csv')):
    k=(r['shape'],int(r['n']),r['version'])
    if r['status']=='ok': d[k].append(float(r['ms'])); meta[k]=(int(r['V']),int(r['E']),int(r['depth']))
    else: to[k]=r['status']
def q(a,p):
    a=sorted(a);i=(len(a)-1)*p;lo=math.floor(i);hi=math.ceil(i);return a[lo]+(a[hi]-a[lo])*(i-lo)
out=[];
for k in sorted(set(d)|set(to),key=lambda k:(k[0],k[1],k[2])):
    a=d.get(k,[])
    if a: out.append(dict(shape=k[0],n=k[1],version=k[2],V=meta[k][0],E=meta[k][1],depth=meta[k][2],runs=len(a),median_ms=round(s.median(a),4),q1_ms=round(q(a,.25),4),q3_ms=round(q(a,.75),4),iqr_ms=round(q(a,.75)-q(a,.25),4),min_ms=round(min(a),4),max_ms=round(max(a),4),status='ok'))
    else: out.append(dict(shape=k[0],n=k[1],version=k[2],status=to[k]))
keys=['shape','n','version','V','E','depth','runs','median_ms','q1_ms','q3_ms','iqr_ms','min_ms','max_ms','status']
w=csv.DictWriter(open('cp-summary.csv','w'),keys);w.writeheader();[w.writerow(o) for o in out]
sl={}
for shape in('sqrt','wide'):
  for v in('615d92c','4721035','5b34497'):
    pts=[(o['V'],o['median_ms']) for o in out if o['shape']==shape and o['version']==v and o['status']=='ok']
    for lab,sel in(('all',pts),('V>=1000',[p for p in pts if p[0]>=1000]),('V>=10000',[p for p in pts if p[0]>=10000])):
      if len(sel)<2: continue
      x=[math.log10(p[0]) for p in sel];y=[math.log10(p[1]) for p in sel];mx=s.mean(x);my=s.mean(y)
      b=sum((a-mx)*(c-my) for a,c in zip(x,y))/sum((a-mx)**2 for a in x)
      sl[f'{shape}/{v}/{lab}']=round(b,3)
json.dump(sl,open('cp-slopes.json','w'),indent=1)
for o in out:print(o)
print(json.dumps(sl,indent=1))
