import csv,json,matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt, numpy as np
plt.rcParams.update({'font.family':'serif','font.size':11,'axes.grid':True,'grid.alpha':.3})
import os; B=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','')
rows=list(csv.DictReader(open(B+'benchmarks/cp-summary.csv')));sl=json.load(open(B+'benchmarks/cp-slopes.json'))
sty={'615d92c':('#c0392b','o','615d92c (before: sort in Kahn loop)'),'4721035':('#2874a6','s','4721035 (sort moved out of loop)'),'5b34497':('#1e8449','^','5b34497 (current, zero-duration fix)')}
fig,ax=plt.subplots(1,2,figsize=(8.6,4.6),sharey=True)
titles={'sqrt':'Layered DAG, depth = ceil(sqrt(V)) (narrow layers)','wide':'Layered DAG, depth = 10 (wide layers)'}
for a,shape in zip(ax,('sqrt','wide')):
  for v,(c,m,l) in sty.items():
    r=[x for x in rows if x['shape']==shape and x['version']==v and x['status']=='ok']
    V=np.array([int(x['V']) for x in r]);med=np.array([float(x['median_ms']) for x in r])
    lo=med-np.array([float(x['min_ms']) for x in r]);hi=np.array([float(x['max_ms']) for x in r])-med
    a.errorbar(V,med,yerr=[lo,hi],color=c,marker=m,capsize=3,lw=1.4,label=f"{l}\nslope(V>=1000)={sl[f'{shape}/{v}/V>=1000']:.2f}")
  a.set_xscale('log');a.set_yscale('log');a.set_title(titles[shape],fontsize=10);a.set_xlabel('Graph size V (tasks, E/V~1.8-2.0)')
  a.legend(fontsize=8.5,loc='upper left')
ax[0].set_ylabel('Median time (ms), min-max bars')
#fig.suptitle('Critical-path analysis scaling (Node v22, 2 vCPU). No run hit the 60 s cap; 7 runs at V=100,000, 15 otherwise.',fontsize=9.5)
fig.tight_layout();fig.savefig(B+'charts/critical_path_scaling.png',dpi=180)
# workers
W=[json.loads(l) for f in('worker-node-ts','worker-go') for l in open(B+f'logs/{f}.jsonl')]
g={(w['lang'],w['name']):w for w in W}
fig,ax=plt.subplots(2,2,figsize=(9,7.4))
cols={'ts':'#d68910','go':'#2e86c1'}
def bars(a,names,labels,key,ylabel,title,log=False,err=None):
  x=np.arange(len(names));wd=.38
  for i,l in enumerate(('ts','go')):
    vals=[g[(l,n)][key] for n in names]
    if err: e=[[g[(l,n)][key]-g[(l,n)][err[0]] for n in names],[g[(l,n)][err[1]]-g[(l,n)][key] for n in names]]
    else: e=None
    a.bar(x+(i-.5)*wd,vals,wd,color=cols[l],label={'ts':'TypeScript (worker-node)','go':'Go (worker-go)'}[l],yerr=e,capsize=3)
  a.set_xticks(x);a.set_xticklabels(labels,fontsize=10);a.set_ylabel(ylabel);a.set_title(title,fontsize=10)
  if log:a.set_yscale('log')
  a.legend(fontsize=9.5,loc='lower left' if log and 'Throughput' in ylabel and 'hash' in title else 'best')
hn=['hash-r1000-seq','hash-r1000-c16','hash-r100000-seq','hash-r100000-c16'];hl=['1k\nseq.','1k\n16 conc.','100k\nseq.','100k\n16 conc.']
bars(ax[0,0],hn,hl,'lat_median_ms','Latency per call, median (ms)','hash (CPU-bound): latency',log=True)
# p95 markers
for i,l in enumerate(('ts','go')):
  ax[0,0].plot(np.arange(4)+(i-.5)*.38,[g[(l,n)]['lat_p95_ms'] for n in hn],'k_',ms=14,label='p95' if i==0 else None)
ax[0,0].legend(fontsize=9.5)
bars(ax[0,1],hn,hl,'thr_median_per_s','Throughput (calls/s)','hash (CPU-bound): throughput',log=True,err=('thr_min_per_s','thr_max_per_s'))
sn=['sleep-10ms-seq','sleep-10ms-c16','sleep-10ms-c256'];sl_=['seq.','16 conc.','256 conc.']
bars(ax[1,0],sn,sl_,'lat_median_ms','Latency per call, median (ms)','sleep 10 ms (I/O-bound): latency')
for i,l in enumerate(('ts','go')):
  ax[1,0].plot(np.arange(3)+(i-.5)*.38,[g[(l,n)]['lat_p95_ms'] for n in sn],'k_',ms=14)
ax[1,0].axhline(10,color='gray',ls='--',lw=.8)
bars(ax[1,1],sn,sl_,'thr_median_per_s','Throughput (calls/s)','sleep 10 ms (I/O-bound): throughput',log=True,err=('thr_min_per_s','thr_max_per_s'))
#fig.suptitle('In-process handler benchmark, same inputs (2 vCPU; black ticks = p95; bars = median; whiskers = min-max over 5 trials)',fontsize=9.5)
for a_ in (ax[0,1],ax[1,0],ax[1,1]):
  a_.get_legend().remove()
fig.tight_layout();fig.savefig(B+'charts/worker_hash_sleep.png',dpi=180)
