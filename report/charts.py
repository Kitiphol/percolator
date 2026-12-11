import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt, re
plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False, "font.family": "DejaVu Sans"})
C1, C2, G = "#2f6db5", "#d9822b", "#888"
def table(path):
    rows=[l for l in open(path) if l.startswith("|") and not l.startswith("|---")]
    return [[c.strip() for c in r.strip().strip("|").split("|")] for r in rows[1:]]
# E3
t=[l.strip().split(",") for l in open("results/e3_timeline.csv") if l.strip()]
x=[float(a) for a,b in t]; y=[int(b) for a,b in t]
f,ax=plt.subplots(figsize=(6.6,2.4)); ax.plot(x,y,color=C1,lw=1.4)
for a,b,lab in [(8,14,"shard A: leader killed\n(restarted at 14 s)"),(20.5,26.1,"shard B: 2 of 3 nodes down\n(no quorum)")]:
    ax.axvspan(a,b,color=G,alpha=.12); ax.text((a+b)/2,max(y)*1.02,lab,ha="center",va="bottom",fontsize=7.5,color="#444")
ax.set_xlabel("time (s)"); ax.set_ylabel("committed txn/s"); ax.set_ylim(0,max(y)*1.35); ax.set_xlim(0,34)
f.tight_layout(); f.savefig("report/e3.png",dpi=200)
# E5
r=table("results/e5_contention.md"); k=[int(a[0]) for a in r]
f,ax=plt.subplots(figsize=(3.2,2.4)); ax.plot(k,[float(a[2]) for a in r],"o-",color=C1); ax.set_xscale("log")
ax.set_xlabel("number of hot keys"); ax.set_ylabel("committed txn/s",color=C1)
ax2=ax.twinx(); ax2.plot(k,[float(a[3]) for a in r],"s--",color=C2); ax2.set_ylabel("aborted %",color=C2); ax2.set_ylim(0,100); ax2.spines["top"].set_visible(False)
f.tight_layout(); f.savefig("report/e5.png",dpi=200)
# E6
s=table("results/e6_latency_sequential.md"); p=table("results/e6_latency.md")
n=[int(a[0]) for a in p]
f,ax=plt.subplots(figsize=(3.2,2.4))
ax.plot(n,[float(a[7]) for a in s],"o-",color=C2,label="secondaries one at a time")
ax.plot(n,[float(a[7]) for a in p],"o-",color=C1,label="secondaries in parallel")
ax.set_xlabel("keys written per transaction"); ax.set_ylabel("commit latency p50 (ms)"); ax.legend(frameon=False,fontsize=7.5)
f.tight_layout(); f.savefig("report/e6.png",dpi=200)
print("ok")
# E9
r=table("results/e9_isolation.md")
ks=sorted({int(a[0]) for a in r}); import numpy as np
si=[float(a[2]) for a in r if a[1]=="SI"]; se=[float(a[2]) for a in r if a[1]=="serializable"]
x=np.arange(len(ks)); f,ax=plt.subplots(figsize=(3.2,2.4))
ax.bar(x-.2,si,.38,color=C1,label="snapshot isolation"); ax.bar(x+.2,se,.38,color=C2,label="serializable")
ax.set_xticks(x,[str(k) for k in ks]); ax.set_xlabel("number of keys"); ax.set_ylabel("committed txn/s"); ax.set_ylim(0,max(si)*1.35); ax.legend(frameon=False,fontsize=7.5,loc="upper left",ncol=2)
f.tight_layout(); f.savefig("report/e9.png",dpi=200)
