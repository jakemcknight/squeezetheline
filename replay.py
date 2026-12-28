import datetime as dt, numpy as np, pandas as pd
import pick_log, teammates
from scrapers.espn import name_tokens
from scrapers.sources import get_season_stats
def trim(x):
    x=np.sort(x); return x[1:-1].mean() if len(x)>=8 else x.mean()
imp=lambda p:100/(p+100) if p>0 else -p/(100-p)
pay=lambda p:p/100 if p>0 else -100/p
out=[]
for s in pick_log.SPORTS:
    nba=s=="basketball_nba"
    rows=[r for r in pick_log.get_store().rows(sport=s) if r["source"]=="model" and r["result"] in("won","lost")]
    st=get_season_stats(s,team_codes=sorted({r["team"] for r in rows}),player_names=None if nba else sorted({r["player"] for r in rows}))
    if nba: st["pra"]=st.points+st.rebounds+st.assists
    by={k:g.sort_values("gameday") for k,g in st.groupby(st.name.map(name_tokens))}
    L={}
    if nba:
        for date in {r["date"] for r in rows}:
            day=[r for r in rows if r["date"]==date]
            cut=min(pick_log._parse_time(r["commence_time"]) for r in day).replace(tzinfo=None)-dt.timedelta(hours=1)
            b=st[st.gameday<cut]; now=st[(st.gameday>=cut)&(st.gameday<cut+dt.timedelta(hours=16))&(st.minutes>0)]
            L[date]=teammates.lifts(b,sorted(set(b.name)-set(now.name)))
    for r in rows:
        g=by.get(name_tokens(r["player"]))
        if g is None: continue
        g=g[(g.gameday<pick_log._parse_time(r["commence_time"]).replace(tzinfo=None)-dt.timedelta(hours=1))]
        v=g[r["stat"]].astype(float).values
        if not len(v): continue
        k=L.get(r["date"],{}).get(r["team"],{}).get(r["stat"],1.0) if nba else 1.0
        base=teammates.adjust(s,r["stat"],1.0)
        l5,l10=v[-5:],v[-10:]; m=np.median
        blend=.5*l5.mean()+.3*l10.mean()+.2*v.mean()
        out.append({"sport":"NBA" if nba else "NFL","date":r["date"],"ev":r["event_id"],"n":len(v),"stored":r["projection"],"raw":blend,
          "line":r["line"],"y":r["actual"],"fair":imp(r["price_over"])/(imp(r["price_over"])+imp(r["price_under"])),"po":pay(r["price_over"]),"pu":pay(r["price_under"]),
          "LIVE average":blend*base*k,"trimmed season":trim(v)*k,"trimmed blend":(.5*l5.mean()+.3*trim(l10)+.2*trim(v))*k,
          "median season":m(v)*k,"median last10":m(l10)*k,"median blend":(.5*m(l5)+.3*m(l10)+.2*m(v))*k})
d=pd.DataFrame(out); print("rows",len(d),"recomputed matches stored within 0.1:",round(((d.raw-d.stored).abs()<.1).mean(),3))
M=[c for c in d if c.startswith(("LIVE","trimmed","median"))]
rng=np.random.default_rng(0); ov=(d.y>d.line).values
W={}
for c in M:
    side=(d[c]>=d.line).values; w=side==ov
    d["w_"+c]=w; d["x_"+c]=w-np.where(side,d.fair,1-d.fair); d["r_"+c]=np.where(w,np.where(side,d.po,d.pu),-1); d["s_"+c]=side
def table(x,t):
    print("\n"+t,len(x))
    for c in M:
        f=x["s_"+c]!=x["s_LIVE average"]
        print(f"  {c:15s} win {x['w_'+c].mean():.3f} vsMarket {x['x_'+c].mean():+.3f} profit/bet {x['r_'+c].mean():+.3f} overs {x['s_'+c].mean():.2f} miss {(x.y-x[c]).abs().mean():.3f} | changed {f.sum()} won {x.loc[f,'w_'+c].mean():.3f}")
table(d,"ALL")
for k,x in d.groupby("sport"): table(x,k)
for k,x in d.groupby("date"): table(x,k)
table(d[d.n>=10],"10+ games")
print("line itself miss",round((d.y-d.line).abs().mean(),3))
ev=list(d.groupby("ev").groups.values())
B={c:[] for c in M[1:]}
for _ in range(1000):
    i=np.concatenate([ev[k] for k in rng.integers(0,len(ev),len(ev))])
    for c in B: B[c].append(d["r_"+c].values[i].mean()-d["r_LIVE average"].values[i].mean())
for c in B: print("profit change vs LIVE",c,np.round(np.percentile(B[c],[2.5,50,97.5]),3))
