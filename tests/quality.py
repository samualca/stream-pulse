"""Reproducible, sequential holdout stream with known spike labels."""
import argparse
from datetime import datetime, timedelta, timezone
import json, math, random, secrets, urllib.request
p=argparse.ArgumentParser()
p.add_argument("--url",default="http://127.0.0.1:18085")
args=p.parse_args()
rng=random.Random(2741)
stream="quality-"+secrets.token_hex(4)
origin=datetime(2026,1,1,tzinfo=timezone.utc)
counts=dict(tp=0,tn=0,fp=0,fn=0)
hits=0
absolute_error=0
for i in range(650):
    spike=i>=50 and (i-50)%31==0
    value=500+5*math.sin(i/18)+rng.gauss(0,4)+(95 if spike else 0)
    event=dict(timestamp=(origin+timedelta(seconds=i)).isoformat(),cpu=45+i%4,rps=value)
    req=urllib.request.Request(args.url+"/metrics?stream="+stream,data=json.dumps(event).encode(),headers={"Content-Type":"application/json","Host":"pulse.test"})
    with urllib.request.urlopen(req,timeout=4) as r: result=json.load(r)
    if i<50:
        assert not result["ready"]
        continue
    assert result["ready"] and result["baseline_count"]==50
    error=abs(value-result["forecast_rps"])
    absolute_error+=error
    hits+=int(error<=.10*value)
    detected=result["anomaly"]
    counts[("tp" if detected else "fn") if spike else ("fp" if detected else "tn")]+=1
print(json.dumps(dict(seed=2741,warmup=50,evaluated=600,hits_within_10pct=hits,accuracy=hits/600,mae=absolute_error/600,confusion=counts,false_positive_rate=counts["fp"]/(counts["fp"]+counts["tn"]),stream=stream),indent=2))
