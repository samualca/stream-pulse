"""Fixed offered load using Locust HTTP clients; writes real per-second client measurements."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import math
import time

from locust import FastHttpUser
from locust.env import Environment
import gevent
from gevent.queue import Queue

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:18085")
    parser.add_argument("--host", default="pulse.test")
    parser.add_argument("--rate", type=int, required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--mode", choices=["ingest","compare"], default="ingest")
    parser.add_argument("--stream", default="load")
    parser.add_argument("--series", required=True)
    args = parser.parse_args()
    env = Environment()
    class Client(FastHttpUser):
        host = args.url
        network_timeout = 4
        max_retries = 0
    q=Queue()
    lat=defaultdict(list)
    statuses=Counter()
    bins=defaultdict(lambda:[0,0])
    started=time.monotonic()
    def worker():
        user=Client(env)
        while True:
            i=q.get()
            if i is None: return
            headers={"Host":args.host}
            t=time.perf_counter()
            mode=args.mode
            if mode=="ingest":
                stream=args.stream+str(i%8)
                value=400+6*math.sin(i/15)+(120 if (i//8)%37==0 else 0)
                data={"timestamp":datetime.now(timezone.utc).isoformat(),"cpu":40+i%5,"rps":value}
                result=user.client.post("/metrics?stream="+stream,json=data,headers=headers)
            else:
                mode="on" if i%2==0 else "off"
                result=user.client.get("/analyze?stream="+args.stream+"&cache="+mode,headers=headers)
            ms=(time.perf_counter()-t)*1000
            status=result.status_code if result is not None else 0
            statuses[str(status)]+=1
            lat[mode].append(ms)
            b=bins[int(time.monotonic()-started)]
            b[0]+=1
            b[1]+=int(status==200)
    workers=[gevent.spawn(worker) for _ in range(32)]
    wall=datetime.now(timezone.utc).isoformat()
    for i in range(args.rate*args.seconds):
        due=started+i/args.rate
        gevent.sleep(max(0,due-time.monotonic()))
        q.put(i)
    for _ in workers:q.put(None)
    gevent.joinall(workers,raise_error=True)
    elapsed=time.monotonic()-started
    end=datetime.now(timezone.utc).isoformat()
    def stats(v):
        v.sort()
        return dict(n=len(v),mean_ms=round(sum(v)/len(v),4),p95_ms=round(v[math.ceil(.95*len(v))-1],4))
    with open(args.series,"w") as f:
        f.write("second,responses,http_200\n")
        for sec,(n,ok) in sorted(bins.items()):f.write(f"{sec},{n},{ok}\n")
    print(json.dumps(dict(start=wall,end=end,seconds=round(elapsed,4),target_rps=args.rate,successful_rps=round(statuses["200"]/elapsed,3),statuses=statuses,latency={k:stats(v) for k,v in lat.items()}),indent=2))
    if statuses["200"]!=args.rate*args.seconds:raise SystemExit(1)
if __name__=="__main__":main()
