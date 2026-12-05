"""Check cache invalidation and HTTP validation on one isolated stream."""
import json, secrets, urllib.request, urllib.error
from datetime import datetime, timezone
from urllib.parse import urlencode

base="http://127.0.0.1:18085"
stream="check-"+secrets.token_hex(4)
def call(path, body=None):
    req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={"Content-Type":"application/json","Host":"pulse.test"})
    try:
        with urllib.request.urlopen(req,timeout=4) as res:
            return res.status,res.headers.get("X-Analysis-Cache"),json.load(res)
    except urllib.error.HTTPError as e:
        return e.code,None,None
def emit(rps):
    return call("/metrics?"+urlencode({"stream":stream}),{"timestamp":datetime.now(timezone.utc).isoformat(),"cpu":42,"rps":rps})
url="/analyze?stream="+stream
assert call(url)[0]==404
assert call("/metrics?stream="+stream,{"cpu":14})[0]==400
for i in range(51): assert emit(400+i%3)[0]==200
miss=call(url);hit=call(url);bypass=call(url+"&cache=off")
assert [x[1] for x in (miss,hit,bypass)]==["miss","hit","bypass"]
assert miss[2]==hit[2]==bypass[2]
assert emit(670)[2]["anomaly"]
fresh=call(url)
assert fresh[1]=="miss" and fresh[2]["rps"]==670
print("Missing stream: 404; incomplete event: 400")
print("Read sequence: miss -> hit -> bypass; identical analysis")
print("POST invalidated the cache. Next read: miss; RPS =",fresh[2]["rps"],"anomaly =",fresh[2]["anomaly"])
