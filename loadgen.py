import argparse,concurrent.futures,json,time,urllib.request,uuid,statistics
p=argparse.ArgumentParser();p.add_argument('--events',type=int,default=100);p.add_argument('--clients',type=int,default=8);p.add_argument('--url',default='http://127.0.0.1:8300');a=p.parse_args()
def send(i):
 start=time.perf_counter();body=json.dumps({'id':str(uuid.uuid4()),'entity':f'device-{i%10}','type':'loadtest','value':1}).encode();r=urllib.request.Request(a.url+'/events',data=body,headers={'Content-Type':'application/json'});
 with urllib.request.urlopen(r,timeout=15) as resp: assert resp.status==202
 return (time.perf_counter()-start)*1000
start=time.perf_counter()
with concurrent.futures.ThreadPoolExecutor(a.clients) as p:lat=sorted(p.map(send,range(a.events)))
print(json.dumps({'accepted_per_sec':len(lat)/(time.perf_counter()-start),'p50_ms':statistics.median(lat),'p95_ms':lat[int((len(lat)-1)*.95)],'note':'Ingestion acknowledgements only; check /metrics for processing.'},indent=2))
