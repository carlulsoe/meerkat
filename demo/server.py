#!/usr/bin/env python3
"""Zero-dependency Meerkat demo dashboard and cluster orchestrator."""
import json, signal, subprocess, sys, time, urllib.request
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "demo" / "web"
DATA = ROOT / ".demo-data"
BIN = ROOT / "target" / "debug" / "meerkat-node"
TOKEN, CLUSTER_TOKEN = "meerkat-demo-client", "meerkat-demo-cluster"
NODE_IDS = (1, 2, 3, 4, 5)
KEYS = {i: f"demo-node-{i}-signing-key" for i in NODE_IDS}
NODES = {i: f"http://127.0.0.1:{7300+i}" for i in NODE_IDS}
PROCS = {}
EVENTS = []

def event(kind, message, **extra):
    EVENTS.insert(0, {"at": time.strftime("%H:%M:%S"), "kind": kind, "message": message, **extra})
    del EVENTS[80:]

def request(url, method="GET", body=None, timeout=1):
    headers = {"content-type": "application/json", "x-meerkat-client-token": TOKEN}
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as res:
        return json.loads(res.read() or b"null")

def manifest():
    DATA.mkdir(exist_ok=True)
    path = DATA / "cluster.json"
    path.write_text(json.dumps({"generation": 0, "leader": 1, "members": [
        {"id": i, "url": NODES[i], "placement": {"region": "Copenhagen", "zone": z}}
        for i, z in zip(NODE_IDS, ("A","B","C","D","E"))]}, indent=2))
    return path

def start_node(i):
    if i in PROCS and PROCS[i].poll() is None: return
    args = [str(BIN), "serve", "--id", str(i), "--bind", f"127.0.0.1:{7300+i}",
            "--cluster-token", CLUSTER_TOKEN, "--client-token", TOKEN,
            "--data-dir", str(DATA / f"node{i}"), "--node-signing-key", KEYS[i],
            "--cluster-config", str(DATA / "cluster.json"), "--catch-up-interval-ms", "100"]
    for j in NODE_IDS:
        if j != i: args += ["--peer-signing-key", f"{j}={KEYS[j]}"]
    log = open(DATA / f"node{i}.log", "ab")
    PROCS[i] = subprocess.Popen(args, stdout=log, stderr=log, start_new_session=True)
    event("recovery" if (DATA/f"node{i}").exists() else "system", f"Replica {i} started")

def stop_node(i):
    proc = PROCS.get(i)
    if proc and proc.poll() is None:
        proc.terminate()
        try: proc.wait(2)
        except subprocess.TimeoutExpired: proc.kill()
        event("failure", f"Replica {i} stopped")

def start_cluster(reset=False):
    if not BIN.exists(): subprocess.run(["cargo", "build", "-p", "meerkat-node"], cwd=ROOT, check=True)
    if reset:
        for i in list(PROCS): stop_node(i)
        import shutil; shutil.rmtree(DATA, ignore_errors=True)
    manifest()
    for i in NODE_IDS: start_node(i)
    event("system", "Five-replica cluster online — three votes required")

def status():
    out=[]
    for i, url in NODES.items():
        try:
            h=request(url+"/health", timeout=.25); r=request(url+"/ready", timeout=.25)
            out.append({"id":i,"online":True,**h,**r})
        except Exception: out.append({"id":i,"online":False,"leader":1,"next_apply":0,"next_propose":0})
    online = sum(n["online"] for n in out)
    return {"nodes":out,"events":EVENTS,"leader":1,"online":online,
            "quorum_size":3,"quorum":online>=3}

def command(payload):
    snapshot=status()
    online=[n["id"] for n in snapshot["nodes"] if n["online"]]
    if not snapshot["quorum"]: raise RuntimeError("Quorum unavailable: three online replicas are required")
    cmd=payload["command"]
    body={"request_id":f"demo-{time.time_ns()}","command":cmd}
    result=request(NODES[online[0]]+"/command","POST",body,10)
    name=next(iter(cmd)); event("consensus", f"{name} committed in slot {result['slot']}", slot=result["slot"], fast=result["fast_path"])
    return result

class Handler(SimpleHTTPRequestHandler):
    def __init__(self,*a,**k): super().__init__(*a,directory=str(WEB),**k)
    def log_message(self,*a): pass
    def send_json(self, obj, code=200):
        raw=json.dumps(obj).encode(); self.send_response(code); self.send_header("content-type","application/json"); self.send_header("content-length",str(len(raw))); self.end_headers(); self.wfile.write(raw)
    def body(self): return json.loads(self.rfile.read(int(self.headers.get("content-length",0))) or b"{}")
    def do_GET(self):
        if self.path=="/api/status": return self.send_json(status())
        return super().do_GET()
    def do_POST(self):
        try:
            b=self.body()
            if self.path=="/api/cluster/start": start_cluster(b.get("reset",False)); result={"ok":True}
            elif self.path.startswith("/api/node/"):
                i=int(self.path.split("/")[3]); stop_node(i) if b.get("action")=="stop" else start_node(i); result={"ok":True}
            elif self.path=="/api/command": result=command(b)
            else: return self.send_json({"error":"not found"},404)
            self.send_json(result)
        except Exception as e: self.send_json({"error":str(e)},500)

def cleanup(*_):
    for i in list(PROCS): stop_node(i)
    sys.exit(0)

if __name__=="__main__":
    start_cluster()
    signal.signal(signal.SIGINT,cleanup); signal.signal(signal.SIGTERM,cleanup)
    print("Meerkat demo: http://127.0.0.1:8088")
    try:
        ThreadingHTTPServer(("127.0.0.1",8088),Handler).serve_forever()
    finally:
        for node_id in list(PROCS):
            stop_node(node_id)
