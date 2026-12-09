from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json, threading, time, os, sys
from typing import Dict, Set
import requests

MY_PORT = int(sys.argv[1]); MY_ID = sys.argv[2]
PEERS = [p for p in sys.argv[3].split(",") if p]
WAL_FILE = f"./cart_wal_{MY_ID}.log"

states: Dict[str, dict] = {}
seen_ops: Set[str] = set()
lock = threading.RLock()

def empty(): return {"adds": {}, "removes": [], "vv": {}}

def merge(a, b):
    adds = dict(a["adds"]); adds.update(b["adds"])
    removes = list(set(a["removes"]) | set(b["removes"]))
    vv = dict(a["vv"])
    for k, v in b["vv"].items(): vv[k] = max(vv.get(k, 0), v)
    return {"adds": adds, "removes": removes, "vv": vv}

def materialize(st):
    cnt, rm = {}, set(st["removes"])
    for oid, ad in st["adds"].items():
        if oid in rm: continue
        cnt[ad["item"]] = cnt.get(ad["item"], 0) + 1
    return cnt

def wal_append(rec):
    with open(WAL_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush(); os.fsync(f.fileno())

def apply_rec(rec):
    st = states.setdefault(rec["user"], empty())
    if rec["type"] == "add": st["adds"][rec["opId"]] = {"item": rec["item"]}
    else: st["removes"].append(rec["target"])
    st["vv"][MY_ID] = st["vv"].get(MY_ID, 0) + 1
    seen_ops.add(rec["opId"])

def load_wal():
    if not os.path.exists(WAL_FILE): return
    with open(WAL_FILE, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line: apply_rec(json.loads(line))

def do_add(user, op_id, item):
    with lock:
        if op_id in seen_ops: return {"ok": True, "dup": True}
        rec = {"type":"add","user":user,"opId":op_id,"item":item}
        wal_append(rec); apply_rec(rec)
        return {"ok": True}

def do_remove(user, op_id, target):
    with lock:
        if op_id in seen_ops: return {"ok": True, "dup": True}
        st = states.setdefault(user, empty())
        if target not in st["adds"]:
            seen_ops.add(op_id); return {"ok": True, "ignored": True}
        rec = {"type":"remove","user":user,"opId":op_id,"target":target}
        wal_append(rec); apply_rec(rec)
        return {"ok": True}

def gossip_loop():
    while True:
        time.sleep(0.3)
        with lock:
            snap = {u:{"adds":dict(s["adds"]),"removes":list(s["removes"]),"vv":dict(s["vv"])}
                    for u,s in states.items()}
        for p in PEERS:
            try: requests.post(f"http://{p}/cart/_gossip", json={"states":snap}, timeout=0.3)
            except Exception: pass

class H(BaseHTTPRequestHandler):
    def log_message(self,*a): pass
    def _j(self,obj,code=200):
        b=json.dumps(obj,ensure_ascii=False).encode()
        self.send_response(code); self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        if self.path=="/health": return self._j({"ok":True,"id":MY_ID})
        parts=self.path.strip("/").split("/")
        if len(parts)==2 and parts[0]=="cart":
            user=parts[1]
            with lock:
                st=states.get(user,empty())
                return self._j({"ok":True,"items":materialize(st),
                                "tags":list(st["adds"].keys()),
                                "state":{"adds":st["adds"],"removes":st["removes"],"vv":st["vv"]}})
        return self._j({"ok":False},404)
    def do_POST(self):
        cl=int(self.headers.get("Content-Length",0))
        body=json.loads(self.rfile.read(cl) or b"{}")
        if self.path=="/cart/_gossip":
            with lock:
                for u,st in body.get("states",{}).items():
                    states[u]=merge(states.get(u,empty()),st)
            return self._j({"ok":True})
        parts=self.path.strip("/").split("/")
        if len(parts)==3 and parts[0]=="cart":
            user,act=parts[1],parts[2]
            if act=="add": return self._j(do_add(user,body["opId"],body["item"]))
            if act=="remove": return self._j(do_remove(user,body["opId"],body["target"]))
        return self._j({"ok":False},404)

def main():
    load_wal()
    threading.Thread(target=gossip_loop,daemon=True).start()
    print(f"Cart replica {MY_ID} on {MY_PORT}, peers={PEERS}")
    ThreadingHTTPServer(("127.0.0.1",MY_PORT),H).serve_forever()

if __name__=="__main__": main()
