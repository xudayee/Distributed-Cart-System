from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json, threading, time, random, os
from typing import Dict, List, Optional
import requests

SHARD_CONFIG = {
    0: {"members": ["127.0.0.1:8000", "127.0.0.1:8001", "127.0.0.1:8002"]},
    1: {"members": ["127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003"]},
    2: {"members": ["127.0.0.1:8002", "127.0.0.1:8003", "127.0.0.1:8000"]},
    3: {"members": ["127.0.0.1:8003", "127.0.0.1:8000", "127.0.0.1:8001"]},
}

def wal_path(sid: int, port: str) -> str:
    return f"./raft_wal_sid{sid}_port{port}.log"

class ShardRaft:
    def __init__(self, sid: int, my_addr: str):
        self.sid = sid
        self.my_addr = my_addr
        self.members = SHARD_CONFIG[sid]["members"]
        self.term: int = 0
        self.voted_for: Optional[str] = None
        self.role: str = "follower"
        self.log: List[Dict] = [] 
        self.commit_index: int = -1
        self.last_applied: int = -1
        self.kv: Dict[str, str] = {}
        self.kv_versions: Dict[str, int] = {}
        self.leader: Optional[str] = None
        self.last_heartbeat = time.time()
        self.last_heartbeat_sent = time.time()
        self.lock = threading.RLock()
        self.load_meta()
        self.load_wal()

    def _meta_path(self):
        return f"./raft_meta_sid{self.sid}_port{self.my_addr.split(':')[1]}.json"

    def load_meta(self):
        p = self._meta_path()
        if os.path.exists(p):
            try:
                m = json.load(open(p))
                self.term = m["term"]
                self.voted_for = m["voted_for"]
            except: pass

    def save_meta(self):
        p = self._meta_path(); tmp = p + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"term": self.term, "voted_for": self.voted_for}, f)
            f.flush(); os.fsync(f.fileno())
        os.replace(tmp, p)

    def load_wal(self):
        path = wal_path(self.sid, self.my_addr.split(":")[1])
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line: continue
                    obj = json.loads(line)
                    self.log.append(obj["entry"])
                    if obj.get("term", 0) > self.term:
                        self.term = obj["term"]
        self.commit_index = -1
        self.last_applied = -1

    def append_wal(self, entry: Dict):
        path = wal_path(self.sid, self.my_addr.split(":")[1])
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps({"term": self.term, "entry": entry}) + "\n")
            f.flush(); os.fsync(f.fileno())

    def rewrite_wal(self):
        path = wal_path(self.sid, self.my_addr.split(":")[1])
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for e in self.log:
                f.write(json.dumps({"term": e["term"], "entry": e}) + "\n")
            f.flush(); os.fsync(f.fileno())
        os.replace(tmp, path)

    def apply_all(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            cmd = self.log[self.last_applied]["cmd"]
            self.kv[cmd["key"]] = cmd["val"]
            self.kv_versions[cmd["key"]] = self.kv_versions.get(cmd["key"], 0) + 1

    def reset_election_timer(self):
        self.last_heartbeat = time.time()

    def become_follower(self, term: int):
        with self.lock:
            if term >= self.term:
                if term > self.term:
                    self.term = term
                    self.voted_for = None
                    self.save_meta()
                self.role = "follower"
                self.leader = None
                self.reset_election_timer()

    def become_candidate(self) -> int:
        with self.lock:
            self.term += 1
            self.role = "candidate"
            self.voted_for = self.my_addr
            self.save_meta()
            self.leader = None
            self.reset_election_timer()
            return self.term

    def try_become_leader(self, election_term: int):
        with self.lock:
            if self.role == "candidate" and self.term == election_term:
                self.role = "leader"
                self.leader = self.my_addr
                self.reset_election_timer()
                self.last_heartbeat_sent = 0 
                self.append_entry({"term": self.term, "cmd": {"key": "__noop__", "val": ""}})
                # 改为纯英文
                print(f"[Shard {self.sid}] Node {self.my_addr} became Leader (Term {self.term})")

    def append_entry(self, entry: Dict):
        with self.lock:
            self.log.append(entry)
            self.append_wal(entry)

    def advance_commit(self, new_idx: int):
        with self.lock:
            last_cur = -1
            for i in range(len(self.log)-1, -1, -1):
                if self.log[i]["term"] == self.term:
                    last_cur = i; break
            target = min(new_idx, last_cur)
            if target > self.commit_index:
                self.commit_index = target
                self.apply_all()

node_raft_map: Dict[int, ShardRaft] = {}

def rpc_post(addr: str, path: str, body: Dict) -> Dict:
    try:
        resp = requests.post(f"http://{addr}{path}", json=body, timeout=0.5)
        if resp.headers.get("Content-Type", "") == "application/json":
            return resp.json()
        return {"ok": False}
    except Exception:
        return {"ok": False}

def election_loop(sid: int):
    raft = node_raft_map[sid]
    deadline = time.time() + random.uniform(2.0, 4.0)
    while True:
        time.sleep(0.1)
        with raft.lock:
            if raft.role == "leader":
                if time.time() - raft.last_heartbeat_sent > 0.5:
                    raft.last_heartbeat_sent = time.time()
                    for peer in raft.members:
                        if peer == raft.my_addr: continue
                        prev_idx = len(raft.log) - 1
                        prev_term = raft.log[-1]["term"] if raft.log else 0
                        threading.Thread(
                            target=rpc_post,
                            args=(peer, "/raft/append_entries", {
                                "sid": sid, "term": raft.term, "leader": raft.my_addr,
                                "entries": [], "leader_commit": raft.commit_index,
                                "prev_log_index": prev_idx, "prev_log_term": prev_term
                            }),
                            daemon=True
                        ).start()
                continue
            
            if time.time() < deadline: continue
            deadline = time.time() + random.uniform(2.0, 4.0)
        
        election_term = raft.become_candidate()
        # 改为纯英文
        print(f"[Shard {sid}] Node {raft.my_addr} election timeout, becoming candidate, Term {election_term}")
        votes = 1
        last_log_term = raft.log[-1]["term"] if raft.log else 0
        last_log_idx = len(raft.log) - 1

        for peer in raft.members:
            if peer == raft.my_addr: continue
            res = rpc_post(peer, "/raft/request_vote", {
                "sid": sid, "term": election_term, "candidate": raft.my_addr,
                "last_log_term": last_log_term, "last_log_index": last_log_idx
            })
            if res.get("vote_granted"):
                votes += 1
                
        if votes > len(raft.members) // 2:
            raft.try_become_leader(election_term)

class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args): pass

    def _json_reply(self, obj, status=200):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(obj).encode("utf-8"))

    def do_GET(self):
        try:
            if self.path.startswith("/shard?sid="):
                sid = int(self.path.split("sid=")[1])
                raft = node_raft_map.get(sid)
                if not raft: return self._json_reply({"ok": False}, 404)
                with raft.lock:
                    return self._json_reply({"ok": True, "leader": raft.leader})
            if self.path.startswith("/kv?"):
                from urllib.parse import urlparse, parse_qs
                q = parse_qs(urlparse(self.path).query)
                sid = int(q["sid"][0])
                key = q["key"][0]
                raft = node_raft_map.get(sid)
                if not raft: return self._json_reply({"ok": False}, 404)
                with raft.lock:
                    if raft.role != "leader":
                        return self._json_reply({"ok": False, "msg": "not leader"})
                    val = raft.kv.get(key)
                    if val is None:
                        return self._json_reply({"ok": False, "msg": "key not found"}, 404)
                    return self._json_reply({"ok": True, "key": key, "value": val})
            return self._json_reply({"ok": False}, 404)
        except Exception as e:
            return self._json_reply({"ok": False, "error": str(e)}, 500)

    def do_POST(self):
        try:
            cl = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(cl))
            
            if self.path == "/raft/request_vote":
                sid = body["sid"]
                raft = node_raft_map.get(sid)
                if not raft: return self._json_reply({"ok": False})
                candidate_term = body["term"]
                candidate_last_term = body.get("last_log_term", 0)
                candidate_last_idx = body.get("last_log_index", -1)

                with raft.lock:
                    if candidate_term < raft.term:
                        return self._json_reply({"ok": True, "vote_granted": False})
                    if candidate_term > raft.term:
                        raft.become_follower(candidate_term)
                    
                    my_last_term = raft.log[-1]["term"] if raft.log else 0
                    my_last_idx = len(raft.log) - 1
                    
                    if (candidate_last_term < my_last_term) or \
                       (candidate_last_term == my_last_term and candidate_last_idx < my_last_idx):
                        return self._json_reply({"ok": True, "vote_granted": False})

                    if raft.voted_for is None or raft.voted_for == body["candidate"]:
                        raft.voted_for = body["candidate"]
                        raft.save_meta()
                        return self._json_reply({"ok": True, "vote_granted": True})
                    return self._json_reply({"ok": True, "vote_granted": False})

            if self.path == "/raft/append_entries":
                sid = body["sid"]
                raft = node_raft_map.get(sid)
                if not raft: return self._json_reply({"ok": False})
                
                term = body["term"]
                leader_addr = body["leader"]
                entries = body["entries"]
                leader_commit = body["leader_commit"]
                prev_log_index = body.get("prev_log_index", -1)
                prev_log_term = body.get("prev_log_term", 0)

                with raft.lock:
                    if term < raft.term:
                        return self._json_reply({"ok": False, "msg": "term too old"})
                    
                    raft.become_follower(term)
                    raft.leader = leader_addr
                    raft.reset_election_timer()
                    
                    if prev_log_index >= 0:
                        if len(raft.log) <= prev_log_index:
                            return self._json_reply({"ok": False, "msg": "log too short"})
                        if raft.log[prev_log_index]["term"] != prev_log_term:
                            return self._json_reply({"ok": False, "msg": "term mismatch"})
                    
                    for i, e in enumerate(entries):
                        current_idx = prev_log_index + 1 + i
                        if len(raft.log) > current_idx:
                            if raft.log[current_idx]["term"] != e["term"]:
                                raft.log = raft.log[:current_idx]
                                raft.rewrite_wal()
                                raft.append_entry(e)
                        else:
                            raft.append_entry(e)
                            
                    if leader_commit > raft.commit_index:
                        raft.advance_commit(leader_commit)
                    
                    return self._json_reply({"ok": True})

            if self.path == "/kv/cas":
                sid = body["sid"]; key = body["key"]; val = body["value"]; expected = body["expectedVersion"]
                raft = node_raft_map.get(sid)
                if not raft: return self._json_reply({"ok": False})
                with raft.lock:
                    if raft.role != "leader":
                        return self._json_reply({"ok": False, "msg": "not leader"})
                    cur = raft.kv_versions.get(key, 0)
                    if cur != expected:
                        return self._json_reply({"ok": False, "msg": "version mismatch", "currentVersion": cur})
                    entry = {"term": raft.term, "cmd": {"key": key, "val": val}}
                    raft.append_entry(entry)
                    current_term = raft.term; current_commit = raft.commit_index
                    prev_idx = len(raft.log) - 2
                    prev_term = raft.log[prev_idx]["term"] if prev_idx >= 0 else 0
                confirm = 1
                for peer in raft.members:
                    if peer == raft.my_addr: continue
                    r = rpc_post(peer, "/raft/append_entries", {
                        "sid": sid, "term": current_term, "leader": raft.my_addr,
                        "entries": [entry], "leader_commit": current_commit,
                        "prev_log_index": prev_idx, "prev_log_term": prev_term
                    })
                    if r.get("ok"): confirm += 1
                with raft.lock:
                    if confirm > len(raft.members) // 2 and raft.role == "leader":
                        raft.advance_commit(len(raft.log) - 1)
                        return self._json_reply({"ok": True, "newVersion": cur + 1})
                    return self._json_reply({"ok": False, "msg": "quorum failed"})

            if self.path == "/kv/write":
                sid = body["sid"]; key = body["key"]; val = body["value"]
                raft = node_raft_map.get(sid)
                if not raft: return self._json_reply({"ok": False})
                with raft.lock:
                    if raft.role != "leader":
                        return self._json_reply({"ok": False, "msg": "not leader"})
                    entry = {"term": raft.term, "cmd": {"key": key, "val": val}}
                    raft.append_entry(entry)
                    current_term = raft.term; current_commit = raft.commit_index
                    prev_idx = len(raft.log) - 2
                    prev_term = raft.log[prev_idx]["term"] if prev_idx >= 0 else 0
                
                confirm = 1
                for peer in raft.members:
                    if peer == raft.my_addr: continue
                    r = rpc_post(peer, "/raft/append_entries", {
                        "sid": sid, "term": current_term, "leader": raft.my_addr,
                        "entries": [entry], "leader_commit": current_commit,
                        "prev_log_index": prev_idx, "prev_log_term": prev_term
                    })
                    if r.get("ok"): confirm += 1
                
                with raft.lock:
                    if confirm > len(raft.members) // 2 and raft.role == "leader":
                        raft.advance_commit(len(raft.log) - 1)
                        return self._json_reply({"ok": True})
                    return self._json_reply({"ok": False, "msg": "quorum failed"})
                    
            return self._json_reply({"ok": False}, 404)
        except Exception as e:
            return self._json_reply({"ok": False, "error": str(e)}, 500)

def main():
    import sys
    port = int(sys.argv[1])
    my_addr = f"127.0.0.1:{port}"
    for sid, cfg in SHARD_CONFIG.items():
        if my_addr in cfg["members"]:
            raft = ShardRaft(sid, my_addr)
            node_raft_map[sid] = raft
            threading.Thread(target=election_loop, args=(sid,), daemon=True).start()
            
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"Node {my_addr} started, belongs to shards: {list(node_raft_map.keys())}")
    server.serve_forever()

if __name__ == "__main__":
    main()
