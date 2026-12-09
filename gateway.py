from flask import Flask, request, jsonify
import requests, time, json, threading, random, logging

log = logging.getLogger('werkzeug'); log.setLevel(logging.ERROR)
app = Flask(__name__)

CART_REPLICAS = ["127.0.0.1:9001", "127.0.0.1:9002", "127.0.0.1:9003"]

def cart_add(user, item):
    op_id = f"GW:{int(time.time()*1000)}:{random.randint(0,99999)}"
    for _ in range(3):
        r = random.choice(CART_REPLICAS)
        try:
            resp = requests.post(f"http://{r}/cart/{user}/add",
                                 json={"opId": op_id, "item": item}, timeout=2)
            if resp.json().get("ok"): return {"ok": True}
        except Exception: continue
    return {"ok": False, "msg": "all replicas failed"}

def cart_remove(user, item):
    for r in random.sample(CART_REPLICAS, len(CART_REPLICAS)):
        try:
            data = requests.get(f"http://{r}/cart/{user}", timeout=1).json()
            if not data.get("ok"): continue
            st = data["state"]; rm = set(st["removes"])
            tags = [oid for oid, ad in st["adds"].items()
                    if ad["item"] == item and oid not in rm]
            if not tags: return {"ok": True, "msg": "nothing to remove"}
            op_id = f"GW:{int(time.time()*1000)}:{random.randint(0,99999)}"
            resp = requests.post(f"http://{r}/cart/{user}/remove",
                                 json={"opId": op_id, "target": tags[0]}, timeout=2)
            if resp.json().get("ok"): return {"ok": True}
        except Exception: continue
    return {"ok": False, "msg": "remove failed"}

def cart_get(user):
    for r in CART_REPLICAS:
        try:
            data = requests.get(f"http://{r}/cart/{user}", timeout=1).json()
            if data.get("ok"): return data
        except Exception: continue
    return {"ok": False, "items": {}}

@app.route('/')
def index():
    return """<!DOCTYPE html><html lang="zh-CN"><head><meta charset="UTF-8">
<title>CRDT 购物车</title><script src="https://cdn.tailwindcss.com"></script></head>
<body class="bg-gray-100 min-h-screen flex items-center justify-center font-sans">
<div class="bg-white p-8 rounded-2xl shadow-xl w-full max-w-2xl">
<h1 class="text-3xl font-bold text-center mb-2">CRDT 购物车</h1>
<p class="text-center text-gray-500 mb-6 text-sm">OR-Set + 版本向量 · 分区可写 · 自动合并</p>
<div class="flex gap-3 mb-6 bg-gray-50 p-4 rounded-lg">
<input id="new-item-input" placeholder="商品名" class="flex-1 px-4 py-2 border rounded-lg">
<button onclick="addNewItem()" class="px-6 py-2 bg-blue-500 text-white rounded-lg">添加</button>
<button onclick="clearCart()" class="px-4 py-2 bg-red-100 text-red-600 rounded-lg">清空</button>
</div>
<div class="border-2 border-dashed rounded-xl p-4 min-h-[200px] bg-gray-50">
<div id="cart-box" class="space-y-3"></div></div>
<div id="status-msg" class="mt-4 text-center text-sm h-6"></div>
</div>
<script>
let currentCart = {};
function showStatus(m,e=false){const el=document.getElementById('status-msg');el.innerText=m;
el.className=`mt-4 text-center text-sm h-6 ${e?'text-red-500':'text-green-500'}`;
setTimeout(()=>el.innerText='',2000);}
function renderCart(){const box=document.getElementById('cart-box');
const entries=Object.entries(currentCart).sort((a,b)=>a[0].localeCompare(b[0]));
if(!entries.length){box.innerHTML='<div class="text-gray-400 text-center py-8">空</div>';return;}
let h='';for(const [item,c] of entries){h+=`<div class="flex items-center justify-between bg-white p-2 rounded-lg shadow-sm">
<span class="font-medium w-1/3 truncate">${item}</span>
<div class="flex items-center gap-2">
<button onclick="updateItem('${item}',${c-1})" class="w-8 h-8 bg-gray-100 rounded">-</button>
<span class="w-12 text-center font-bold">${c}</span>
<button onclick="updateItem('${item}',${c+1})" class="w-8 h-8 bg-gray-100 rounded">+</button>
</div></div>`;}box.innerHTML=h;}
async function refreshCart(){try{const r=await fetch('/api/cart');const d=await r.json();
if(d.ok){try{currentCart=JSON.parse(d.value);renderCart();}catch(e){}}}catch(e){}}
async function updateItem(item,nc){if(isNaN(nc)||nc<0)nc=0;
const delta=nc-(currentCart[item]||0);if(delta===0)return;
const r=await fetch('/api/cart/add',{method:'POST',headers:{'Content-Type':'application/json'},
body:JSON.stringify({user:'demo',item,delta})});const d=await r.json();
if(d.ok){currentCart=d.cart;renderCart();}else showStatus('失败:'+d.msg,true);}
async function addNewItem(){const i=document.getElementById('new-item-input');
const n=i.value.trim();if(!n)return;await updateItem(n,(currentCart[n]||0)+1);i.value='';}
async function clearCart(){const r=await fetch('/api/cart/clear',{method:'POST',
headers:{'Content-Type':'application/json'},body:JSON.stringify({user:'demo'})});
const d=await r.json();if(d.ok){currentCart={};renderCart();showStatus('已清空');}}
window.onload=()=>{refreshCart();setInterval(refreshCart,2000);};
</script></body></html>"""

@app.route('/api/cart', methods=['GET'])
def get_cart():
    user = request.args.get("user", "demo")
    data = cart_get(user)
    return jsonify({"ok": True, "value": json.dumps(data.get("items", {}))})

@app.route('/api/cart/add', methods=['POST'])
def add_cart_item():
    body = request.json or {}
    user = body.get("user", "demo"); item = body.get("item")
    delta = int(body.get("delta", 0))
    if not item or delta == 0: return jsonify({"ok": False, "msg": "参数缺失"})
    results = []
    for _ in range(abs(delta)):
        results.append(cart_add(user, item) if delta > 0 else cart_remove(user, item))
    if all(r.get("ok") for r in results):
        return jsonify({"ok": True, "cart": cart_get(user).get("items", {})})
    return jsonify({"ok": False, "msg": "部分失败"})

@app.route('/api/cart/clear', methods=['POST'])
def clear_cart():
    body = request.json or {}
    user = body.get("user", "demo")
    items = cart_get(user).get("items", {})
    for item, cnt in items.items():
        for _ in range(cnt): cart_remove(user, item)
    return jsonify({"ok": True})

if __name__ == '__main__':
    print("Gateway http://127.0.0.1:5000")
    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)
