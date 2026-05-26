"""
Bước 3: Node Server — Flask API
Mỗi node chạy một Flask server với các endpoint:
  GET  /lookup/<short_url>    — Tra cứu URL (dùng cache, fallback DB)
  POST /update                — Cập nhật URL (trigger Gossip)
  POST /gossip                — Nhận Gossip từ peer
  GET  /stats                 — Xem metrics
"""

import os
import time
import threading
import random
from flask import Flask, request, jsonify

from lru_cache import LRUCache
from gossip import GossipManager
from database import FakeDatabase   # Sẽ tạo ở Bước 4

app = Flask(__name__)

# ------------------------------------------------------------------
# Cấu hình Node (đọc từ biến môi trường khi chạy)
# ------------------------------------------------------------------
NODE_ID   = os.environ.get("NODE_ID", "node_a")
PORT      = int(os.environ.get("PORT", "8000"))
CACHE_SIZE = int(os.environ.get("CACHE_SIZE", "10000"))  # 10% của 100K dataset

# Các peer node (URL của 2 node còn lại)
ALL_NODES = {
    "node_a": "http://localhost:8000",
    "node_b": "http://localhost:8001",
    "node_c": "http://localhost:8002",
}
PEERS = [url for nid, url in ALL_NODES.items() if nid != NODE_ID]

# ------------------------------------------------------------------
# Khởi tạo Cache, Gossip, DB
# ------------------------------------------------------------------
cache   = LRUCache(capacity=CACHE_SIZE)
gossip  = GossipManager(NODE_ID, PEERS, cache, gossip_interval=0.5, fanout=1)
db      = FakeDatabase()   # 100K mappings được load sẵn

# Metrics đo inconsistency
stale_reads = 0   # Số lần đọc cache nhưng giá trị đã stale

# ------------------------------------------------------------------
# Endpoints
# ------------------------------------------------------------------

@app.route("/lookup/<short_url>", methods=["GET"])
def lookup(short_url):
    """
    Flow:
      1. Kiểm tra Local Cache → Cache HIT: trả về ngay
      2. Cache MISS: query DB, lưu kết quả vào cache, trả về
    """
    global stale_reads

    cached_value = cache.get(short_url)
    if cached_value is not None:
        return jsonify({
            "short_url": short_url,
            "long_url": cached_value,
            "source": "cache",
            "node": NODE_ID,
        })

    # Cache miss — query DB
    db_value = db.get(short_url)
    if db_value is None:
        return jsonify({"error": "not found"}), 404

    # Lưu vào cache để lần sau nhanh hơn
    cache.put(short_url, db_value)

    return jsonify({
        "short_url": short_url,
        "long_url": db_value,
        "source": "db",
        "node": NODE_ID,
    })


@app.route("/update", methods=["POST"])
def update():
    """
    Cập nhật URL trong DB và kích hoạt Gossip Invalidation.
    Body: {"short_url": "abc123", "new_long_url": "https://..."}
    """
    data = request.get_json()
    short_url   = data["short_url"]
    new_long_url = data["new_long_url"]
    version      = data.get("version", int(time.time() * 1000))

    # 1. Cập nhật DB
    db.put(short_url, new_long_url)

    # 2. Publish invalidation → tự invalidate cache mình + gossip sang peer
    gossip.publish_invalidation(short_url, version)

    return jsonify({
        "status": "updated",
        "short_url": short_url,
        "node": NODE_ID,
        "gossip_queued": True,
    })


@app.route("/gossip", methods=["POST"])
def receive_gossip():
    """
    Nhận batch InvalidationEvents từ peer.
    Gọi gossip.receive_gossip() để xử lý.
    """
    events = request.get_json()
    result = gossip.receive_gossip(events)
    return jsonify(result)


@app.route("/stats", methods=["GET"])
def stats():
    """Trả về toàn bộ metrics của node này."""
    return jsonify({
        "node": NODE_ID,
        "cache": cache.stats(),
        "gossip": gossip.stats(),
    })


@app.route("/reset_stats", methods=["POST"])
def reset_stats():
    """Reset metrics và xóa toàn bộ cache data (cold-start)."""
    with cache.lock:
        cache.cache.clear()
        cache.hits = 0
        cache.misses = 0
    gossip.events_sent = 0
    gossip.events_received = 0
    gossip.propagation_delays.clear()
    return jsonify({"status": "reset", "node": NODE_ID})


# ------------------------------------------------------------------
# Khởi động
# ------------------------------------------------------------------
if __name__ == "__main__":
    gossip.start()
    print(f"\n[{NODE_ID}] Server starting on port {PORT}")
    print(f"  Cache size : {CACHE_SIZE} entries")
    print(f"  Peers      : {PEERS}")
    print(f"  DB size    : {db.size()} entries\n")
    app.run(host="0.0.0.0", port=PORT, threaded=True)