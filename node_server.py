"""Flask node that serves lookups, updates, deletes, and gossip handlers."""

import os
import time
import requests
from flask import Flask, request, jsonify

from lru_cache import LRUCache
from gossip import GossipManager
from database import FakeDatabase

app = Flask(__name__)

NODE_ID   = os.environ.get("NODE_ID", "node_a")
PORT      = int(os.environ.get("PORT", "8000"))
CACHE_SIZE = int(os.environ.get("CACHE_SIZE", "10000"))
RECOVERY_WINDOW_SECONDS = int(os.environ.get("RECOVERY_WINDOW_SECONDS", "120"))

ALL_NODES = {
    "node_a": "http://localhost:8000",
    "node_b": "http://localhost:8001",
    "node_c": "http://localhost:8002",
}
PEERS = [url for nid, url in ALL_NODES.items() if nid != NODE_ID]

cache   = LRUCache(capacity=CACHE_SIZE)
gossip  = GossipManager(NODE_ID, PEERS, cache, gossip_interval=0.5, fanout=1)
db      = FakeDatabase()


def _publish_change(short_url: str, version: int):
    """Invalidate the local cache and broadcast the change to peers."""
    gossip.publish_invalidation(short_url, version)


def _upsert_short_url(short_url: str, long_url: str, version: int):
    db.put(short_url, long_url)
    _publish_change(short_url, version)


def _delete_short_url(short_url: str, version: int):
    deleted = db.delete(short_url)
    _publish_change(short_url, version)
    return deleted

@app.route("/lookup/<short_url>", methods=["GET"])
def lookup(short_url):
    """Return long_url from cache first, then fall back to the database."""

    cached_value = cache.get(short_url)
    if cached_value is not None:
        return jsonify({
            "short_url": short_url,
            "long_url": cached_value,
            "source": "cache",
            "node": NODE_ID,
        })

    db_value = db.get(short_url)
    if db_value is None:
        return jsonify({"error": "not found"}), 404

    cache.put(short_url, db_value)

    return jsonify({
        "short_url": short_url,
        "long_url": db_value,
        "source": "db",
        "node": NODE_ID,
    })


@app.route("/url/<short_url>", methods=["GET"])
def get_long_url(short_url):
    """REST-friendly alias for lookup."""
    return lookup(short_url)


@app.route("/update", methods=["POST"])
def update():
    """Update a mapping and trigger gossip invalidation."""
    data = request.get_json()
    short_url   = data["short_url"]
    new_long_url = data["new_long_url"]
    version      = data.get("version", int(time.time() * 1000))

    _upsert_short_url(short_url, new_long_url, version)

    return jsonify({
        "status": "updated",
        "short_url": short_url,
        "node": NODE_ID,
        "long_url": new_long_url,
        "gossip_queued": True,
    })


@app.route("/url/<short_url>", methods=["PUT"])
def put_long_url(short_url):
    """Update a mapping using REST-style PUT semantics."""
    data = request.get_json(silent=True) or {}
    new_long_url = data.get("long_url") or data.get("new_long_url")
    if not new_long_url:
        return jsonify({"error": "long_url is required"}), 400

    version = data.get("version", int(time.time() * 1000))
    _upsert_short_url(short_url, new_long_url, version)

    return jsonify({
        "status": "updated",
        "short_url": short_url,
        "long_url": new_long_url,
        "node": NODE_ID,
        "gossip_queued": True,
    })


@app.route("/url/<short_url>", methods=["DELETE"])
def delete_long_url(short_url):
    """Delete a mapping and invalidate it across the cluster."""
    version = int(time.time() * 1000)
    deleted = _delete_short_url(short_url, version)

    return jsonify({
        "status": "deleted" if deleted else "not_found",
        "short_url": short_url,
        "deleted": deleted,
        "node": NODE_ID,
        "gossip_queued": True,
    })


@app.route("/gossip", methods=["POST"])
def receive_gossip():
    """Receive a batch of invalidation events from another node."""
    events = request.get_json()
    result = gossip.receive_gossip(events)
    return jsonify(result)


@app.route("/gossip/history", methods=["GET"])
def gossip_history():
    """Expose recent invalidation events for recovery sync."""
    try:
        since = float(request.args.get("since", "0"))
    except ValueError:
        since = 0.0
    try:
        limit = int(request.args.get("limit", "1000"))
    except ValueError:
        limit = 1000
    return jsonify({
        "node": NODE_ID,
        "since": since,
        "events": gossip.get_events_since(since_timestamp=since, limit=limit),
    })


@app.route("/stats", methods=["GET"])
def stats():
    """Return cache and gossip metrics for the node."""
    return jsonify({
        "node": NODE_ID,
        "cache": cache.stats(),
        "gossip": gossip.stats(),
    })


@app.route("/reset_stats", methods=["POST"])
def reset_stats():
    """Reset hit/miss counters while preserving cached entries."""
    with cache.lock:
        cache.hits = 0
        cache.misses = 0

    gossip.events_sent = 0
    gossip.events_received = 0
    gossip.propagation_delays.clear()
    
    return jsonify({"status": "ok"})


def recover_missing_invalidations(recovery_window_seconds: int = RECOVERY_WINDOW_SECONDS):
    """Replay recent gossip events from peers after downtime."""
    if not PEERS:
        return {"synced": 0, "peers": 0}

    since = time.time() - recovery_window_seconds
    synced = 0
    for peer_url in PEERS:
        try:
            resp = requests.get(
                f"{peer_url}/gossip/history",
                params={"since": since, "limit": 2000},
                timeout=2,
            )
            resp.raise_for_status()
            payload = resp.json()
            events = payload.get("events", [])
            if events:
                result = gossip.receive_gossip(events)
                synced += result.get("applied", 0)
        except Exception as exc:
            print(f"[{NODE_ID}] Recovery sync skipped for {peer_url}: {exc}")

    return {"synced": synced, "peers": len(PEERS), "since": since}


@app.route("/dump", methods=["GET"])
def dump():
    """Return a bounded preview of cache contents and optional DB sample."""
    try:
        limit = int(request.args.get("limit", "50"))
    except ValueError:
        limit = 50

    with cache.lock:
        keys = list(cache.cache.keys())[:limit]
        cache_entries = [{"short_url": k, "long_url": cache.cache[k]} for k in keys]

    db_preview = []
    if request.args.get("db", "false").lower() in ("1", "true", "yes"):
        try:
            all_keys = db.all_keys()
            import random as _rand
            sample = _rand.sample(all_keys, min(limit, len(all_keys))) if all_keys else []
            for k in sample:
                db_preview.append({"short_url": k, "long_url": db.get(k)})
        except Exception:
            db_preview = []

    return jsonify({
        "node": NODE_ID,
        "cache_size": len(cache.cache),
        "cache_entries": cache_entries,
        "db_preview_count": len(db_preview),
        "db_preview": db_preview,
    })


if __name__ == "__main__":
    gossip.start()
    recovery = recover_missing_invalidations()
    print(f"\n[{NODE_ID}] Server starting on port {PORT}")
    print(f"  Cache size : {CACHE_SIZE} entries")
    print(f"  Peers      : {PEERS}")
    print(f"  DB size    : {db.size()} entries\n")
    print(f"  Recovery   : {recovery}")
    app.run(host="0.0.0.0", port=PORT, threaded=True)