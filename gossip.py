"""
Bước 2: Gossip Protocol — Invalidation lan truyền giữa các Node
Cơ chế:
  1. Khi Node A cập nhật URL, nó enqueue(InvalidationEvent)
  2. Background thread định kỳ chọn 1-2 peer ngẫu nhiên
  3. Gửi batch events đến peer qua HTTP POST /gossip
  4. Peer nhận, gọi cache.invalidate(key) cho từng key
"""

import threading
import time
import random
import requests
import queue
import json
from dataclasses import dataclass, asdict
from typing import List


@dataclass
class InvalidationEvent:
    """Một sự kiện invalidation được gửi qua Gossip."""
    key: str           # ShortURL bị thay đổi
    timestamp: float   # Thời điểm update (epoch seconds)
    origin: str        # Node tạo ra event ("node_a", "node_b", ...)
    version: int       # Monotonically increasing — tránh apply event cũ


class GossipManager:
    """
    Quản lý Gossip Protocol cho một Node.

    Cấu trúc:
      - event_queue: buffer chứa các InvalidationEvent chưa được gửi
      - seen_events: set các (key, version) đã xử lý → tránh vòng lặp vô tận
      - background thread: chạy _gossip_loop() định kỳ
    """

    def __init__(
        self,
        node_id: str,
        peers: List[str],          # Danh sách URL của các node khác, vd ["http://localhost:8001"]
        cache,                     # LRUCache instance
        gossip_interval: float = 0.5,   # Giây — gửi gossip mỗi 500ms
        fanout: int = 1,           # Số peer chọn ngẫu nhiên mỗi lần gossip
        batch_size: int = 50,      # Số events tối đa mỗi batch
    ):
        self.node_id = node_id
        self.peers = peers
        self.cache = cache
        self.gossip_interval = gossip_interval
        self.fanout = fanout
        self.batch_size = batch_size

        self.event_queue: queue.Queue = queue.Queue()
        self.seen_events = set()   # (key, version) đã xử lý
        self.event_log: List[InvalidationEvent] = []
        self._lock = threading.Lock()

        # Metrics
        self.events_sent = 0
        self.events_received = 0
        self.propagation_delays: List[float] = []   # ms

        self._running = False
        self._thread = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self):
        """Khởi động background gossip thread."""
        self._running = True
        self._thread = threading.Thread(
            target=self._gossip_loop,
            daemon=True,
            name=f"gossip-{self.node_id}"
        )
        self._thread.start()
        print(f"[{self.node_id}] Gossip started (interval={self.gossip_interval}s, fanout={self.fanout})")

    def stop(self):
        self._running = False

    def publish_invalidation(self, key: str, version: int):
        """
        Gọi khi Node này vừa UPDATE một URL.
        Enqueue event để gossip sang các peer.
        """
        event = InvalidationEvent(
            key=key,
            timestamp=time.time(),
            origin=self.node_id,
            version=version,
        )
        self._record_event(event)
        self.event_queue.put(event)
        # Tự invalidate cache của mình ngay lập tức
        self.cache.invalidate(key)

    def receive_gossip(self, events: List[dict]) -> dict:
        """
        Được gọi bởi HTTP endpoint /gossip khi nhận message từ peer.
        Xử lý từng event: invalidate cache nếu chưa thấy event này.
        """
        applied = 0
        skipped = 0

        for raw in events:
            event = InvalidationEvent(**raw)
            event_id = (event.key, event.version)

            with self._lock:
                if event_id in self.seen_events:
                    skipped += 1
                    continue
                self.seen_events.add(event_id)

            self._record_event(event)

            # Đo propagation delay
            delay_ms = (time.time() - event.timestamp) * 1000
            self.propagation_delays.append(delay_ms)

            # Invalidate local cache
            was_present = self.cache.invalidate(event.key)
            self.events_received += 1
            applied += 1

            if was_present:
                print(f"[{self.node_id}] Evicted stale cache: {event.key} "
                      f"(delay={delay_ms:.1f}ms, origin={event.origin})")

            # Re-queue để tiếp tục lan truyền sang peer khác (gossip forward)
            # Chỉ forward nếu delay còn nhỏ (event còn "nóng")
            if delay_ms < 5000:   # 5 giây TTL
                self.event_queue.put(event)

        return {"applied": applied, "skipped": skipped}

    def get_events_since(self, since_timestamp: float, limit: int = 1000) -> List[dict]:
        """Trả về các invalidation events gần đây để node mới/restart đồng bộ lại.

        Mục tiêu: recovery sync sau downtime, tránh bỏ lỡ invalidation đã xảy ra.
        """
        with self._lock:
            events = [asdict(e) for e in self.event_log if e.timestamp >= since_timestamp]
        return events[:limit]

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _record_event(self, event: InvalidationEvent):
        """Lưu event vào log cục bộ để phục vụ recovery sync."""
        with self._lock:
            event_id = (event.key, event.version)
            if event_id in self.seen_events:
                return
            self.seen_events.add(event_id)
            self.event_log.append(event)
            # Giữ log gọn nhẹ để recovery không phình vô hạn
            if len(self.event_log) > 5000:
                self.event_log = self.event_log[-5000:]

    def _gossip_loop(self):
        """Background thread: định kỳ chọn peer và gửi batch events."""
        while self._running:
            time.sleep(self.gossip_interval)

            if not self.peers or self.event_queue.empty():
                continue

            # Lấy batch events từ queue
            batch = []
            while not self.event_queue.empty() and len(batch) < self.batch_size:
                try:
                    batch.append(self.event_queue.get_nowait())
                except queue.Empty:
                    break

            if not batch:
                continue

            # Chọn ngẫu nhiên fanout peers
            targets = random.sample(self.peers, min(self.fanout, len(self.peers)))

            for peer_url in targets:
                self._send_to_peer(peer_url, batch)

    def _send_to_peer(self, peer_url: str, events: List[InvalidationEvent]):
        """Gửi batch invalidation events đến một peer qua HTTP."""
        payload = [asdict(e) for e in events]
        try:
            resp = requests.post(
                f"{peer_url}/gossip",
                json=payload,
                timeout=1.0   # 1 giây timeout — gossip không được block lâu
            )
            if resp.status_code == 200:
                self.events_sent += len(events)
        except requests.exceptions.RequestException as e:
            # Peer down — bỏ qua, gossip sẽ tự phục hồi khi peer online lại
            print(f"[{self.node_id}] Cannot reach {peer_url}: {e}")

    def avg_propagation_delay_ms(self) -> float:
        if not self.propagation_delays:
            return 0.0
        return sum(self.propagation_delays) / len(self.propagation_delays)

    def stats(self) -> dict:
        return {
            "node_id": self.node_id,
            "events_sent": self.events_sent,
            "events_received": self.events_received,
            "avg_delay_ms": round(self.avg_propagation_delay_ms(), 2),
            "pending_queue": self.event_queue.qsize(),
        }