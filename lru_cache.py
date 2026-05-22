"""
Bước 1: LRU Cache — HashMap + Doubly Linked List
Độ phức tạp: Get O(1), Put O(1), Invalidate O(1)
"""

from collections import OrderedDict
import threading
import time


class LRUCache:
    """
    Local LRU Cache với thread-safety.
    Dùng OrderedDict của Python để mô phỏng HashMap + DLL.
    """

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.cache = OrderedDict()   # key -> value
        self.lock = threading.Lock()

        # Metrics
        self.hits = 0
        self.misses = 0

    def get(self, key: str):
        """
        Trả về value nếu key tồn tại trong cache (CACHE HIT).
        Di chuyển key lên "cuối" (most recently used).
        Trả về None nếu không có (CACHE MISS).
        """
        with self.lock:
            if key not in self.cache:
                self.misses += 1
                return None
            # Move to end = mark as recently used
            self.cache.move_to_end(key)
            self.hits += 1
            return self.cache[key]

    def put(self, key: str, value: str):
        """
        Thêm hoặc cập nhật một entry.
        Nếu cache đầy, xóa entry ít dùng nhất (LRU = đầu OrderedDict).
        """
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
            self.cache[key] = value
            if len(self.cache) > self.capacity:
                # popitem(last=False) = xóa phần tử ĐẦU = LRU
                self.cache.popitem(last=False)

    def invalidate(self, key: str):
        """
        Xóa một key khỏi cache (do Gossip protocol gửi đến).
        Trả về True nếu key tồn tại và đã bị xóa.
        """
        with self.lock:
            if key in self.cache:
                del self.cache[key]
                return True
            return False

    def hit_ratio(self) -> float:
        total = self.hits + self.misses
        return self.hits / total if total > 0 else 0.0

    def stats(self) -> dict:
        total = self.hits + self.misses
        return {
            "hits": self.hits,
            "misses": self.misses,
            "total": total,
            "hit_ratio": round(self.hit_ratio(), 4),
            "size": len(self.cache),
            "capacity": self.capacity,
        }


# =====================================================================
# TEST NHANH — Chạy file này để verify LRU hoạt động đúng
# =====================================================================
if __name__ == "__main__":
    print("=== Test LRU Cache ===\n")

    cache = LRUCache(capacity=3)

    cache.put("abc123", "https://example.com/very-long-url-1")
    cache.put("xyz789", "https://example.com/very-long-url-2")
    cache.put("def456", "https://example.com/very-long-url-3")

    # Cache đầy (3/3), thêm key mới => xóa LRU (abc123)
    cache.put("new001", "https://example.com/new-url")

    assert cache.get("abc123") is None,   "abc123 phải bị evict (LRU)"
    assert cache.get("xyz789") is not None, "xyz789 phải còn"
    assert cache.get("def456") is not None, "def456 phải còn"
    assert cache.get("new001") is not None, "new001 phải còn"

    print("✓ LRU eviction đúng")

    # Test invalidate
    cache.invalidate("xyz789")
    assert cache.get("xyz789") is None, "xyz789 phải bị invalidate"
    print("✓ Invalidate đúng")

    print(f"\nStats: {cache.stats()}")
    print("\nAll tests passed!")