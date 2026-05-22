"""
Bước 4a: Fake Database — Mô phỏng PostgreSQL với 100K mappings
"""

import random
import string
import threading


class FakeDatabase:
    """
    In-memory database mô phỏng 100,000 ShortURL → LongURL mappings.
    Có artificial delay để mô phỏng network latency đến DB thật.
    """
    DB_SIZE = 100000
    DB_LATENCY_MS = 5   # Giả lập 5ms latency mỗi DB query

    def __init__(self):
        self._store = {}
        self._lock = threading.Lock()
        self._generate_data()

    def _generate_data(self):
        """Tạo 100K ShortURL → LongURL ngẫu nhiên."""
        domains = [
            "https://example.com", "https://github.com",
            "https://docs.python.org", "https://stackoverflow.com",
            "https://wikipedia.org", "https://youtube.com",
        ]
        for i in range(self.DB_SIZE):
            short = f"s{i:06d}"   # s000000 → s099999
            suffix = ''.join(random.choices(string.ascii_lowercase + string.digits, k=20))
            domain = domains[i % len(domains)]
            self._store[short] = f"{domain}/page/{suffix}"

        print(f"[DB] Generated {len(self._store):,} URL mappings")

    def get(self, key: str):
        # Mô phỏng DB latency
        import time
        time.sleep(self.DB_LATENCY_MS / 1000)
        with self._lock:
            return self._store.get(key)

    def put(self, key: str, value: str):
        with self._lock:
            self._store[key] = value

    def all_keys(self):
        return list(self._store.keys())

    def size(self):
        return len(self._store)