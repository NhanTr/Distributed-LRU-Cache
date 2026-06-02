"""Zipfian workload generator for the distributed cache simulation."""

import random
import time
import threading
import requests
from typing import List


class ZipfGenerator:
    """
    Tạo random index theo phân phối Zipf.
    Dùng thuật toán rejection sampling cho tốc độ cao.
    """

    def __init__(self, n: int, s: float = 1.0):
        """
        n: số phần tử (size của dataset)
        s: hệ số skew (s > 1 = đuôi dài hơn)
        """
        self.n = n
        self.s = s
        # Precompute normalization constant H_n,s = Σ(k=1..n) 1/k^s
        self.H = sum(1.0 / (k ** s) for k in range(1, n + 1))

    def sample(self) -> int:
        """Trả về một index từ 0..n-1 theo phân phối Zipf."""
        # Dùng Zeta distribution sampling
        u = random.random() * self.H
        cumulative = 0.0
        for k in range(1, self.n + 1):
            cumulative += 1.0 / (k ** self.s)
            if cumulative >= u:
                return k - 1   # 0-indexed
        return self.n - 1


class FastZipfGenerator:
    """
    Phiên bản nhanh hơn: precompute CDF rồi binary search.
    Dùng cho dataset lớn (100K entries).
    """

    def __init__(self, n: int, s: float = 1.0):
        self.n = n
        self.s = s
        print(f"[Zipf] Building CDF for n={n:,}, s={s}...")
        # Precompute CDF (cumulative distribution function)
        self.cdf = []
        total = 0.0
        for k in range(1, n + 1):
            total += 1.0 / (k ** s)
            self.cdf.append(total)
        # Normalize
        self.cdf = [v / total for v in self.cdf]
        print(f"[Zipf] CDF ready. Top 100 URLs = {self.cdf[99]*100:.1f}% of traffic")

    def sample(self) -> int:
        """Binary search trong CDF — O(log n)."""
        import bisect
        u = random.random()
        return bisect.bisect_left(self.cdf, u)


class WorkloadGenerator:
    """
    Tạo workload hỗn hợp:
            - 95% READ requests (lookup)
            - 5%  WRITE requests (update) → kích hoạt Gossip
    """

    def __init__(
        self,
        all_keys: List[str],
        node_urls: List[str],
        zipf_skew: float = 1.0,
        write_ratio: float = 0.05,
        num_requests: int = 500_000,
        concurrency: int = 10,
    ):
        self.keys = all_keys
        self.node_urls = node_urls
        self.write_ratio = write_ratio
        self.num_requests = num_requests
        self.concurrency = concurrency

        self.zipf = FastZipfGenerator(len(all_keys), s=zipf_skew)

        self.results = []
        self._lock = threading.Lock()
        self._version_counter = 0

    def _next_node_url(self) -> str:
        """Return the next node in round-robin order."""
        with self._lock:
            idx = len(self.results) % len(self.node_urls)
        return self.node_urls[idx]

    def _do_request(self):
        """Execute one read or write request against a node."""
        key_idx = self.zipf.sample()
        short_url = self.keys[min(key_idx, len(self.keys) - 1)]
        node_url = self._next_node_url()

        start = time.time()

        if random.random() < self.write_ratio:
            with self._lock:
                self._version_counter += 1
                version = self._version_counter
            try:
                resp = requests.post(f"{node_url}/update", json={
                    "short_url": short_url,
                    "new_long_url": f"https://updated.example.com/{short_url}",
                    "version": version,
                }, timeout=2)
                result_type = "write"
                source = "db"
            except Exception:
                return
        else:
            try:
                resp = requests.get(f"{node_url}/lookup/{short_url}", timeout=2)
                data = resp.json()
                result_type = "read"
                source = data.get("source", "unknown")
            except Exception:
                return

        latency_ms = (time.time() - start) * 1000

        with self._lock:
            self.results.append({
                "type": result_type,
                "source": source,
                "key": short_url,
                "latency_ms": latency_ms,
            })

    def run(self):
        """Run the workload concurrently and collect request stats."""
        print(f"\n[Workload] Bắt đầu {self.num_requests:,} requests...")
        print(f"  Write ratio : {self.write_ratio*100:.0f}%")
        print(f"  Concurrency : {self.concurrency} threads\n")

        start_time = time.time()
        threads = []
        semaphore = threading.Semaphore(self.concurrency)

        def worker():
            with semaphore:
                self._do_request()

        for i in range(self.num_requests):
            t = threading.Thread(target=worker)
            threads.append(t)
            t.start()

            if (i + 1) % 10_000 == 0:
                elapsed = time.time() - start_time
                done = len(self.results)
                print(f"  Progress: {done:,}/{self.num_requests:,} "
                      f"({done/self.num_requests*100:.0f}%) — {elapsed:.1f}s")

        for t in threads:
            t.join()

        elapsed = time.time() - start_time
        return self._compute_report(elapsed)

    def _compute_report(self, elapsed: float) -> dict:
        """Summarize request outcomes into a compact report."""
        reads = [r for r in self.results if r["type"] == "read"]
        writes = [r for r in self.results if r["type"] == "write"]

        cache_hits  = [r for r in reads if r["source"] == "cache"]
        cache_misses = [r for r in reads if r["source"] == "db"]

        total_reads = len(reads)
        hit_ratio = len(cache_hits) / total_reads if total_reads > 0 else 0

        avg_hit_latency  = sum(r["latency_ms"] for r in cache_hits)  / max(len(cache_hits), 1)
        avg_miss_latency = sum(r["latency_ms"] for r in cache_misses) / max(len(cache_misses), 1)

        report = {
            "total_requests": len(self.results),
            "reads": total_reads,
            "writes": len(writes),
            "cache_hits": len(cache_hits),
            "cache_misses": len(cache_misses),
            "hit_ratio": round(hit_ratio, 4),
            "avg_hit_latency_ms": round(avg_hit_latency, 2),
            "avg_miss_latency_ms": round(avg_miss_latency, 2),
            "throughput_rps": round(len(self.results) / elapsed, 1),
            "elapsed_sec": round(elapsed, 2),
        }

        print("\n" + "="*50)
        print("WORKLOAD SUMMARY")
        print("="*50)
        print(f"  Total requests    : {report['total_requests']:,}")
        print(f"  Reads             : {report['reads']:,}")
        print(f"  Writes            : {report['writes']:,}")
        print(f"  Cache hits        : {report['cache_hits']:,}")
        print(f"  Cache misses      : {report['cache_misses']:,}")
        print(f"  Hit ratio         : {hit_ratio*100:.2f}%")
        print(f"  Avg hit latency   : {avg_hit_latency:.1f} ms")
        print(f"  Avg miss latency  : {avg_miss_latency:.1f} ms")
        print(f"  Throughput        : {report['throughput_rps']:,} req/s")
        print("="*50)

        return report