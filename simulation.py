"""
Bước 5: Simulation Runner
Chạy thực nghiệm với các cấu hình khác nhau và sinh báo cáo.

Cách chạy:
  # Terminal 1 — Chạy 3 nodes
  NODE_ID=node_a PORT=8000 python node_server.py
  NODE_ID=node_b PORT=8001 python node_server.py
  NODE_ID=node_c PORT=8002 python node_server.py

  # Terminal 4 — Chạy simulation
  python simulation.py
"""

import time
import json
import argparse
import requests
import matplotlib
matplotlib.use("Agg")   # Non-interactive backend
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from workload import WorkloadGenerator
from database import FakeDatabase

NODE_URLS = [
    "http://localhost:8000",
    "http://localhost:8001",
    "http://localhost:8002",
]


def wait_for_nodes(node_urls, max_wait_seconds=30):
    """Chờ node sẵn sàng và chạy với những node đang online.

    Trả về (active_nodes, down_nodes). Nếu không có node nào online thì raise lỗi.
    """
    print(f"Waiting for nodes to start (discovering active nodes among {len(node_urls)})...")

    active_nodes = set()
    deadline = time.time() + max_wait_seconds

    while time.time() < deadline:
        for url in node_urls:
            if url in active_nodes:
                continue
            try:
                requests.get(f"{url}/stats", timeout=1)
                active_nodes.add(url)
                print(f"  ✓ {url} ready")
            except Exception:
                pass

        if len(active_nodes) == len(node_urls):
            break
        time.sleep(1)

    active_list = [url for url in node_urls if url in active_nodes]
    down_nodes = [url for url in node_urls if url not in active_nodes]

    if len(active_list) == 0:
        raise RuntimeError("No active nodes found. Please start at least one node server.")

    if down_nodes:
        print(f"  Down nodes (continue in degraded mode): {down_nodes}")

    return active_list, down_nodes


def reset_all_nodes(node_urls):
    """Reset metrics trên tất cả nodes."""
    for url in node_urls:
        requests.post(f"{url}/reset_stats", timeout=2)
    time.sleep(0.5)


def reset_node_metrics(node_urls):
    """Reset metrics nhưng giữ cache data để phục vụ warm-up phase."""
    for url in node_urls:
        requests.post(f"{url}/reset_stats", json={"clear_cache": False}, timeout=2)
    time.sleep(0.5)


def get_all_stats(node_urls):
    """Lấy stats từ tất cả nodes."""
    stats = []
    for url in node_urls:
        try:
            resp = requests.get(f"{url}/stats", timeout=2)
            stats.append(resp.json())
        except Exception:
            pass
    return stats


def experiment_1_baseline(
    all_keys,
    node_urls,
    num_requests=100_000,
    write_ratio=0.05,
    concurrency=20,
    warmup_requests=5_000,
):
    """
    Experiment 1: Hit ratio baseline với cache size = 10% dataset (10K)
    """
    print("\n" + "="*60)
    print("EXPERIMENT 1: Baseline Hit/Miss Ratio")
    print("  Cache size = 10,000 (10% of 100K dataset)")
    print(f"  Warm-up    = {warmup_requests:,} requests (read-only)")
    print(f"  Requests   = {num_requests:,}")
    print(f"  Write ratio= {write_ratio*100:.1f}%")
    print(f"  Concurrency= {concurrency}")
    print("="*60)

    reset_all_nodes(node_urls)

    # Warm-up phase: populate caches with hot keys, then reset metrics only.
    if warmup_requests > 0:
        print(f"\n[Warm-up phase: {warmup_requests:,} read-only requests...]")
        warmup = WorkloadGenerator(
            all_keys=all_keys,
            node_urls=node_urls,
            zipf_skew=1.0,
            write_ratio=0.0,
            num_requests=warmup_requests,
            concurrency=max(1, min(concurrency, 10)),
        )
        warmup.run()
        reset_node_metrics(node_urls)

    # Test phase
    print(f"\n[Test phase: {num_requests:,} requests...]")
    gen = WorkloadGenerator(
        all_keys=all_keys,
        node_urls=node_urls,
        zipf_skew=1.0,
        write_ratio=write_ratio,
        num_requests=num_requests,
        concurrency=concurrency,
    )
    report = gen.run()

    # Lấy per-node stats
    node_stats = get_all_stats(node_urls)
    for ns in node_stats:
        c = ns["cache"]
        print(f"\n  Node {ns['node']}: "
              f"hits={c['hits']:,}, misses={c['misses']:,}, "
              f"ratio={c['hit_ratio']*100:.1f}%")

    return report, node_stats


def experiment_2_cache_size_impact(all_keys):
    """
    Experiment 2: Tác động của cache size lên hit ratio
    Test các mức: 1%, 5%, 10%, 20%, 30% của dataset
    """
    print("\n" + "="*60)
    print("EXPERIMENT 2: Cache Size Impact")
    print("="*60)

    cache_sizes = [1000, 5000, 10000, 20000, 30000]  # 1%,5%,10%,20%,30%
    results = []

    for size in cache_sizes:
        print(f"\n  Testing cache_size={size:,} ({size//1000}% of dataset)...")

        # Đây là thực nghiệm local (không cần restart nodes)
        # Ta simulate bằng cách chạy offline workload với LRU cache
        from lru_cache import LRUCache
        from workload import FastZipfGenerator
        import random

        local_cache = LRUCache(capacity=size)

        # Tạo fake DB
        fake_db = {f"s{i:06d}": f"https://example.com/page/{i}" for i in range(100_000)}

        zipf = FastZipfGenerator(100_000, s=1.0)
        keys = list(fake_db.keys())

        hits = 0
        misses = 0
        N = 50_000

        for _ in range(N):
            k = keys[zipf.sample()]
            if local_cache.get(k) is not None:
                hits += 1
            else:
                misses += 1
                local_cache.put(k, fake_db[k])

        hit_ratio = hits / (hits + misses)
        results.append({
            "cache_size": size,
            "pct": size / 1000,   # % of 100K
            "hit_ratio": hit_ratio,
            "hits": hits,
            "misses": misses,
        })
        print(f"    Hit ratio: {hit_ratio*100:.1f}%")

    return results


def experiment_3_gossip_consistency(all_keys, node_urls):
    """
    Experiment 3: Đo inconsistency window của Gossip
    Kịch bản: Update URL tại Node A, đo thời gian đến khi Node C evict cache
    """
    print("\n" + "="*60)
    print("EXPERIMENT 3: Gossip Consistency Delay")
    print("="*60)

    if len(node_urls) < 2:
        raise RuntimeError("Experiment 3 cần ít nhất 2 nodes active")

    source_node = node_urls[0]
    target_node = node_urls[-1]
    helper_node = node_urls[1] if len(node_urls) > 2 else None

    # Chọn một key để test
    test_key = all_keys[0]   # s000000 (URL phổ biến nhất)

    # Bước 1: Đọc URL gốc từ Node A để đưa vào cache của A
    resp_a = requests.get(f"{source_node}/lookup/{test_key}")
    original = resp_a.json()["long_url"]
    print(f"\n  Test key: {test_key}")
    print(f"  Original URL: {original}")

    # Đợi cache warm-up lan sang Node B, C (gửi request đến B và C)
    if helper_node:
        requests.get(f"{helper_node}/lookup/{test_key}")
    requests.get(f"{target_node}/lookup/{test_key}")
    time.sleep(0.2)

    # Bước 2: Update tại Node A → Gossip được publish
    update_time = time.time()
    new_url = "https://NEW-URL-UPDATED.example.com/new-target"
    requests.post(f"{source_node}/update", json={
        "short_url": test_key,
        "new_long_url": new_url,
        "version": int(update_time * 1000),
    })
    print(f"\n  Updated at Node A: {new_url}")

    # Bước 3: Poll Node C liên tục cho đến khi nó trả về URL mới
    print("  Polling Node C for consistency...")
    stale_count = 0
    consistent = False
    for attempt in range(50):   # max 5 giây
        time.sleep(0.1)
        resp_c = requests.get(f"{target_node}/lookup/{test_key}")
        data_c = resp_c.json()
        if data_c["long_url"] == new_url:
            delay_ms = (time.time() - update_time) * 1000
            print(f"  ✓ Node C consistent after {delay_ms:.0f}ms ({attempt+1} polls)")
            consistent = True
            return {"delay_ms": delay_ms, "stale_reads": stale_count}
        else:
            stale_count += 1

    print("  ✗ Node C NOT consistent after 5 seconds!")
    return {"delay_ms": 5000, "stale_reads": stale_count}


def plot_cache_size_impact(results, output_path):
    """Vẽ biểu đồ Hit Ratio vs Cache Size."""
    sizes = [r["cache_size"] for r in results]
    ratios = [r["hit_ratio"] * 100 for r in results]
    pcts = [r["pct"] for r in results]

    fig, ax = plt.subplots(figsize=(8, 5))
    ax.plot(pcts, ratios, "o-", color="#534AB7", linewidth=2.5,
            markersize=8, markerfacecolor="white", markeredgewidth=2)

    for i, (x, y, s) in enumerate(zip(pcts, ratios, sizes)):
        ax.annotate(f"{y:.1f}%", (x, y), textcoords="offset points",
                    xytext=(0, 12), ha="center", fontsize=10, color="#3C3489")

    ax.axhline(y=80, color="#0F6E56", linestyle="--", alpha=0.5, linewidth=1)
    ax.text(pcts[-1], 81, "80% target", ha="right", color="#0F6E56", fontsize=9)

    ax.set_xlabel("Cache Size (% of dataset)", fontsize=11)
    ax.set_ylabel("Hit Ratio (%)", fontsize=11)
    ax.set_title("Cache Size vs Hit Ratio\n(Zipf s=1.0, 100K URLs, 50K requests)", fontsize=12)
    ax.set_ylim(0, 100)
    ax.grid(True, alpha=0.3)
    ax.set_facecolor("#fafafa")

    plt.tight_layout()
    plt.savefig(output_path, dpi=150, bbox_inches="tight")
    print(f"\n  Chart saved: {output_path}")
    plt.close()


def generate_final_report(exp1, exp2, exp3, output_path, warmup_requests=0):
    """Tạo báo cáo JSON tổng hợp."""
    workload_summary = {
        "warmup_requests": warmup_requests,
        "total_requests": exp1[0]["total_requests"],
        "reads": exp1[0]["reads"],
        "writes": exp1[0]["writes"],
        "hit_ratio": exp1[0]["hit_ratio"],
        "throughput_rps": exp1[0]["throughput_rps"],
        "elapsed_sec": exp1[0]["elapsed_sec"],
    }

    report = {
        "experiment_1_baseline": {
            "description": "Hit/Miss ratio với cache_size=10K (10% of 100K dataset) + warm-up phase",
            "overall_hit_ratio": exp1[0]["hit_ratio"],
            "workload": workload_summary,
            "per_node": [
                {
                    "node": ns["node"],
                    "hits": ns["cache"]["hits"],
                    "misses": ns["cache"]["misses"],
                    "hit_ratio": ns["cache"]["hit_ratio"],
                }
                for ns in exp1[1]
            ],
        },
        "experiment_2_cache_size": {
            "description": "Tác động của cache size lên hit ratio",
            "results": exp2,
        },
        "experiment_3_gossip": (
            {
                "description": "Gossip propagation delay và inconsistency window",
                "consistency_delay_ms": exp3["delay_ms"],
                "stale_reads_before_consistent": exp3["stale_reads"],
                "executed": True,
            }
            if exp3 is not None
            else {
                "description": "Gossip propagation delay và inconsistency window",
                "executed": False,
                "reason": "Need at least 2 active nodes",
            }
        ),
    }

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    print(f"\n[Report] Saved to {output_path}")
    return report


def save_report(report, output_path):
    """Ghi report ra file JSON."""
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    print(f"\n[Report] Saved to {output_path}")
    return report


def run_simulation(
    num_requests=100_000,
    write_ratio=0.05,
    concurrency=20,
    warmup_requests=5_000,
    output_path="final_report.json",
):
    """Chạy toàn bộ pipeline simulation với tham số workload tùy chỉnh."""
    print("╔════════════════════════════════════════╗")
    print("║   Distributed LRU Cache Simulation     ║")
    print("║   URL Shortener — Gossip Protocol      ║")
    print("╚════════════════════════════════════════╝")

    db = FakeDatabase()
    all_keys = db.all_keys()

    active_nodes, _ = wait_for_nodes(NODE_URLS, max_wait_seconds=30)

    print(f"\n[Info] Active nodes for this run: {active_nodes}")

    exp2_results = experiment_2_cache_size_impact(all_keys)
    plot_cache_size_impact(exp2_results, "cache_size_impact.png")

    exp1_real = experiment_1_baseline(
        all_keys,
        active_nodes,
        num_requests=num_requests,
        write_ratio=write_ratio,
        concurrency=concurrency,
        warmup_requests=warmup_requests,
    )

    exp3_real = None
    if len(active_nodes) >= 2:
        exp3_real = experiment_3_gossip_consistency(all_keys, active_nodes)
    else:
        print("\n[Info] Skip EXPERIMENT 3: need at least 2 active nodes")

    report = generate_final_report(exp1_real, exp2_results, exp3_real, output_path, warmup_requests=warmup_requests)

    print("\n✅ Simulation complete!")
    print("   Xem: cache_size_impact.png và final_report.json")
    return report


def run_selected_scenario(
    scenario="baseline",
    num_requests=100_000,
    write_ratio=0.05,
    concurrency=20,
    warmup_requests=5_000,
    output_path="final_report.json",
):
    """Chạy đúng một scenario thay vì toàn bộ pipeline."""
    print("╔════════════════════════════════════════╗")
    print("║   Distributed LRU Cache Simulation     ║")
    print("║   Single Scenario Mode                 ║")
    print("╚════════════════════════════════════════╝")

    db = FakeDatabase()
    all_keys = db.all_keys()
    active_nodes, _ = wait_for_nodes(NODE_URLS, max_wait_seconds=30)
    print(f"\n[Info] Active nodes for this run: {active_nodes}")

    report = {"scenario": scenario}

    if scenario == "baseline":
        exp1_real = experiment_1_baseline(
            all_keys,
            active_nodes,
            num_requests=num_requests,
            write_ratio=write_ratio,
            concurrency=concurrency,
            warmup_requests=warmup_requests,
        )
        report.update({
            "experiment_1_baseline": {
                "description": "Hit/Miss ratio với cache_size=10K (10% of 100K dataset) + warm-up phase",
                "overall_hit_ratio": exp1_real[0]["hit_ratio"],
                "workload": {
                    "warmup_requests": warmup_requests,
                    "total_requests": exp1_real[0]["total_requests"],
                    "reads": exp1_real[0]["reads"],
                    "writes": exp1_real[0]["writes"],
                    "hit_ratio": exp1_real[0]["hit_ratio"],
                    "throughput_rps": exp1_real[0]["throughput_rps"],
                    "elapsed_sec": exp1_real[0]["elapsed_sec"],
                },
                "per_node": [
                    {
                        "node": ns["node"],
                        "hits": ns["cache"]["hits"],
                        "misses": ns["cache"]["misses"],
                        "hit_ratio": ns["cache"]["hit_ratio"],
                    }
                    for ns in exp1_real[1]
                ],
            }
        })
        save_report(report, output_path)
        return report

    if scenario == "cache_size":
        exp2_results = experiment_2_cache_size_impact(all_keys)
        plot_cache_size_impact(exp2_results, "cache_size_impact.png")
        report.update({
            "experiment_2_cache_size": {
                "description": "Tác động của cache size lên hit ratio",
                "results": exp2_results,
            }
        })
        save_report(report, output_path)
        return report

    if scenario == "gossip":
        if len(active_nodes) < 2:
            report.update({
                "experiment_3_gossip": {
                    "description": "Gossip propagation delay và inconsistency window",
                    "executed": False,
                    "reason": "Need at least 2 active nodes",
                }
            })
            save_report(report, output_path)
            return report

        exp3_real = experiment_3_gossip_consistency(all_keys, active_nodes)
        report.update({
            "experiment_3_gossip": {
                "description": "Gossip propagation delay và inconsistency window",
                "consistency_delay_ms": exp3_real["delay_ms"],
                "stale_reads_before_consistent": exp3_real["stale_reads"],
                "executed": True,
            }
        })
        save_report(report, output_path)
        return report

    raise ValueError(f"Unknown scenario: {scenario}")


# ------------------------------------------------------------------
# Main
# ------------------------------------------------------------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Distributed LRU Cache simulation runner")
    parser.add_argument("--scenario", type=str, default="all", choices=["all", "baseline", "cache_size", "gossip"], help="Which scenario to run")
    parser.add_argument("--num-requests", type=int, default=100_000, help="Total requests for Experiment 1")
    parser.add_argument("--write-ratio", type=float, default=0.05, help="Write ratio for Experiment 1, e.g. 0.05")
    parser.add_argument("--concurrency", type=int, default=20, help="Concurrency for Experiment 1")
    parser.add_argument("--warmup-requests", type=int, default=5000, help="Warm-up requests before Experiment 1")
    parser.add_argument("--output", type=str, default="final_report.json", help="Output report path")
    args = parser.parse_args()

    if args.scenario == "all":
        run_simulation(
            num_requests=args.num_requests,
            write_ratio=args.write_ratio,
            concurrency=args.concurrency,
            warmup_requests=args.warmup_requests,
            output_path=args.output,
        )
    else:
        run_selected_scenario(
            scenario=args.scenario,
            num_requests=args.num_requests,
            write_ratio=args.write_ratio,
            concurrency=args.concurrency,
            warmup_requests=args.warmup_requests,
            output_path=args.output,
        )