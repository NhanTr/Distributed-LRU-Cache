import os
import json
from pathlib import Path

from flask import Flask, request, render_template
import requests

from simulation import run_simulation

app = Flask(__name__)


REPORT_PATH = Path("final_report.json")

# Node list (match node_server.ALL_NODES)
ALL_NODES = {
    "node_a": "http://localhost:8000",
    "node_b": "http://localhost:8001",
    "node_c": "http://localhost:8002",
}


def fetch_node_dumps(limit=10, include_db=False):
    """Query each node's /dump endpoint and return a dict of results.

    Returns: { node_id: { ok: True/False, data: {...} or error } }
    """
    out = {}
    for nid, base in ALL_NODES.items():
        url = f"{base}/dump?limit={limit}"
        if include_db:
            url += "&db=true"
        try:
            r = requests.get(url, timeout=1.0)
            r.raise_for_status()
            out[nid] = {"ok": True, "data": r.json()}
        except Exception as exc:
            out[nid] = {"ok": False, "error": str(exc)}
    return out


def load_report():
    if not REPORT_PATH.exists():
        return None
    try:
        with REPORT_PATH.open("r", encoding="utf-8") as report_file:
            return json.load(report_file)
    except Exception:
        return None


def build_report_view(report):
    if not report:
        return None

    exp1 = report.get("experiment_1_baseline", {})
    workload = exp1.get("workload", {})
    exp2 = report.get("experiment_2_cache_size", {})
    exp3 = report.get("experiment_3_gossip", {})

    exp2_results = exp2.get("results", [])
    best_exp2 = max(exp2_results, key=lambda item: item.get("hit_ratio", 0), default=None)
    worst_exp2 = min(exp2_results, key=lambda item: item.get("hit_ratio", 1), default=None)

    per_node = exp1.get("per_node", [])
    report_summary = {
        "overall_hit_ratio": exp1.get("overall_hit_ratio", 0),
        "total_requests": workload.get("total_requests"),
        "read_requests": workload.get("reads"),
        "update_requests": workload.get("writes"),
        "best_cache_size": best_exp2.get("cache_size") if best_exp2 else None,
        "best_cache_hit_ratio": best_exp2.get("hit_ratio") if best_exp2 else None,
        "worst_cache_size": worst_exp2.get("cache_size") if worst_exp2 else None,
        "worst_cache_hit_ratio": worst_exp2.get("hit_ratio") if worst_exp2 else None,
        "consistency_delay_ms": exp3.get("consistency_delay_ms"),
        "stale_reads_before_consistent": exp3.get("stale_reads_before_consistent"),
        "gossip_executed": exp3.get("executed", False),
        "total_nodes": len(per_node),
        "exp2_results": exp2_results,
        "per_node": per_node,
    }
    return report_summary


@app.route("/", methods=["GET", "POST"])
def index():
    result = None
    num_requests = 100000
    write_ratio = 0.05
    concurrency = 20
    report = load_report()

    if report:
        report_summary = build_report_view(report)
        result = "Loaded final_report.json"
    else:
        report_summary = None

    if request.method == "POST":
        num_requests = int(request.form.get("num_requests", num_requests))
        write_ratio = float(request.form.get("write_ratio", write_ratio))
        concurrency = int(request.form.get("concurrency", concurrency))

        try:
            report = run_simulation(
                num_requests=num_requests,
                write_ratio=write_ratio,
                concurrency=concurrency,
                output_path="final_report.json",
            )
            report_summary = build_report_view(report)
            result = (
                "Simulation completed successfully.\n\n"
                f"Requests: {num_requests}\n"
                f"Write ratio: {write_ratio}\n"
                f"Concurrency: {concurrency}\n\n"
                f"Report summary:\n{report}"
            )
        except Exception as exc:
            result = f"Simulation failed: {exc}"

    # Fetch per-node dump previews for the UI (non-blocking failures handled)
    node_previews = fetch_node_dumps(limit=10, include_db=False)

    return render_template(
        "dashboard.html",
        result=result,
        num_requests=num_requests,
        write_ratio=write_ratio,
        concurrency=concurrency,
        report=report,
        report_summary=report_summary,
        node_previews=node_previews,
    )


if __name__ == "__main__":
    dashboard_port = int(os.environ.get("DASHBOARD_PORT", "5001"))
    app.run(host="0.0.0.0", port=dashboard_port, debug=True)
