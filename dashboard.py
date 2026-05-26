from flask import Flask, request, render_template

from simulation import run_simulation

app = Flask(__name__)


@app.route("/", methods=["GET", "POST"])
def index():
    result = None
    num_requests = 100000
    write_ratio = 0.05
    concurrency = 20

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
            result = (
                "Simulation completed successfully.\n\n"
                f"Requests: {num_requests}\n"
                f"Write ratio: {write_ratio}\n"
                f"Concurrency: {concurrency}\n\n"
                f"Report summary:\n{report}"
            )
        except Exception as exc:
            result = f"Simulation failed: {exc}"

    return render_template(
      "dashboard.html",
        result=result,
        num_requests=num_requests,
        write_ratio=write_ratio,
        concurrency=concurrency,
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
