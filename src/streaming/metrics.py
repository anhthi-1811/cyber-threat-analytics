"""Bảng metrics chuẩn hoá của nhánh Streaming (Tuần 3).

Hai mức:
  1. **Batch metrics**: mỗi micro-batch một bản ghi, ghi trong
     data/streaming/runs/<run_id>/metrics/batch_<n>.json (Consumer ghi).
  2. **Run summary**: mỗi lượt chạy một bản ghi, tính từ batch metrics + báo cáo Producer,
     ghi ở runs/<run_id>/metrics_summary.json và gộp mọi run vào reports/streaming_metrics.csv.

Đơn vị và khoảng đo của từng chỉ số nằm trong BATCH_METRICS / RUN_METRICS bên dưới;
docs/streaming_metrics.md được viết từ chính hai bảng này.
"""
import glob
import json
import os

import pandas as pd

from . import runs as R

# (tên cột, đơn vị, ý nghĩa / khoảng đo)
BATCH_METRICS = [
    ("run_id", "-", "Lượt chạy"),
    ("batch_id", "-", "Micro-batch của Spark (tăng dần trong một checkpoint)"),
    ("attempt", "lần", "Lần thực thi batch này (> 1 nghĩa là batch được chạy lại sau sự cố/restart)"),
    ("batch_start_utc", "ISO-8601 UTC", "Lúc foreachBatch bắt đầu xử lý batch"),
    ("batch_end_utc", "ISO-8601 UTC", "Lúc ghi xong valid + quarantine của batch"),
    ("records_in", "bản ghi", "Số message Spark đọc từ Kafka trong batch"),
    ("records_this_run", "bản ghi", "Số message có header run_id = run này"),
    ("records_valid", "bản ghi", "Số bản ghi hợp lệ đã ghi"),
    ("records_quarantine", "bản ghi", "Số bản ghi lỗi đã ghi vào quarantine"),
    ("records_skipped", "bản ghi", "Số message không thuộc run (bị bỏ qua)"),
    ("processing_time_s", "giây", "Processing latency của batch = batch_end - batch_start (đọc, parse, kiểm tra, ghi)"),
    ("throughput_rps", "bản ghi/giây", "Processing throughput = records_in / processing_time_s"),
    ("e2e_latency_avg_ms", "ms", "Độ trễ đầu-cuối trung bình: lúc Producer gửi -> lúc batch ghi xong (gồm chờ trong Kafka và chờ trigger)"),
    ("e2e_latency_p50_ms", "ms", "Trung vị độ trễ đầu-cuối trong batch (xấp xỉ, percentile_approx)"),
    ("e2e_latency_p95_ms", "ms", "Phân vị 95 độ trễ đầu-cuối trong batch (xấp xỉ)"),
    ("e2e_latency_max_ms", "ms", "Độ trễ đầu-cuối lớn nhất trong batch"),
    ("kafka_offsets", "{partition: [min, max]}", "Khoảng offset Kafka mà batch đã đọc"),
    ("trigger_interval_s", "giây", "Chu kỳ trigger của query"),
    ("max_offsets_per_trigger", "bản ghi", "Giới hạn số message mỗi batch"),
]

RUN_METRICS = [
    ("run_id", "-", "Lượt chạy"),
    ("replay_version", "-", "Phiên bản tập replay"),
    ("status", "-", "Trạng thái run lúc tổng hợp"),
    ("run_purpose", "-", "Mục đích run: replay (lượt replay thường) / benchmark:<kịch bản> / restart_test"),
    ("reconciliation", "-", "Kết quả đối chiếu (PASS/FAIL) nếu đã chạy notebook 04"),
    ("producer_target_rate_rps", "bản ghi/giây", "Tốc độ phát đặt cho Producer (None = tối đa)"),
    ("producer_achieved_rate_rps", "bản ghi/giây", "Tốc độ phát thực tế = sent / thời gian Producer chạy"),
    ("producer_sent", "bản ghi", "Tổng số message Producer gửi (mọi lần chạy Producer trong run)"),
    ("producer_failed", "bản ghi", "Số message Kafka báo gửi lỗi"),
    ("batches", "batch", "Số micro-batch có dữ liệu"),
    ("batch_executions", "lần", "Tổng số lần thực thi batch (gồm cả chạy lại)"),
    ("query_restarts", "lần", "Số lần khởi động lại query trên cùng checkpoint"),
    ("records_this_run", "bản ghi", "Tổng bản ghi thuộc run Spark đã xử lý"),
    ("records_valid", "bản ghi", "Tổng bản ghi hợp lệ"),
    ("records_quarantine", "bản ghi", "Tổng bản ghi lỗi"),
    ("records_skipped", "bản ghi", "Tổng message bị bỏ qua (không thuộc run)"),
    ("measure_start_utc", "ISO-8601 UTC", "Khoảng đo: batch đầu tiên bắt đầu"),
    ("measure_end_utc", "ISO-8601 UTC", "Khoảng đo: batch cuối cùng ghi xong"),
    ("wall_time_s", "giây", "measure_end - measure_start (gồm cả thời gian chờ trigger và thời gian dừng khi restart)"),
    ("throughput_overall_rps", "bản ghi/giây", "records_this_run / wall_time_s: tốc độ cả luồng"),
    ("throughput_processing_rps", "bản ghi/giây", "records_this_run / tổng processing_time_s: năng lực xử lý thuần của Spark"),
    ("processing_time_p50_s", "giây", "Trung vị processing_time_s qua các batch"),
    ("processing_time_p95_s", "giây", "Phân vị 95 processing_time_s qua các batch"),
    ("e2e_latency_avg_ms", "ms", "Trung bình độ trễ đầu-cuối, có trọng số theo records_valid của batch"),
    ("e2e_latency_p50_ms", "ms", "Trung vị của e2e_latency_p50_ms các batch (xấp xỉ)"),
    ("e2e_latency_p95_ms", "ms", "Phân vị 95 của e2e_latency_p95_ms các batch (xấp xỉ)"),
    ("e2e_latency_max_ms", "ms", "Lớn nhất của e2e_latency_max_ms các batch"),
    ("trigger_interval_s", "giây", "Chu kỳ trigger"),
    ("max_offsets_per_trigger", "bản ghi", "Giới hạn message mỗi batch"),
]


# Tên cột của metrics Tuần 2 -> tên chuẩn Tuần 3 (để đọc được các run cũ)
_LEGACY = {
    "rows_in": "records_in", "rows_this_run": "records_this_run", "rows_valid": "records_valid",
    "rows_quarantine": "records_quarantine", "rows_skipped_other_run": "records_skipped",
    "duration_s": "processing_time_s", "rows_per_s": "throughput_rps",
    "e2e_avg_ms": "e2e_latency_avg_ms", "e2e_p50_ms": "e2e_latency_p50_ms",
    "e2e_p95_ms": "e2e_latency_p95_ms", "e2e_max_ms": "e2e_latency_max_ms",
}


def load_batch_metrics(run_id):
    files = sorted(glob.glob(os.path.join(R.run_paths(run_id)["metrics"], "batch_*.json")))
    df = pd.DataFrame([R.read_json(f) for f in files]).rename(columns=_LEGACY)
    if len(df) and "attempt" not in df:
        df["attempt"] = 1
    return df


def load_attempts(run_id):
    path = os.path.join(R.run_paths(run_id)["metrics"], "attempts.jsonl")
    if not os.path.exists(path):
        return pd.DataFrame(columns=["batch_id", "attempt", "started_at_utc"])
    with open(path, encoding="utf-8") as fh:
        return pd.DataFrame([json.loads(line) for line in fh if line.strip()])


def load_producer_summaries(run_id):
    files = sorted(glob.glob(os.path.join(R.run_paths(run_id)["producer"], "summary_*.json")))
    return [R.read_json(f) for f in files]


def _seconds(text):
    try:
        n, unit = str(text).split()
        return float(n) * (60 if unit.startswith("min") else 1)
    except (ValueError, AttributeError):
        return None


def run_purpose(run):
    """Phân loại run để bên dùng bảng metrics lọc được: benchmark và thử restart không phải lượt replay thường."""
    if run.get("benchmark_scenario"):
        return f"benchmark:{run['benchmark_scenario']}"
    if run.get("restart_test") or str(run.get("note") or "").startswith("restart test"):
        return "restart_test"
    return "replay"


def summarize_run(run_id, save=True):
    run = R.load_run(run_id)
    b = load_batch_metrics(run_id)
    att = load_attempts(run_id)
    prods = load_producer_summaries(run_id)
    out = {
        "run_id": run_id,
        "replay_version": run.get("replay_version"),
        "status": run.get("status"),
        "run_purpose": run_purpose(run),
        "reconciliation": run.get("reconciliation"),
        "producer_target_rate_rps": prods[-1]["target_rate"] if prods else None,
        "producer_achieved_rate_rps": (round(sum(p["sent"] for p in prods) / sum(p["elapsed_s"] for p in prods), 1)
                                       if prods and sum(p["elapsed_s"] for p in prods) else None),
        "producer_sent": sum(p["sent"] for p in prods),
        "producer_failed": sum(p["failed"] for p in prods),
        "batches": int(len(b)),
        "batch_executions": int(len(att)) if len(att) else int(len(b)),
        "query_restarts": max(len(run.get("query_starts", [])) - 1, 0),
        "trigger_interval_s": run.get("trigger_interval_s") or _seconds(run.get("trigger_interval")),
        "max_offsets_per_trigger": run.get("max_offsets_per_trigger"),
    }
    if len(b):
        start = pd.to_datetime(b["batch_start_utc"], utc=True, format="ISO8601")
        end = pd.to_datetime(b["batch_end_utc"], utc=True, format="ISO8601")
        wall = (end.max() - start.min()).total_seconds()
        n = int(b["records_this_run"].sum())
        nv = b["records_valid"].fillna(0)
        out.update({
            "records_this_run": n,
            "records_valid": int(nv.sum()),
            "records_quarantine": int(b["records_quarantine"].sum()),
            "records_skipped": int(b["records_skipped"].sum()),
            "measure_start_utc": start.min().isoformat(),
            "measure_end_utc": end.max().isoformat(),
            "wall_time_s": round(wall, 2),
            "throughput_overall_rps": round(n / wall, 1) if wall else None,
            "throughput_processing_rps": round(float(n / b["processing_time_s"].sum()), 1),
            "processing_time_p50_s": round(float(b["processing_time_s"].quantile(0.5)), 3),
            "processing_time_p95_s": round(float(b["processing_time_s"].quantile(0.95)), 3),
            "e2e_latency_avg_ms": (round(float((b["e2e_latency_avg_ms"].fillna(0) * nv).sum() / nv.sum()), 1)
                                   if nv.sum() else None),
            "e2e_latency_p50_ms": round(float(b["e2e_latency_p50_ms"].median()), 1),
            "e2e_latency_p95_ms": round(float(b["e2e_latency_p95_ms"].quantile(0.95)), 1),
            "e2e_latency_max_ms": round(float(b["e2e_latency_max_ms"].max()), 1),
        })
    out = {name: out.get(name) for name, _, _ in RUN_METRICS}
    if save:
        R.write_json(os.path.join(R.run_paths(run_id)["base"], "metrics_summary.json"), out)
    return out


def build_metrics_table(save_csv=True):
    """Bảng metrics chuẩn của mọi run -> reports/streaming_metrics.csv.

    Run có trong CSV nhưng không có dữ liệu trên máy này (dữ liệu không đưa lên Git) được giữ nguyên dòng cũ.
    """
    path = os.path.join(R.WORK, "reports", "streaming_metrics.csv")
    names = [n for n, _, _ in RUN_METRICS]
    df = pd.DataFrame([summarize_run(r) for r in R.list_runs()], columns=names)
    if os.path.exists(path):
        old = pd.read_csv(path).reindex(columns=names)
        old = old[~old["run_id"].isin(df["run_id"])]
        if len(old):
            df = (pd.concat([old, df], ignore_index=True) if len(df) else old)
            df = df.sort_values("run_id", ignore_index=True)
    for c in ("producer_target_rate_rps", "max_offsets_per_trigger"):
        df[c] = pd.to_numeric(df[c]).astype("Int64")   # giữ số nguyên khi có ô trống (tốc độ tối đa)
    if save_csv:
        os.makedirs(os.path.join(R.WORK, "reports"), exist_ok=True)
        df.to_csv(path, index=False)
    return df


def units_table(spec):
    return pd.DataFrame(spec, columns=["chỉ số", "đơn vị", "ý nghĩa / khoảng đo"])
