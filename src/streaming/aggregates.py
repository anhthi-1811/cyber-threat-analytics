"""Bảng tổng hợp theo khung thời gian cố định cho Dashboard (Tuần 3).

Theo kế hoạch: trong 4 tuần đầu, tổng hợp bằng cách ĐỌC Parquet đầu ra sau replay (batch),
chưa dùng window có trạng thái + watermark (để sau tuần 4).

Nhịp cập nhật: chạy build_aggregates() sau mỗi lượt replay, hoặc định kỳ trong lúc query đang chạy.
Mỗi lần chạy tính lại TOÀN BỘ từ valid/ + quarantine/ của run và ghi đè, nên kết quả luôn nhất quán
với đầu ra tại thời điểm chạy. Chỉ đọc batch đã ghi xong (có file _SUCCESS).

Đầu ra: data/streaming/runs/<run_id>/aggregates/
  stream_flow_counts_by_event_time/   theo khung event_time (mặc định 1 giờ UTC) x Label x Attack
  stream_flow_counts_by_ingest_time/  theo khung thời điểm Spark xử lý (mặc định 1 phút) x Label
  _manifest.json                      thời điểm tính, khung thời gian, số bản ghi đầu vào, kiểm tra tổng
"""
import glob
import os

from . import runs as R

TABLES = {
    "stream_flow_counts_by_event_time": "Số flow theo khung event_time (UTC) × Label × Attack, kèm tổng byte/gói tin",
    "stream_flow_counts_by_ingest_time": "Số flow Spark xử lý theo khung thời gian xử lý (UTC) × Label, kèm số bản ghi lỗi",
}


def _complete_batch_dirs(root):
    return sorted(d for d in glob.glob(os.path.join(root, "_batch_id=*"))
                  if os.path.exists(os.path.join(d, "_SUCCESS")))


def aggregates_dir(run_id):
    return os.path.join(R.run_paths(run_id)["base"], "aggregates")


def build_aggregates(spark, run_id, event_window="1 hour", ingest_window="1 minute"):
    from pyspark.sql import functions as F
    P = R.run_paths(run_id)
    vdirs = _complete_batch_dirs(P["valid"])
    if not vdirs:
        raise FileNotFoundError(f"Run {run_id} chưa có batch hợp lệ nào ghi xong")
    valid = spark.read.option("basePath", P["valid"]).parquet(*vdirs)
    qdirs = _complete_batch_dirs(P["quarantine"])
    quar = spark.read.option("basePath", P["quarantine"]).parquet(*qdirs) if qdirs else None

    by_event = (valid.groupBy(F.window("event_time", event_window).alias("w"), "Label", "Attack")
                .agg(F.count("*").alias("flows"),
                     F.sum(F.col("IN_BYTES") + F.col("OUT_BYTES")).alias("bytes"),
                     F.sum(F.col("IN_PKTS") + F.col("OUT_PKTS")).alias("packets"))
                .select(F.col("w.start").alias("window_start_utc"), F.col("w.end").alias("window_end_utc"),
                        F.lit(event_window).alias("window_size"), "Label", "Attack", "flows", "bytes", "packets",
                        F.lit(run_id).alias("_run_id"))
                .orderBy("window_start_utc", "Label", "Attack"))

    v_ing = (valid.groupBy(F.window("_ingest_ts", ingest_window).alias("w"))
             .agg(F.count("*").alias("flows"),
                  F.sum((F.col("Label") == 1).cast("long")).alias("attack_flows"),
                  F.sum((F.col("Label") == 0).cast("long")).alias("benign_flows")))
    if quar is not None:
        q_ing = quar.groupBy(F.window("_ingest_ts", ingest_window).alias("w")).agg(F.count("*").alias("quarantined"))
        v_ing = v_ing.join(q_ing, "w", "full_outer")
    else:
        v_ing = v_ing.withColumn("quarantined", F.lit(0).cast("long"))
    by_ingest = (v_ing.select(F.col("w.start").alias("window_start_utc"), F.col("w.end").alias("window_end_utc"),
                              F.lit(ingest_window).alias("window_size"),
                              F.coalesce("flows", F.lit(0)).alias("flows"),
                              F.coalesce("attack_flows", F.lit(0)).alias("attack_flows"),
                              F.coalesce("benign_flows", F.lit(0)).alias("benign_flows"),
                              F.coalesce("quarantined", F.lit(0)).alias("quarantined"),
                              F.lit(run_id).alias("_run_id"))
                 .orderBy("window_start_utc"))

    out = aggregates_dir(run_id)
    by_event.coalesce(1).write.mode("overwrite").parquet(os.path.join(out, "stream_flow_counts_by_event_time"))
    by_ingest.coalesce(1).write.mode("overwrite").parquet(os.path.join(out, "stream_flow_counts_by_ingest_time"))

    n_valid = valid.count()
    n_quar = quar.count() if quar is not None else 0
    e = spark.read.parquet(os.path.join(out, "stream_flow_counts_by_event_time"))
    i = spark.read.parquet(os.path.join(out, "stream_flow_counts_by_ingest_time"))
    sum_e = e.agg(F.sum("flows")).first()[0] or 0
    sum_i = i.agg(F.sum("flows")).first()[0] or 0
    sum_q = i.agg(F.sum("quarantined")).first()[0] or 0
    manifest = {
        "run_id": run_id,
        "built_at_utc": R.utc_now_iso(),
        "run_status_at_build": R.load_run(run_id).get("status"),
        "event_window": event_window,
        "ingest_window": ingest_window,
        "batches_read": len(vdirs),
        "valid_records": n_valid,
        "quarantine_records": n_quar,
        "tables": {name: {"path": os.path.relpath(os.path.join(out, name), R.WORK), "description": desc}
                   for name, desc in TABLES.items()},
        "checks": {
            "event_time_table_sum_equals_valid": int(sum_e) == n_valid,
            "ingest_time_table_sum_equals_valid": int(sum_i) == n_valid,
            "ingest_time_quarantine_sum_equals_quarantine": int(sum_q) == n_quar,
        },
        "update_cadence": "Tính lại toàn bộ sau mỗi lượt replay (hoặc định kỳ khi query đang chạy); ghi đè.",
    }
    R.write_json(os.path.join(out, "_manifest.json"), manifest)
    return manifest
