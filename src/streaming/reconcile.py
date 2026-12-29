"""Đối chiếu một lượt chạy: phát / Kafka / đọc / ghi / lỗi và từng _event_id (notebook 04, 07)."""
import glob
import os

import pandas as pd
import pyarrow.parquet as pq

from . import contract as C
from . import metrics as M
from . import runs as R


def load_outputs(spark, run_id):
    """valid DataFrame (Spark) + bảng ID đầu ra (pandas) của run."""
    from pyspark.sql import functions as F
    P = R.run_paths(run_id)
    if glob.glob(os.path.join(P["valid"], "_batch_id=*")):
        valid = spark.read.parquet(P["valid"])
    else:
        valid = spark.createDataFrame([], C.schema_from_spec(C.PAYLOAD_COLUMNS + C.SPARK_OUTPUT_METADATA))
    quar = (spark.read.parquet(P["quarantine"]).select("_event_id", "_kafka_partition", "_kafka_offset",
                                                       "_error_reasons", "_batch_id")
            if glob.glob(os.path.join(P["quarantine"], "_batch_id=*")) else None)
    ids = valid.select("_event_id", "_kafka_partition", "_kafka_offset", "_batch_id").withColumn("where", F.lit("valid"))
    if quar is not None:
        ids = ids.unionByName(quar.drop("_error_reasons").withColumn("where", F.lit("quarantine")))
    return valid, quar, ids.toPandas()


def run_end_offsets(run_id, topic, start_offsets, kafka_end):
    """Offset kết thúc của run: nơi run kế tiếp trên cùng topic bắt đầu, hoặc offset cuối của Kafka nếu là run mới nhất.

    Nhờ vậy đối chiếu lại run cũ không đếm nhầm message của các run sau.
    Báo lỗi (không ghi đè bằng chứng cũ) nếu Kafka không còn khoảng offset của run, ví dụ sau `docker compose down -v`.
    """
    end = dict(kafka_end)
    created = R.load_run(run_id)["created_at_utc"]
    later = [r for r in map(R.load_run, R.list_runs())
             if r.get("topic") == topic and r.get("starting_offsets") and r["created_at_utc"] > created]
    if later:
        nxt = min(later, key=lambda r: r["created_at_utc"])
        end = {int(p): o for p, o in nxt["starting_offsets"].items()}
    if any(kafka_end.get(p, 0) < o or end.get(p, 0) < o for p, o in start_offsets.items()):
        raise RuntimeError(f"Kafka trên máy này không còn dữ liệu của run {run_id} nên không đối chiếu lại được. "
                           "Xem kết quả đã lưu trong reports/.")
    return end


def reconcile_run(spark, run_id, bootstrap):
    from pyspark.sql import functions as F
    run = R.load_run(run_id)
    P = R.run_paths(run_id)

    dl_files = sorted(glob.glob(os.path.join(P["producer"], "deliveries_*.parquet")))
    if not dl_files:
        raise FileNotFoundError("Run này chưa có báo cáo Producer.")
    deliveries = pd.concat([pd.read_parquet(f).assign(attempt=i + 1) for i, f in enumerate(dl_files)],
                           ignore_index=True)
    delivered = deliveries[deliveries["error"].isna()].copy()

    start_offsets = {int(k): v for k, v in run["starting_offsets"].items()}
    end_offsets = run_end_offsets(run_id, run["topic"], start_offsets, R.kafka_end_offsets(bootstrap, run["topic"]))
    kafka_in_range = sum(end_offsets[p] - start_offsets.get(p, 0) for p in end_offsets)

    valid, quar, out_pd = load_outputs(spark, run_id)
    b = M.load_batch_metrics(run_id)
    att = M.load_attempts(run_id)
    replay_ids = pq.read_table(R.replay_flows_dir(run["replay_version"]), columns=["_event_id"]).to_pandas()["_event_id"]

    n_valid = int((out_pd["where"] == "valid").sum())
    n_quar = int((out_pd["where"] == "quarantine").sum())
    this_run = int(b["records_this_run"].sum()) if len(b) else 0
    flow = pd.DataFrame([
        ("1. Producer gửi (produce)", len(deliveries)),
        ("2. Kafka xác nhận đã ghi (delivered)", len(delivered)),
        ("3. Producer gửi lỗi", int(deliveries["error"].notna().sum())),
        ("4. Message trong Kafka thuộc khoảng offset của run", int(kafka_in_range)),
        ("5. Spark đọc vào (tổng các batch, lần thực thi cuối)", int(b["records_in"].sum()) if len(b) else 0),
        ("6. Spark nhận là của run này (header run_id)", this_run),
        ("7. Spark bỏ qua (không thuộc run)", int(b["records_skipped"].sum()) if len(b) else 0),
        ("8. Ghi hợp lệ (valid)", n_valid),
        ("9. Ghi quarantine", n_quar),
        ("10. Số lần thực thi batch (gồm chạy lại)", int(len(att))),
        ("11. Số batch có dữ liệu", int(len(b))),
    ], columns=["bước", "số bản ghi"])

    checks = []

    def check(name, ok, detail=""):
        checks.append({"kiểm tra": name, "kết quả": "ĐẠT" if ok else "KHÔNG ĐẠT", "chi tiết": detail})

    sent_ids = delivered["_event_id"]
    check("Producer: không có message gửi lỗi", bool(deliveries["error"].isna().all()),
          f"{int(deliveries['error'].notna().sum())} lỗi")
    check("Producer: mỗi _event_id được phát đúng 1 lần trong run", bool(sent_ids.is_unique),
          f"{int(sent_ids.duplicated().sum())} ID phát lặp")
    check("Kafka: số message trong khoảng offset của run = số Kafka xác nhận", kafka_in_range == len(delivered),
          f"{kafka_in_range:,} vs {len(delivered):,}")
    check("Spark: số đọc của run = số Kafka xác nhận", this_run == len(delivered), f"{this_run:,} vs {len(delivered):,}")
    check("Spark: số ghi (valid + quarantine) = số đọc của run", n_valid + n_quar == this_run,
          f"{n_valid + n_quar:,} vs {this_run:,}")

    counts = out_pd["_event_id"].value_counts()
    missing = sorted(set(sent_ids) - set(counts.index))
    extra = sorted(set(counts.index) - set(sent_ids))
    dups = counts[counts > 1]
    check("Mỗi ID dự kiến xuất hiện ĐÚNG 1 LẦN trong valid + quarantine", not missing and dups.empty,
          f"thiếu {len(missing)}, lặp {len(dups)}")
    check("Không có ID ngoài tập dự kiến", not extra, f"{len(extra)} ID lạ" + (f", ví dụ {extra[:3]}" if extra else ""))

    joined = delivered.merge(out_pd, on="_event_id", how="inner")
    pos_ok = (joined["partition"] == joined["_kafka_partition"]) & (joined["offset"] == joined["_kafka_offset"])
    check("Partition/offset Spark ghi = partition/offset Kafka xác nhận cho Producer", bool(pos_ok.all()),
          f"{int((~pos_ok).sum())} ID lệch vị trí")

    sent_unique = sent_ids.drop_duplicates()
    check("ID dự kiến = đúng N ID đầu tiên của tập replay", set(sent_unique) == set(replay_ids.iloc[:len(sent_unique)]),
          f"{len(sent_unique):,}/{len(replay_ids):,} ID của tập {run['replay_version']}")
    order_ok = all(g.sort_values("offset")["_event_id"].is_monotonic_increasing for _, g in delivered.groupby("partition"))
    check("Trong mỗi partition: offset tăng dần theo đúng thứ tự tập replay", order_ok,
          "Kafka bảo đảm thứ tự trong từng partition, không bảo đảm giữa các partition")

    ev_bad = valid.filter(F.unix_millis("event_time") != F.col("FLOW_START_MILLISECONDS")).count()
    check("event_time = FLOW_START_MILLISECONDS cho mọi bản ghi hợp lệ", ev_bad == 0, f"{ev_bad} bản ghi sai")
    check("Metadata ingest đầy đủ (_ingest_ts, _run_id, _batch_id)",
          valid.filter(F.col("_ingest_ts").isNull() | (F.col("_run_id") != run_id) | F.col("_batch_id").isNull()).count() == 0)

    result = pd.DataFrame(checks)
    if quar is not None:
        reasons = (quar.groupBy(F.explode("_error_reasons").alias("lý do")).count()
                   .orderBy(F.desc("count")).toPandas())
    else:
        reasons = pd.DataFrame(columns=["lý do", "count"])
    verdict = "PASS" if (result["kết quả"] == "ĐẠT").all() else "FAIL"
    return {"run": run, "flow": flow, "checks": result, "reasons": reasons, "verdict": verdict,
            "deliveries": deliveries, "outputs": out_pd}


def save_evidence(rec, report_dir):
    run_id = rec["run"]["run_id"]
    os.makedirs(report_dir, exist_ok=True)
    rec["checks"].to_csv(os.path.join(report_dir, f"reconciliation_{run_id}.csv"), index=False)
    rec["flow"].to_csv(os.path.join(report_dir, f"flow_counts_{run_id}.csv"), index=False)
    R.update_run(run_id, reconciliation=rec["verdict"])
    summary = M.summarize_run(run_id)
    R.write_json(os.path.join(report_dir, f"run_{run_id}.json"), {
        "run": R.load_run(run_id),
        "producer_summaries": M.load_producer_summaries(run_id),
        "flow_counts": dict(zip(rec["flow"]["bước"], rec["flow"]["số bản ghi"].astype(int))),
        "quarantine_reasons": dict(zip(rec["reasons"]["lý do"], rec["reasons"]["count"].astype(int))),
        "metrics_summary": summary,
        "verdict": rec["verdict"],
    })
    return summary
