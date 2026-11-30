"""Phần lõi của Consumer Spark Structured Streaming (dùng chung cho notebook 03 và 07).

  build_spark(...)        tạo SparkSession (kèm thư viện spark-sql-kafka)
  create_run(...)         tạo lượt chạy mới, ghi offset bắt đầu
  start_query(...)        khởi động (hoặc chạy tiếp) query của một run trên checkpoint của run
  wait_until_caught_up()  chờ tới khi Spark xử lý hết message của run trong Kafka

Thiết kế chống trùng khi restart:
  - Mỗi micro-batch ghi vào valid/_batch_id=<n>/ và quarantine/_batch_id=<n>/ ở chế độ overwrite.
  - Spark ghi offset của batch vào checkpoint TRƯỚC khi chạy và ghi "commit" SAU khi foreachBatch
    trả về. Nếu bị ngắt ở giữa, lần chạy sau thực thi lại đúng batch đó với đúng offset đó,
    nên ghi đè đúng thư mục cũ thay vì sinh bản sao.
"""
import datetime as dt
import json
import os
import re
import time

from . import contract as C
from . import runs as R


def build_spark(app_name, with_kafka=True, driver_memory="2g"):
    import pyspark
    from pyspark.sql import SparkSession
    v = pyspark.__version__
    scala = "2.13" if v.startswith("4.") else "2.12"
    b = (SparkSession.builder.appName(app_name).master("local[*]")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.driver.memory", driver_memory))
    if with_kafka:
        b = b.config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{v}")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _interval_seconds(text):
    m = re.match(r"\s*(\d+(?:\.\d+)?)\s*(second|seconds|sec|s|minute|minutes|min)\s*$", text)
    if not m:
        return None
    return float(m.group(1)) * (60 if m.group(2).startswith("min") else 1)


def create_run(bootstrap, replay_version=None, trigger_interval="5 seconds",
               max_offsets_per_trigger=20_000, note=None):
    R.ensure_topic(bootstrap, C.TOPIC, C.TOPIC_PARTITIONS)
    replay_version = replay_version or R.latest_replay_version()
    start = R.kafka_end_offsets(bootstrap, C.TOPIC)
    return R.create_run(
        replay_version,
        contract_version=C.CONTRACT_VERSION,
        topic=C.TOPIC,
        starting_offsets=start,
        starting_offsets_json=R.spark_starting_offsets_json(C.TOPIC, start),
        trigger_interval=trigger_interval,
        trigger_interval_s=_interval_seconds(trigger_interval),
        max_offsets_per_trigger=max_offsets_per_trigger,
        note=note,
        query_starts=[],
    )


def _append_attempt(path, batch_id):
    """Ghi nhận mỗi lần thực thi batch; trả về số thứ tự lần thực thi của batch đó."""
    n = 0
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            n = sum(1 for line in fh if line.strip() and json.loads(line)["batch_id"] == batch_id)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"batch_id": batch_id, "attempt": n + 1, "started_at_utc": R.utc_now_iso()}) + "\n")
    return n + 1


class InjectedFault(RuntimeError):
    """Lỗi cố ý để kiểm thử: ngắt sau khi ghi đầu ra, trước khi batch hoàn tất."""


def make_batch_processor(run_id, fault_after_write_batch=None):
    from pyspark.sql import functions as F

    run = R.load_run(run_id)
    P = R.run_paths(run_id)
    out_cols = C.output_columns()
    q_cols = C.quarantine_columns()
    attempts_log = os.path.join(P["metrics"], "attempts.jsonl")
    fault_marker = os.path.join(P["base"], "fault_injection.json")

    def process_batch(batch_df, batch_id):
        t_start = time.time()
        attempt = _append_attempt(attempts_log, batch_id)
        df = batch_df.persist()
        try:
            is_mine = F.coalesce(F.col("_header_run_id") == F.lit(run_id), F.lit(False))
            is_ok = F.size("_error_reasons") == 0
            counts = df.agg(
                F.count("*").alias("records_in"),
                F.sum(is_mine.cast("long")).alias("records_this_run"),
                F.sum((is_mine & is_ok).cast("long")).alias("records_valid"),
                F.sum((is_mine & ~is_ok).cast("long")).alias("records_quarantine"),
            ).first().asDict()
            counts = {k: int(v or 0) for k, v in counts.items()}
            if counts["records_in"] == 0:
                return

            ingest_ts = dt.datetime.now(dt.timezone.utc)
            mine = (df.filter(is_mine)
                      .withColumn("_ingest_ts", F.lit(ingest_ts))
                      .withColumn("_run_id", F.lit(run_id)))
            if counts["records_valid"]:
                (C.add_time_columns(mine.filter(is_ok)).select(*out_cols)
                 .write.mode("overwrite").parquet(f"{P['valid']}/_batch_id={batch_id}"))
            if counts["records_quarantine"]:
                (mine.filter(~is_ok).select(*q_cols)
                 .write.mode("overwrite").parquet(f"{P['quarantine']}/_batch_id={batch_id}"))
            t_end = time.time()

            # Kiểm thử: chết NGAY SAU khi ghi, TRƯỚC khi batch hoàn tất (chỉ ở lần thực thi đầu)
            if fault_after_write_batch is not None and batch_id == fault_after_write_batch \
                    and not os.path.exists(fault_marker):
                R.write_json(fault_marker, {
                    "batch_id": batch_id, "attempt": attempt, "injected_at_utc": R.utc_now_iso(),
                    "records_written_before_fault": counts["records_valid"] + counts["records_quarantine"],
                    "kafka_offsets": {str(r["_kafka_partition"]): [int(r["lo"]), int(r["hi"])] for r in
                                      df.groupBy("_kafka_partition").agg(F.min("_kafka_offset").alias("lo"),
                                                                          F.max("_kafka_offset").alias("hi")).collect()},
                })
                raise InjectedFault(f"Lỗi cố ý sau khi ghi batch {batch_id} (kiểm thử restart)")

            lat = (mine.filter(is_ok)
                   .select((F.lit(t_end * 1000) - F.col("_producer_ts_ms")).alias("ms"))
                   .agg(F.avg("ms").alias("avg"), F.percentile_approx("ms", [0.5, 0.95], 1000).alias("p"),
                        F.max("ms").alias("max")).first())
            offs = {str(r["_kafka_partition"]): [int(r["lo"]), int(r["hi"])] for r in
                    df.groupBy("_kafka_partition").agg(F.min("_kafka_offset").alias("lo"),
                                                        F.max("_kafka_offset").alias("hi")).collect()}
            duration = t_end - t_start
            R.write_json(os.path.join(P["metrics"], f"batch_{batch_id:06d}.json"), {
                "run_id": run_id, "batch_id": batch_id, "attempt": attempt,
                "batch_start_utc": dt.datetime.fromtimestamp(t_start, dt.timezone.utc).isoformat(),
                "batch_end_utc": dt.datetime.fromtimestamp(t_end, dt.timezone.utc).isoformat(),
                **counts,
                "records_skipped": counts["records_in"] - counts["records_this_run"],
                "processing_time_s": round(duration, 3),
                "throughput_rps": round(counts["records_in"] / duration, 1) if duration else None,
                "e2e_latency_avg_ms": None if lat["avg"] is None else round(lat["avg"], 1),
                "e2e_latency_p50_ms": lat["p"][0] if lat["p"] else None,
                "e2e_latency_p95_ms": lat["p"][1] if lat["p"] else None,
                "e2e_latency_max_ms": lat["max"],
                "kafka_offsets": offs,
                "trigger_interval_s": run.get("trigger_interval_s"),
                "max_offsets_per_trigger": run.get("max_offsets_per_trigger"),
            })
        finally:
            df.unpersist()

    return process_batch


def start_query(spark, run_id, bootstrap, fault_after_write_batch=None):
    """Khởi động query cho run. Nếu checkpoint của run đã có dữ liệu thì Spark chạy tiếp từ đó."""
    run = R.load_run(run_id)
    P = R.run_paths(run_id)
    R.set_current_run(run_id)
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", run["topic"])
              .option("startingOffsets", run["starting_offsets_json"])   # chỉ dùng khi checkpoint trống
              .option("includeHeaders", "true")
              .option("maxOffsetsPerTrigger", run["max_offsets_per_trigger"])
              .option("failOnDataLoss", "true")
              .load())
    resumed = os.path.isdir(os.path.join(P["checkpoint"], "offsets"))
    query = (C.parse_kafka_frame(stream).writeStream
             .queryName(f"netflow_{run_id.replace('-', '_')}")
             .foreachBatch(make_batch_processor(run_id, fault_after_write_batch))
             .option("checkpointLocation", P["checkpoint"])
             .trigger(processingTime=run["trigger_interval"])
             .start())
    starts = run.get("query_starts", []) + [{
        "started_at_utc": R.utc_now_iso(), "query_id": str(query.id), "spark_run_id": str(query.runId),
        "resumed_from_checkpoint": resumed, "fault_after_write_batch": fault_after_write_batch,
    }]
    R.update_run(run_id, status="consumer_running", query_starts=starts,
                 consumer_started_at_utc=run.get("consumer_started_at_utc") or R.utc_now_iso())
    return query


def stop_query(query, run_id):
    query.stop()
    R.update_run(run_id, status="stopped", consumer_stopped_at_utc=R.utc_now_iso())


def checkpoint_progress(run_id):
    """Batch nào đã có offset (bắt đầu) và đã commit (hoàn tất) trong checkpoint."""
    ck = R.run_paths(run_id)["checkpoint"]

    def ids(sub):
        d = os.path.join(ck, sub)
        return sorted(int(f) for f in os.listdir(d) if f.isdigit()) if os.path.isdir(d) else []

    return {"offsets": ids("offsets"), "commits": ids("commits")}


def checkpoint_offsets(run_id, batch_id):
    """Offset Kafka (kết thúc) mà Spark đã ghi cho một batch trong checkpoint."""
    path = os.path.join(R.run_paths(run_id)["checkpoint"], "offsets", str(batch_id))
    with open(path, encoding="utf-8") as fh:
        lines = [line for line in fh.read().splitlines() if line.strip()]
    return json.loads(lines[-1])   # dòng cuối: {"topic": {"partition": offset}}


def records_processed(run_id):
    from . import metrics as M
    b = M.load_batch_metrics(run_id)
    return int(b["records_this_run"].sum()) if len(b) else 0


def wait_until_caught_up(query, run_id, expected_records, timeout_s=600, poll_s=5, log=print):
    """Chờ tới khi tổng records_this_run trong metrics = expected_records (hoặc hết giờ)."""
    end = time.time() + timeout_s
    last = -1
    while time.time() < end:
        if not query.isActive:
            log("Query đã dừng:", query.exception())
            return False
        n = records_processed(run_id)
        if n != last:
            log(f"  đã xử lý {n:,}/{expected_records:,}")
            last = n
        if n >= expected_records:
            return True
        time.sleep(poll_s)
    return False
