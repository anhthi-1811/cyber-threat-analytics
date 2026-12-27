"""Kiểm tra phần ghi của Consumer streaming với bản ghi lỗi (đủ 12 quy tắc). Không cần Kafka.

Đưa 1 message hợp lệ và 12 message lỗi vào đúng hàm foreachBatch của Consumer,
ghi vào thư mục tạm, rồi so lý do lỗi trong quarantine/ với mong đợi.

Chạy trong container:  docker compose exec jupyter python scripts/check_quarantine_path.py
Kết quả:               reports/week4/quarantine_path_check.csv
"""
import datetime as dt
import glob
import json
import os
import sys
import tempfile

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TMP = tempfile.mkdtemp()                       # không đụng tới run thật
os.environ["CTA_WORK_DIR"] = TMP
os.environ["CTA_CHECKPOINT_DIR"] = os.path.join(TMP, "checkpoints")
sys.path.insert(0, os.path.join(REPO, "src"))

# Trong image Jupyter-Spark, gọi "python" trực tiếp thì chưa có PySpark trên sys.path
if os.getenv("SPARK_HOME"):
    lib = os.path.join(os.environ["SPARK_HOME"], "python")
    sys.path += [lib] + glob.glob(os.path.join(lib, "lib", "py4j-*.zip"))

import pandas as pd
from pyspark.sql import types as T

from streaming import consumer as CS, contract as C, runs as R

with open(os.path.join(REPO, "contracts/samples/netflow_payload_example.json"), encoding="utf-8") as fh:
    good = json.load(fh)


def bad(rule, **changes):
    return rule, json.dumps({**good, "_event_id": f"bad:{rule}", **changes})


cases = [
    ("", json.dumps({**good, "_event_id": "good"})),
    ("invalid_json", "{ khong phai json"),
    bad("missing_event_id", _event_id=None),
    bad("missing_replay_version", _replay_version=None),
    bad("missing_producer_ts", _producer_ts_ms=None),
    bad("missing_flow_start", FLOW_START_MILLISECONDS=None),
    bad("missing_flow_end", FLOW_END_MILLISECONDS=None),
    bad("flow_end_before_start", FLOW_END_MILLISECONDS=good["FLOW_START_MILLISECONDS"] - 1000),
    bad("label_out_of_domain", Label=7),
    bad("attack_missing", Attack=""),
    bad("port_out_of_range", L4_DST_PORT=70000),
    bad("protocol_out_of_range", PROTOCOL=300),
    bad("negative_bytes_or_pkts", IN_BYTES=-5),
]

spark = CS.build_spark("quarantine-path-check", with_kafka=False)
run_id = R.create_run("rv-check", trigger_interval_s=5, max_offsets_per_trigger=100)
schema = T.StructType([
    T.StructField("key", T.BinaryType()), T.StructField("value", T.BinaryType()),
    T.StructField("topic", T.StringType()), T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()), T.StructField("timestamp", T.TimestampType()),
    T.StructField("headers", T.ArrayType(T.StructType(
        [T.StructField("key", T.StringType()), T.StructField("value", T.BinaryType())]))),
])
rows = [(bytearray(b"k"), bytearray(msg.encode()), "netflow-raw", 0, i, dt.datetime.now(),
         [("run_id", bytearray(run_id.encode()))]) for i, (_, msg) in enumerate(cases)]
CS.make_batch_processor(run_id)(C.parse_kafka_frame(spark.createDataFrame(rows, schema)), 0)

P = R.run_paths(run_id)
valid = [r["_kafka_offset"] for r in spark.read.parquet(P["valid"]).select("_kafka_offset").collect()]
quar = {r["_kafka_offset"]: r["_error_reasons"]
        for r in spark.read.parquet(P["quarantine"]).select("_kafka_offset", "_error_reasons").collect()}

result = []
for i, (rule, _) in enumerate(cases):
    where = "valid" if i in valid else "quarantine" if i in quar else "mất"
    reasons = list(quar.get(i, []))
    ok = (where == "valid") if not rule else (where == "quarantine" and reasons == [rule])
    result.append({"trường hợp": rule or "hợp lệ", "ghi vào": where, "lý do": "; ".join(reasons),
                   "kết quả": "ĐẠT" if ok else "KHÔNG ĐẠT"})
df = pd.DataFrame(result)
ok = (df["kết quả"] == "ĐẠT").all() and len(valid) + len(quar) == len(cases) \
    and {r for r, _ in cases if r} == set(C.VALIDATION_RULES)
df.to_csv(os.path.join(REPO, "reports/week4/quarantine_path_check.csv"), index=False)
print(df.to_string(index=False))
print("KẾT LUẬN:", "ĐẠT" if ok else "KHÔNG ĐẠT")
spark.stop()
sys.exit(0 if ok else 1)
