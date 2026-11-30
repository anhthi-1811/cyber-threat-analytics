"""Hợp đồng dữ liệu nhánh Streaming, phiên bản v1.

Đây là nơi DUY NHẤT định nghĩa:
  - Kafka topic, số partition, cột làm key
  - schema payload (message JSON gửi vào Kafka)
  - các cột metadata do Producer và Spark thêm vào
  - quy tắc kiểm tra hợp lệ (bản ghi vi phạm -> quarantine)

Producer, Consumer và các notebook kiểm thử đều import từ file này, nên
muốn đổi hợp đồng thì chỉ sửa ở đây và tăng CONTRACT_VERSION.
Mô tả cho cả nhóm: docs/streaming_contract_v1.md

Các hàm thuần Python (to_json_value, build_payload, make_event_id) không cần
pyspark. Các hàm dùng Spark import pyspark bên trong hàm.
"""
import datetime as _dt
import decimal as _decimal
import math as _math

CONTRACT_VERSION = "streaming-v1.1"   # v1.1: thêm header Kafka run_id / replay_version (payload không đổi)

# --------------------------------------------------------------------------- Kafka
TOPIC = "netflow-raw"
TOPIC_PARTITIONS = 3
KEY_COLUMN = "IPV4_SRC_ADDR"   # cùng IP nguồn -> cùng partition -> giữ thứ tự theo IP nguồn
VALUE_FORMAT = "JSON UTF-8, mỗi message = 1 flow"
# Header Kafka (v1.1): tách các lượt replay mà không phải đổi payload.
HEADERS = {
    "run_id": "Lượt chạy streaming mà message thuộc về (Consumer chỉ nhận message của run của mình)",
    "replay_version": "Phiên bản tập replay (trùng với _replay_version trong payload)",
}

# --------------------------------------------------------------------------- 55 cột nguồn
# Tên giữ nguyên như dataset BigFlow-NIDS V2. Kiểu dữ liệu theo quy tắc Silver
# trong kế hoạch nhóm: SRC_TO_DST_SECOND_BYTES / DST_TO_SRC_SECOND_BYTES luôn là
# double (dataset lưu bigint ở 14 file, double ở 53 file); +Infinity -> NULL.
# Kiểu Spark: long = bigint (int64), double, string.
SOURCE_COLUMNS = [
    ("FLOW_START_MILLISECONDS", "long"),
    ("FLOW_END_MILLISECONDS", "long"),
    ("IPV4_SRC_ADDR", "string"),
    ("L4_SRC_PORT", "long"),
    ("IPV4_DST_ADDR", "string"),
    ("L4_DST_PORT", "long"),
    ("PROTOCOL", "long"),
    ("L7_PROTO", "double"),
    ("IN_BYTES", "long"),
    ("IN_PKTS", "long"),
    ("OUT_BYTES", "long"),
    ("OUT_PKTS", "long"),
    ("TCP_FLAGS", "long"),
    ("CLIENT_TCP_FLAGS", "long"),
    ("SERVER_TCP_FLAGS", "long"),
    ("FLOW_DURATION_MILLISECONDS", "long"),
    ("DURATION_IN", "long"),
    ("DURATION_OUT", "long"),
    ("MIN_TTL", "long"),
    ("MAX_TTL", "long"),
    ("LONGEST_FLOW_PKT", "long"),
    ("SHORTEST_FLOW_PKT", "long"),
    ("MIN_IP_PKT_LEN", "long"),
    ("MAX_IP_PKT_LEN", "long"),
    ("SRC_TO_DST_SECOND_BYTES", "double"),
    ("DST_TO_SRC_SECOND_BYTES", "double"),
    ("RETRANSMITTED_IN_BYTES", "long"),
    ("RETRANSMITTED_IN_PKTS", "long"),
    ("RETRANSMITTED_OUT_BYTES", "long"),
    ("RETRANSMITTED_OUT_PKTS", "long"),
    ("SRC_TO_DST_AVG_THROUGHPUT", "long"),
    ("DST_TO_SRC_AVG_THROUGHPUT", "long"),
    ("NUM_PKTS_UP_TO_128_BYTES", "long"),
    ("NUM_PKTS_128_TO_256_BYTES", "long"),
    ("NUM_PKTS_256_TO_512_BYTES", "long"),
    ("NUM_PKTS_512_TO_1024_BYTES", "long"),
    ("NUM_PKTS_1024_TO_1514_BYTES", "long"),
    ("TCP_WIN_MAX_IN", "long"),
    ("TCP_WIN_MAX_OUT", "long"),
    ("ICMP_TYPE", "long"),
    ("ICMP_IPV4_TYPE", "long"),
    ("DNS_QUERY_ID", "long"),
    ("DNS_QUERY_TYPE", "long"),
    ("DNS_TTL_ANSWER", "long"),
    ("FTP_COMMAND_RET_CODE", "long"),
    ("SRC_TO_DST_IAT_MIN", "long"),
    ("SRC_TO_DST_IAT_MAX", "long"),
    ("SRC_TO_DST_IAT_AVG", "long"),
    ("SRC_TO_DST_IAT_STDDEV", "long"),
    ("DST_TO_SRC_IAT_MIN", "long"),
    ("DST_TO_SRC_IAT_MAX", "long"),
    ("DST_TO_SRC_IAT_AVG", "long"),
    ("DST_TO_SRC_IAT_STDDEV", "long"),
    ("Label", "long"),
    ("Attack", "string"),
]
SOURCE_COLUMN_NAMES = [c for c, _ in SOURCE_COLUMNS]
DOUBLE_COLUMNS = [c for c, t in SOURCE_COLUMNS if t == "double"]

# --------------------------------------------------------------------------- metadata
# Producer gắn vào mỗi message (bắt buộc).
PRODUCER_METADATA = [
    ("_event_id", "string"),         # ID cố định, cấp khi tạo tập replay (xem make_event_id)
    ("_replay_version", "string"),   # phiên bản tập replay chứa bản ghi
    ("_producer_ts_ms", "long"),     # thời điểm Producer gửi, epoch ms UTC (KHÔNG phải event time)
]
PAYLOAD_COLUMNS = SOURCE_COLUMNS + PRODUCER_METADATA

# Spark thêm vào đầu ra hợp lệ.
SPARK_OUTPUT_METADATA = [
    ("event_time", "timestamp"),       # = FLOW_START_MILLISECONDS (epoch ms) -> timestamp UTC
    ("event_end_time", "timestamp"),   # = FLOW_END_MILLISECONDS  (epoch ms) -> timestamp UTC
    ("_producer_ts", "timestamp"),     # = _producer_ts_ms -> timestamp UTC
    ("_kafka_key", "string"),
    ("_kafka_topic", "string"),
    ("_kafka_partition", "int"),
    ("_kafka_offset", "long"),
    ("_kafka_ts", "timestamp"),        # timestamp Kafka gắn cho message (CreateTime)
    ("_ingest_ts", "timestamp"),       # thời điểm Spark xử lý micro-batch
    ("_run_id", "string"),             # lượt chạy streaming (mỗi lượt replay chủ động = 1 run)
    ("_batch_id", "long"),             # micro-batch của Spark
]

# Bản ghi lỗi được ghi vào quarantine với các cột:
QUARANTINE_COLUMNS = [
    ("_kafka_key", "string"),
    ("_kafka_topic", "string"),
    ("_kafka_partition", "int"),
    ("_kafka_offset", "long"),
    ("_kafka_ts", "timestamp"),
    ("_event_id", "string"),           # NULL nếu message không đọc được ID
    ("_raw_json", "string"),           # nội dung message gốc
    ("_error_reasons", "array<string>"),
    ("_ingest_ts", "timestamp"),
    ("_run_id", "string"),
    ("_batch_id", "long"),
]

# --------------------------------------------------------------------------- quy tắc hợp lệ
# Mỗi bản ghi chỉ vào quarantine MỘT lần dù vi phạm nhiều quy tắc; mọi lý do được
# liệt kê trong cột _error_reasons. Danh sách bám theo quy tắc chất lượng tối thiểu
# trong kế hoạch nhóm (timestamp, nhãn, port/protocol, byte/packet âm).
VALIDATION_RULES = {
    "invalid_json":            "Message không phải JSON hợp lệ hoặc không phải object",
    "missing_event_id":        "Thiếu _event_id",
    "missing_replay_version":  "Thiếu _replay_version",
    "missing_producer_ts":     "Thiếu _producer_ts_ms",
    "missing_flow_start":      "Thiếu FLOW_START_MILLISECONDS",
    "missing_flow_end":        "Thiếu FLOW_END_MILLISECONDS",
    "flow_end_before_start":   "FLOW_END_MILLISECONDS < FLOW_START_MILLISECONDS",
    "label_out_of_domain":     "Label thiếu hoặc không thuộc {0, 1}",
    "attack_missing":          "Attack thiếu hoặc rỗng",
    "port_out_of_range":       "L4_SRC_PORT / L4_DST_PORT thiếu hoặc ngoài [0, 65535]",
    "protocol_out_of_range":   "PROTOCOL thiếu hoặc ngoài [0, 255]",
    "negative_bytes_or_pkts":  "IN_BYTES / OUT_BYTES / IN_PKTS / OUT_PKTS âm",
}

# --------------------------------------------------------------------------- tập replay
# Bố cục lưu tập replay (dựng ở tuần 2):
#   data/replay/<replay_version>/flows/      Parquet: 55 cột nguồn + _event_id,
#                                             _replay_version, _source_file, _source_row
#   data/replay/<replay_version>/manifest.json
# _event_id được cấp MỘT lần khi tạo tập, kể cả với các dòng giống hệt nhau, và
# được Producer đọc lại nguyên vẹn -> hai lần replay cùng phiên bản giữ nguyên ID.
REPLAY_ROOT = "data/replay"


def make_event_id(replay_version: str, seq: int) -> str:
    """ID = '<replay_version>:<số thứ tự 9 chữ số>', ví dụ 'rv-20261126:000000042'."""
    return f"{replay_version}:{seq:09d}"


# --------------------------------------------------------------------------- Python thuần
def to_json_value(v):
    """Chuyển 1 giá trị sang dạng ghi được ra JSON theo hợp đồng.
    NaN / +Infinity / -Infinity -> None (NULL), thời gian -> ISO-8601, Decimal -> float."""
    if v is None:
        return None
    if isinstance(v, float):
        return None if (_math.isnan(v) or _math.isinf(v)) else v
    if hasattr(v, "item") and not isinstance(v, (str, bytes)):   # kiểu số của numpy
        return to_json_value(v.item())
    if isinstance(v, (_dt.datetime, _dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, _decimal.Decimal):
        return float(v)
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    return v


def build_payload(record: dict, event_id: str, replay_version: str, producer_ts_ms: int) -> dict:
    """Tạo payload đúng thứ tự và đúng tập trường của hợp đồng từ 1 bản ghi nguồn.
    Cột nguồn thiếu -> None. Hai cột *_SECOND_BYTES được ép sang float."""
    out = {}
    for name, typ in SOURCE_COLUMNS:
        v = to_json_value(record.get(name))
        if v is not None and typ == "double":
            v = float(v)
        out[name] = v
    out["_event_id"] = event_id
    out["_replay_version"] = replay_version
    out["_producer_ts_ms"] = int(producer_ts_ms)
    return out


# --------------------------------------------------------------------------- Spark
def _spark_type(t):
    from pyspark.sql import types as T
    return {
        "long": T.LongType(), "int": T.IntegerType(), "double": T.DoubleType(),
        "string": T.StringType(), "timestamp": T.TimestampType(),
        "array<string>": T.ArrayType(T.StringType()),
    }[t]


def payload_schema():
    """Schema định trước để Spark parse message JSON (không suy từ dữ liệu)."""
    from pyspark.sql import types as T
    return T.StructType([T.StructField(n, _spark_type(t), True) for n, t in PAYLOAD_COLUMNS])


def schema_from_spec(spec):
    from pyspark.sql import types as T
    return T.StructType([T.StructField(n, _spark_type(t), True) for n, t in spec])


def parse_kafka_frame(kafka_df):
    """Từ DataFrame Kafka (cột key, value, topic, partition, offset, timestamp) trả về:
    toàn bộ trường payload + metadata Kafka + _raw_json + _error_reasons.
    Dùng được cho cả spark.read (batch) lẫn spark.readStream."""
    from pyspark.sql import functions as F

    has_headers = "headers" in kafka_df.columns     # cần option includeHeaders=true
    run_hdr = (F.expr("CAST(element_at(filter(headers, h -> h.key = 'run_id'), 1).value AS STRING)")
               if has_headers else F.lit(None).cast("string"))
    df = kafka_df.select(
        run_hdr.alias("_header_run_id"),
        F.col("key").cast("string").alias("_kafka_key"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_ts"),
        F.col("value").cast("string").alias("_raw_json"),
    )
    # Chế độ PERMISSIVE: message không parse được (JSON hỏng hoặc sai kiểu dữ liệu)
    # -> Spark chép nguyên văn vào trường _corrupt_record thay vì làm hỏng cả batch.
    schema = payload_schema().add("_corrupt_record", "string", True)
    df = df.withColumn(
        "_rec",
        F.from_json("_raw_json", schema,
                    {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}),
    )
    json_ok = F.col("_rec").isNotNull() & F.col("_rec._corrupt_record").isNull()
    df = df.withColumn("_json_ok", F.coalesce(json_ok, F.lit(False)))
    fields = [F.col(f"_rec.{n}").alias(n) for n, _ in PAYLOAD_COLUMNS]
    df = df.select(*fields, "_kafka_key", "_kafka_topic", "_kafka_partition",
                   "_kafka_offset", "_kafka_ts", "_raw_json", "_json_ok", "_header_run_id")
    return df.withColumn("_error_reasons", error_reasons_col()).drop("_json_ok")


def error_reasons_col():
    """Cột array<string> các lý do vi phạm; mảng rỗng = bản ghi hợp lệ."""
    from pyspark.sql import functions as F
    c = F.col
    ok = c("_json_ok")
    checks = [
        ("invalid_json", ~ok),
        ("missing_event_id", ok & (c("_event_id").isNull() | (F.trim(c("_event_id")) == ""))),
        ("missing_replay_version", ok & c("_replay_version").isNull()),
        ("missing_producer_ts", ok & c("_producer_ts_ms").isNull()),
        ("missing_flow_start", ok & c("FLOW_START_MILLISECONDS").isNull()),
        ("missing_flow_end", ok & c("FLOW_END_MILLISECONDS").isNull()),
        ("flow_end_before_start", ok & (c("FLOW_END_MILLISECONDS") < c("FLOW_START_MILLISECONDS"))),
        ("label_out_of_domain", ok & (c("Label").isNull() | ~c("Label").isin(0, 1))),
        ("attack_missing", ok & (c("Attack").isNull() | (F.trim(c("Attack")) == ""))),
        ("port_out_of_range", ok & (
            c("L4_SRC_PORT").isNull() | c("L4_DST_PORT").isNull()
            | ~c("L4_SRC_PORT").between(0, 65535) | ~c("L4_DST_PORT").between(0, 65535))),
        ("protocol_out_of_range", ok & (c("PROTOCOL").isNull() | ~c("PROTOCOL").between(0, 255))),
        ("negative_bytes_or_pkts", ok & (
            (c("IN_BYTES") < 0) | (c("OUT_BYTES") < 0) | (c("IN_PKTS") < 0) | (c("OUT_PKTS") < 0))),
    ]
    arr = F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in checks])
    return F.filter(arr, lambda x: x.isNotNull())


def output_columns():
    """Thứ tự cột của bản ghi hợp lệ (không gồm _batch_id: cột này nằm ở tên thư mục)."""
    return [n for n, _ in PAYLOAD_COLUMNS] + [n for n, _ in SPARK_OUTPUT_METADATA if n != "_batch_id"]


def quarantine_columns():
    return [n for n, _ in QUARANTINE_COLUMNS if n != "_batch_id"]


def add_time_columns(df):
    """event_time / event_end_time từ epoch ms của nguồn, _producer_ts từ thời điểm gửi.
    Cần spark.sql.session.timeZone = UTC để hiển thị đúng giờ UTC."""
    from pyspark.sql import functions as F
    return (
        df.withColumn("event_time", F.timestamp_millis("FLOW_START_MILLISECONDS"))
          .withColumn("event_end_time", F.timestamp_millis("FLOW_END_MILLISECONDS"))
          .withColumn("_producer_ts", F.timestamp_millis("_producer_ts_ms"))
    )
