"""Quản lý tập replay và lượt chạy (run) của nhánh Streaming.

Một **run** = một lần chủ động phát lại (replay) một phiên bản tập replay, gồm:
  - 1 query Spark Structured Streaming với checkpoint riêng
  - 1 (hoặc nhiều, nếu restart) lần chạy Producer gắn header Kafka `run_id`
  - đầu ra riêng: data/streaming/runs/<run_id>/{valid, quarantine, metrics, producer}

Quy trình chuẩn: notebook Consumer TẠO run (ghi CURRENT_RUN) -> notebook Producer
đọc CURRENT_RUN để biết đang phát cho run nào -> notebook đối chiếu kiểm tra run đó.
"""
import datetime as dt
import glob
import json
import os

WORK = os.getenv("CTA_WORK_DIR", "/home/jovyan/work")
REPLAY_ROOT = os.path.join(WORK, "data/replay")
RUNS_ROOT = os.path.join(WORK, "data/streaming/runs")
CHECKPOINT_ROOT = os.getenv("CTA_CHECKPOINT_DIR", "/home/jovyan/checkpoints")
CURRENT_RUN_FILE = os.path.join(RUNS_ROOT, "CURRENT_RUN")
RUN_HEADER = "run_id"               # header Kafka mang run_id
REPLAY_HEADER = "replay_version"    # header Kafka mang phiên bản tập replay


# --------------------------------------------------------------------------- JSON
def write_json(path, obj):
    """Ghi JSON theo kiểu 'ghi file tạm rồi đổi tên' để không bao giờ để lại file dở dang."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=2, default=str)
    os.replace(tmp, path)


def read_json(path, default=None):
    if not os.path.exists(path):
        return default
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def utc_now_iso():
    return dt.datetime.now(dt.timezone.utc).isoformat()


# --------------------------------------------------------------------------- tập replay
def replay_dir(version):
    return os.path.join(REPLAY_ROOT, version)


def replay_flows_dir(version):
    return os.path.join(replay_dir(version), "flows")


def replay_manifest_path(version):
    return os.path.join(replay_dir(version), "manifest.json")


def list_replay_versions():
    """Các phiên bản đã tạo xong (có manifest), cũ -> mới theo thời điểm tạo."""
    out = []
    for m in glob.glob(os.path.join(REPLAY_ROOT, "*", "manifest.json")):
        man = read_json(m, {})
        out.append((man.get("created_at_utc", ""), man.get("replay_version")))
    return [v for _, v in sorted(out) if v]


def latest_replay_version():
    versions = list_replay_versions()
    if not versions:
        raise FileNotFoundError(
            f"Chưa có tập replay nào trong {REPLAY_ROOT}. Hãy chạy notebook 01_build_replay_set trước.")
    return versions[-1]


def load_replay_manifest(version):
    man = read_json(replay_manifest_path(version))
    if man is None:
        raise FileNotFoundError(f"Không thấy manifest của tập replay '{version}'")
    return man


# --------------------------------------------------------------------------- run
def run_paths(run_id):
    base = os.path.join(RUNS_ROOT, run_id)
    return {
        "base": base,
        "run_json": os.path.join(base, "run.json"),
        "valid": os.path.join(base, "valid"),
        "quarantine": os.path.join(base, "quarantine"),
        "metrics": os.path.join(base, "metrics"),
        "producer": os.path.join(base, "producer"),
        "checkpoint": os.path.join(CHECKPOINT_ROOT, run_id),
    }


def new_run_id():
    return "run-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")


def create_run(replay_version, **info):
    """Tạo run mới, ghi run.json và đặt làm CURRENT_RUN. Trả về run_id."""
    run_id = new_run_id()
    p = run_paths(run_id)
    if os.path.exists(p["base"]):
        raise FileExistsError(f"Run {run_id} đã tồn tại")
    for k in ("valid", "quarantine", "metrics", "producer"):
        os.makedirs(p[k], exist_ok=True)
    write_json(p["run_json"], {
        "run_id": run_id,
        "replay_version": replay_version,
        "created_at_utc": utc_now_iso(),
        "status": "created",
        **info,
    })
    set_current_run(run_id)
    return run_id


def set_current_run(run_id):
    os.makedirs(RUNS_ROOT, exist_ok=True)
    with open(CURRENT_RUN_FILE, "w", encoding="utf-8") as fh:
        fh.write(run_id)


def current_run():
    if not os.path.exists(CURRENT_RUN_FILE):
        raise FileNotFoundError(
            "Chưa có run nào. Hãy chạy notebook 03_spark_streaming_consumer tới bước khởi động query trước.")
    with open(CURRENT_RUN_FILE, encoding="utf-8") as fh:
        return fh.read().strip()


def load_run(run_id):
    run = read_json(run_paths(run_id)["run_json"])
    if run is None:
        raise FileNotFoundError(f"Không thấy run '{run_id}'")
    return run


def update_run(run_id, **fields):
    p = run_paths(run_id)["run_json"]
    run = read_json(p, {})
    run.update(fields)
    write_json(p, run)
    return run


def list_runs():
    return sorted(os.path.basename(os.path.dirname(p))
                  for p in glob.glob(os.path.join(RUNS_ROOT, "*", "run.json")))


# --------------------------------------------------------------------------- Kafka
def kafka_end_offsets(bootstrap, topic):
    """Offset cuối (high watermark) của từng partition: {partition: offset}."""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "cta-offset-probe",
                  "enable.auto.commit": False})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        return {int(p): int(c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1])
                for p in sorted(parts)}
    finally:
        c.close()


def spark_starting_offsets_json(topic, offsets):
    """Dạng JSON mà option 'startingOffsets' của Spark yêu cầu."""
    return json.dumps({topic: {str(p): o for p, o in offsets.items()}})


def ensure_topic(bootstrap, topic, partitions):
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic].result()
        return "created"
    return "exists"
