"""Phần lõi của Producer: phát lại tập replay của một run vào Kafka (dùng chung cho notebook 02 và 07).

Mỗi message: payload theo hợp đồng (ID đọc từ tập replay) + header Kafka run_id, replay_version.
Mỗi lần gọi replay_run() là một "attempt" của Producer trong run, ghi:
  runs/<run_id>/producer/summary_<k>.json       tổng hợp lần phát
  runs/<run_id>/producer/deliveries_<k>.parquet  từng _event_id -> partition, offset (hoặc lỗi)
"""
import json
import os
import threading
import time

import pandas as pd
import pyarrow.parquet as pq

from . import contract as C
from . import runs as R


def replay_run(run_id, bootstrap, target_rate=2_000, max_records=None, stop_event=None,
               log_every=20_000, log=print):
    run = R.load_run(run_id)
    version = run["replay_version"]
    P = R.run_paths(run_id)
    manifest = R.load_replay_manifest(version)
    pf = pq.ParquetFile(os.path.join(R.replay_flows_dir(version), "part-00000.parquet"))
    if pf.metadata.num_rows != manifest["rows"]:
        raise ValueError("Số dòng tập replay không khớp manifest")
    R.ensure_topic(bootstrap, run["topic"], C.TOPIC_PARTITIONS)

    from confluent_kafka import Producer
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": f"replayer-{run_id}",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 200_000,
    })
    headers = [(R.RUN_HEADER, run_id.encode()), (R.REPLAY_HEADER, version.encode())]
    deliveries = []
    lock = threading.Lock()

    def make_cb(event_id):
        def cb(err, msg):
            with lock:
                if err is None:
                    deliveries.append((event_id, msg.partition(), msg.offset(), None))
                else:
                    deliveries.append((event_id, None, None, str(err)))
        return cb

    os.makedirs(P["producer"], exist_ok=True)
    attempt = len([f for f in os.listdir(P["producer"]) if f.startswith("summary_")]) + 1
    started = R.utc_now_iso()
    t0 = time.perf_counter()
    sent, stopped_early = 0, False
    try:
        for batch in pf.iter_batches(batch_size=10_000):
            for rec in batch.to_pylist():
                if stop_event is not None and stop_event.is_set():
                    stopped_early = True
                    break
                payload = C.build_payload(rec, rec["_event_id"], rec["_replay_version"], int(time.time() * 1000))
                key = payload[C.KEY_COLUMN]
                value = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
                while True:
                    try:
                        producer.produce(run["topic"], key=None if key is None else str(key), value=value,
                                         headers=headers, on_delivery=make_cb(rec["_event_id"]))
                        break
                    except BufferError:
                        producer.poll(0.05)
                producer.poll(0)
                sent += 1
                if target_rate and sent % 100 == 0:
                    ahead = sent / target_rate - (time.perf_counter() - t0)
                    if ahead > 0:
                        time.sleep(ahead)
                if log_every and sent % log_every == 0:
                    log(f"  đã gửi {sent:>9,} | {sent / (time.perf_counter() - t0):,.0f} rec/s")
                if max_records and sent >= max_records:
                    stopped_early = True
                    break
            if stopped_early:
                break
    except KeyboardInterrupt:
        stopped_early = True
        log("Dừng theo yêu cầu, đang gửi nốt hàng đợi...")
    finally:
        producer.flush(120)

    elapsed = time.perf_counter() - t0
    dl = pd.DataFrame(deliveries, columns=["_event_id", "partition", "offset", "error"])
    summary = {
        "run_id": run_id, "replay_version": version, "topic": run["topic"], "attempt": attempt,
        "started_at_utc": started, "finished_at_utc": R.utc_now_iso(),
        "target_rate": target_rate, "sent": sent,
        "delivered": int(dl["error"].isna().sum()), "failed": int(dl["error"].notna().sum()),
        "elapsed_s": round(elapsed, 2), "achieved_rate": round(sent / elapsed, 1) if elapsed else None,
        "first_event_id": C.make_event_id(version, 0) if sent else None,
        "last_event_id": C.make_event_id(version, sent - 1) if sent else None,
        "stopped_early": stopped_early,
    }
    dl.to_parquet(os.path.join(P["producer"], f"deliveries_{attempt:02d}.parquet"), index=False)
    R.write_json(os.path.join(P["producer"], f"summary_{attempt:02d}.json"), summary)
    R.update_run(run_id, producer_attempts=attempt, producer_last_summary=summary)
    return summary, dl


def replay_in_background(run_id, bootstrap, **kwargs):
    """Chạy replay_run trong một thread; trả về (thread, stop_event, result_holder)."""
    stop_event = threading.Event()
    holder = {}

    def target():
        try:
            holder["summary"], holder["deliveries"] = replay_run(run_id, bootstrap, stop_event=stop_event, **kwargs)
        except Exception as e:   # noqa: BLE001 - ghi lại để notebook hiển thị
            holder["error"] = repr(e)

    th = threading.Thread(target=target, name=f"producer-{run_id}", daemon=True)
    th.start()
    return th, stop_event, holder
