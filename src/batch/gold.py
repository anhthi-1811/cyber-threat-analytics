"""Build the three contracted Gold aggregates from a completed Silver dataset."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import re
import shutil
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


TABLES = ("label_summary", "flow_counts_by_hour", "protocol_port_summary")
GROUPS = {
    "label_summary": ["Label", "Attack"],
    "flow_counts_by_hour": ["hour_utc", "Label"],
    "protocol_port_summary": ["PROTOCOL", "L4_DST_PORT", "Label"],
}


def _directory_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def build(spark: SparkSession, input_dir: Path, output_dir: Path, run_id: str) -> dict:
    input_dir, output_dir = input_dir.resolve(), output_dir.resolve()
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", run_id):
        raise ValueError("run_id may contain only letters, digits, underscore, dot, and hyphen")
    if output_dir.name != f"run_id={run_id}":
        raise ValueError("Gold output directory must be named run_id=<run_id>")
    if input_dir == output_dir or input_dir in output_dir.parents or output_dir in input_dir.parents:
        raise ValueError("Silver input and Gold output directories must not overlap")
    if not input_dir.is_dir() or not any(input_dir.rglob("*.parquet")):
        raise FileNotFoundError(f"Silver Parquet not found: {input_dir}")
    if not (input_dir / "_SUCCESS").is_file():
        raise ValueError(f"Silver is missing its _SUCCESS completion marker: {input_dir}")
    if output_dir.exists():
        raise FileExistsError(f"Gold output already exists: {output_dir}; use a new run_id")

    started = time.perf_counter()
    input_started = time.perf_counter()
    silver = spark.read.parquet(str(input_dir))
    required = {"Label", "Attack", "FLOW_START_MILLISECONDS", "PROTOCOL", "L4_DST_PORT"}
    missing = sorted(required - set(silver.columns))
    if missing:
        raise ValueError(f"Silver is missing required Gold columns: {missing}")
    silver_rows = silver.count()
    if silver_rows == 0:
        raise ValueError("Silver has no rows")
    input_seconds = time.perf_counter() - input_started

    utc_hour = F.date_trunc("hour", F.expr("timestamp_millis(FLOW_START_MILLISECONDS)"))
    grouped = {
        "label_summary": silver.groupBy("Label", "Attack").agg(F.count(F.lit(1)).alias("flow_count")),
        "flow_counts_by_hour": silver.select(utc_hour.alias("hour_utc"), "Label")
            .groupBy("hour_utc", "Label").agg(F.count(F.lit(1)).alias("flow_count")),
        "protocol_port_summary": silver.groupBy("PROTOCOL", "L4_DST_PORT", "Label")
            .agg(F.count(F.lit(1)).alias("flow_count")),
    }

    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage = output_dir.parent / f".{output_dir.name}.staging-{run_id}"
    if stage.exists():
        raise FileExistsError(f"Staging path already exists: {stage}")
    stage.mkdir()
    try:
        table_info, table_timings = {}, {}
        for name in TABLES:
            frame = grouped[name]
            validation_started = time.perf_counter()
            rows = frame.count()
            total = frame.agg(F.sum("flow_count").alias("n")).first()["n"]
            if int(total or 0) != silver_rows:
                raise RuntimeError(f"{name} total flow_count {total} != Silver rows {silver_rows}")
            validation_seconds = time.perf_counter() - validation_started
            target = stage / name
            write_started = time.perf_counter()
            frame.write.mode("errorifexists").parquet(str(target))
            write_seconds = time.perf_counter() - write_started
            readback_started = time.perf_counter()
            readback = spark.read.parquet(str(target))
            check = readback.agg(F.count(F.lit(1)).alias("rows"),
                                 F.sum("flow_count").alias("flow_count_total")).first()
            if (check["rows"] != rows or check["flow_count_total"] != total
                    or readback.columns != frame.columns):
                raise RuntimeError(f"{name} Parquet readback differs from the written aggregate")
            readback_seconds = time.perf_counter() - readback_started
            table_timings[name] = {
                "aggregate_and_reconcile": round(validation_seconds, 3),
                "write": round(write_seconds, 3),
                "readback_and_reconcile": round(readback_seconds, 3),
            }
            table_info[name] = {
                "path": name,
                "group_by": GROUPS[name],
                "rows": int(rows),
                "flow_count_total": int(total),
                "schema": readback.schema.jsonValue(),
                "bytes": _directory_bytes(target),
            }

        manifest = {
            "run_id": run_id,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "input_silver": str(input_dir),
            "input_rows": int(silver_rows),
            "spark_version": spark.version,
            "timezone": "UTC",
            "timestamp_expression": "date_trunc('hour', timestamp_millis(FLOW_START_MILLISECONDS))",
            "tables": table_info,
            "timings_seconds": {"input_read_and_count": round(input_seconds, 3),
                                "by_table": table_timings,
                                "total": round(time.perf_counter() - started, 3)},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                                              encoding="utf-8")
        (stage / "_SUCCESS").touch()
        stage.rename(output_dir)
        return {"status": "ok", "output": str(output_dir), **manifest}
    except Exception:
        if stage.exists():
            shutil.rmtree(stage)
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="Silver Parquet directory")
    parser.add_argument("--output", type=Path, required=True, help="Unique run output directory")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    spark = (SparkSession.builder.appName(f"BigFlow Gold {args.run_id}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        result = build(spark, args.input, args.output, args.run_id)
        print(result["output"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
