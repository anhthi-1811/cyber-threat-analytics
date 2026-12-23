"""Build a bounded BigFlow dev run: indexed Bronze -> Silver + quarantine.

The Arrow pass numbers physical source rows in batch order to match the replay
notebook's definition. Spark performs Bronze writes and Silver transformations.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

from src.streaming.contract import SOURCE_COLUMNS

RATE_COLUMNS = ("SRC_TO_DST_SECOND_BYTES", "DST_TO_SRC_SECOND_BYTES")
DEV_FILES = ("merged_part_0.parquet", "merged_part_10.parquet")
EXPECTED_FULL_FILES = 67
EXPECTED_FULL_ROWS = 66_935_021
FULL_MIN_FREE_BYTES = 20 * 1024**3


def add_source_row(source: Path, indexed: Path, rows_per_file: int | None, batch_size: int):
    """Stream source Parquet batches and persist an exact zero-based row index."""
    pf = pq.ParquetFile(source)
    schema = pf.schema_arrow
    rate_counts = {c: {"raw_null": 0, "nan": 0, "positive_inf": 0, "negative_inf": 0}
                   for c in RATE_COLUMNS}
    writer = None
    row_number = written = 0
    try:
        for batch in pf.iter_batches(batch_size=batch_size):
            if rows_per_file is not None and written >= rows_per_file:
                break
            if rows_per_file is not None and written + batch.num_rows > rows_per_file:
                batch = batch.slice(0, rows_per_file - written)
            for c in RATE_COLUMNS:
                values = batch.column(batch.schema.get_field_index(c))
                rate_counts[c]["raw_null"] += values.null_count
                if pa.types.is_floating(values.type):
                    rate_counts[c]["nan"] += int(pc.sum(pc.cast(pc.is_nan(values), pa.int64())).as_py() or 0)
                    rate_counts[c]["positive_inf"] += int(
                        pc.sum(pc.cast(pc.equal(values, float("inf")), pa.int64())).as_py() or 0
                    )
                    rate_counts[c]["negative_inf"] += int(
                        pc.sum(pc.cast(pc.equal(values, float("-inf")), pa.int64())).as_py() or 0
                    )
            indices = pa.array(range(row_number, row_number + batch.num_rows), type=pa.int64())
            table = pa.Table.from_batches([batch]).append_column("_source_row", indices)
            if writer is None:
                writer = pq.ParquetWriter(indexed, table.schema, compression="snappy")
            writer.write_table(table)
            row_number += batch.num_rows
            written += batch.num_rows
    finally:
        if writer is not None:
            writer.close()
    if written == 0:
        raise ValueError(f"No rows read from {source}")
    return {"path": source.name, "source_rows": pf.metadata.num_rows,
            "rows_indexed": written, "source_bytes": source.stat().st_size,
            "source_row_min": 0, "source_row_max": written - 1,
            "rate_input_value_counts": rate_counts,
            "schema_group": {
                c: ("bigint" if pa.types.is_integer(schema.field(c).type) else "double")
                for c in RATE_COLUMNS
            }}


def classify(frame, benign_label: int, attack_label: int):
    for name, dtype in SOURCE_COLUMNS:
        if dtype == "double":
            value = F.col(name).cast("double")
            frame = frame.withColumn(
                name, F.when(~F.isnan(value) & (F.abs(value) != float("inf")), value)
            )

    def invalid_range(name, low, high):
        value = F.col(name)
        return value.isNull() | ~value.between(low, high)

    conditions = {
        "missing_flow_start": F.col("FLOW_START_MILLISECONDS").isNull(),
        "missing_flow_end": F.col("FLOW_END_MILLISECONDS").isNull(),
        "flow_end_before_start": F.col("FLOW_END_MILLISECONDS") < F.col("FLOW_START_MILLISECONDS"),
        "label_out_of_domain": F.col("Label").isNull() | ~F.col("Label").isin(benign_label, attack_label),
        "attack_missing": F.col("Attack").isNull() | (F.trim("Attack") == ""),
        "port_out_of_range": invalid_range("L4_SRC_PORT", 0, 65535)
                             | invalid_range("L4_DST_PORT", 0, 65535),
        "protocol_out_of_range": invalid_range("PROTOCOL", 0, 255),
        "negative_bytes_or_pkts": F.least("IN_BYTES", "OUT_BYTES", "IN_PKTS", "OUT_PKTS") < 0,
    }
    reasons = F.array(*(F.when(cond, F.lit(reason)) for reason, cond in conditions.items()))
    return frame.withColumn("_error_reasons", F.filter(reasons, lambda x: x.isNotNull()))


def directory_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def discover_full_sources(source_dir: Path):
    """Validate the complete input inventory from Parquet footers and schemas."""
    files = sorted(source_dir.rglob("merged_part_*.parquet"))
    by_name = {p.name: p for p in files}
    expected = {f"merged_part_{i}.parquet" for i in range(EXPECTED_FULL_FILES)}
    if len(files) != EXPECTED_FULL_FILES or by_name.keys() != expected:
        raise ValueError(
            f"Full scope requires exactly {EXPECTED_FULL_FILES} unique parts; found {len(files)}. "
            f"Missing={sorted(expected - by_name.keys())}; unexpected={sorted(by_name.keys() - expected)}"
        )
    expected_names = [name for name, _ in SOURCE_COLUMNS]
    inventory, total_rows = [], 0
    for path in files:
        parquet = pq.ParquetFile(path)
        schema = parquet.schema_arrow
        if schema.names != expected_names:
            raise ValueError(f"Unexpected column names/order in {path.name}")
        rate_types = {}
        for name, dtype in SOURCE_COLUMNS:
            arrow_type = schema.field(name).type
            if name in RATE_COLUMNS:
                if not (pa.types.is_integer(arrow_type) or pa.types.is_floating(arrow_type)):
                    raise ValueError(f"Unsupported rate type for {name} in {path.name}: {arrow_type}")
                rate_types[name] = "bigint" if pa.types.is_integer(arrow_type) else "double"
            elif dtype == "long" and not pa.types.is_integer(arrow_type):
                raise ValueError(f"Expected integer {name} in {path.name}, found {arrow_type}")
            elif dtype == "double" and not pa.types.is_floating(arrow_type):
                raise ValueError(f"Expected floating point {name} in {path.name}, found {arrow_type}")
            elif dtype == "string" and not (pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)):
                raise ValueError(f"Expected string {name} in {path.name}, found {arrow_type}")
        if len(set(rate_types.values())) != 1:
            raise ValueError(f"Rate columns do not match a known schema group in {path.name}: {rate_types}")
        rows = parquet.metadata.num_rows
        total_rows += rows
        inventory.append({"path": path.relative_to(source_dir).as_posix(), "rows": rows,
                          "bytes": path.stat().st_size,
                          "schema_group": next(iter(rate_types.values()))})
    if total_rows != EXPECTED_FULL_ROWS:
        raise ValueError(f"Full inventory has {total_rows} rows, expected {EXPECTED_FULL_ROWS}")
    return files, inventory, total_rows


def parquet_footer_rows(path: Path) -> int:
    return sum(pq.ParquetFile(file).metadata.num_rows for file in path.rglob("*.parquet"))


def build_full(spark, source_dir: Path, output_dir: Path, run_id: str, batch_size: int,
               benign_label: int, attack_label: int, pilot_representatives: bool = False):
    """Process all 67 files sequentially to bound Spark working data to one source file."""
    source_dir, output_dir = source_dir.resolve(), output_dir.resolve()
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("run_id may contain only letters, digits, underscore, and hyphen")
    if output_dir.name != f"run_id={run_id}":
        raise ValueError(f"Output must be scoped to run_id={run_id}: {output_dir}")
    if output_dir.exists():
        raise FileExistsError(f"Output already exists; use a new run_id: {output_dir}")
    if output_dir.is_relative_to(source_dir) or source_dir.is_relative_to(output_dir):
        raise ValueError("Input and output directories must not overlap")
    all_sources, all_inventory, full_source_rows = discover_full_sources(source_dir)
    if pilot_representatives:
        by_name = {path.name: (path, info) for path, info in zip(all_sources, all_inventory)}
        missing = sorted(set(DEV_FILES) - set(by_name))
        if missing:
            raise ValueError(f"Pilot representative files are missing: {missing}")
        selected = [by_name[name] for name in DEV_FILES]
        sources = [entry[0] for entry in selected]
        source_inventory = [entry[1] for entry in selected]
        source_rows = sum(entry["rows"] for entry in source_inventory)
        scope = "pilot"
        free_disk_threshold = 1 * 1024**3
    else:
        sources, source_inventory, source_rows = all_sources, all_inventory, full_source_rows
        scope = "full"
        free_disk_threshold = FULL_MIN_FREE_BYTES
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    free_bytes = shutil.disk_usage(output_dir.parent).free
    if free_bytes < free_disk_threshold:
        raise OSError(f"{scope.title()} scope requires at least {free_disk_threshold / 1024**3:.0f} GiB "
                       f"free at {output_dir.parent}; "
                       f"found {free_bytes / 1024**3:.2f} GiB")
    stage = Path(tempfile.mkdtemp(prefix=f".{run_id}-", dir=output_dir.parent))
    indexed_dir = stage / "_indexed_input"
    indexed_dir.mkdir()
    started = time.perf_counter()
    bronze_started = started
    ingest_time = datetime.now(timezone.utc).isoformat()
    file_info = []
    try:
        # Bronze: index and persist each source file before moving to the next.
        for number, (source, inventory) in enumerate(zip(sources, source_inventory), start=1):
            indexed_path = indexed_dir / source.name
            info = add_source_row(source, indexed_path, None, batch_size)
            relative = source.relative_to(source_dir).as_posix()
            indexed = (spark.read.parquet(indexed_path.as_uri())
                       .withColumn("_source_file", F.lit(relative))
                       .withColumn("_run_id", F.lit(run_id))
                       .withColumn("_ingest_ts_utc", F.lit(ingest_time)))
            group = "rate_bigint" if inventory["schema_group"] == "bigint" else "rate_double"
            bronze_path = stage / "bronze" / f"schema_group={group}" / f"source_file={source.stem}"
            indexed.write.mode("errorifexists").parquet(str(bronze_path))
            bronze_rows = parquet_footer_rows(bronze_path)
            if info["rows_indexed"] != inventory["rows"] or bronze_rows != info["rows_indexed"]:
                raise RuntimeError(f"Bronze row count mismatch for {source.name}: {bronze_rows}")
            info.update({"path": relative, "bronze_path": bronze_path.relative_to(stage).as_posix(),
                         "bronze_rows": bronze_rows, "schema_group": inventory["schema_group"],
                         "source_bytes": inventory["bytes"]})
            file_info.append(info)
            indexed_path.unlink(missing_ok=True)
            if number % 5 == 0 or number == len(sources):
                print(f"Bronze: {number}/{len(sources)} files; {sum(x['bronze_rows'] for x in file_info):,} rows")
        bronze_seconds = time.perf_counter() - bronze_started
        shutil.rmtree(indexed_dir)

        # Silver/quarantine: transform one persisted Bronze source at a time.
        silver_started = time.perf_counter()
        silver_path, quarantine_path = stage / "silver", stage / "quarantine"
        counts, reason_totals = [], {}
        rate_nulls = {c: 0 for c in RATE_COLUMNS}
        silver_schema = quarantine_schema = None
        for number, info in enumerate(file_info, start=1):
            frame = spark.read.parquet(str(stage / info["bronze_path"]))
            casts = [F.col(c).cast(t).alias(c) for c, t in SOURCE_COLUMNS]
            casts += [F.col("_source_file"), F.col("_source_row")]
            checked = classify(frame.select(*casts), benign_label, attack_label).cache()
            valid = F.size("_error_reasons") == 0
            silver = checked.where(valid).drop("_error_reasons")
            quarantine = checked.where(~valid)
            if silver_schema is None:
                silver_schema, quarantine_schema = silver.schema.jsonValue(), quarantine.schema.jsonValue()
            silver.write.mode("append").parquet(str(silver_path))
            quarantine.write.mode("append").parquet(str(quarantine_path))

            row = checked.groupBy("_source_file").agg(
                F.count("*").alias("bronze_rows"),
                F.count(F.when(valid, 1)).alias("silver_rows"),
                F.count(F.when(~valid, 1)).alias("quarantine_rows"),
            ).first().asDict()
            if row["bronze_rows"] != row["silver_rows"] + row["quarantine_rows"]:
                checked.unpersist()
                raise RuntimeError(f"Bronze != Silver + quarantine: {row}")
            counts.append(row)
            reasons = (quarantine.select(F.explode("_error_reasons").alias("reason"))
                       .groupBy("reason").count().collect())
            for reason in reasons:
                reason_totals[reason["reason"]] = reason_totals.get(reason["reason"], 0) + reason["count"]
            nulls = checked.agg(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in RATE_COLUMNS]).first()
            for column in RATE_COLUMNS:
                rate_nulls[column] += nulls[column]
            checked.unpersist()
            if number % 5 == 0 or number == len(file_info):
                print(f"Silver/quarantine: {number}/{len(file_info)} files; "
                      f"{sum(x['silver_rows'] for x in counts):,} Silver rows")
        silver_seconds = time.perf_counter() - silver_started

        bronze_total = sum(row["bronze_rows"] for row in counts)
        silver_total = sum(row["silver_rows"] for row in counts)
        quarantine_total = sum(row["quarantine_rows"] for row in counts)
        if bronze_total != source_rows or silver_total + quarantine_total != bronze_total:
            raise RuntimeError(f"Full count mismatch: source={source_rows}, bronze={bronze_total}, "
                               f"silver={silver_total}, quarantine={quarantine_total}")
        output_counts = {"bronze": parquet_footer_rows(stage / "bronze"),
                         "silver": parquet_footer_rows(silver_path),
                         "quarantine": parquet_footer_rows(quarantine_path)}
        if output_counts != {"bronze": bronze_total, "silver": silver_total,
                             "quarantine": quarantine_total}:
            raise RuntimeError(f"Parquet footer counts differ from computed counts: {output_counts}")
        manifest = {
            "dataset": "BigFlow-NIDS V2", "run_id": run_id, "scope": scope,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "spark_version": spark.version, "timezone": "UTC",
            "source_root": str(source_dir), "source_files_count": len(sources),
            "source_rows": source_rows, "full_inventory_files": EXPECTED_FULL_FILES,
            "full_inventory_rows": full_source_rows, "free_disk_bytes_at_start": free_bytes,
            "sample_rows_per_file": None,
            "row_index_method": "PyArrow sequential iter_batches before filtering; zero-based per source file",
            "sources": file_info, "counts_by_source": counts,
            "bronze_rows": bronze_total, "silver_rows": silver_total,
            "quarantine_rows": quarantine_total,
            "quarantine_reason_counts": [{"reason": key, "count": value}
                                         for key, value in sorted(reason_totals.items())],
            "rate_null_counts_after_normalization": rate_nulls,
            "parquet_footer_rows": output_counts,
            "timings_seconds": {"bronze_index_and_write": bronze_seconds,
                                "silver_transform_and_write": silver_seconds,
                                "total_before_manifest": time.perf_counter() - started},
            "output_bytes": {name: directory_bytes(stage / name)
                             for name in ("bronze", "silver", "quarantine")},
            "silver_schema": silver_schema, "quarantine_schema": quarantine_schema,
            "label_policy": {"benign": benign_label, "attack": attack_label},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        (stage / "_SUCCESS").touch()
        stage.rename(output_dir)
        print(json.dumps({"status": "ok", "output": str(output_dir), "run_id": run_id,
                          "source_files_count": len(sources), "source_rows": source_rows,
                          "bronze_rows": bronze_total, "silver_rows": silver_total,
                          "quarantine_rows": quarantine_total}, ensure_ascii=False))
    except Exception:
        if stage.exists():
            shutil.rmtree(stage)
        raise


def build(spark, source_dir: Path, output_dir: Path, run_id: str,
          rows_per_file: int | None, batch_size: int, benign_label: int, attack_label: int):
    source_dir, output_dir = source_dir.resolve(), output_dir.resolve()
    try:
        source_label = source_dir.relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        source_label = str(source_dir)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("run_id may contain only letters, digits, underscore, and hyphen")
    if output_dir.name != f"run_id={run_id}":
        raise ValueError(f"Output must be scoped to run_id={run_id}: {output_dir}")
    if output_dir.exists():
        raise FileExistsError(f"Output already exists; reruns need a new run_id: {output_dir}")
    if output_dir.is_relative_to(source_dir) or source_dir.is_relative_to(output_dir):
        raise ValueError("Input and output directories must not overlap")
    sources = {}
    for name in DEV_FILES:
        hits = sorted(source_dir.rglob(name))
        if len(hits) != 1:
            raise ValueError(f"Expected exactly one {name} below {source_dir}, found {len(hits)}")
        sources[name] = hits[0]

    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=f".{run_id}-", dir=output_dir.parent))
    indexed_dir = stage / "_indexed_input"
    indexed_dir.mkdir()
    started = time.perf_counter()
    file_info = []
    try:
        bronze_frames = []
        ingest_time = datetime.now(timezone.utc).isoformat()
        for name, source in sources.items():
            indexed_path = indexed_dir / name
            info = add_source_row(source, indexed_path, rows_per_file, batch_size)
            indexed = spark.read.parquet(indexed_path.as_uri())
            relative = source.relative_to(source_dir).as_posix()
            indexed = indexed.withColumn("_source_file", F.lit(relative)) \
                             .withColumn("_run_id", F.lit(run_id)) \
                             .withColumn("_ingest_ts_utc", F.lit(ingest_time))
            group = "rate_bigint" if info["schema_group"][RATE_COLUMNS[0]] == "bigint" else "rate_double"
            bronze_path = stage / "bronze" / f"schema_group={group}" / f"source_file={Path(name).stem}"
            indexed.write.mode("errorifexists").parquet(str(bronze_path))
            # Silver must consume the persisted Bronze layer, not the pre-write frame.
            bronze_readback = spark.read.parquet(str(bronze_path))
            bronze_frames.append((bronze_readback, info, relative, bronze_path))
            info["bronze_path"] = bronze_path.relative_to(stage).as_posix()
            info["bronze_rows"] = indexed.count()
            if info["bronze_rows"] != info["rows_indexed"]:
                raise RuntimeError(f"Bronze row count mismatch for {name}: {info}")
            file_info.append(info)

        bronze_seconds = time.perf_counter() - started
        silver_started = time.perf_counter()
        normalized = []
        for frame, info, relative, _ in bronze_frames:
            casts = [F.col(c).cast(t).alias(c) for c, t in SOURCE_COLUMNS]
            casts += [F.col("_source_file"), F.col("_source_row")]
            normalized.append(frame.select(*casts))
        combined = normalized[0].unionByName(normalized[1])
        checked = classify(combined, benign_label, attack_label).cache()
        valid = F.size("_error_reasons") == 0
        silver = checked.where(valid).drop("_error_reasons")
        quarantine = checked.where(~valid)
        silver_path, quarantine_path = stage / "silver", stage / "quarantine"
        silver.write.parquet(str(silver_path))
        quarantine.write.parquet(str(quarantine_path))
        counts = [r.asDict() for r in checked.groupBy("_source_file").agg(
            F.count("*").alias("bronze_rows"),
            F.count(F.when(valid, 1)).alias("silver_rows"),
            F.count(F.when(~valid, 1)).alias("quarantine_rows"),
        ).orderBy("_source_file").collect()]
        for row in counts:
            if row["bronze_rows"] != row["silver_rows"] + row["quarantine_rows"]:
                raise RuntimeError(f"Bronze != Silver + quarantine: {row}")
        reason_counts = [r.asDict() for r in quarantine.select(F.explode("_error_reasons").alias("reason"))
                         .groupBy("reason").count().orderBy("reason").collect()]
        null_counts = [F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in RATE_COLUMNS]
        rate_nulls = checked.agg(*null_counts).first().asDict()
        silver_seconds = time.perf_counter() - silver_started
        manifest = {
            "dataset": "BigFlow-NIDS V2", "run_id": run_id,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "spark_version": spark.version, "timezone": "UTC",
            "source_root": source_label, "sample_rows_per_file": rows_per_file,
            "row_index_method": "PyArrow sequential iter_batches before filtering; zero-based per source file",
            "sources": file_info, "counts_by_source": counts,
            "bronze_rows": sum(x["bronze_rows"] for x in counts),
            "silver_rows": sum(x["silver_rows"] for x in counts),
            "quarantine_rows": sum(x["quarantine_rows"] for x in counts),
            "quarantine_reason_counts": reason_counts,
            "rate_input_value_counts_by_source": [
                {"path": x["path"], "counts": x["rate_input_value_counts"]} for x in file_info
            ],
            "rate_null_counts_after_normalization": rate_nulls,
            "timings_seconds": {"bronze_index_and_write": bronze_seconds, "silver_transform_and_write": silver_seconds,
                                "total_before_manifest": time.perf_counter() - started},
            "output_bytes": {"bronze": directory_bytes(stage / "bronze"),
                             "silver": directory_bytes(silver_path),
                             "quarantine": directory_bytes(quarantine_path)},
            "silver_schema": silver.schema.jsonValue(),
            "quarantine_schema": quarantine.schema.jsonValue(),
            "label_policy": {"benign": benign_label, "attack": attack_label},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        checked.unpersist()
        shutil.rmtree(indexed_dir)
        (stage / "_SUCCESS").touch()
        stage.rename(output_dir)
        print(json.dumps({"status": "ok", "output": str(output_dir), **manifest}, ensure_ascii=False))
    except Exception:
        if stage.exists():
            shutil.rmtree(stage)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/raw/bigflow"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--scope", choices=("dev", "full"), default="dev",
                        help="dev processes the two representative files; full processes all 67 files")
    parser.add_argument("--preflight-only", action="store_true",
                        help="with --scope full, inspect all input footers/schemas and free disk; do not write")
    parser.add_argument("--pilot-representative-files", action="store_true",
                        help="with --scope full, run the sequential full path on both representative files only")
    parser.add_argument("--rows-per-file", type=int, default=None,
                        help="Dev cap; omit to process both representative files fully")
    parser.add_argument("--arrow-batch-size", type=int, default=20_000)
    parser.add_argument("--benign-label", type=int, default=0)
    parser.add_argument("--attack-label", type=int, default=1)
    a = parser.parse_args()
    if a.rows_per_file is not None and a.rows_per_file < 1:
        parser.error("--rows-per-file must be positive")
    if a.scope == "full" and a.rows_per_file is not None:
        parser.error("--rows-per-file cannot be used with --scope full")
    if a.pilot_representative_files and a.scope != "full":
        parser.error("--pilot-representative-files requires --scope full")
    if a.preflight_only and a.pilot_representative_files:
        parser.error("--preflight-only and --pilot-representative-files cannot be combined")
    if a.arrow_batch_size < 1 or a.benign_label == a.attack_label:
        parser.error("Use positive --arrow-batch-size and distinct label codes")
    if a.preflight_only:
        if a.scope != "full":
            parser.error("--preflight-only requires --scope full")
        _, inventory, rows = discover_full_sources(a.input.resolve())
        disk_path = a.output.resolve().parent
        while not disk_path.exists() and disk_path != disk_path.parent:
            disk_path = disk_path.parent
        free_bytes = shutil.disk_usage(disk_path).free
        rate_groups = {}
        for entry in inventory:
            rate_groups[entry["schema_group"]] = rate_groups.get(entry["schema_group"], 0) + 1
        result = {"status": "preflight_ok" if free_bytes >= FULL_MIN_FREE_BYTES else "insufficient_disk",
                  "scope": "full", "source_files": len(inventory), "source_rows": rows,
                  "schema_groups": rate_groups, "disk_path": str(disk_path),
                  "free_disk_bytes": free_bytes, "minimum_free_disk_bytes": FULL_MIN_FREE_BYTES}
        print(json.dumps(result, ensure_ascii=False))
        if free_bytes < FULL_MIN_FREE_BYTES:
            raise SystemExit(2)
        return
    spark = (SparkSession.builder.appName(f"BigFlow Batch {a.run_id}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        if a.scope == "full":
            build_full(spark, a.input, a.output, a.run_id, a.arrow_batch_size,
                       a.benign_label, a.attack_label, a.pilot_representative_files)
        else:
            build(spark, a.input, a.output, a.run_id, a.rows_per_file, a.arrow_batch_size,
                  a.benign_label, a.attack_label)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
