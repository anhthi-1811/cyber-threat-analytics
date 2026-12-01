"""Inventory BigFlow-NIDS V2 and publish a small Silver handoff."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import tempfile

from pyspark.sql import SparkSession, functions as F

from src.streaming.contract import SOURCE_COLUMNS

EXPECTED_ROWS = 66_935_021
RATE_COLUMNS = {"SRC_TO_DST_SECOND_BYTES", "DST_TO_SRC_SECOND_BYTES"}


def inventory(spark, source, files):
    jvm = spark._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    expected = dict(SOURCE_COLUMNS)
    entries = []
    for path in files:
        frame = spark.read.parquet(path.as_uri())
        schema = dict(frame.dtypes)
        if schema.keys() != expected.keys() or any(
            schema[name] != ("bigint" if dtype == "long" else dtype)
            and not (name in RATE_COLUMNS and schema[name] == "bigint")
            for name, dtype in expected.items()
        ):
            raise ValueError(f"Unexpected source schema in {path}: {schema}")
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path.as_uri())
        parquet_input = jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
            hadoop_path, hadoop_conf
        )
        reader = jvm.org.apache.parquet.hadoop.ParquetFileReader.open(parquet_input)
        try:
            entries.append({
                "path": path.relative_to(source).as_posix(),
                "bytes": path.stat().st_size,
                "rows": reader.getRecordCount(),
                "schema_group": {name: schema[name] for name in sorted(RATE_COLUMNS)},
            })
        finally:
            reader.close()
    return entries


def classify(frame, benign_label, attack_label):
    # Keep source duration, duplicate rows, and source label/category values.
    for name, dtype in SOURCE_COLUMNS:
        if dtype == "double":
            value = F.col(name).cast("double")
            frame = frame.withColumn(
                name, F.when(~F.isnan(value) & (F.abs(value) != float("inf")), value)
            )

    def out_of_range(name, low, high):
        value = F.col(name)
        return value.isNull() | ~value.between(low, high)

    rules = {
        "missing_flow_start": F.col("FLOW_START_MILLISECONDS").isNull(),
        "missing_flow_end": F.col("FLOW_END_MILLISECONDS").isNull(),
        "flow_end_before_start": F.col("FLOW_END_MILLISECONDS") < F.col("FLOW_START_MILLISECONDS"),
        "label_out_of_domain": F.col("Label").isNull() | ~F.col("Label").isin(benign_label, attack_label),
        "attack_missing": F.col("Attack").isNull() | (F.trim("Attack") == ""),
        "port_out_of_range": out_of_range("L4_SRC_PORT", 0, 65535) | out_of_range("L4_DST_PORT", 0, 65535),
        "protocol_out_of_range": out_of_range("PROTOCOL", 0, 255),
        "negative_bytes_or_pkts": F.least("IN_BYTES", "OUT_BYTES", "IN_PKTS", "OUT_PKTS") < 0,
    }
    reasons = F.array(*(F.when(condition, F.lit(name)) for name, condition in rules.items()))
    return frame.withColumn("_error_reasons", F.filter(reasons, lambda reason: reason.isNotNull()))


def build(spark, args):
    source = args.source_dir.resolve()
    output = args.output_dir.resolve()
    if output.is_relative_to(source) or source.is_relative_to(output):
        raise ValueError("Source and output directories must not overlap")
    if output.exists():
        raise FileExistsError(f"Output already exists: {output}")
    files = sorted(source.rglob("merged_part_*.parquet"))
    by_name = {path.name: path for path in files}
    if len(by_name) != len(files):
        raise ValueError("Duplicate Parquet basenames. Set --source-dir to one dataset copy.")
    expected_names = {f"merged_part_{index}.parquet" for index in range(67)}
    if by_name.keys() != expected_names:
        raise ValueError(f"Expected 67 V2 parts. Missing: {sorted(expected_names - by_name.keys())}; "
                         f"unexpected: {sorted(by_name.keys() - expected_names)}")

    entries = inventory(spark, source, files)
    source_rows = sum(entry["rows"] for entry in entries)
    if source_rows != EXPECTED_ROWS:
        raise ValueError(f"Expected {EXPECTED_ROWS} source rows, found {source_rows}")
    names = ["merged_part_0.parquet", "merged_part_10.parquet"]
    selected = {name: by_name[name].relative_to(source).as_posix() for name in names}
    frames = []
    for relative_path in selected.values():
        raw = spark.read.parquet((source / relative_path).as_uri()).limit(args.rows_per_file)
        frame = raw.select(
            *(F.col(name).cast(dtype).alias(name) for name, dtype in SOURCE_COLUMNS),
            F.lit(relative_path).alias("_source_file"),
        )
        frames.append(classify(frame, args.benign_label, args.attack_label))
    checked = frames[0].unionByName(frames[1]).cache()
    output.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".week1-", dir=output.parent))
    try:
        valid = F.size("_error_reasons") == 0
        silver = checked.where(valid).drop("_error_reasons")
        quarantine = checked.where(~valid)
        counts = [
            row.asDict() for row in checked.groupBy("_source_file").agg(
                F.count("*").alias("sample_rows"),
                F.count(F.when(valid, 1)).alias("silver_rows"),
                F.count(F.when(~valid, 1)).alias("quarantine_rows"),
            ).orderBy("_source_file").collect()
        ]
        expected_sample = {
            entry["path"]: min(entry["rows"], args.rows_per_file)
            for entry in entries if entry["path"] in selected.values()
        }
        if {row["_source_file"]: row["sample_rows"] for row in counts} != expected_sample:
            raise RuntimeError(f"Sample row counts differ from Parquet inventory: {counts}")
        for frame, name in ((silver, "silver"), (quarantine, "quarantine")):
            frame.write.parquet((stage / name).as_uri())
            actual = spark.read.parquet((stage / name).as_uri())
            if actual.dtypes != frame.dtypes or actual.count() != sum(row[f"{name}_rows"] for row in counts):
                raise RuntimeError(f"{name} readback differs from expected schema or row count")
        label_counts = [
            row.asDict() for row in silver.groupBy("Label", "Attack").count().orderBy("Label", "Attack").collect()
        ]
        manifest = {
            "dataset": "BigFlow-NIDS V2",
            "dataset_doi": "10.17632/nv729tbdgz.2",
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "spark_version": spark.version,
            "source_root_relative_to_run": os.path.relpath(source, output),
            "source_rows": source_rows,
            "source_files": entries,
            "sample_method": "Up to rows_per_file physical input rows per representative file; integration fixture",
            "rows_per_file": args.rows_per_file,
            "counts_by_source": counts,
            "silver_label_counts": label_counts,
            "label_policy": {"benign": args.benign_label, "attack": args.attack_label},
            "silver": {"path": "silver", "schema": silver.schema.jsonValue()},
            "quarantine": {"path": "quarantine", "schema": quarantine.schema.jsonValue()},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        stage.rename(output)
    finally:
        checked.unpersist()
        if stage.exists():
            shutil.rmtree(stage)
    print(f"Published {output}: {counts}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-dir", type=Path, default=Path("data/raw/bigflow"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/batch/week1/dev-v1"))
    parser.add_argument("--rows-per-file", type=int, default=10_000)
    parser.add_argument("--benign-label", type=int, default=0)
    parser.add_argument("--attack-label", type=int, default=1)
    args = parser.parse_args()
    if args.rows_per_file < 1 or args.benign_label == args.attack_label:
        parser.error("Use positive --rows-per-file and distinct label codes")
    spark = SparkSession.builder.appName("BigFlow Week 1").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    try:
        build(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
