r"""Spark MLlib experiment for Tianchi used-car price prediction.

Run on Windows from project root:
  D:\Anaconda\python.exe spark_run.py --master local[2]
PySpark and Java 17 can be placed in .spark_deps/ and runtime/ respectively.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOCAL_SPARK = ROOT / ".spark_deps"
if LOCAL_SPARK.exists():
    sys.path.insert(0, str(LOCAL_SPARK))
JAVA_DIRS = sorted((ROOT / "runtime").glob("jdk-17*-jre"))
if JAVA_DIRS and not os.environ.get("JAVA_HOME"):
    os.environ["JAVA_HOME"] = str(JAVA_DIRS[-1])
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import SparkSession, functions as F

RAW_COLUMNS = [
    "SaleID", "name", "regDate", "model", "brand", "bodyType", "fuelType",
    "gearbox", "power", "kilometer", "notRepairedDamage", "regionCode",
    "seller", "offerType", "creatDate", "price",
    *[f"v_{i}" for i in range(15)],
]
FEATURES = [
    "name", "model", "brand", "bodyType", "fuelType", "gearbox", "power",
    "kilometer", "notRepairedDamage", "regionCode", "seller", "offerType",
    *[f"v_{i}" for i in range(15)],
    "reg_year", "reg_month", "created_month", "vehicle_age_months", "power_log1p",
    "kilometer_per_year",
]


def read_raw(spark: SparkSession, path, labeled: bool):
    uri = path if isinstance(path, str) else path.resolve().as_uri()
    df = spark.read.options(header=True, sep=" ", inferSchema=False, mode="FAILFAST").csv(uri)
    expected = RAW_COLUMNS if labeled else [c for c in RAW_COLUMNS if c != "price"]
    if df.columns != expected:
        raise ValueError(f"Unexpected columns in {uri}: {df.columns}")
    for name in expected:
        df = df.withColumn(name, F.col(name).cast("double"))
    return df


def prepare(df, labeled: bool):
    reg = F.col("regDate")
    created = F.col("creatDate")
    df = (df.withColumn("reg_year", F.floor(reg / 10000))
          .withColumn("reg_month", F.floor(reg / 100) % 100)
          .withColumn("created_year", F.floor(created / 10000))
          .withColumn("created_month", F.floor(created / 100) % 100)
          .withColumn("power", F.least(F.greatest(F.col("power"), F.lit(0.0)), F.lit(600.0))))
    age = (F.col("created_year") - F.col("reg_year")) * 12 + F.col("created_month") - F.col("reg_month")
    df = (df.withColumn("vehicle_age_months", F.least(F.greatest(age, F.lit(0.0)), F.lit(1200.0)))
          .withColumn("power_log1p", F.log1p(F.col("power")))
          .withColumn("kilometer_per_year", F.col("kilometer") / F.greatest(F.col("vehicle_age_months") / 12, F.lit(0.5))))
    # Spark tree estimators do not accept nulls in the assembled vector.
    df = df.fillna(-1.0, subset=FEATURES)
    selected = ["SaleID", *FEATURES] + (["price"] if labeled else [])
    return VectorAssembler(inputCols=FEATURES, outputCol="features").transform(df.select(*selected))


def evaluate(predictions):
    predictions = predictions.withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0))).cache()
    scores = {
        metric: float(RegressionEvaluator(labelCol="price", predictionCol="prediction", metricName=metric).evaluate(predictions))
        for metric in ("mae", "rmse", "r2")
    }
    predictions.unpersist()
    return scores


def candidate(name: str):
    if name == "rf":
        return RandomForestRegressor(featuresCol="features", labelCol="price", numTrees=40, maxDepth=9, maxBins=64, minInstancesPerNode=5, seed=42, subsamplingRate=0.8)
    if name == "gbt":
        return GBTRegressor(featuresCol="features", labelCol="price", maxIter=50, maxDepth=5, maxBins=64, stepSize=0.1, minInstancesPerNode=10, seed=42, subsamplingRate=0.8)
    raise ValueError(name)


def save_one_csv(df, target: Path):
    """Write a small result as one CSV from Spark's partitioned output."""
    temp_dir = target.parent / (target.stem + "_spark_parts")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(temp_dir.resolve().as_uri())
    parts = list(temp_dir.glob("part-*.csv"))
    if len(parts) != 1:
        raise RuntimeError("Expected one Spark CSV part in {}".format(temp_dir))
    shutil.copyfile(str(parts[0]), str(target))
    if temp_dir.resolve().parent != target.parent.resolve() or not temp_dir.name.endswith("_spark_parts"):
        raise RuntimeError("Refusing to remove unexpected Spark temporary directory")
    shutil.rmtree(str(temp_dir))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--master", default="local[2]", help="Spark master, e.g. local[1], local[2], spark://host:7077")
    parser.add_argument("--models", nargs="+", choices=["rf", "gbt"], default=["rf", "gbt"])
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--data-uri", help="Optional HDFS directory holding the three input files")
    parser.add_argument("--output-dir", type=Path, default=Path("spark_results"))
    parser.add_argument("--benchmark-only", action="store_true", help="Skip full-data refit and Test A/B output")
    args = parser.parse_args()
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    spark = (SparkSession.builder.master(args.master).appName("TianchiUsedCarPrice")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.driver.memory", args.driver_memory)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        def input_path(filename):
            return args.data_uri.rstrip("/") + "/" + filename if args.data_uri else ROOT / "data" / filename

        train = read_raw(spark, input_path("used_car_train_20200313.csv"), True)
        # Guard against whitespace parsing errors in rows with empty fields.
        check = train.where(F.col("SaleID") == 154).select("price").first()
        if check is None or check.price != 100:
            raise ValueError(f"CSV parsing is misaligned: SaleID 154 has price {check}")
        parsed = prepare(train, True).cache()
        total = parsed.count()
        if total != 150000:
            raise ValueError(f"Expected 150000 training rows, got {total}")
        # Hash on transaction ID gives a stable ~20% holdout across Spark masters.
        fold = F.pmod(F.xxhash64(F.col("SaleID"), F.lit(42)), F.lit(5))
        fit = parsed.where(fold != 0).cache()
        valid = parsed.where(fold == 0).cache()
        n_fit, n_valid = fit.count(), valid.count()
        median = fit.approxQuantile("price", [0.5], 0.001)[0]
        baseline = evaluate(valid.withColumn("prediction", F.lit(median)))
        results = {"median_baseline": {"metrics": baseline, "fit_seconds": 0.0}}
        models = {}
        for name in args.models:
            t = time.perf_counter()
            model = candidate(name).fit(fit)
            fit_seconds = time.perf_counter() - t
            t = time.perf_counter()
            score = evaluate(model.transform(valid))
            score_seconds = time.perf_counter() - t
            results[name] = {"metrics": score, "fit_seconds": round(fit_seconds, 2), "score_seconds": round(score_seconds, 2)}
            models[name] = model
            print(name, results[name], flush=True)
        best = min(args.models, key=lambda name: results[name]["metrics"]["mae"])
        if not args.benchmark_only:
            valid_predictions = (models[best].transform(valid)
                                 .select("SaleID", F.col("price").alias("actual_price"),
                                         F.greatest(F.col("prediction"), F.lit(0.0)).alias("predicted_price"))
                                 .withColumn("absolute_error", F.abs(F.col("actual_price") - F.col("predicted_price")))
                                 .orderBy("SaleID"))
            save_one_csv(valid_predictions, output / "validation_predictions.csv")
            t = time.perf_counter()
            final_model = candidate(best).fit(parsed)
            final_fit_seconds = time.perf_counter() - t
            for label, filename in (("testA", "used_car_testA_20200313.csv"), ("testB", "used_car_testB_20200421.csv")):
                test = prepare(read_raw(spark, input_path(filename), False), False)
                pred = (final_model.transform(test)
                        .select(F.col("SaleID").cast("long").alias("SaleID"),
                                F.greatest(F.col("prediction"), F.lit(0.0)).alias("price"))
                        .orderBy("SaleID"))
                if pred.count() != 50000 or pred.where(F.col("price").isNull()).limit(1).count() != 0:
                    raise ValueError(f"Invalid {label} prediction output")
                save_one_csv(pred, output / f"submission_{label}.csv")
            results[best]["full_data_fit_seconds"] = round(final_fit_seconds, 2)
        summary = {
            "engine": "Apache Spark MLlib", "spark_version": spark.version,
            "java_home": os.environ.get("JAVA_HOME"), "python": platform.python_version(),
            "master": args.master, "default_parallelism": spark.sparkContext.defaultParallelism,
            "data_uri": args.data_uri or (ROOT / "data").resolve().as_uri(),
            "split": {"train": n_fit, "validation": n_valid, "testA": 50000, "testB": 50000},
            "feature_count": len(FEATURES), "features": FEATURES, "models": results,
            "selected_model": best, "total_seconds": round(time.perf_counter() - started, 2),
            "benchmark_only": args.benchmark_only,
            "note": "local[n] is a single-machine multithreaded Spark runtime, not a multi-node cluster.",
        }
        (output / "spark_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print("finished", summary["selected_model"], summary["total_seconds"], flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
