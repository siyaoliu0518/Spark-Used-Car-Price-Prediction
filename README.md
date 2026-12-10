# Spark Used Car Price Prediction

[English](README.md) | [简体中文](README_CN.md)

![Spark](https://img.shields.io/badge/Spark-3.4.0-E25A1C) ![Hadoop](https://img.shields.io/badge/Hadoop-3.3.5-64748B) ![Python](https://img.shields.io/badge/Python-3.10.14-3776AB)

A course project for used-car price regression with Hadoop HDFS and Apache Spark MLlib. It compares a median baseline, Random Forest and Gradient-Boosted Trees, selects by validation MAE and refits on all labeled records.

## System architecture

![HDFS and Spark workflow](figures/system_architecture.svg)

## Results at a glance

| Total records | Input features | Selected model | Validation MAE | Total run |
|---:|---:|---|---:|---:|
| 250,000 | 33 | Random Forest | **814.24** | 220.18 s |

| Model | MAE ↓ | RMSE ↓ | R² ↑ | Fit time (s) |
|---|---:|---:|---:|---:|
| Median baseline | 4545.36 | 8136.57 | -0.12849 | — |
| Random Forest | **814.24** | 1720.70 | 0.94953 | **33.16** |
| GBT | 896.04 | **1706.69** | **0.95035** | 55.18 |

150,000 labeled records (120,215 training / 29,785 validation), 100,000 unlabeled test records, 33 input features. RF full-data refit: 50.11 s; complete run: 220.18 s. Results are from the supplied historical HDFS experiment, not a new run. Spark ran in `local[2]` on a single machine; no multi-node speedup is claimed. Test A/B labels are unavailable, so the metrics are validation metrics only.

## Experimental visualizations

<table><tr><td><img src="figures/mae_comparison.png" alt="Validation MAE comparison" width="420"></td><td><img src="figures/training_time.png" alt="Training time comparison" width="420"></td></tr><tr><td><img src="figures/actual_vs_predicted.png" alt="Actual versus predicted prices" width="420"></td><td><img src="figures/error_distribution.png" alt="Absolute error distribution" width="420"></td></tr></table>

Charts use the original summary and all 29,785 validation predictions. The error histogram uses a logarithmic count axis. RF has lower MAE, while GBT has slightly better RMSE and R².

## Environment

Reference: Hadoop 3.3.5, Spark 3.4.0, Scala 2.12.17, Python 3.10.14, OpenJDK 8 (1.8.0_292), driver memory 2 GB. Use a configured Linux/Bash environment with Java and Spark; for HDFS runs, configure and start HDFS separately. A standalone Python environment may install the matching PySpark version with `python -m pip install -r requirements.txt`; alternatively use the Python bindings supplied by the matching Spark installation.

## Quick start

1. Obtain the original data as described in [data/README.md](data/README.md). Run the following commands from the repository root.
2. For local files:

```bash
bash code/run_experiment.sh
```

3. For HDFS (example URI; adjust to your NameNode and writable directory):

```bash
export DATA_URI=hdfs://localhost:9000/user/$USER/used_car/data
hdfs dfs -mkdir -p "$DATA_URI"
hdfs dfs -put data/used_car_*.csv "$DATA_URI/"
bash code/run_experiment.sh
```

Set `SPARK_HOME` or `SPARK_SUBMIT` if Spark is not on PATH, and `PYTHON_BIN` to the appropriate Python executable. Set `OUTPUT_DIR` for separate runs. To skip full-data refit and test output, append `--benchmark-only` to the Bash command.

The wrapper explicitly passes the data URI because the unchanged original Python file otherwise expects data beside the script. The wrapper is intended for local Spark execution, including reading HDFS; cluster deployment would require additional configuration.

## Repository layout

- `code/`: original Spark experiment and configurable launcher
- `data/`: dataset acquisition instructions
- `figures/`: architecture and charts from recorded results
- `results/reference/`: reference metrics, logs and provenance
- `docs/`: original report and release notes

No raw datasets or prediction CSVs are distributed. No license has been selected; confirm ownership and permissions before public release. See [results](results/README.md) and [release notes](docs/release_notes.md).
