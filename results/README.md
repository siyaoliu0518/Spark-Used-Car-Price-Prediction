# Results

`reference/` contains the original recorded experiment summary, console log, environment record, HDFS listing and source checksum. Historical paths and account labels in these files describe the original VM, not required settings. The checksum refers to `code/spark_run.py`; verify from the repository root with `sha256sum code/spark_run.py`.

New experiments write to `runs/latest/` by default (ignored by Git). Full runs produce `spark_summary.json`, `run.log`, `validation_predictions.csv`, `submission_testA.csv` and `submission_testB.csv`. Use a new OUTPUT_DIR to keep separate runs. Raw predictions are excluded from this release.
