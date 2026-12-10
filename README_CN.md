# 基于 Spark 与 HDFS 的二手车价格预测

[English](README.md) | [简体中文](README_CN.md)

![Spark](https://img.shields.io/badge/Spark-3.4.0-E25A1C) ![Hadoop](https://img.shields.io/badge/Hadoop-3.3.5-64748B) ![Python](https://img.shields.io/badge/Python-3.10.14-3776AB)

本项目为分布式计算课程设计，使用 Hadoop HDFS 存储数据，借助 Apache Spark MLlib 实现二手车价格回归预测。比较中位数基线、随机森林和梯度提升树，依据验证集 MAE 选择模型，并使用全部有标签数据重训。

## 系统架构

![HDFS 与 Spark 实验流程](figures/system_architecture.svg)

## 实验概览

| 数据总量 | 输入特征 | 最优模型（按 MAE） | 验证集 MAE | 总耗时 |
|---:|---:|---|---:|---:|
| 250,000 | 33 | 随机森林 | **814.24** | 220.18 s |

| Model | MAE ↓ | RMSE ↓ | R² ↑ | Fit time (s) |
|---|---:|---:|---:|---:|
| Median baseline | 4545.36 | 8136.57 | -0.12849 | — |
| Random Forest | **814.24** | 1720.70 | 0.94953 | **33.16** |
| GBT | 896.04 | **1706.69** | **0.95035** | 55.18 |

有标签数据 150,000 条（训练 120,215，验证 29,785），Test A/B 各 50,000 条。随机森林全量重训耗时 50.11 秒。本次历史实验从 HDFS 读取数据，Spark 使用单机 `local[2]`，并非多节点集群。测试集标签不可用，因此指标仅来自验证集。

## 实验可视化

<table><tr><td><img src="figures/mae_comparison.png" alt="Validation MAE comparison" width="420"></td><td><img src="figures/training_time.png" alt="Training time comparison" width="420"></td></tr><tr><td><img src="figures/actual_vs_predicted.png" alt="Actual versus predicted prices" width="420"></td><td><img src="figures/error_distribution.png" alt="Absolute error distribution" width="420"></td></tr></table>

图表由原始实验汇总及全部 29,785 条验证集预测生成，误差直方图纵轴采用对数刻度。随机森林 MAE 更低，GBT 的 RMSE 与 R² 略优。

## 实验环境

Hadoop 3.3.5、Spark 3.4.0、Scala 2.12.17、Python 3.10.14、OpenJDK 8，Driver 内存 2 GB。需要 Linux/Bash 环境；HDFS 需单独配置并启动。可通过 `python -m pip install -r requirements.txt` 安装对应 PySpark，或使用 Spark 自带 Python 接口。

## 快速运行

根据 [数据集说明](data/README.md) 获取数据，进入仓库根目录。

本地文件：

```bash
bash code/run_experiment.sh
```

HDFS（根据实际 NameNode 和目录调整）：

```bash
export DATA_URI=hdfs://localhost:9000/user/$USER/used_car/data
hdfs dfs -mkdir -p "$DATA_URI"
hdfs dfs -put data/used_car_*.csv "$DATA_URI/"
bash code/run_experiment.sh
```

可设置 `SPARK_HOME`、`SPARK_SUBMIT`、`PYTHON_BIN`、`OUTPUT_DIR`；追加 `--benchmark-only` 可跳过全量重训及测试预测。启动脚本显式传入数据路径，核心 Python 文件保持原样。多节点运行需要额外配置。

## 目录说明

- `code/`：核心代码及启动脚本
- `data/`：数据获取说明
- `figures/`：架构图及实验图表
- `results/reference/`：历史结果和实验记录
- `docs/`：原始报告及发布说明

不分发原始数据和预测 CSV；尚未选择开源许可证，公开前需确认代码权属及授权。详见 [发布说明](docs/release_notes.md)。
