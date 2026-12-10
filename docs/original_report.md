# 基于 HDFS 与 Spark 的二手车价格预测

## 1. 项目简介

本项目基于 Hadoop HDFS 和 Apache Spark MLlib，
实现二手车数据存储、数据预处理、特征工程、
机器学习模型训练、模型评估及价格预测。

## 2. 实验环境

- Hadoop 3.3.5
- Apache Spark 3.4.0
- Scala 2.12.17
- Python 3.10.14
- OpenJDK 1.8.0_292
- Spark 运行模式：local[2]
- 默认并行度：2
- Driver 内存：2 GB

## 3. 数据集

- 数据总量：250000 条
- 有标签数据：150000 条
- 训练集：120215 条
- 验证集：29785 条
- Test A：50000 条
- Test B：50000 条
- 输入特征数量：33

## 4. 实验流程

1. 将原始数据存储至 HDFS
2. Spark 直接读取 HDFS 数据
3. 数据预处理与特征工程
4. 划分训练集与验证集
5. 构建中位数基线模型
6. 训练随机森林与 GBT 模型
7. 根据验证集 MAE 选择最优模型
8. 使用全部有标签数据重训随机森林
9. 生成 Test A 和 Test B 预测结果

## 5. 实验结果

| 模型 | MAE | RMSE | R2 |
| --- | --- | --- | --- |
| Median Baseline | 4545.36 | 8136.57 | -0.12849 |
| Random Forest | 814.24 | 1720.70 | 0.94953 |
| GBT | 896.04 | 1706.69 | 0.95035 |

最终选择随机森林作为价格预测模型。

- 随机森林训练耗时：33.16 秒
- GBT 训练耗时：55.18 秒
- 随机森林全量重训耗时：50.11 秒
- 完整实验耗时：220.18 秒

## 6. 文件说明

- code/spark_run.py：核心实验源代码
- code/run_experiment.sh：实验启动脚本
- results/spark_summary.json：实验结果汇总
- results/run.log：实验运行日志
- results/hdfs_inputs.txt：HDFS 输入数据记录
- results/source_sha256.txt：源代码校验记录
- results/validation_predictions.csv：验证集预测结果
- results/submission_testA.csv：Test A 预测结果
- results/submission_testB.csv：Test B 预测结果
- environment.txt：实验环境信息

## 7. 实验复现

配置 Hadoop、Spark 和 Python 运行环境，
将原始数据上传至 HDFS 对应目录，
将 spark_run.py 放入项目根目录，
根据实际环境修改 run_experiment.sh 中的路径，
然后通过 Bash 执行启动脚本。

## 8. 实验说明

本项目采用 Spark local[2] 单机双线程运行模式，
并通过 HDFS 进行数据存储与读取，
不涉及多节点集群性能测试。

Test A 和 Test B 不包含真实价格标签，
因此实验报告中的 MAE 为验证集评价指标。
