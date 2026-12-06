# 自学习研究：使用说明

## 它是什么

一条和交易**完全隔开**的研究流水线：冻结数据快照 → 质量检查 → 训练期内筛因子、选参数 → 分层时间验证 → 冻结完整模型 → 一次性保留区间检验 + 同源执行（网格引擎 + 撮合核心）成本估计 → 模型可用之后的新数据上做前向比较 → 研究冠军晋升 / 回退。

研究冠军**只用于研究影子**：不写 `config.yaml`、覆盖文件或 `symbols.json` 的参数，不调用自动采纳、启停交易或下单；不影响 `assess` 的 `demo_ok`。

## 怎么运行

```
python main.py research run     --symbol BTC-USDT-SWAP [--research-config research.yaml] [--snapshot 快照目录] [--output-dir 目录]
python main.py research status  --symbol BTC-USDT-SWAP
python main.py research forward --symbol BTC-USDT-SWAP          # 用新数据给研究影子 / 冠军追加前向预测并比较
python main.py research promote --symbol BTC-USDT-SWAP --pipeline pl-xxxx   # 只有前向比较通过才允许
python main.py research rollback --symbol BTC-USDT-SWAP
```

不带 `--snapshot` 时，用本机已有的 K 线缓存（`data/cache_<币种>_5m.csv`）和因子库（`data/sentiment/`）做快照，**不联网下载**。客户端「学习中心」顶部有「自学习研究」区和「立即运行一次」按钮；自动运行默认关闭（`research.yaml` 的 `auto_enabled`）。

## 状态

- 任务状态 `job_status`：completed / failed / budget_exhausted（任务完成 ≠ 模型有效）
- 证据结论 `validation_status`：insufficient（证据不足）/ rejected / eligible_for_forward（可进入前向）/ forward_pending / eligible_for_research_promotion
- 模型生命周期：candidate / shadow（研究影子）/ champion（研究冠军）/ retired / quarantined

## 文件在哪里

```
data/research/<币种>/
  snapshots/<snapshot_id>/snapshot.json, manifest.json   冻结数据（带内容哈希）
  runs/<run_id>/  manifest, config.resolved, data_quality, split_plan, trials.jsonl,
                  evaluation, execution_evaluation, report    每次运行（失败 / 超预算也保留）
  models/<pipeline_id>/pipeline.json                      不可变完整工件（内容和身份不符就拒绝加载）
  forward/<pipeline_id>/predictions.jsonl                 前向预测（只追加，不改写）
  holdout_ledger.json                                     保留区间消费记录（用过一次就不再算独立检验）
  lifecycle.json, active.json, events.jsonl, schedule.json
backtest_results/latest_research_<币种>.json              最近一次报告的索引（不是冠军指针）
data/research/decisions.jsonl                             交易参数采用 / 建议的决定记录（P2-2）
```

## 数据限制

- 历史数据没有记录本机接收时间，可用时间按「K 线收盘 + 5 分钟」假设（`modeled`），只能当历史研究证据；从这次版本起，多因子采集会记下实际接收时间（`data/sentiment/_arrivals_<币种>.jsonl`），之后的数据才是 `measured`，前向证据只认它。
- 执行估计只有小时收盘价路径（受限模拟），资金费按真实结算记录；缺资金费记录 → 成本证据不全 → 不能通过。
- 24 小时标签互相重叠，报告里给出「有效独立样本 ≈ 样本数 ÷ 24」和不重叠子样本 IC。

## 恢复

工件写入采用临时文件 + 落盘 + 替换；读取时重新计算身份，半写或被改过的工件会被拒绝。冠军工件损坏时研究预测暂停（不会输出 0 冒充中性），`rollback` 回到上一个兼容版本，没有就保持暂停。

## 以后要启用自动研究

1. 复制 `research.yaml.example` 为 `research.yaml`，把 `auto_enabled` 改为 true；
2. 积累 measured 数据：至少 `min_common` 个共同成熟样本、跨度 `min_span_h` 小时，研究影子才可能晋升。
