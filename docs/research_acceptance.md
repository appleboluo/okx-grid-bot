# 自学习研究集成：验收记录（2026-11-01，本机 macOS / Python 3.9，离线）

全部测试入口：`tests/run_all.sh`（复制到临时目录，不含 config.yaml / client.json / research.yaml / .env，清理 OKX_/API_ 等环境变量）。
本次结果：21 个测试文件全部通过，`fingerprint_check` 回测结果逐位一致（新研究关闭时原有行为不变）。

| 步骤 | 状态 | 修改位置 | 验收命令 / 测试 | 结果与证据 | 未完成原因 |
|---|---|---|---|---|---|
| 1 基线与无凭据测试环境 | 通过 | tests/run_all.sh | run_all.sh | 测试副本不含 config.yaml 等（脚本内检查），环境变量清理；test_audit2 夹具补 `method`（修夹具，未放宽校验） | 没有做「哨兵密钥」逐文件扫描，只排除文件 + 存在性检查 |
| 2 独立配置、身份、存储 | 通过 | research.py（load_rc / Registry / pipeline_id）、research.yaml.example | test_research.py R08、R15、CLI 段 | 研究配置单独文件、未知项（含 api）拒绝；两币种目录隔离；非法币种 / 路径拒绝；改数据 / mu / 特征顺序 / 目标期限身份都变 | 无 |
| 3 数据质量、可用时间、成熟标签 | 通过 | research_data.py（hourly_quality / build_snapshot / matured）、sentiment.update_store 记录 `_arrivals` | test_research.py R01 R02 | 重复 / 冲突 / 乱序 / 秒级时间戳 / 未收盘 / 坏值 / 缺小时 / 陈旧计数；删一小时后 24h 标签不变 25h；成熟前 1ms 不进训练；旧数据 `modeled` | 历史数据没有真实接收时间（只能 modeled）；修订（revision_id）只在快照层面通过内容哈希体现，未做逐条修订版本 |
| 4 有限因子筛选 | 通过 | research_data.CATALOG / screen_factors / fit_processor / transform | R03 R04 R05 | 9 因子 + 4 价格特征；复制因子按 \|IC\| 规则只留一个；常数 / 全缺失识别；缺失掩码；改外层标签不影响训练内选择 | 无 |
| 5 分层时间验证与试验账本 | 通过 | research_data.split_plan / purged_train，research.select / run | R06 R07、拒绝链 | 按标签真实起止清除跨边界样本；外层评价选择流程；保留区间消费记录、重用即降为开发证据；trials.jsonl 记录全部试验；折数不足 / 预算耗尽为非通过 | 不确定性只给不重叠子样本 IC 和有效样本数，未做分块 bootstrap 置信区间 |
| 6 冻结模型与冠军 / 挑战者 | 通过 | research.fit_pipeline / predict / forward / promote / rollback / research_predict | R08–R11、完整链路② | 工件不可变、身份校验；前向只用模型可用之后的 measured 数据；共同成熟样本比较；无冠军时和加权基线比（bootstrap）；半写工件拒绝、无兼容版本暂停研究预测 | 研究推断没有接入交易的 `record_signal`（按边界只用于研究影子） |
| 7 同源执行与研究影子 | 部分 | research.execution_eval（GridEngine + SimCore） | 完整链路①、R12 | 独立账户、基础 / 压力成本、真实资金费事件、断流跳过；压力成本下不如中性网格即拒绝 | 只有小时收盘路径（受限模拟），没有逐笔 / 排队 |
| 8 有预算、可恢复的调度 | 通过 | research.check_trigger / mark_run_done，console.next_due（research 默认不排程） | R13 | 默认不自动训练；质量故障只阻断；新成熟样本够才入队且只入队一次 | 漂移监控（特征分布变化）未单独实现 |
| 9 CLI / API / 学习中心 | 通过 | main.py research …，console（RESEARCH、_spawn_research、_finish、record_history、/api/research、/api/result?name=research），web/console.html loadResearch | test_research.py CLI 段、R14 spy | 成功 / 失败不调用 _adopt_demo_params、set_params、reconfigure、启停；学习中心显示质量、因子、折、保留区间、执行估计、冠军 / 前向、事件 | 界面沿用现有深色主题（没有改成白底） |
| 10 端到端与交付 | 通过（工程闭环） | docs/、docs/research_synthetic_example/ | test_research.py、示例目录 | 合成数据完整链路 + 拒绝链；真实本机 BTC 数据跑过一次：被拒绝（压力成本下不如中性网格） | 真实市场前向证据：forward_pending（需要积累 measured 数据） |

## 真实前向证据还需要什么

- measured 数据：从本版本部署后开始记录接收时间；至少 `promotion.min_common`（默认 72）个共同成熟样本、跨度 72 小时以上；
- 有通过保留区间和成本门槛的研究影子（本机真实数据这一次没有通过）；
- 资金费记录覆盖评估区间。

不填造完成日期或表现。合成示例目录只演示流程。
