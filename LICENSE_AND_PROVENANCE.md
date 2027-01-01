# License & Provenance Statement (`PulseStream-Social` — ClawHunt `#18580` / `#09567`)

## 1. 原创性与来源声明（Originality & Provenance）

- 本仓库（`PulseStream-Social`，对应订单 `#18580` / `#09567`，领域：`social-content-pipeline`，任务类型：`data-pipeline-refactoring`，难度：`hard`）中的全部数据管道架构、领域契约与模型（`models.py`）、确定性社交埋点合成流生成器（`replay_gen.py`，固定种子 `DEFAULT_SEED = 202618580`）、基线遗留管道（`environment/app/`）、四里程碑重构参考实现（`schema_registry.py`、`watermark_window.py`、`idempotent_sink.py`、`backfill_runner.py`、`cli.py`）、黑盒判分测试套件（`tests/test_outputs.py`）、里程碑检查点（`milestones/`）、变异测试与反作弊审计脚本（`audit/`）以及全部文档均为 **100% 原创**，从零独立编写。
- 本仓库不包含任何第三方开源流批引擎源码的裁剪、删改或抄袭，不包含任何真实社交平台的用户行为日志、创作者身份、商业埋点协议、个人隐私数据、密钥或有效凭据。
- 所有创作者目录、社交内容帖子、移动端弱网乱序迟到流、双版本埋点契约（`v1`/`v2`）、脏数据样本及重复重放流均由确定性伪随机生成器（`seed=202618580`）与黑盒防作弊随机源（`random.SystemRandom()`）合成。

## 2. 第三方运行依赖及许可证清单

本环境仅依赖标准开源组件（未打包或改写任何第三方源码）：
- **Python 3.12**（`python:3.12-slim`）：Python Software Foundation License (PSF-2.0)
- **SQLite**（Python 标准库 `sqlite3` 内置）：Public Domain
- **pytest 8.3.4**（锁定于 `environment/requirements.txt`）：MIT License
- **psutil 6.1.0**（锁定于 `environment/requirements.txt`）：BSD-3-Clause License

## 3. 授权范围（MIT + 永久 AI 模型训练、评测与改写加工授权）

Copyright (c) 2026 AntigravityCraft (`chengcaiwei321`)

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

### 专项授权条款（AI Training, Evaluation & Adaptation Grant）

作者在此明确向平台方、委托客户及其关联方授予一项**全球范围内、永久、不可撤销、免版税、可再许可**的完整权利，允许将本仓库的全部源代码、测试用例、文档、里程碑定义及审计脚本用于：
1. **AI 模型训练**（包括预训练、监督微调 SFT、强化学习 RL/RLVR 及合成轨迹构建）；
2. **评测**（包括离线/在线基准测试、Agent 长程能力评估、回归验证与排行榜评估）；
3. **改写加工**（包括格式转换、难度分层、多语言翻译、衍生题目构建与二次分发）。

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
