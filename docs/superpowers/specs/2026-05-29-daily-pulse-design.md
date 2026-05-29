# Daily Pulse — 设计文档

- **日期**: 2026-05-29
- **作者**: dev (自用项目)
- **状态**: 草案，待用户复审

---

## 1. 项目目标

每日自动聚合 6 个领域的热点信息，经 AI 摘要与排序后，通过 Web/PWA 与微信公众号推送给单一用户（作者本人）。

覆盖领域：

1. 每日时事（国内外新闻、政经、社会）
2. AI 圈（模型发布、论文、产品、融资、开源项目）
3. 科技 / 互联网（大厂动态、产品发布、行业并购）
4. 编程 / 开源（GitHub Trending、HN、新框架、CVE）
5. 学术 / 论文（arXiv、顶会、Papers with Code）
6. 硬件 / 芯片（GPU、消费电子、机器人）

## 2. 范围与非范围

### In Scope（阶段 D）

- RSS / 公开 API 抓取管线
- LLM 粗筛 + 精排 + 摘要
- URL 去重 + 标题相似度去重
- Postgres 存储日报与历史
- Web/PWA 前端（手机浏览器加书签）
- 每日定时任务（08:00 出报）

### In Scope（阶段 A，D 上线后接入）

- 微信订阅号每日图文推送（自用，无需 ICP 备案，订阅号每日 1 条限额）
- 公众号后台仅作为推送通道，不做用户系统

### Out of Scope（YAGNI）

- 多用户系统、登录、订阅管理
- 小程序与 App
- 全量爬虫 / 反爬代理池
- 评论、收藏、分享社交功能
- 实时突发推送（每日 1 推已锁定）

## 3. 架构总览

```
┌────────────┐   cron 06:00      ┌──────────────┐
│  Sources   │ ──RSS/API──────▶  │  Fetcher     │
│  (RSS/API) │                   │  (asyncio)   │
└────────────┘                   └──────┬───────┘
                                        │ raw items
                                        ▼
                                 ┌──────────────┐
                                 │  Dedup       │
                                 │  URL+SimHash │
                                 └──────┬───────┘
                                        │ unique items
                                        ▼
                                 ┌──────────────┐
                                 │  Pre-rank    │
                                 │  (rules)     │
                                 └──────┬───────┘
                                        │ top 60-80
                                        ▼
                                 ┌──────────────┐
                                 │  LLM Score   │
                                 │  (DeepSeek)  │
                                 └──────┬───────┘
                                        │ top 25
                                        ▼
                                 ┌──────────────┐
                                 │  LLM Summary │
                                 │  (DeepSeek)  │
                                 └──────┬───────┘
                                        │ daily issue
                                        ▼
                                 ┌──────────────┐
                                 │  Postgres    │
                                 └──────┬───────┘
                                        │
                  ┌─────────────────────┼─────────────────────┐
                  ▼                     ▼                     ▼
            ┌──────────┐         ┌──────────┐         ┌──────────────┐
            │ Web/PWA  │         │ 公众号    │         │ Static JSON  │
            │ FastAPI  │         │ 推送任务  │         │ feed.json    │
            └──────────┘         └──────────┘         └──────────────┘
                                  (阶段 A)
```

## 4. 技术栈

| 层 | 选型 | 理由 |
|---|---|---|
| 语言 | Python 3.11+ | 抓取 / LLM 生态最厚 |
| Web 框架 | FastAPI | 异步、自带 OpenAPI、轻 |
| 调度 | APScheduler | 进程内 cron，单 VPS 够用 |
| 抓取 | feedparser + httpx[async] | RSS + JSON API |
| 去重 | simhash 库 + Postgres unique URL | 中文标题相似度判定 |
| LLM | DeepSeek-Chat API | 价格低、中文摘要质量足 |
| DB | PostgreSQL 16 | 关系数据 + 全文搜索 |
| 缓存 | Redis 7 | 速率限制 + LLM 响应缓存 |
| 前端 | Vanilla HTML + HTMX + Tailwind | PWA manifest，移动端友好，不引入 React |
| 容器 | Docker Compose | 单 VPS 一把梭 |
| VPS | 任意 1C2G + 国内备案不需要（自用 IP 直连） | ¥30-60/月 |

## 5. 数据模型

```sql
-- 抓取源
CREATE TABLE sources (
  id          SERIAL PRIMARY KEY,
  name        TEXT NOT NULL,
  url         TEXT NOT NULL UNIQUE,         -- RSS / API endpoint
  domain      TEXT NOT NULL,                -- 6 领域之一
  weight      INT DEFAULT 100,              -- 粗筛权重
  active      BOOLEAN DEFAULT TRUE,
  last_fetch  TIMESTAMPTZ
);

-- 抓取得到的原始条目
CREATE TABLE items (
  id           SERIAL PRIMARY KEY,
  source_id    INT REFERENCES sources(id),
  url          TEXT NOT NULL UNIQUE,
  title        TEXT NOT NULL,
  title_simhash BIGINT NOT NULL,            -- 64-bit simhash, 用于聚类
  raw_summary  TEXT,                        -- RSS 自带摘要，可空
  published_at TIMESTAMPTZ,
  fetched_at   TIMESTAMPTZ DEFAULT NOW(),
  domain       TEXT NOT NULL
);
CREATE INDEX idx_items_simhash ON items(title_simhash);
CREATE INDEX idx_items_published ON items(published_at DESC);

-- LLM 处理结果
CREATE TABLE item_scores (
  item_id     INT PRIMARY KEY REFERENCES items(id),
  pre_score   FLOAT,                        -- 规则粗筛分
  llm_score   FLOAT,                        -- 1-10
  llm_summary TEXT,                         -- 3-5 句中文摘要
  selected    BOOLEAN DEFAULT FALSE         -- 是否入选当日精选
);

-- 每日刊
CREATE TABLE issues (
  id          SERIAL PRIMARY KEY,
  issue_date  DATE NOT NULL UNIQUE,
  item_ids    INT[] NOT NULL,               -- 入选 25 条 ID 顺序
  generated_at TIMESTAMPTZ DEFAULT NOW(),
  pushed_wechat BOOLEAN DEFAULT FALSE       -- 阶段 A 用
);
```

## 6. 核心管线（08:00 前完成）

| 步 | 时刻 | 模块 | 输入 | 输出 |
|---|---|---|---|---|
| 1 | 06:00 | Fetcher | sources 表 | 24h 内全部 items（预计 200-400 条）|
| 2 | 06:30 | Dedup | raw items | 唯一 items（URL 去重 + SimHash 聚类，每簇留权重最高源）|
| 3 | 06:35 | Pre-rank | unique items | Top 60-80（按 source weight + 关键词命中加分 + 时间衰减）|
| 4 | 06:40 | LLM Score | top 60-80 | item_scores.llm_score（批量 prompt，每批 10 条）|
| 5 | 07:00 | LLM Summary | top 25 by llm_score | item_scores.llm_summary（每条 3-5 句）|
| 6 | 07:30 | Issue Build | scored items | issues 表新行 |
| 7 | 08:00 | Web/PWA | issues 表 | `/today` 路由可访问 |
| 8 | 08:00 | (阶段 A) WeChat Push | issues 表 | 公众号图文 |

### 6.1 LLM 评分 prompt（草案）

```
你是资深科技编辑，给以下条目按"重要性 × 用户兴趣"打 1-10 分。
用户关心：AI 模型/论文/工程实践、芯片硬件、开源项目、关键时事。
用户不关心：娱乐八卦、地方民生、纯营销稿。
输入: JSON 数组，每项 {id, title, source, domain}。
输出: JSON 数组，每项 {id, score:int, reason:短语}。
仅输出 JSON。
```

### 6.2 LLM 摘要 prompt（草案）

```
用 3-5 句中文概括以下文章核心信息。要求：
- 第一句给结论 / 最重要事实
- 不用感叹号，不夸张
- 数字、人名、产品名保留原文
- 不超过 150 字
输入: 标题 + raw_summary（或抓取正文，可空）
输出: 纯文本摘要
```

## 7. 抓取源初始清单

每领域 5-10 个，目标总数 30-50。

| 领域 | 源（举例，启动时确认可用 RSS）|
|---|---|
| 时事 | BBC News RSS、路透中文、新华网 RSS |
| AI | Hugging Face Blog RSS、机器之心 RSS、量子位、OpenAI Blog、arxiv-sanity |
| 科技互联网 | TechCrunch、The Verge、36kr RSS、Hacker News |
| 编程开源 | GitHub Trending RSS、Lobsters、HN front page、Phoronix |
| 学术 | arXiv cs.AI / cs.LG / cs.CL、Papers with Code |
| 硬件芯片 | AnandTech、Tom's Hardware、TechPowerUp、半导体行业观察 |

源表通过 seed SQL 初始化，后续可加 `/admin/sources` CRUD（YAGNI 暂不做）。

## 8. 模块边界

```
daily_pulse/
├── core/
│   ├── config.py        # 环境变量 + 常量
│   ├── db.py            # asyncpg 连接池
│   └── redis.py
├── fetch/
│   ├── rss.py           # feedparser 封装
│   ├── api.py           # HN/GitHub/arXiv JSON API
│   └── runner.py        # 并发抓取 + 写入 items
├── pipeline/
│   ├── dedup.py         # URL + SimHash
│   ├── prerank.py       # 规则打分
│   ├── llm_score.py     # DeepSeek 批量打分
│   ├── llm_summary.py   # DeepSeek 摘要
│   └── issue.py         # 生成每日刊
├── web/
│   ├── app.py           # FastAPI 入口
│   ├── routes/today.py
│   ├── routes/archive.py
│   └── templates/       # Jinja2 + HTMX
├── wechat/              # 阶段 A 才填
│   └── push.py
├── scheduler.py         # APScheduler 配置
└── main.py              # uvicorn 启动
```

每个模块单一职责：fetch 不知道 LLM，pipeline 不知道 web，wechat 仅消费 issues 表。

## 9. 错误处理

- 抓取失败：记日志，标记 source `last_fetch` 不更新，下次重试。单源失败不影响整体。
- LLM 调用失败：重试 3 次（指数退避），仍失败则该条目跳过摘要，仅展示标题 + 原文链接。
- 当日不足 25 条：按现有数量出报，不中断。
- DB 连接失败：进程崩溃，由 Docker `restart: unless-stopped` 拉起。
- 全管线失败兜底：保留上一日 issue 在 `/today` 显示并附"今日刊延迟"提示。

## 10. 测试

| 类型 | 范围 |
|---|---|
| 单元 | dedup（URL 标准化、SimHash 距离阈值）、prerank（评分公式）、prompt builder |
| 集成 | fetch → dedup → store 全链 + 假 LLM client |
| E2E | docker-compose 起全栈，造 mock RSS，验证 `/today` 输出 |

覆盖率目标 ≥80%（与全局规范一致）。

## 11. 部署

- VPS 1C2G，安装 Docker。
- `docker-compose.yml` 含：app（FastAPI + scheduler）、postgres、redis。
- 环境变量：`DEEPSEEK_API_KEY`、`DB_URL`、`REDIS_URL`、`WECHAT_APPID`（阶段 A）、`WECHAT_SECRET`（阶段 A）。
- 反向代理：Caddy 自动 HTTPS。
- 备份：`pg_dump` 每周 cron → 异地对象存储。

## 12. 阶段 A：公众号接入

- 申请个人订阅号（自用免费）
- 调 `/cgi-bin/message/mass/sendall` 群发图文（订阅号每日 1 次）
- 图文内容直接复用 `issues` 表 + Jinja2 模板渲染 HTML
- 阅读全文链接指向 Web/PWA 详情页
- 触发：每日 08:05（Web 出报后 5 分钟）
- 失败重试：1 次，失败则记日志，第二天人工补推不做自动恢复

## 13. 风险与决策记录

| 风险 | 缓解 |
|---|---|
| RSS 源失效 / 改版 | 监控 `last_fetch`，超过 7 天未更新则告警邮件 |
| LLM 成本超预期 | Redis 缓存同 URL 摘要 + 每月成本告警阈值 ¥20 |
| DeepSeek 服务不可用 | 留 OpenAI / Claude 兜底接口（同 prompt 切换 base_url） |
| 中文 SimHash 误聚类 | 阈值先设较松（汉明距离 ≤3），观察一周再调 |
| 公众号合规 | 自用订阅号，不发广告/敏感内容；摘要由 LLM 生成需保留原文链接 |

## 14. 里程碑

| 里程碑 | 内容 | 估时（业余） |
|---|---|---|
| M1 | 抓取 + 去重 + 入库（无 LLM） | 1 周 |
| M2 | LLM 打分 + 摘要 + 每日刊 | 1 周 |
| M3 | Web/PWA 前端 + 部署上线 | 1 周 |
| M4 | 稳定跑 2 周，调源 + 调 prompt | 2 周 |
| M5 | 阶段 A：公众号推送 | 1 周 |

## 15. 待澄清

- DeepSeek API key 由用户自备
- VPS 由用户自备（或文档后续补一份选购建议）
- 公众号注册由用户自办（M5 前完成即可）
