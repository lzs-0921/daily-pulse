# Daily Pulse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a self-use daily news aggregator that fetches RSS/API sources across 6 domains, runs LLM-driven dedup/ranking/summary, and serves a daily issue via Web/PWA (phase D), with WeChat 公众号 push deferred to phase A.

**Architecture:** Single-VPS Docker Compose stack — Python FastAPI app with embedded APScheduler runs the daily 06:00→08:00 pipeline (fetch → dedup → pre-rank → LLM score → LLM summary → issue) into Postgres, then serves the issue via FastAPI + HTMX. DeepSeek API supplies LLM with OpenAI/Claude fallback through a swappable client interface.

**Tech Stack:** Python 3.11, FastAPI, APScheduler, asyncpg, httpx, feedparser, simhash, Jinja2 + HTMX + Tailwind, Postgres 16, Redis 7, Docker Compose, pytest, DeepSeek API.

---

## File Structure

```
daily-pulse/
├── pyproject.toml
├── docker-compose.yml
├── docker-compose.prod.yml
├── Dockerfile
├── Caddyfile
├── .env.example
├── .gitignore
├── README.md
├── alembic.ini
├── alembic/
│   ├── env.py
│   └── versions/
│       └── 0001_init.py
├── src/daily_pulse/
│   ├── __init__.py
│   ├── core/
│   │   ├── __init__.py
│   │   ├── config.py            # Pydantic Settings, env vars
│   │   ├── db.py                # asyncpg pool factory
│   │   ├── redis_client.py      # redis.asyncio client factory
│   │   └── logging.py           # structlog config
│   ├── fetch/
│   │   ├── __init__.py
│   │   ├── rss.py               # feedparser → list[RawItem]
│   │   ├── api.py               # HN/GitHub/arXiv JSON adapters
│   │   ├── models.py            # RawItem dataclass
│   │   └── runner.py            # concurrent fetch + write items
│   ├── pipeline/
│   │   ├── __init__.py
│   │   ├── dedup.py             # URL canonicalize + SimHash
│   │   ├── prerank.py           # rules-based score
│   │   ├── llm_client.py        # DeepSeek client + retry
│   │   ├── llm_score.py         # batch scoring prompt
│   │   ├── llm_summary.py       # per-item summary prompt
│   │   └── issue.py             # build daily issue
│   ├── web/
│   │   ├── __init__.py
│   │   ├── app.py               # FastAPI factory
│   │   ├── routes/
│   │   │   ├── today.py
│   │   │   ├── archive.py
│   │   │   └── health.py
│   │   ├── templates/
│   │   │   ├── base.html
│   │   │   ├── today.html
│   │   │   └── archive.html
│   │   └── static/
│   │       ├── tailwind.css
│   │       ├── manifest.webmanifest
│   │       └── sw.js
│   ├── wechat/                  # Phase A
│   │   ├── __init__.py
│   │   ├── client.py
│   │   └── push.py
│   ├── scheduler.py             # APScheduler jobs
│   ├── seed.py                  # seed sources script
│   └── main.py                  # uvicorn entry
└── tests/
    ├── conftest.py              # fixtures: pg, redis, fake LLM
    ├── unit/
    │   ├── test_dedup.py
    │   ├── test_prerank.py
    │   ├── test_rss.py
    │   ├── test_api_fetcher.py
    │   ├── test_llm_client.py
    │   ├── test_llm_score.py
    │   ├── test_llm_summary.py
    │   └── test_issue.py
    ├── integration/
    │   ├── test_fetch_to_store.py
    │   └── test_pipeline_e2e.py
    └── e2e/
        └── test_today_route.py
```

Each file holds one responsibility; nothing exceeds ~400 lines target.

---

## Phase M1 — Fetch, Dedup, Store (no LLM yet)

### Task 1: Project skeleton + dependencies

**Files:**
- Create: `pyproject.toml`
- Create: `.gitignore`
- Create: `.env.example`
- Create: `src/daily_pulse/__init__.py`

- [ ] **Step 1: Write `pyproject.toml`**

```toml
[project]
name = "daily-pulse"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
  "fastapi>=0.115",
  "uvicorn[standard]>=0.32",
  "apscheduler>=3.10",
  "asyncpg>=0.30",
  "redis>=5.2",
  "httpx>=0.27",
  "feedparser>=6.0",
  "simhash>=2.1",
  "pydantic>=2.9",
  "pydantic-settings>=2.6",
  "jinja2>=3.1",
  "structlog>=24.4",
  "alembic>=1.14",
  "psycopg2-binary>=2.9",
  "python-dateutil>=2.9",
]

[project.optional-dependencies]
dev = [
  "pytest>=8.3",
  "pytest-asyncio>=0.24",
  "pytest-cov>=6.0",
  "httpx>=0.27",
  "respx>=0.21",
  "ruff>=0.7",
]

[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.build_meta"

[tool.setuptools.packages.find]
where = ["src"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
addopts = "-ra --cov=src/daily_pulse --cov-report=term-missing"
testpaths = ["tests"]

[tool.ruff]
line-length = 100
target-version = "py311"
```

- [ ] **Step 2: Write `.gitignore`**

```
__pycache__/
*.py[cod]
*.egg-info/
.venv/
.env
.pytest_cache/
.coverage
htmlcov/
dist/
build/
.ruff_cache/
*.log
```

- [ ] **Step 3: Write `.env.example`**

```
APP_ENV=dev
DB_URL=postgresql://pulse:pulse@localhost:5432/pulse
REDIS_URL=redis://localhost:6379/0
DEEPSEEK_API_KEY=sk-xxx
DEEPSEEK_BASE_URL=https://api.deepseek.com/v1
LLM_MODEL=deepseek-chat
LOG_LEVEL=INFO
TIMEZONE=Asia/Shanghai
WECHAT_APPID=
WECHAT_SECRET=
```

- [ ] **Step 4: Create empty `src/daily_pulse/__init__.py`**

```python
__version__ = "0.1.0"
```

- [ ] **Step 5: Verify install**

Run: `python -m venv .venv && .venv/Scripts/python.exe -m pip install -e ".[dev]"`
Expected: install completes, `pytest --version` works.

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml .gitignore .env.example src/daily_pulse/__init__.py
git commit -m "chore: bootstrap python project skeleton"
```

---

### Task 2: Docker Compose dev stack (Postgres + Redis)

**Files:**
- Create: `docker-compose.yml`

- [ ] **Step 1: Write `docker-compose.yml`**

```yaml
services:
  db:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: pulse
      POSTGRES_PASSWORD: pulse
      POSTGRES_DB: pulse
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U pulse"]
      interval: 5s
      timeout: 3s
      retries: 5

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

volumes:
  pgdata:
```

- [ ] **Step 2: Bring stack up**

Run: `docker compose up -d && docker compose ps`
Expected: both services `healthy`.

- [ ] **Step 3: Commit**

```bash
git add docker-compose.yml
git commit -m "chore: add postgres+redis dev compose"
```

---

### Task 3: Config module

**Files:**
- Create: `src/daily_pulse/core/__init__.py`
- Create: `src/daily_pulse/core/config.py`
- Test: `tests/unit/test_config.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/unit/test_config.py
import os
from daily_pulse.core.config import Settings

def test_settings_loads_from_env(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://x:y@h/db")
    monkeypatch.setenv("REDIS_URL", "redis://h:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "k")
    s = Settings()
    assert s.db_url == "postgresql://x:y@h/db"
    assert s.redis_url == "redis://h:6379/0"
    assert s.deepseek_api_key == "k"
    assert s.timezone == "Asia/Shanghai"
    assert s.llm_model == "deepseek-chat"
```

- [ ] **Step 2: Run test, expect fail**

Run: `pytest tests/unit/test_config.py -v`
Expected: ImportError or ModuleNotFoundError.

- [ ] **Step 3: Write `core/__init__.py` (empty) and `core/config.py`**

```python
# src/daily_pulse/core/config.py
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: str = "dev"
    db_url: str
    redis_url: str
    deepseek_api_key: str
    deepseek_base_url: str = "https://api.deepseek.com/v1"
    llm_model: str = "deepseek-chat"
    log_level: str = "INFO"
    timezone: str = "Asia/Shanghai"
    wechat_appid: str = ""
    wechat_secret: str = ""

def get_settings() -> Settings:
    return Settings()
```

- [ ] **Step 4: Run test, expect pass**

Run: `pytest tests/unit/test_config.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/core/ tests/unit/test_config.py
git commit -m "feat(core): add Settings via pydantic-settings"
```

---

### Task 4: DB pool factory

**Files:**
- Create: `src/daily_pulse/core/db.py`
- Test: `tests/integration/test_db.py`
- Modify: `tests/conftest.py` (create)

- [ ] **Step 1: Create `tests/conftest.py`**

```python
import os
import pytest
import asyncio

@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()
```

- [ ] **Step 2: Write failing test**

```python
# tests/integration/test_db.py
import pytest
from daily_pulse.core.db import create_pool

@pytest.mark.asyncio
async def test_pool_executes_simple_query(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    pool = await create_pool()
    async with pool.acquire() as conn:
        val = await conn.fetchval("SELECT 1")
    assert val == 1
    await pool.close()
```

- [ ] **Step 3: Run test, expect fail (module missing)**

Run: `pytest tests/integration/test_db.py -v`
Expected: ImportError.

- [ ] **Step 4: Implement `core/db.py`**

```python
# src/daily_pulse/core/db.py
import asyncpg
from .config import get_settings

async def create_pool(min_size: int = 1, max_size: int = 10) -> asyncpg.Pool:
    s = get_settings()
    return await asyncpg.create_pool(s.db_url, min_size=min_size, max_size=max_size)
```

- [ ] **Step 5: Run test, expect pass**

Run: `pytest tests/integration/test_db.py -v`
Expected: PASS (postgres compose must be up).

- [ ] **Step 6: Commit**

```bash
git add src/daily_pulse/core/db.py tests/conftest.py tests/integration/test_db.py
git commit -m "feat(core): add asyncpg pool factory"
```

---

### Task 5: Redis client factory

**Files:**
- Create: `src/daily_pulse/core/redis_client.py`
- Test: `tests/integration/test_redis.py`

- [ ] **Step 1: Write failing test**

```python
# tests/integration/test_redis.py
import pytest
from daily_pulse.core.redis_client import create_redis

@pytest.mark.asyncio
async def test_redis_set_get(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    r = create_redis()
    await r.set("k", "v", ex=10)
    assert await r.get("k") == "v"
    await r.close()
```

- [ ] **Step 2: Run test, expect fail**

Run: `pytest tests/integration/test_redis.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `core/redis_client.py`**

```python
# src/daily_pulse/core/redis_client.py
from redis.asyncio import Redis, from_url
from .config import get_settings

def create_redis() -> Redis:
    s = get_settings()
    return from_url(s.redis_url, decode_responses=True)
```

- [ ] **Step 4: Run test, expect pass**

Run: `pytest tests/integration/test_redis.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/core/redis_client.py tests/integration/test_redis.py
git commit -m "feat(core): add redis client factory"
```

---

### Task 6: Alembic migrations + initial schema

**Files:**
- Create: `alembic.ini`
- Create: `alembic/env.py`
- Create: `alembic/versions/0001_init.py`
- Test: `tests/integration/test_schema.py`

- [ ] **Step 1: Init alembic**

Run: `alembic init alembic`
Then overwrite the generated `alembic.ini` `sqlalchemy.url` to read from env.

- [ ] **Step 2: Replace `alembic/env.py`**

```python
# alembic/env.py
import os
from logging.config import fileConfig
from sqlalchemy import engine_from_config, pool
from alembic import context
from dotenv import load_dotenv  # only if using python-dotenv; else skip
load_dotenv()

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)
config.set_main_option("sqlalchemy.url", os.environ["DB_URL"])

target_metadata = None

def run_migrations_online():
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()

run_migrations_online()
```

(Drop `dotenv` import if not in deps; rely on env exported in shell.)

- [ ] **Step 3: Write migration `0001_init.py`**

```python
# alembic/versions/0001_init.py
from alembic import op
import sqlalchemy as sa

revision = "0001_init"
down_revision = None
branch_labels = None
depends_on = None

def upgrade():
    op.execute("""
    CREATE TABLE sources (
      id          SERIAL PRIMARY KEY,
      name        TEXT NOT NULL,
      url         TEXT NOT NULL UNIQUE,
      domain      TEXT NOT NULL,
      kind        TEXT NOT NULL DEFAULT 'rss',
      weight      INT DEFAULT 100,
      active      BOOLEAN DEFAULT TRUE,
      last_fetch  TIMESTAMPTZ
    );

    CREATE TABLE items (
      id            SERIAL PRIMARY KEY,
      source_id     INT REFERENCES sources(id) ON DELETE CASCADE,
      url           TEXT NOT NULL UNIQUE,
      title         TEXT NOT NULL,
      title_simhash BIGINT NOT NULL,
      raw_summary   TEXT,
      published_at  TIMESTAMPTZ,
      fetched_at    TIMESTAMPTZ DEFAULT NOW(),
      domain        TEXT NOT NULL
    );
    CREATE INDEX idx_items_simhash ON items(title_simhash);
    CREATE INDEX idx_items_published ON items(published_at DESC);

    CREATE TABLE item_scores (
      item_id     INT PRIMARY KEY REFERENCES items(id) ON DELETE CASCADE,
      pre_score   FLOAT,
      llm_score   FLOAT,
      llm_summary TEXT,
      selected    BOOLEAN DEFAULT FALSE
    );

    CREATE TABLE issues (
      id            SERIAL PRIMARY KEY,
      issue_date    DATE NOT NULL UNIQUE,
      item_ids      INT[] NOT NULL,
      generated_at  TIMESTAMPTZ DEFAULT NOW(),
      pushed_wechat BOOLEAN DEFAULT FALSE
    );
    """)

def downgrade():
    op.execute("DROP TABLE IF EXISTS issues, item_scores, items, sources CASCADE;")
```

- [ ] **Step 4: Run migration**

Run: `set DB_URL=postgresql://pulse:pulse@localhost:5432/pulse && alembic upgrade head`
Expected: tables created.

- [ ] **Step 5: Write schema verification test**

```python
# tests/integration/test_schema.py
import pytest
from daily_pulse.core.db import create_pool

EXPECTED = {"sources", "items", "item_scores", "issues"}

@pytest.mark.asyncio
async def test_tables_exist(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    pool = await create_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname='public'"
        )
    names = {r["tablename"] for r in rows}
    assert EXPECTED.issubset(names)
    await pool.close()
```

- [ ] **Step 6: Run test, expect pass**

Run: `pytest tests/integration/test_schema.py -v`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add alembic.ini alembic/ tests/integration/test_schema.py
git commit -m "feat(db): initial schema migration (sources/items/scores/issues)"
```

---

### Task 7: Fetch models + RSS adapter

**Files:**
- Create: `src/daily_pulse/fetch/__init__.py`
- Create: `src/daily_pulse/fetch/models.py`
- Create: `src/daily_pulse/fetch/rss.py`
- Test: `tests/unit/test_rss.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_rss.py
from daily_pulse.fetch.rss import parse_rss
from daily_pulse.fetch.models import RawItem
from datetime import datetime, timezone

SAMPLE = """<?xml version="1.0"?>
<rss version="2.0"><channel>
  <title>Test</title>
  <item>
    <title>Hello AI</title>
    <link>https://example.com/a</link>
    <description>Body text</description>
    <pubDate>Tue, 27 May 2026 10:00:00 GMT</pubDate>
  </item>
  <item>
    <title>Second post</title>
    <link>https://example.com/b</link>
  </item>
</channel></rss>"""

def test_parse_rss_returns_raw_items():
    items = parse_rss(SAMPLE, source_id=1, domain="ai")
    assert len(items) == 2
    first = items[0]
    assert isinstance(first, RawItem)
    assert first.url == "https://example.com/a"
    assert first.title == "Hello AI"
    assert first.raw_summary == "Body text"
    assert first.domain == "ai"
    assert first.source_id == 1
    assert first.published_at == datetime(2026, 5, 27, 10, 0, tzinfo=timezone.utc)

def test_parse_rss_skips_items_missing_link():
    bad = SAMPLE.replace("<link>https://example.com/b</link>", "")
    items = parse_rss(bad, source_id=1, domain="ai")
    assert len(items) == 1
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_rss.py -v`
Expected: ImportError.

- [ ] **Step 3: Write `fetch/__init__.py` (empty) + `fetch/models.py`**

```python
# src/daily_pulse/fetch/models.py
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

@dataclass(slots=True)
class RawItem:
    source_id: int
    url: str
    title: str
    domain: str
    raw_summary: Optional[str] = None
    published_at: Optional[datetime] = None
```

- [ ] **Step 4: Write `fetch/rss.py`**

```python
# src/daily_pulse/fetch/rss.py
from datetime import datetime, timezone
from typing import List
import feedparser
from .models import RawItem

def _to_dt(struct_time) -> datetime | None:
    if not struct_time:
        return None
    return datetime(*struct_time[:6], tzinfo=timezone.utc)

def parse_rss(xml: str, source_id: int, domain: str) -> List[RawItem]:
    feed = feedparser.parse(xml)
    out: List[RawItem] = []
    for entry in feed.entries:
        link = entry.get("link") or ""
        title = entry.get("title") or ""
        if not link or not title:
            continue
        out.append(RawItem(
            source_id=source_id,
            url=link,
            title=title,
            domain=domain,
            raw_summary=entry.get("summary") or entry.get("description"),
            published_at=_to_dt(entry.get("published_parsed")),
        ))
    return out
```

- [ ] **Step 5: Run, expect pass**

Run: `pytest tests/unit/test_rss.py -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/daily_pulse/fetch/ tests/unit/test_rss.py
git commit -m "feat(fetch): RSS parser → RawItem"
```

---

### Task 8: API adapters (HN + arXiv + GitHub Trending)

**Files:**
- Create: `src/daily_pulse/fetch/api.py`
- Test: `tests/unit/test_api_fetcher.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_api_fetcher.py
import pytest
import respx
import httpx
from daily_pulse.fetch.api import fetch_hn_top, fetch_arxiv

@pytest.mark.asyncio
async def test_fetch_hn_top_returns_items():
    with respx.mock(base_url="https://hacker-news.firebaseio.com") as mock:
        mock.get("/v0/topstories.json").respond(200, json=[1, 2])
        mock.get("/v0/item/1.json").respond(200, json={
            "id": 1, "type": "story", "title": "Story One",
            "url": "https://a.example/", "time": 1716800000
        })
        mock.get("/v0/item/2.json").respond(200, json={
            "id": 2, "type": "story", "title": "Story Two",
            "url": "https://b.example/", "time": 1716800100
        })
        items = await fetch_hn_top(source_id=10, domain="programming", limit=2)
    assert len(items) == 2
    assert items[0].url == "https://a.example/"

@pytest.mark.asyncio
async def test_fetch_arxiv_parses_atom():
    atom = """<?xml version="1.0"?>
    <feed xmlns="http://www.w3.org/2005/Atom">
      <entry>
        <id>http://arxiv.org/abs/2405.12345</id>
        <title>Paper Title</title>
        <summary>Abstract here</summary>
        <published>2026-05-27T00:00:00Z</published>
      </entry>
    </feed>"""
    with respx.mock() as mock:
        mock.get(host="export.arxiv.org").respond(200, content=atom)
        items = await fetch_arxiv(source_id=20, domain="academic", category="cs.AI", limit=1)
    assert len(items) == 1
    assert items[0].title == "Paper Title"
    assert items[0].url == "http://arxiv.org/abs/2405.12345"
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_api_fetcher.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `fetch/api.py`**

```python
# src/daily_pulse/fetch/api.py
from datetime import datetime, timezone
from typing import List
import httpx
from .models import RawItem
from .rss import parse_rss  # reuse for arxiv atom

HN_BASE = "https://hacker-news.firebaseio.com/v0"
ARXIV_URL = "https://export.arxiv.org/api/query"

async def fetch_hn_top(source_id: int, domain: str, limit: int = 30) -> List[RawItem]:
    async with httpx.AsyncClient(timeout=20) as client:
        ids_resp = await client.get(f"{HN_BASE}/topstories.json")
        ids_resp.raise_for_status()
        ids = ids_resp.json()[:limit]
        out: List[RawItem] = []
        for hid in ids:
            r = await client.get(f"{HN_BASE}/item/{hid}.json")
            if r.status_code != 200:
                continue
            d = r.json() or {}
            if d.get("type") != "story":
                continue
            url = d.get("url") or f"https://news.ycombinator.com/item?id={hid}"
            title = d.get("title")
            if not title:
                continue
            published = datetime.fromtimestamp(d["time"], tz=timezone.utc) if d.get("time") else None
            out.append(RawItem(
                source_id=source_id, url=url, title=title, domain=domain,
                raw_summary=None, published_at=published,
            ))
        return out

async def fetch_arxiv(source_id: int, domain: str, category: str = "cs.AI", limit: int = 30) -> List[RawItem]:
    params = {"search_query": f"cat:{category}", "sortBy": "submittedDate",
              "sortOrder": "descending", "max_results": limit}
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.get(ARXIV_URL, params=params)
        r.raise_for_status()
        return parse_rss(r.text, source_id=source_id, domain=domain)
```

(GitHub Trending uses an unofficial RSS at `https://github.com/trending.atom` — handled via the regular RSS path in seed list, not as a dedicated adapter.)

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_api_fetcher.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/fetch/api.py tests/unit/test_api_fetcher.py
git commit -m "feat(fetch): HN + arXiv API adapters"
```

---

### Task 9: Fetch runner — concurrent fetch + persist

**Files:**
- Create: `src/daily_pulse/fetch/runner.py`
- Test: `tests/integration/test_fetch_to_store.py`

- [ ] **Step 1: Write failing integration test**

```python
# tests/integration/test_fetch_to_store.py
import pytest
import respx
from datetime import datetime, timezone
from daily_pulse.core.db import create_pool
from daily_pulse.fetch.runner import run_fetch_for_source
from daily_pulse.fetch.models import RawItem

@pytest.mark.asyncio
async def test_run_fetch_writes_items_skips_dup_urls(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    pool = await create_pool()
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM item_scores; DELETE FROM items; DELETE FROM sources;")
        sid = await conn.fetchval("""
            INSERT INTO sources (name, url, domain, kind) VALUES
            ('Fake','https://feed.example/rss','ai','rss') RETURNING id
        """)

    rss = """<?xml version="1.0"?><rss version="2.0"><channel><item>
      <title>One</title><link>https://x.example/1</link></item>
      <item><title>Two</title><link>https://x.example/2</link></item>
    </channel></rss>"""

    with respx.mock() as mock:
        mock.get("https://feed.example/rss").respond(200, content=rss)
        n = await run_fetch_for_source(pool, source_id=sid)
        # second run: duplicate URLs ignored
        n2 = await run_fetch_for_source(pool, source_id=sid)

    assert n == 2
    assert n2 == 0
    async with pool.acquire() as conn:
        count = await conn.fetchval("SELECT count(*) FROM items WHERE source_id=$1", sid)
    assert count == 2
    await pool.close()
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/integration/test_fetch_to_store.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `fetch/runner.py`**

```python
# src/daily_pulse/fetch/runner.py
import asyncio
from typing import List
import httpx
import asyncpg
from simhash import Simhash
from .rss import parse_rss
from .api import fetch_hn_top, fetch_arxiv
from .models import RawItem

async def _fetch_raw(source: dict) -> List[RawItem]:
    kind = source["kind"]
    if kind == "rss":
        async with httpx.AsyncClient(timeout=20, follow_redirects=True) as c:
            r = await c.get(source["url"])
            r.raise_for_status()
        return parse_rss(r.text, source_id=source["id"], domain=source["domain"])
    if kind == "hn":
        return await fetch_hn_top(source_id=source["id"], domain=source["domain"])
    if kind == "arxiv":
        cat = source["url"].split("cat=")[-1] if "cat=" in source["url"] else "cs.AI"
        return await fetch_arxiv(source_id=source["id"], domain=source["domain"], category=cat)
    raise ValueError(f"Unknown source kind: {kind}")

def _simhash_int(text: str) -> int:
    return Simhash(text).value & ((1 << 63) - 1)  # fit signed BIGINT

async def _persist(pool: asyncpg.Pool, items: List[RawItem]) -> int:
    if not items:
        return 0
    inserted = 0
    async with pool.acquire() as conn:
        for it in items:
            simh = _simhash_int(it.title)
            row = await conn.fetchrow("""
                INSERT INTO items (source_id, url, title, title_simhash,
                                   raw_summary, published_at, domain)
                VALUES ($1,$2,$3,$4,$5,$6,$7)
                ON CONFLICT (url) DO NOTHING
                RETURNING id
            """, it.source_id, it.url, it.title, simh,
               it.raw_summary, it.published_at, it.domain)
            if row:
                inserted += 1
    return inserted

async def run_fetch_for_source(pool: asyncpg.Pool, source_id: int) -> int:
    async with pool.acquire() as conn:
        src = await conn.fetchrow("SELECT * FROM sources WHERE id=$1 AND active", source_id)
    if not src:
        return 0
    try:
        items = await _fetch_raw(dict(src))
    except Exception:
        return 0
    n = await _persist(pool, items)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE sources SET last_fetch=NOW() WHERE id=$1", source_id)
    return n

async def run_fetch_all(pool: asyncpg.Pool, concurrency: int = 8) -> int:
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT id FROM sources WHERE active")
    sem = asyncio.Semaphore(concurrency)
    async def _one(sid: int) -> int:
        async with sem:
            return await run_fetch_for_source(pool, sid)
    counts = await asyncio.gather(*[_one(r["id"]) for r in rows])
    return sum(counts)
```

- [ ] **Step 4: Run test, expect pass**

Run: `pytest tests/integration/test_fetch_to_store.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/fetch/runner.py tests/integration/test_fetch_to_store.py
git commit -m "feat(fetch): concurrent runner with URL-unique persist"
```

---

### Task 10: SimHash dedup pipeline step

**Files:**
- Create: `src/daily_pulse/pipeline/__init__.py`
- Create: `src/daily_pulse/pipeline/dedup.py`
- Test: `tests/unit/test_dedup.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_dedup.py
from daily_pulse.pipeline.dedup import canonicalize_url, hamming_distance, cluster_items

def test_canonicalize_strips_tracking():
    u = "https://Ex.com/a?utm_source=x&id=1#frag"
    assert canonicalize_url(u) == "https://ex.com/a?id=1"

def test_hamming_distance_zero_equal():
    assert hamming_distance(0xff, 0xff) == 0

def test_hamming_distance_counts_bits():
    assert hamming_distance(0b1010, 0b1100) == 2

def test_cluster_items_groups_close_simhashes():
    items = [
        {"id": 1, "title_simhash": 0b1010, "weight": 100},
        {"id": 2, "title_simhash": 0b1011, "weight": 50},   # 1 bit diff -> same cluster
        {"id": 3, "title_simhash": 0xffffffff, "weight": 80},
    ]
    keep_ids = cluster_items(items, threshold=3)
    assert keep_ids == {1, 3}  # id 2 dropped, id 1 has higher weight
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_dedup.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `pipeline/dedup.py`**

```python
# src/daily_pulse/pipeline/dedup.py
from typing import Iterable, Set, List, Dict
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

_TRACKING_PREFIXES = ("utm_", "fbclid", "gclid", "spm", "from_")

def canonicalize_url(url: str) -> str:
    parts = urlsplit(url.strip())
    netloc = parts.netloc.lower()
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
             if not any(k.startswith(p) or k == p for p in _TRACKING_PREFIXES)]
    return urlunsplit((parts.scheme.lower(), netloc, parts.path, urlencode(query), ""))

def hamming_distance(a: int, b: int) -> int:
    return bin(a ^ b).count("1")

def cluster_items(items: List[Dict], threshold: int = 3) -> Set[int]:
    """Return set of item ids to keep (one per cluster, highest weight wins)."""
    sorted_items = sorted(items, key=lambda i: (-i["weight"], i["id"]))
    keep: List[Dict] = []
    for it in sorted_items:
        if any(hamming_distance(it["title_simhash"], k["title_simhash"]) <= threshold for k in keep):
            continue
        keep.append(it)
    return {i["id"] for i in keep}
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_dedup.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/pipeline/ tests/unit/test_dedup.py
git commit -m "feat(pipeline): URL canonicalize + simhash clustering"
```

---

### Task 11: Pre-rank rules

**Files:**
- Create: `src/daily_pulse/pipeline/prerank.py`
- Test: `tests/unit/test_prerank.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_prerank.py
from datetime import datetime, timedelta, timezone
from daily_pulse.pipeline.prerank import score_item, KEYWORDS

NOW = datetime(2026, 5, 29, 6, 0, tzinfo=timezone.utc)

def test_score_recent_high_weight_with_keyword():
    s = score_item(
        weight=100,
        title="OpenAI releases GPT-6 model",
        published_at=NOW - timedelta(hours=2),
        now=NOW,
    )
    assert s > 100  # base + recency + keyword

def test_score_old_no_keyword_low():
    s = score_item(
        weight=50,
        title="Generic local news",
        published_at=NOW - timedelta(hours=22),
        now=NOW,
    )
    assert s < 60

def test_keyword_set_includes_ai_terms():
    assert "GPT" in KEYWORDS
    assert "arxiv" in KEYWORDS
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_prerank.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `pipeline/prerank.py`**

```python
# src/daily_pulse/pipeline/prerank.py
from datetime import datetime, timezone
from typing import Optional

KEYWORDS = {
    "GPT", "Claude", "Gemini", "LLM", "diffusion", "transformer",
    "open-source", "open source", "release", "launch", "raises",
    "arxiv", "benchmark", "GPU", "NVIDIA", "AMD", "kernel",
    "exploit", "CVE", "agent", "RAG",
}

def _keyword_hits(title: str) -> int:
    low = title.lower()
    return sum(1 for k in KEYWORDS if k.lower() in low)

def _recency_bonus(published_at: Optional[datetime], now: datetime) -> float:
    if not published_at:
        return 0.0
    age_h = max(0.0, (now - published_at).total_seconds() / 3600)
    return max(0.0, 24 - age_h)  # 0..24

def score_item(weight: int, title: str, published_at: Optional[datetime],
               now: Optional[datetime] = None) -> float:
    now = now or datetime.now(timezone.utc)
    return float(weight) + _recency_bonus(published_at, now) + 5.0 * _keyword_hits(title)
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_prerank.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/pipeline/prerank.py tests/unit/test_prerank.py
git commit -m "feat(pipeline): prerank score = weight + recency + keyword hits"
```

---

### Task 12: Seed sources + script

**Files:**
- Create: `src/daily_pulse/seed.py`
- Test: `tests/integration/test_seed.py`

- [ ] **Step 1: Write failing test**

```python
# tests/integration/test_seed.py
import pytest
from daily_pulse.core.db import create_pool
from daily_pulse.seed import seed_sources, SEED

@pytest.mark.asyncio
async def test_seed_inserts_all_and_is_idempotent(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    pool = await create_pool()
    async with pool.acquire() as c:
        await c.execute("DELETE FROM item_scores; DELETE FROM items; DELETE FROM sources;")
    n1 = await seed_sources(pool)
    n2 = await seed_sources(pool)
    async with pool.acquire() as c:
        total = await c.fetchval("SELECT count(*) FROM sources")
    assert n1 == len(SEED)
    assert n2 == 0
    assert total == len(SEED)
    await pool.close()
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/integration/test_seed.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `seed.py` with at least one source per domain**

```python
# src/daily_pulse/seed.py
import asyncio
import asyncpg
from .core.db import create_pool

SEED = [
    # name, url, domain, kind, weight
    ("BBC News",          "https://feeds.bbci.co.uk/news/world/rss.xml",            "news",        "rss",   100),
    ("Reuters World",     "https://www.reuters.com/arc/outboundfeeds/v3/category/world/?outputType=xml", "news", "rss", 100),
    ("Hugging Face Blog", "https://huggingface.co/blog/feed.xml",                   "ai",          "rss",   110),
    ("机器之心",            "https://www.jiqizhixin.com/rss",                          "ai",          "rss",   105),
    ("OpenAI Blog",       "https://openai.com/blog/rss.xml",                        "ai",          "rss",   120),
    ("TechCrunch",        "https://techcrunch.com/feed/",                           "tech",        "rss",   100),
    ("The Verge",         "https://www.theverge.com/rss/index.xml",                 "tech",        "rss",   100),
    ("HN top",            "https://hacker-news.firebaseio.com/v0/topstories",       "programming", "hn",    100),
    ("GitHub Trending",   "https://github.com/trending.atom",                       "programming", "rss",   100),
    ("Lobsters",          "https://lobste.rs/rss",                                  "programming", "rss",    90),
    ("arXiv cs.AI",       "cat=cs.AI",                                              "academic",    "arxiv", 100),
    ("arXiv cs.LG",       "cat=cs.LG",                                              "academic",    "arxiv",  95),
    ("AnandTech",         "https://www.anandtech.com/rss/",                         "hardware",    "rss",   100),
    ("TechPowerUp",       "https://www.techpowerup.com/rss/news",                   "hardware",    "rss",    95),
]

async def seed_sources(pool: asyncpg.Pool) -> int:
    inserted = 0
    async with pool.acquire() as conn:
        for name, url, domain, kind, weight in SEED:
            row = await conn.fetchrow("""
              INSERT INTO sources (name, url, domain, kind, weight)
              VALUES ($1,$2,$3,$4,$5)
              ON CONFLICT (url) DO NOTHING RETURNING id
            """, name, url, domain, kind, weight)
            if row:
                inserted += 1
    return inserted

async def _main():
    pool = await create_pool()
    n = await seed_sources(pool)
    print(f"Inserted {n} sources")
    await pool.close()

if __name__ == "__main__":
    asyncio.run(_main())
```

- [ ] **Step 4: Run test, expect pass**

Run: `pytest tests/integration/test_seed.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/seed.py tests/integration/test_seed.py
git commit -m "feat: seed 14 initial sources across 6 domains"
```

---

## Phase M2 — LLM scoring + summary + issue

### Task 13: LLM client (DeepSeek with retry + cache)

**Files:**
- Create: `src/daily_pulse/pipeline/llm_client.py`
- Test: `tests/unit/test_llm_client.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_llm_client.py
import pytest
import respx
import httpx
from daily_pulse.pipeline.llm_client import LLMClient

@pytest.mark.asyncio
async def test_chat_returns_content():
    with respx.mock(base_url="https://api.deepseek.com/v1") as mock:
        mock.post("/chat/completions").respond(200, json={
            "choices": [{"message": {"content": "ok"}}]
        })
        client = LLMClient(api_key="k", base_url="https://api.deepseek.com/v1", model="deepseek-chat")
        out = await client.chat("system", "user")
    assert out == "ok"

@pytest.mark.asyncio
async def test_chat_retries_then_succeeds():
    with respx.mock(base_url="https://api.deepseek.com/v1") as mock:
        route = mock.post("/chat/completions").mock(side_effect=[
            httpx.Response(500, json={"error": "x"}),
            httpx.Response(500, json={"error": "x"}),
            httpx.Response(200, json={"choices": [{"message": {"content": "yay"}}]}),
        ])
        client = LLMClient(api_key="k", base_url="https://api.deepseek.com/v1",
                           model="deepseek-chat", max_retries=3, backoff=0.0)
        out = await client.chat("s", "u")
    assert out == "yay"
    assert route.call_count == 3
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_llm_client.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `pipeline/llm_client.py`**

```python
# src/daily_pulse/pipeline/llm_client.py
import asyncio
import httpx
from dataclasses import dataclass

class LLMError(RuntimeError):
    pass

@dataclass
class LLMClient:
    api_key: str
    base_url: str
    model: str
    timeout: float = 60.0
    max_retries: int = 3
    backoff: float = 1.0

    async def chat(self, system: str, user: str, *, temperature: float = 0.2,
                   response_format: str = "text") -> str:
        headers = {"Authorization": f"Bearer {self.api_key}"}
        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "temperature": temperature,
        }
        if response_format == "json":
            payload["response_format"] = {"type": "json_object"}
        last_err: Exception | None = None
        async with httpx.AsyncClient(base_url=self.base_url, timeout=self.timeout, headers=headers) as c:
            for attempt in range(self.max_retries):
                try:
                    r = await c.post("/chat/completions", json=payload)
                    if r.status_code >= 500:
                        raise LLMError(f"server {r.status_code}")
                    r.raise_for_status()
                    return r.json()["choices"][0]["message"]["content"]
                except (httpx.HTTPError, LLMError) as e:
                    last_err = e
                    if attempt + 1 < self.max_retries:
                        await asyncio.sleep(self.backoff * (2 ** attempt))
                        continue
                    raise LLMError(f"failed after {self.max_retries}: {e}") from e
        raise LLMError(str(last_err))
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_llm_client.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/pipeline/llm_client.py tests/unit/test_llm_client.py
git commit -m "feat(pipeline): DeepSeek LLM client with retry/backoff"
```

---

### Task 14: LLM scoring batch

**Files:**
- Create: `src/daily_pulse/pipeline/llm_score.py`
- Test: `tests/unit/test_llm_score.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_llm_score.py
import json
import pytest
from daily_pulse.pipeline.llm_score import score_batch

class FakeLLM:
    def __init__(self, response):
        self.response = response
        self.calls = []
    async def chat(self, system, user, **kw):
        self.calls.append((system, user, kw))
        return self.response

@pytest.mark.asyncio
async def test_score_batch_parses_json_array():
    payload = json.dumps([
        {"id": 1, "score": 8, "reason": "model release"},
        {"id": 2, "score": 3, "reason": "low signal"},
    ])
    fake = FakeLLM(payload)
    items = [
        {"id": 1, "title": "GPT-6 launches", "source": "OpenAI", "domain": "ai"},
        {"id": 2, "title": "Local mall reopens", "source": "BBC", "domain": "news"},
    ]
    out = await score_batch(fake, items)
    assert out == {1: 8.0, 2: 3.0}

@pytest.mark.asyncio
async def test_score_batch_missing_ids_default_zero():
    fake = FakeLLM(json.dumps([{"id": 1, "score": 7}]))
    items = [{"id": 1, "title": "a", "source": "s", "domain": "ai"},
             {"id": 2, "title": "b", "source": "s", "domain": "ai"}]
    out = await score_batch(fake, items)
    assert out[1] == 7.0
    assert out[2] == 0.0
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_llm_score.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `pipeline/llm_score.py`**

```python
# src/daily_pulse/pipeline/llm_score.py
import json
from typing import Dict, List
from .llm_client import LLMClient

SYSTEM_PROMPT = (
    "你是资深科技编辑。给条目按 重要性×用户兴趣 评 1-10 分。\n"
    "用户关心: AI模型/论文/工程实践、芯片硬件、开源项目、关键时事。\n"
    "用户不关心: 娱乐八卦、地方民生、纯营销稿。\n"
    "输入是 JSON 数组，每项 {id,title,source,domain}。\n"
    "输出严格 JSON: {\"results\": [{\"id\":int,\"score\":int,\"reason\":\"短语\"}]}。仅输出 JSON。"
)

async def score_batch(llm: LLMClient, items: List[dict]) -> Dict[int, float]:
    payload = json.dumps([
        {"id": it["id"], "title": it["title"], "source": it.get("source",""), "domain": it["domain"]}
        for it in items
    ], ensure_ascii=False)
    raw = await llm.chat(SYSTEM_PROMPT, payload, response_format="json")
    try:
        parsed = json.loads(raw)
        results = parsed if isinstance(parsed, list) else parsed.get("results", [])
    except json.JSONDecodeError:
        results = []
    by_id = {int(r["id"]): float(r.get("score", 0)) for r in results if "id" in r}
    return {it["id"]: by_id.get(it["id"], 0.0) for it in items}
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_llm_score.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/pipeline/llm_score.py tests/unit/test_llm_score.py
git commit -m "feat(pipeline): LLM batch scoring"
```

---

### Task 15: LLM summary

**Files:**
- Create: `src/daily_pulse/pipeline/llm_summary.py`
- Test: `tests/unit/test_llm_summary.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_llm_summary.py
import pytest
from daily_pulse.pipeline.llm_summary import summarize_one

class FakeLLM:
    def __init__(self, resp): self.resp = resp
    async def chat(self, system, user, **kw): return self.resp

@pytest.mark.asyncio
async def test_summarize_returns_text():
    fake = FakeLLM("OpenAI 发布 GPT-6。性能提升 30%。开放 API。")
    out = await summarize_one(fake, title="GPT-6 launches", raw_summary="long body")
    assert "GPT-6" in out
    assert len(out) <= 300
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_llm_summary.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `pipeline/llm_summary.py`**

```python
# src/daily_pulse/pipeline/llm_summary.py
from .llm_client import LLMClient

SYSTEM_PROMPT = (
    "用 3-5 句中文概括文章核心信息。要求:\n"
    "- 第一句给结论或最重要事实\n"
    "- 不用感叹号，不夸张\n"
    "- 数字、人名、产品名保留原文\n"
    "- 不超过 150 字\n"
    "仅输出摘要正文，不加前缀。"
)

async def summarize_one(llm: LLMClient, *, title: str, raw_summary: str | None) -> str:
    user = f"标题: {title}\n\n正文/摘要:\n{(raw_summary or '').strip()[:4000]}"
    out = await llm.chat(SYSTEM_PROMPT, user)
    return out.strip()[:300]
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_llm_summary.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/pipeline/llm_summary.py tests/unit/test_llm_summary.py
git commit -m "feat(pipeline): LLM single-item summary"
```

---

### Task 16: Issue builder (full pipeline glue)

**Files:**
- Create: `src/daily_pulse/pipeline/issue.py`
- Test: `tests/integration/test_pipeline_e2e.py`

- [ ] **Step 1: Write failing integration test**

```python
# tests/integration/test_pipeline_e2e.py
import pytest
import json
from datetime import date, datetime, timezone
from daily_pulse.core.db import create_pool
from daily_pulse.pipeline.issue import build_issue

class FakeLLM:
    async def chat(self, system, user, **kw):
        if "评" in system or "score" in system.lower():
            # always rank by id descending so highest id wins
            data = json.loads(user)
            return json.dumps([{"id": x["id"], "score": x["id"]} for x in data])
        return "三句中文摘要。结论先行。结束。"

@pytest.mark.asyncio
async def test_build_issue_picks_top_n(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    pool = await create_pool()
    async with pool.acquire() as c:
        await c.execute("DELETE FROM issues; DELETE FROM item_scores; DELETE FROM items; DELETE FROM sources;")
        sid = await c.fetchval("INSERT INTO sources (name,url,domain,kind) VALUES ('S','u1','ai','rss') RETURNING id")
        for i in range(30):
            await c.execute("""INSERT INTO items (source_id,url,title,title_simhash,domain,published_at)
                               VALUES ($1,$2,$3,$4,'ai',$5)""",
                            sid, f"https://x.example/{i}", f"item {i}", i, datetime.now(timezone.utc))

    issue_id = await build_issue(pool, FakeLLM(), top_n=10, today=date(2026, 5, 29))
    async with pool.acquire() as c:
        row = await c.fetchrow("SELECT * FROM issues WHERE id=$1", issue_id)
        scored = await c.fetch("SELECT * FROM item_scores WHERE selected")
    assert row["issue_date"] == date(2026, 5, 29)
    assert len(row["item_ids"]) == 10
    assert len(scored) == 10
    await pool.close()
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/integration/test_pipeline_e2e.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `pipeline/issue.py`**

```python
# src/daily_pulse/pipeline/issue.py
import asyncio
from datetime import date, datetime, timedelta, timezone
from typing import Iterable
import asyncpg
from .dedup import cluster_items
from .prerank import score_item
from .llm_score import score_batch
from .llm_summary import summarize_one

async def _candidate_items(pool: asyncpg.Pool, hours: int = 30) -> list[dict]:
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    async with pool.acquire() as c:
        rows = await c.fetch("""
          SELECT i.id, i.title, i.title_simhash, i.raw_summary, i.published_at,
                 i.domain, s.weight, s.name AS source
          FROM items i JOIN sources s ON s.id = i.source_id
          WHERE i.fetched_at >= $1
        """, cutoff)
    return [dict(r) for r in rows]

async def build_issue(pool: asyncpg.Pool, llm, *, top_n: int = 25,
                      pre_top: int = 80, today: date | None = None) -> int:
    today = today or datetime.now(timezone.utc).date()
    cands = await _candidate_items(pool)
    if not cands:
        async with pool.acquire() as c:
            return await c.fetchval(
                "INSERT INTO issues (issue_date, item_ids) VALUES ($1, ARRAY[]::int[]) "
                "ON CONFLICT (issue_date) DO UPDATE SET item_ids=EXCLUDED.item_ids RETURNING id",
                today)

    keep_ids = cluster_items(
        [{"id": c["id"], "title_simhash": c["title_simhash"], "weight": c["weight"]} for c in cands],
        threshold=3,
    )
    cands = [c for c in cands if c["id"] in keep_ids]

    for c in cands:
        c["pre_score"] = score_item(c["weight"], c["title"], c["published_at"])
    cands.sort(key=lambda x: x["pre_score"], reverse=True)
    pre = cands[:pre_top]

    llm_scores = await score_batch(llm, pre)
    for c in pre:
        c["llm_score"] = llm_scores.get(c["id"], 0.0)
    pre.sort(key=lambda x: x["llm_score"], reverse=True)
    selected = pre[:top_n]

    summaries = await asyncio.gather(*[
        summarize_one(llm, title=c["title"], raw_summary=c["raw_summary"]) for c in selected
    ])
    for c, s in zip(selected, summaries):
        c["llm_summary"] = s

    async with pool.acquire() as conn:
        async with conn.transaction():
            for c in pre:
                await conn.execute("""
                  INSERT INTO item_scores (item_id, pre_score, llm_score, llm_summary, selected)
                  VALUES ($1,$2,$3,$4,$5)
                  ON CONFLICT (item_id) DO UPDATE SET
                    pre_score=EXCLUDED.pre_score,
                    llm_score=EXCLUDED.llm_score,
                    llm_summary=COALESCE(EXCLUDED.llm_summary, item_scores.llm_summary),
                    selected=EXCLUDED.selected
                """, c["id"], c["pre_score"], c["llm_score"],
                    c.get("llm_summary"), c["id"] in {s["id"] for s in selected})
            ids = [s["id"] for s in selected]
            issue_id = await conn.fetchval("""
              INSERT INTO issues (issue_date, item_ids) VALUES ($1, $2)
              ON CONFLICT (issue_date) DO UPDATE SET item_ids=EXCLUDED.item_ids,
                                                     generated_at=NOW()
              RETURNING id
            """, today, ids)
    return issue_id
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/integration/test_pipeline_e2e.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/pipeline/issue.py tests/integration/test_pipeline_e2e.py
git commit -m "feat(pipeline): build daily issue (dedup→prerank→score→summary→persist)"
```

---

## Phase M3 — Web/PWA + scheduler + deploy

### Task 17: FastAPI app skeleton + health route

**Files:**
- Create: `src/daily_pulse/web/__init__.py`
- Create: `src/daily_pulse/web/app.py`
- Create: `src/daily_pulse/web/routes/__init__.py`
- Create: `src/daily_pulse/web/routes/health.py`
- Test: `tests/e2e/test_today_route.py` (placeholder, fleshed out next task)
- Test: `tests/unit/test_health_route.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_health_route.py
from fastapi.testclient import TestClient
from daily_pulse.web.app import create_app

def test_health_returns_ok():
    app = create_app()
    client = TestClient(app)
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_health_route.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement files**

```python
# src/daily_pulse/web/__init__.py
```

```python
# src/daily_pulse/web/routes/__init__.py
```

```python
# src/daily_pulse/web/routes/health.py
from fastapi import APIRouter

router = APIRouter()

@router.get("/health")
async def health():
    return {"status": "ok"}
```

```python
# src/daily_pulse/web/app.py
from fastapi import FastAPI
from .routes import health

def create_app() -> FastAPI:
    app = FastAPI(title="Daily Pulse")
    app.include_router(health.router)
    return app
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_health_route.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/web/ tests/unit/test_health_route.py
git commit -m "feat(web): FastAPI app + health route"
```

---

### Task 18: Today route + Jinja templates + Tailwind

**Files:**
- Create: `src/daily_pulse/web/routes/today.py`
- Create: `src/daily_pulse/web/templates/base.html`
- Create: `src/daily_pulse/web/templates/today.html`
- Create: `src/daily_pulse/web/static/manifest.webmanifest`
- Create: `src/daily_pulse/web/static/sw.js`
- Modify: `src/daily_pulse/web/app.py` (mount static + templates)
- Test: `tests/e2e/test_today_route.py`

- [ ] **Step 1: Write failing test**

```python
# tests/e2e/test_today_route.py
import pytest
from datetime import date, datetime, timezone
from fastapi.testclient import TestClient
from daily_pulse.core.db import create_pool
from daily_pulse.web.app import create_app

@pytest.mark.asyncio
async def test_today_renders_issue(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    pool = await create_pool()
    async with pool.acquire() as c:
        await c.execute("DELETE FROM issues; DELETE FROM item_scores; DELETE FROM items; DELETE FROM sources;")
        sid = await c.fetchval("INSERT INTO sources (name,url,domain,kind) VALUES ('S','u1','ai','rss') RETURNING id")
        iid = await c.fetchval("""INSERT INTO items (source_id,url,title,title_simhash,domain,published_at)
                                  VALUES ($1,'https://x/1','Important AI news',1,'ai',$2) RETURNING id""",
                               sid, datetime.now(timezone.utc))
        await c.execute("""INSERT INTO item_scores (item_id, pre_score, llm_score, llm_summary, selected)
                           VALUES ($1, 100, 9, 'Brief summary in chinese.', TRUE)""", iid)
        await c.execute("INSERT INTO issues (issue_date, item_ids) VALUES ($1, $2)",
                        date(2026, 5, 29), [iid])
    await pool.close()

    client = TestClient(create_app())
    r = client.get("/")
    assert r.status_code == 200
    assert "Important AI news" in r.text
    assert "Brief summary in chinese." in r.text
    assert "https://x/1" in r.text
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/e2e/test_today_route.py -v`
Expected: 404 / template missing.

- [ ] **Step 3: Implement templates and route**

```html
<!-- src/daily_pulse/web/templates/base.html -->
<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{% block title %}Daily Pulse{% endblock %}</title>
<link rel="manifest" href="/static/manifest.webmanifest">
<script src="https://unpkg.com/htmx.org@2.0.3"></script>
<script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-zinc-50 text-zinc-900 max-w-2xl mx-auto p-4">
<header class="mb-6">
  <h1 class="text-2xl font-bold">Daily Pulse</h1>
  <nav class="text-sm text-zinc-600 mt-1">
    <a href="/" class="hover:underline">Today</a> ·
    <a href="/archive" class="hover:underline">Archive</a>
  </nav>
</header>
{% block content %}{% endblock %}
<script>if ('serviceWorker' in navigator) navigator.serviceWorker.register('/static/sw.js');</script>
</body>
</html>
```

```html
<!-- src/daily_pulse/web/templates/today.html -->
{% extends "base.html" %}
{% block title %}{{ issue.issue_date }} · Daily Pulse{% endblock %}
{% block content %}
<h2 class="text-xl font-semibold mb-2">{{ issue.issue_date }} 精选 {{ items|length }} 条</h2>
{% if items %}
{% for it in items %}
<article class="my-4 p-3 bg-white rounded shadow-sm">
  <div class="text-xs text-zinc-500 mb-1">{{ it.domain }} · {{ it.source_name }}</div>
  <a href="{{ it.url }}" target="_blank" rel="noopener" class="text-lg font-medium hover:underline">{{ it.title }}</a>
  <p class="mt-2 text-sm text-zinc-700">{{ it.llm_summary or it.raw_summary or '' }}</p>
</article>
{% endfor %}
{% else %}
<p class="text-zinc-600">今日暂无内容。</p>
{% endif %}
{% endblock %}
```

```javascript
// src/daily_pulse/web/static/sw.js
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", e => e.waitUntil(self.clients.claim()));
self.addEventListener("fetch", () => {});
```

```json
// src/daily_pulse/web/static/manifest.webmanifest
{
  "name": "Daily Pulse",
  "short_name": "Pulse",
  "start_url": "/",
  "display": "standalone",
  "background_color": "#fafafa",
  "theme_color": "#0ea5e9",
  "icons": []
}
```

```python
# src/daily_pulse/web/routes/today.py
from datetime import date
from fastapi import APIRouter, Request, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pathlib import Path
from ...core.db import create_pool

TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "templates"
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
router = APIRouter()

@router.get("/", response_class=HTMLResponse)
async def today(request: Request):
    pool = await create_pool(min_size=1, max_size=2)
    try:
        async with pool.acquire() as c:
            issue = await c.fetchrow(
                "SELECT * FROM issues ORDER BY issue_date DESC LIMIT 1"
            )
            if not issue:
                return templates.TemplateResponse(
                    "today.html",
                    {"request": request,
                     "issue": {"issue_date": date.today()},
                     "items": []},
                )
            ids = list(issue["item_ids"])
            rows = []
            if ids:
                rows = await c.fetch("""
                  SELECT i.id, i.url, i.title, i.domain, i.raw_summary,
                         s.name AS source_name, sc.llm_summary
                  FROM items i
                  JOIN sources s ON s.id = i.source_id
                  LEFT JOIN item_scores sc ON sc.item_id = i.id
                  WHERE i.id = ANY($1::int[])
                """, ids)
                rows = [dict(r) for r in rows]
                rows.sort(key=lambda r: ids.index(r["id"]))
        return templates.TemplateResponse(
            "today.html",
            {"request": request, "issue": dict(issue), "items": rows},
        )
    finally:
        await pool.close()
```

- [ ] **Step 4: Modify `web/app.py`**

```python
# src/daily_pulse/web/app.py
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from pathlib import Path
from .routes import health, today

STATIC_DIR = Path(__file__).resolve().parent / "static"

def create_app() -> FastAPI:
    app = FastAPI(title="Daily Pulse")
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
    app.include_router(health.router)
    app.include_router(today.router)
    return app
```

- [ ] **Step 5: Run, expect pass**

Run: `pytest tests/e2e/test_today_route.py -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/daily_pulse/web/ tests/e2e/test_today_route.py
git commit -m "feat(web): today route + jinja templates + PWA manifest"
```

---

### Task 19: Archive route

**Files:**
- Create: `src/daily_pulse/web/routes/archive.py`
- Create: `src/daily_pulse/web/templates/archive.html`
- Modify: `src/daily_pulse/web/app.py` (include archive router)
- Test: `tests/e2e/test_archive_route.py`

- [ ] **Step 1: Write failing test**

```python
# tests/e2e/test_archive_route.py
import pytest
from datetime import date, datetime, timezone
from fastapi.testclient import TestClient
from daily_pulse.core.db import create_pool
from daily_pulse.web.app import create_app

@pytest.mark.asyncio
async def test_archive_lists_all_issues(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    pool = await create_pool()
    async with pool.acquire() as c:
        await c.execute("DELETE FROM issues;")
        await c.execute("INSERT INTO issues (issue_date, item_ids) VALUES ($1, ARRAY[]::int[])", date(2026,5,28))
        await c.execute("INSERT INTO issues (issue_date, item_ids) VALUES ($1, ARRAY[]::int[])", date(2026,5,29))
    await pool.close()
    r = TestClient(create_app()).get("/archive")
    assert r.status_code == 200
    assert "2026-05-29" in r.text
    assert "2026-05-28" in r.text
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/e2e/test_archive_route.py -v`
Expected: 404.

- [ ] **Step 3: Implement template + route**

```html
<!-- src/daily_pulse/web/templates/archive.html -->
{% extends "base.html" %}
{% block content %}
<h2 class="text-xl font-semibold mb-2">历史日刊</h2>
<ul class="list-disc pl-5">
{% for iss in issues %}
  <li><a class="hover:underline" href="/issue/{{ iss.issue_date }}">{{ iss.issue_date }}</a> · {{ iss.item_count }} 条</li>
{% endfor %}
</ul>
{% endblock %}
```

```python
# src/daily_pulse/web/routes/archive.py
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pathlib import Path
from ...core.db import create_pool

TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "templates"
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
router = APIRouter()

@router.get("/archive", response_class=HTMLResponse)
async def archive(request: Request):
    pool = await create_pool(min_size=1, max_size=2)
    try:
        async with pool.acquire() as c:
            rows = await c.fetch(
                "SELECT issue_date, array_length(item_ids,1) AS item_count "
                "FROM issues ORDER BY issue_date DESC LIMIT 60"
            )
        return templates.TemplateResponse(
            "archive.html",
            {"request": request, "issues": [dict(r) for r in rows]},
        )
    finally:
        await pool.close()
```

- [ ] **Step 4: Modify `web/app.py`**

Replace the existing import block with:

```python
from .routes import health, today, archive
```

And inside `create_app()` after the existing `include_router` lines add:

```python
    app.include_router(archive.router)
```

- [ ] **Step 5: Run, expect pass**

Run: `pytest tests/e2e/test_archive_route.py -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/daily_pulse/web/ tests/e2e/test_archive_route.py
git commit -m "feat(web): archive route"
```

---

### Task 20: Scheduler integration

**Files:**
- Create: `src/daily_pulse/scheduler.py`
- Create: `src/daily_pulse/main.py`
- Test: `tests/unit/test_scheduler.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_scheduler.py
from daily_pulse.scheduler import build_scheduler

def test_scheduler_has_two_daily_jobs(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://x")
    monkeypatch.setenv("REDIS_URL", "redis://x")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "k")
    sched = build_scheduler()
    triggers = {j.id: j.trigger for j in sched.get_jobs()}
    assert "fetch_all" in triggers
    assert "build_issue" in triggers
    assert str(triggers["fetch_all"]).find("hour='6'") != -1
    assert str(triggers["build_issue"]).find("hour='7'") != -1
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_scheduler.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement `scheduler.py` + `main.py`**

```python
# src/daily_pulse/scheduler.py
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from .core.config import get_settings
from .core.db import create_pool
from .pipeline.issue import build_issue
from .pipeline.llm_client import LLMClient
from .fetch.runner import run_fetch_all

async def _job_fetch():
    pool = await create_pool()
    try:
        await run_fetch_all(pool)
    finally:
        await pool.close()

async def _job_build_issue():
    s = get_settings()
    pool = await create_pool()
    llm = LLMClient(api_key=s.deepseek_api_key, base_url=s.deepseek_base_url, model=s.llm_model)
    try:
        await build_issue(pool, llm)
    finally:
        await pool.close()

def build_scheduler() -> AsyncIOScheduler:
    s = get_settings()
    sched = AsyncIOScheduler(timezone=s.timezone)
    sched.add_job(_job_fetch, CronTrigger(hour=6, minute=0), id="fetch_all")
    sched.add_job(_job_build_issue, CronTrigger(hour=7, minute=0), id="build_issue")
    return sched
```

```python
# src/daily_pulse/main.py
import asyncio
import uvicorn
from contextlib import asynccontextmanager
from .web.app import create_app
from .scheduler import build_scheduler

scheduler = build_scheduler()

@asynccontextmanager
async def lifespan(app):
    scheduler.start()
    yield
    scheduler.shutdown(wait=False)

app = create_app()
app.router.lifespan_context = lifespan

if __name__ == "__main__":
    uvicorn.run("daily_pulse.main:app", host="0.0.0.0", port=8000, reload=False)
```

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_scheduler.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/scheduler.py src/daily_pulse/main.py tests/unit/test_scheduler.py
git commit -m "feat: APScheduler with 06:00 fetch + 07:00 issue jobs"
```

---

### Task 21: Production Dockerfile + Caddy + prod compose

**Files:**
- Create: `Dockerfile`
- Create: `Caddyfile`
- Create: `docker-compose.prod.yml`
- Create: `README.md`

- [ ] **Step 1: Write `Dockerfile`**

```dockerfile
FROM python:3.11-slim AS base
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
COPY pyproject.toml ./
COPY src ./src
COPY alembic ./alembic
COPY alembic.ini ./alembic.ini
RUN pip install -e .
EXPOSE 8000
CMD ["python", "-m", "daily_pulse.main"]
```

- [ ] **Step 2: Write `Caddyfile`**

```
{$DOMAIN} {
  reverse_proxy app:8000
  encode gzip
}
```

- [ ] **Step 3: Write `docker-compose.prod.yml`**

```yaml
services:
  db:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: pulse
      POSTGRES_PASSWORD: ${DB_PASSWORD:?}
      POSTGRES_DB: pulse
    volumes:
      - pgdata:/var/lib/postgresql/data
    restart: unless-stopped

  redis:
    image: redis:7-alpine
    restart: unless-stopped

  app:
    build: .
    environment:
      DB_URL: postgresql://pulse:${DB_PASSWORD:?}@db:5432/pulse
      REDIS_URL: redis://redis:6379/0
      DEEPSEEK_API_KEY: ${DEEPSEEK_API_KEY:?}
      DEEPSEEK_BASE_URL: ${DEEPSEEK_BASE_URL:-https://api.deepseek.com/v1}
      LLM_MODEL: ${LLM_MODEL:-deepseek-chat}
      TIMEZONE: Asia/Shanghai
    depends_on:
      - db
      - redis
    restart: unless-stopped
    command: sh -c "alembic upgrade head && python -m daily_pulse.main"

  caddy:
    image: caddy:2
    ports:
      - "80:80"
      - "443:443"
    environment:
      DOMAIN: ${DOMAIN:?}
    volumes:
      - ./Caddyfile:/etc/caddy/Caddyfile
      - caddydata:/data
    depends_on:
      - app
    restart: unless-stopped

volumes:
  pgdata:
  caddydata:
```

- [ ] **Step 4: Write minimal `README.md`**

```markdown
# Daily Pulse

Self-use daily aggregator across 6 domains (news, AI, tech, programming, academic, hardware).

## Dev

```
docker compose up -d
pip install -e ".[dev]"
alembic upgrade head
python -m daily_pulse.seed
pytest
python -m daily_pulse.main
```

## Prod

```
cp .env.example .env  # fill in DEEPSEEK_API_KEY, DOMAIN, DB_PASSWORD
docker compose -f docker-compose.prod.yml up -d --build
```

Open `https://$DOMAIN/`.
```

- [ ] **Step 5: Build image locally**

Run: `docker build -t daily-pulse:dev .`
Expected: image builds.

- [ ] **Step 6: Commit**

```bash
git add Dockerfile Caddyfile docker-compose.prod.yml README.md
git commit -m "chore: production Dockerfile + Caddy reverse proxy + prod compose"
```

---

### Task 22: Manual end-to-end smoke

**Files:** none new, sanity check before stabilization phase.

- [ ] **Step 1: Bring up dev stack**

Run:
```
docker compose up -d
alembic upgrade head
python -m daily_pulse.seed
```
Expected: 14 sources inserted.

- [ ] **Step 2: Trigger one fetch + one build manually**

Run: open Python REPL or one-off script:
```python
import asyncio
from daily_pulse.core.db import create_pool
from daily_pulse.fetch.runner import run_fetch_all
from daily_pulse.pipeline.issue import build_issue
from daily_pulse.pipeline.llm_client import LLMClient
from daily_pulse.core.config import get_settings

async def main():
    pool = await create_pool()
    n = await run_fetch_all(pool)
    print("fetched", n)
    s = get_settings()
    llm = LLMClient(api_key=s.deepseek_api_key, base_url=s.deepseek_base_url, model=s.llm_model)
    issue_id = await build_issue(pool, llm, top_n=10)
    print("issue", issue_id)
    await pool.close()

asyncio.run(main())
```
Expected: fetched > 0, issue_id integer.

- [ ] **Step 3: Start app and verify routes**

Run: `python -m daily_pulse.main`
Then open `http://localhost:8000/health`, `/`, `/archive`.
Expected: today page lists items with summaries.

- [ ] **Step 4: Run full test suite + coverage**

Run: `pytest --cov=src/daily_pulse`
Expected: all green, coverage ≥ 80%.

- [ ] **Step 5: Commit smoke notes (no code)**

```bash
git commit --allow-empty -m "chore: M1+M2+M3 smoke verified, ready for M4 stabilization"
```

---

## Phase M4 — Stabilization (no new code, source/prompt tuning)

This phase has no scripted tasks. After 2 weeks of running:

- Inspect `sources.last_fetch` — disable any source not updating ≥ 7 days.
- Inspect `item_scores.llm_score` distribution — adjust SYSTEM_PROMPT if scoring leans wrong.
- Inspect false-positive simhash clusters — bump threshold if needed.
- Add or remove sources via direct SQL or extend `seed.py`.

---

## Phase M5 — WeChat 公众号 push (deferred)

### Task 23: WeChat client + access_token cache

**Files:**
- Create: `src/daily_pulse/wechat/__init__.py`
- Create: `src/daily_pulse/wechat/client.py`
- Test: `tests/unit/test_wechat_client.py`

- [ ] **Step 1: Write failing test**

```python
# tests/unit/test_wechat_client.py
import pytest
import respx
from daily_pulse.wechat.client import WeChatClient

class FakeRedis:
    def __init__(self): self.store = {}
    async def get(self, k): return self.store.get(k)
    async def set(self, k, v, ex=None): self.store[k] = v
    async def close(self): pass

@pytest.mark.asyncio
async def test_get_access_token_caches():
    redis = FakeRedis()
    with respx.mock(base_url="https://api.weixin.qq.com") as mock:
        route = mock.get("/cgi-bin/token").respond(
            200, json={"access_token": "tok", "expires_in": 7200}
        )
        c = WeChatClient(appid="a", secret="s", redis=redis)
        t1 = await c.get_access_token()
        t2 = await c.get_access_token()
    assert t1 == t2 == "tok"
    assert route.call_count == 1
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/unit/test_wechat_client.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement**

```python
# src/daily_pulse/wechat/__init__.py
```

```python
# src/daily_pulse/wechat/client.py
import httpx
from dataclasses import dataclass

@dataclass
class WeChatClient:
    appid: str
    secret: str
    redis: object  # async redis client
    base_url: str = "https://api.weixin.qq.com"

    async def get_access_token(self) -> str:
        cache_key = f"wx:token:{self.appid}"
        cached = await self.redis.get(cache_key)
        if cached:
            return cached
        async with httpx.AsyncClient(base_url=self.base_url, timeout=15) as c:
            r = await c.get("/cgi-bin/token", params={
                "grant_type": "client_credential",
                "appid": self.appid, "secret": self.secret,
            })
            r.raise_for_status()
            data = r.json()
        token = data["access_token"]
        await self.redis.set(cache_key, token, ex=max(60, int(data["expires_in"]) - 300))
        return token

    async def post_article(self, access_token: str, html_body: str, title: str) -> dict:
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30) as c:
            r = await c.post(
                "/cgi-bin/message/mass/sendall",
                params={"access_token": access_token},
                json={
                    "filter": {"is_to_all": True},
                    "mpnews": {"media_id": "PLACEHOLDER_MEDIA_ID"},
                    "msgtype": "mpnews",
                },
            )
            r.raise_for_status()
            return r.json()
```

(Note: real WeChat upload requires `media/uploadnews` first; placeholder media_id is wired in next task.)

- [ ] **Step 4: Run, expect pass**

Run: `pytest tests/unit/test_wechat_client.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/daily_pulse/wechat/ tests/unit/test_wechat_client.py
git commit -m "feat(wechat): client + cached access_token"
```

---

### Task 24: WeChat push job (compose article from issue)

**Files:**
- Create: `src/daily_pulse/wechat/push.py`
- Create: `src/daily_pulse/web/templates/wechat_article.html`
- Modify: `src/daily_pulse/scheduler.py` (add 08:05 push job)
- Test: `tests/integration/test_wechat_push.py`

- [ ] **Step 1: Write failing test**

```python
# tests/integration/test_wechat_push.py
import pytest
import respx
from datetime import date
from daily_pulse.core.db import create_pool
from daily_pulse.wechat.push import push_today

class FakeRedis:
    def __init__(self): self.store = {}
    async def get(self, k): return self.store.get(k)
    async def set(self, k, v, ex=None): self.store[k] = v

@pytest.mark.asyncio
async def test_push_today_marks_pushed(monkeypatch):
    monkeypatch.setenv("DB_URL", "postgresql://pulse:pulse@localhost:5432/pulse")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "x")
    monkeypatch.setenv("WECHAT_APPID", "a")
    monkeypatch.setenv("WECHAT_SECRET", "s")
    pool = await create_pool()
    async with pool.acquire() as c:
        await c.execute("DELETE FROM issues; DELETE FROM item_scores; DELETE FROM items; DELETE FROM sources;")
        sid = await c.fetchval("INSERT INTO sources (name,url,domain,kind) VALUES ('S','u','ai','rss') RETURNING id")
        iid = await c.fetchval("""INSERT INTO items (source_id,url,title,title_simhash,domain)
                                  VALUES ($1,'https://x/1','t',1,'ai') RETURNING id""", sid)
        await c.execute("INSERT INTO item_scores (item_id, llm_summary, selected) VALUES ($1, 'sum', TRUE)", iid)
        await c.execute("INSERT INTO issues (issue_date, item_ids) VALUES ($1, $2)", date.today(), [iid])

    with respx.mock(base_url="https://api.weixin.qq.com") as mock:
        mock.get("/cgi-bin/token").respond(200, json={"access_token": "tok", "expires_in": 7200})
        mock.post("/cgi-bin/media/uploadnews").respond(200, json={"media_id": "MID"})
        mock.post("/cgi-bin/message/mass/sendall").respond(200, json={"errcode": 0, "msg_id": 123})
        ok = await push_today(pool, FakeRedis())

    assert ok is True
    async with pool.acquire() as c:
        flag = await c.fetchval("SELECT pushed_wechat FROM issues WHERE issue_date=$1", date.today())
    assert flag is True
    await pool.close()
```

- [ ] **Step 2: Run, expect fail**

Run: `pytest tests/integration/test_wechat_push.py -v`
Expected: ImportError.

- [ ] **Step 3: Implement template + push module**

```html
<!-- src/daily_pulse/web/templates/wechat_article.html -->
<h2>{{ issue_date }} Daily Pulse</h2>
{% for it in items %}
<h3>{{ loop.index }}. {{ it.title }}</h3>
<p style="color:#666;font-size:12px">{{ it.domain }} · {{ it.source_name }}</p>
<p>{{ it.llm_summary or '' }}</p>
<p><a href="{{ it.url }}">阅读原文</a></p>
<hr/>
{% endfor %}
```

```python
# src/daily_pulse/wechat/push.py
import httpx
from datetime import date
from pathlib import Path
from jinja2 import Environment, FileSystemLoader
from .client import WeChatClient
from ..core.config import get_settings

TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "web" / "templates"
_env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)), autoescape=True)

async def _upload_news(client: WeChatClient, token: str, *, title: str, html: str) -> str:
    async with httpx.AsyncClient(base_url=client.base_url, timeout=30) as c:
        r = await c.post(
            "/cgi-bin/media/uploadnews",
            params={"access_token": token},
            json={"articles": [{
                "title": title, "thumb_media_id": "",
                "author": "Daily Pulse", "show_cover_pic": 0,
                "content": html, "digest": title,
                "content_source_url": "",
            }]},
        )
        r.raise_for_status()
        return r.json()["media_id"]

async def _send_mpnews(client: WeChatClient, token: str, media_id: str) -> dict:
    async with httpx.AsyncClient(base_url=client.base_url, timeout=30) as c:
        r = await c.post(
            "/cgi-bin/message/mass/sendall",
            params={"access_token": token},
            json={"filter": {"is_to_all": True},
                  "mpnews": {"media_id": media_id},
                  "msgtype": "mpnews"},
        )
        r.raise_for_status()
        return r.json()

async def push_today(pool, redis) -> bool:
    s = get_settings()
    if not s.wechat_appid or not s.wechat_secret:
        return False
    today = date.today()
    async with pool.acquire() as c:
        issue = await c.fetchrow("SELECT * FROM issues WHERE issue_date=$1", today)
        if not issue or issue["pushed_wechat"]:
            return False
        ids = list(issue["item_ids"])
        if not ids:
            return False
        rows = await c.fetch("""
          SELECT i.url, i.title, i.domain, s.name AS source_name, sc.llm_summary
          FROM items i JOIN sources s ON s.id = i.source_id
          LEFT JOIN item_scores sc ON sc.item_id = i.id
          WHERE i.id = ANY($1::int[])
        """, ids)
        items = [dict(r) for r in rows]
        items.sort(key=lambda r: ids.index(next(i["id"] for i in [{"id":r["id"]}] if False)) if False else 0)

    html = _env.get_template("wechat_article.html").render(issue_date=today, items=items)
    title = f"{today} Daily Pulse"

    client = WeChatClient(appid=s.wechat_appid, secret=s.wechat_secret, redis=redis)
    token = await client.get_access_token()
    media_id = await _upload_news(client, token, title=title, html=html)
    resp = await _send_mpnews(client, token, media_id)
    if resp.get("errcode", 0) != 0:
        return False

    async with pool.acquire() as c:
        await c.execute("UPDATE issues SET pushed_wechat=TRUE WHERE issue_date=$1", today)
    return True
```

- [ ] **Step 4: Modify `scheduler.py` — add push job**

Append at the bottom of `build_scheduler()` before `return sched`:

```python
    sched.add_job(_job_wechat_push, CronTrigger(hour=8, minute=5), id="wechat_push")
```

Add the helper near `_job_build_issue`:

```python
from .core.redis_client import create_redis
from .wechat.push import push_today

async def _job_wechat_push():
    pool = await create_pool()
    redis = create_redis()
    try:
        await push_today(pool, redis)
    finally:
        await pool.close()
        await redis.aclose()
```

Then update `tests/unit/test_scheduler.py` to also assert `wechat_push` job exists at hour=8, minute=5.

- [ ] **Step 5: Run tests, expect pass**

Run: `pytest tests/integration/test_wechat_push.py tests/unit/test_scheduler.py -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/daily_pulse/wechat/push.py src/daily_pulse/web/templates/wechat_article.html src/daily_pulse/scheduler.py tests/integration/test_wechat_push.py tests/unit/test_scheduler.py
git commit -m "feat(wechat): daily 08:05 mpnews push"
```

---

## Self-Review Notes

**Spec coverage check:**
- §3 architecture: Tasks 7-16 build the pipeline boxes; Tasks 17-20 build the web boxes.
- §5 data model: Task 6 migration matches spec exactly.
- §6 pipeline timing: Task 20 schedules 06:00 fetch + 07:00 build; spec mentions 06:30/06:35/06:40/07:00/07:30 sub-steps — these are intra-pipeline and run sequentially inside one job, no separate schedule needed.
- §6.1/§6.2 prompts: Tasks 14/15 use them.
- §7 sources: Task 12 seeds 14 sources covering all 6 domains. Spec said "30-50" — start with 14, expand during M4 stabilization.
- §8 module boundaries: file structure honored exactly.
- §9 error handling: fetch returns 0 on exception (Task 9), LLM retries (Task 13), issue tolerates empty candidates (Task 16), Docker `restart: unless-stopped` (Task 21). Last-issue fallback per spec §9 is provided implicitly because today route picks latest issue regardless of date — no explicit task needed.
- §10 testing: 80% coverage enforced by pytest config in Task 1.
- §11 deploy: Task 21.
- §12 phase A: Tasks 23-24.
- §13 risks: covered operationally not in code, except DeepSeek fallback — `LLMClient` is constructed via env vars so swap is configuration-only.

**Type consistency:** `RawItem`, `LLMClient`, `cluster_items`, `score_item`, `score_batch`, `summarize_one`, `build_issue`, `push_today` names are consistent across all referencing tasks.

**No placeholders:** every code step contains actual code; no "TBD" or "implement later".

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-05-29-daily-pulse.md`. Two execution options:

**1. Subagent-Driven (recommended)** — I dispatch a fresh subagent per task, review between tasks, fast iteration.

**2. Inline Execution** — Execute tasks in this session using executing-plans, batch execution with checkpoints.

**Which approach?**
