# 本地开发与架构说明

## 环境要求

- **Rust**：`1.88+`（Rust Edition 2024），安装 `rustfmt` 与 `clippy` 组件。
  - Linux / WSL2 下编译 `wreq`（BoringSSL）需要以下系统构建依赖：
    ```bash
    sudo apt-get update
    sudo apt-get install -y --no-install-recommends \
      build-essential cmake clang libclang-dev pkg-config perl
    ```
- **Node.js**：`22+` 与 `npm`。
- **外部运行工具**（与生产 Docker 镜像保持一致）：
  - **`ffmpeg` / `ffprobe`**（加入 `PATH`）：下载 HLS 流并进行无损 MP4 封装时必需；仅下载 PornHub MP4 时可省略。
  - **`rclone`**（加入 `PATH` 或通过 `PHDL_RCLONE_BIN` 指定）：启用自动云端上传时必需。

> **Windows 开发建议**：推荐在 **WSL2 (Ubuntu)** 中编译运行与测试 Rust 后端（与生产 `linux/amd64` 及 GitHub Actions 环境一致），并将 `CARGO_TARGET_DIR` 指向 WSL 原生文件系统（例如 `export CARGO_TARGET_DIR="$HOME/cargo-target/ph-dl"`）以避免跨盘 I/O 拖慢编译；前端可在 Windows 或 WSL 中直接运行。

---

## 架构与模块概览

### 后端（`backend/`）

基于 **Axum 0.8 + Tokio + rusqlite (bundled SQLite) + wreq (BoringSSL Chrome TLS 模拟)**，全局分配器使用 `mimalloc`。

```text
backend/
├── Cargo.toml                  依赖与 release 构建配置（thin LTO、strip、panic=abort）
├── Dockerfile                  cargo-chef 多阶段构建 + 静态 rclone 1.76.0 + ffmpeg 9.1
├── src/
│   ├── main.rs                 入口：HTTP 服务（默认）与容器健康检查子命令 `healthcheck`
│   ├── config.rs               PHDL_* 环境变量、运行时设置校验与脱敏
│   ├── auth.rs                 HMAC-SHA256 会话 Cookie、Origin 校验、登录限流与可信代理 IP 提取
│   ├── events.rs               内存事件总线（有界订阅队列、lag resync、滚动日志、NIC 上传速率监测）
│   ├── redaction.rs            日志与错误诊断信息脱敏
│   ├── db/
│   │   ├── schema.rs           SQLite schema 定义与自动迁移（当前 version = 21，WAL 模式）
│   │   ├── pool.rs             单写连接 + 只读连接池，避免写锁竞争
│   │   └── repo/               settings / targets / videos / jobs 持久化仓储
│   ├── parsers/
│   │   ├── client.rs           基于 wreq 的站内 HTTP 会话（指纹模拟、代理、Cookie、并发限流、PoW）
│   │   ├── challenge.rs        PornHub JS PoW 质询求解器
│   │   ├── urls.rs             站点、Cookie 域与媒体 URL 白名单校验
│   │   ├── pornhub/            PornHub 列表扫描、目标信息与视频详情解析
│   │   └── xhamster/           xHamster URL 解密（v1/v2）、HLS/MP4 提取、列表/订阅/资料解析
│   ├── services/
│   │   ├── downloader.rs       MP4 多连接 Range 下载、断点校验与写入合并
│   │   ├── hls.rs              HLS 并发分片下载、断点续传、坏清单自动切备用线路、单遍无损 FFmpeg 封装与进度采集
│   │   ├── uploader.rs         rclone 批量上传、远端校验、多网盘接力与限额冷却
│   │   ├── playback.rs         站内视频播放票据、MP4 Range 代理与 HLS 清单/分片转发
│   │   ├── avatar_cache.rs     目标头像磁盘缓存与 ETag/304 协商
│   │   ├── captcha.rs          YesCaptcha 接码客户端
│   │   ├── cookie_ops.rs       站点 Cookie 校验与自动登录
│   │   └── notifier.rs         ServerChan 通知推送
│   ├── engine/
│   │   ├── disk_scheduler.rs   磁盘空间分级背压调度（green/yellow/orange/red）与智能上传池
│   │   ├── scheduler.rs        每日定时追更触发器
│   │   └── task_manager/       任务队列、流水线执行器（预解析 → 下载/封装 → 上传）、取消与续传恢复
│   └── api/                    REST 路由（auth/overview/settings/targets/jobs/videos）与 `/api/ws`
└── tests/                      分层集成与契约测试（存储鉴权、API/WS、解析、传输引擎、任务管理、端到端）
```

### 前端（`frontend/`）

基于 **Vue 3 + TypeScript + Vite 6 + Pinia + Tailwind CSS v4 + Reka UI**，视频播放集成 **Artplayer + hls.js**。

```text
frontend/
├── Dockerfile                  Node 22 构建 + Nginx 生产镜像
├── nginx.conf                  SPA 路由、静态资源长缓存、/api/ 与 /api/ws 反向代理
├── src/
│   ├── api/                    HTTP 客户端与 WebSocket 重连/事件分发
│   ├── stores/                 Pinia 全局状态、实时进度缓冲与 sessionStorage 缓存
│   ├── views/                  下载、任务、历史、目标、日志、设置、登录页面
│   ├── components/             JobCard、播放器弹窗、订阅选择器与基础 UI 组件
│   ├── composables/            视图激活、主题、滚动与过渡组合式函数
│   └── utils/                  任务指标聚合、格式化、筛选缓存与版本号工具
└── tests/                      Vitest 单元测试与 Vue SFC 静态编译检查
```

---

## 本地启动

### 1. 配置环境变量

在仓库根目录创建 `.env`（后端启动时会自动读取根目录 `.env`、`backend/.env` 或进程环境变量）：

```bash
cp .env.example .env
# 在 .env 中设置 PHDL_ADMIN_PASSWORD（本地测试也可显式设置 PHDL_ALLOW_INSECURE_DEFAULT_PASSWORD=true）
```

### 2. 启动后端

```bash
cd backend
PHDL_HOST=127.0.0.1 PHDL_PORT=8000 cargo run --bin phdl-server
```

如需指定隔离的本地数据目录，可传入 `PHDL_DATA_DIR=/tmp/phdl-dev-data`。

### 3. 启动前端

```bash
cd frontend
npm ci
npm run dev
```

打开 `http://127.0.0.1:5173`，Vite 开发服务器会自动将 `/api` 和 `/api/ws` 转发到本地 `http://127.0.0.1:8000`。

---

## 测试、检查与构建

### 后端（Rust）

```bash
cd backend
cargo fmt --check
TZ=UTC cargo test --locked
cargo clippy --all-targets -- -D warnings
```

- 默认测试使用临时目录、临时 SQLite 与本地 Mock HTTP/脚本，无需外网。若仓库下已有 `data/phdl.db`，兼容性测试还会只读打开现有库，通过 SQLite Backup API 将已提交的 WAL 记录一起复制到临时快照。若要完全隔离现有数据，可以将 `backend/src`、`backend/tests`、`Cargo.toml` 和 `Cargo.lock` 复制到独立目录运行。
- `tests/live_probe.rs` 中的实时外网探测测试默认标记 `#[ignore]`，仅在需要验证真实站点连通性时手动运行：`cargo test --locked --test live_probe -- --ignored --nocapture`。

### 前端（Vue / TypeScript）

```bash
cd frontend
npm run typecheck
npm test
npm run build
```

构建产物输出到 `frontend/dist/`。

### 本地 Docker Compose 联调构建

```bash
docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build --wait
```

---

## CI 与镜像发布流程

发布冒烟会核对 Compose 传入的会话有效期，并使用 [Playwright 浏览器测试](../.github/scripts/test-browser-smoke.py) 验证登录、会话有效期、任务页、任务列表和 WebSocket 首个快照。可在隔离的本地测试实例上复用。脚本从进程环境读取 `PHDL_ADMIN_PASSWORD`、`PHDL_PORT` 和 `PHDL_SESSION_TTL_HOURS`，访问回环地址。设置 `PHDL_BROWSER_CHANNEL=chrome` 可使用本机 Chrome。

```bash
# 在仓库根目录，用独立虚拟环境准备浏览器测试
python3 -m venv .venv
. .venv/bin/activate
python -m pip install playwright==1.66.0
python -m playwright install chromium
python .github/scripts/test-browser-smoke.py
```

工作流拆分为两个独立文件，日常提交与版本发布解耦：

1. **代码检查（[`.github/workflows/ci.yml`](../.github/workflows/ci.yml)）**：推送 `main` 或提 PR 时触发（纯文档改动通过 `paths-ignore` 自动跳过），仅执行 Rust 检查（`fmt` / `test` / `clippy`）与前端检查（`test` / `typecheck` / `build`），不构建 Docker 镜像。
2. **镜像发布（[`.github/workflows/release.yml`](../.github/workflows/release.yml)）**：仅在推送 `v*` 版本标签（如 `v2.0.1`、或在 GitHub Releases 创建新版本）以及手动触发 `workflow_dispatch` 时运行，依次完成版本校验 → 前后端测试 → 单次构建并推送 `sha-<12位>` 不可变镜像 → 按精确 digest 做 Docker Compose 冒烟验证 → 冒烟通过后由 `promote` 任务按 digest 打标。正式版 `vX.Y.Z` 会同步推进 `vX.Y.Z`、`X.Y`、`X`、`latest`；预发布标签只发布自身版本标签；手动分支默认只发布 `sha-<12位>`，仅在显式 `update_latest=true` 且版本匹配时才推进稳定别名。详见 [`deployment.md`](deployment.md) 的升级与回滚章节。

---

## 本地运行数据

- 默认读写仓库根目录下的 `data/`（含 `phdl.db`、`downloads/`、`temp/`、`logs/`、`target_avatars/`），已列入 `.gitignore`；
- 同一份数据目录只运行一个后端进程；移动或备份前先停止后端服务。
