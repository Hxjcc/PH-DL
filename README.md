# PH-DL

面向 VPS 的多站点视频追更与按需下载管理面板（支持 **PornHub** 与 **xHamster**），采用 **Rust (Axum + Tokio)** + **SQLite (WAL)** + **Vue 3** 架构。

## 核心特性

- **多站点解析与订阅追更**：支持 PornHub 与 xHamster 的主页、订阅列表、收藏夹、Shorts、单视频链接及 TXT 批量导入；内置浏览器 TLS 指纹模拟（`wreq`）与自动 PoW 质询求解。
- **自动追更与多网盘接力上传**：按每日计划时间自动扫描启用的监控目标并下载新视频；支持通过 `rclone` 自动上传与远端校验后清理本地文件，支持多网盘备用接力、限额冷却自动切换与 ServerChan 通知。
- **高速稳定传输与封装**：
  - **MP4**：多连接 Range 并发下载、完整性校验与断点续传；
  - **HLS**：异步并发分片下载、分片级断点续传、主线路清单异常时自动切换备用 CDN；
  - **无损 MP4 封装**：单遍 `ffmpeg -c copy` 快速封装，带并发限流保护磁盘 I/O 与实时封装进度/速率展示；
  - **自适应磁盘调度**：根据剩余磁盘空间动态调节下载/上传并发，避免小盘 VPS 爆盘。
- **账号管理与站内播放**：支持粘贴浏览器 Cookie 或配合 YesCaptcha 自动过验证码登录；历史记录支持按站点、作者、状态与时间范围筛选、重新下载以及站内代理在线播放（MP4/HLS 转发不落盘）。
- **轻量低占用、零编译部署**：Rust 后端集成 `mimalloc` 内存优化（空载常驻内存约 25 MB）；GitHub Actions 自动构建 `linux/amd64` 预构建双镜像推送至 GHCR，VPS 无需编译环境即可一键部署与更新。

## 快速部署（推荐：GHCR 预构建镜像）

VPS 上无需克隆源码仓库、无需安装 Rust/Node，仅需 Docker Engine 与 Docker Compose 插件：

```bash
mkdir -p ~/ph-dl && cd ~/ph-dl
curl -fsSLO https://raw.githubusercontent.com/Hxjcc/PH-DL/main/docker-compose.yml
curl -fsSLO https://raw.githubusercontent.com/Hxjcc/PH-DL/main/.env.example
install -m 600 .env.example .env
```

编辑 `.env`，至少填写强密码 `PHDL_ADMIN_PASSWORD`（通过 HTTPS 域名反代访问时建议同时设置 `PHDL_COOKIE_SECURE=true`），然后拉取镜像并启动：

```bash
docker compose pull
docker compose up -d --wait
curl -fsS http://127.0.0.1:8080/api/health
```

日常更新只需在部署目录执行：

```bash
docker compose pull && docker compose up -d --wait
```

> 默认跟踪 `latest` 标签；如需锁定版本可在 `.env` 中设置 `PHDL_VERSION=v2.0.0`（或 `2.0` / `2` / `sha-...`）。
> 后端镜像已内置静态 `ffmpeg`、`ffprobe` 与 `rclone`。

## 项目结构

```text
backend/                  Rust 后端（Axum API、任务队列、站点解析、下载/封装/上传与 SQLite 持久化）
frontend/                 Vue 3 + TypeScript 前端（Vite、Pinia、Tailwind CSS、Nginx 静态镜像）
docs/                     部署运维与本地开发文档
data/                     运行时持久化数据目录（数据库、下载、临时断点、日志，不入库）
docker-compose.yml        生产部署入口（直接拉取 GHCR 预构建双镜像）
docker-compose.build.yml  本地源码构建覆盖配置（开发调试用）
.env.example              环境变量模板
```

## 文档

- [部署与运维指南](docs/deployment.md)：GHCR 零编译部署、环境变量说明、rclone 挂载、OpenResty 反代配置、升级回滚与备份。
- [本地开发与架构说明](docs/development.md)：开发环境准备、后端/前端模块结构、测试与 CI 流程。

> 旧版 Python (FastAPI) v1 后端已归档至 `legacy/python` 分支与 `v1-python` 标签；v2 Rust 后端与 v1 的 `data/` 数据目录和 SQLite 数据库完全兼容，可直接平滑升级。
