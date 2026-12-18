# PH-DL

用于 VPS 的多站点视频追更与按需下载面板（支持 PornHub 与 xHamster），使用 Rust (Axum + Tokio)、SQLite 和 Vue 3。

- **自动追更**：按计划检查订阅目标，下载新视频；启用自动上传时，通过 rclone
  上传并核验远端文件，再清理本地，并支持多网盘备用接力与限额冷却自动切换。关闭自动上传的文件不会被追更任务补传。
- **自动过验证码**：自动登录遇到 reCAPTCHA 时，可接入 YesCaptcha 获取 token 后继续登录；
  未启用时可直接粘贴浏览器 Cookie。
- **手动下载**：按用户名、订阅、视频链接或 TXT 创建任务，查看每条视频的进度、速度和状态。
  支持 MP4 断点校验续传与 xHamster HLS 高速异步分片下载（内置无损 MP4 封装）。
- **历史记录**：支持按站点、上传者、状态与时间范围筛选、重新下载以及在线播放（MP4/HLS 均通过 PH-DL 转发，不写入下载目录）。

## 目录

```text
backend/            Rust 后端（API、任务队列、解析、下载、上传与 SQLite 持久化）
frontend/           Vue 3 前端页面、组件与客户端逻辑
docs/               开发和部署指南
data/               本地运行数据（不进入版本库）
docker-compose.yml  Docker Compose 预构建双镜像部署入口（GHCR）
```

## 快速部署（推荐：纯预构建镜像，VPS 零编译）

在 VPS 上只需准备 `docker-compose.yml` 与 `.env`（填写 `PHDL_ADMIN_PASSWORD`，可选通过 `PHDL_VERSION=v2.0.0` 锁定版本）：

```bash
docker compose pull
docker compose up -d --wait
```

> 旧版 Python 后端已归档至 `legacy/python` 分支与 `v1-python` 标签。

## 开始使用

- [本地开发](docs/development.md)：安装依赖、启动服务、运行测试和构建前端。
- [从 GitHub 拉取、Docker Compose 部署和 OpenResty 接入](docs/deployment.md)

生产镜像通过 GitHub Actions 自动构建并推送到 GHCR（`ghcr.io/hxjcc/phdl-backend` 与 `ghcr.io/hxjcc/phdl-frontend`）；后端镜像已内置 FFmpeg 与 rclone，空载内存约 25 MB。
