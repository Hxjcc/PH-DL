# 部署与运维指南

PH-DL 生产环境采用 **双容器架构**，镜像由 GitHub Actions 自动构建并发布至 GitHub Container Registry（GHCR）：

| 服务 | 容器名 | 镜像 | 说明 |
| --- | --- | --- | --- |
| `backend` | `phdl-backend` | `ghcr.io/hxjcc/phdl-backend` | Rust 后端服务，内置静态 `rclone 1.76.0`、`ffmpeg/ffprobe 9.1`，默认监听容器内 `8000` |
| `frontend` | `phdl-frontend` | `ghcr.io/hxjcc/phdl-frontend` | Nginx + Vue 3 前端，内部反向代理 `/api/` 与 `/api/ws` 到后端，默认映射宿主机 `127.0.0.1:8080` |

> 当前预构建镜像面向 `linux/amd64`。

---

## 方式一：纯预构建镜像部署（推荐，VPS 零编译）

VPS 上无需保留源码仓库，只需准备 Docker Engine 和支持 `--wait` 的 Docker Compose 插件。

### 1. 准备部署目录与配置

```bash
mkdir -p ~/ph-dl && cd ~/ph-dl
curl -fsSLO https://raw.githubusercontent.com/Hxjcc/PH-DL/main/docker-compose.yml
curl -fsSLO https://raw.githubusercontent.com/Hxjcc/PH-DL/main/.env.example
install -m 600 .env.example .env
```

编辑 `.env`，按需修改以下关键项：

- `PHDL_ADMIN_PASSWORD`：**必填**，面板登录强密码（后端会拒绝空密码、`admin` 和 `change-me-strong-password`）。
- `PHDL_COOKIE_SECURE`：通过 HTTPS 反向代理访问时设为 `true`。
- `PHDL_VERSION`：默认 `latest`，也可锁定具体版本（如 `v2.0.0`、`2.0`、`sha-...`）。
- `RCLONE_CONFIG_PATH`：若宿主机已有 `rclone.conf`，改为其所在目录路径；默认挂载 `./data/rclone`。

### 2. 拉取镜像并启动

```bash
docker compose config --quiet
docker compose pull
docker compose up -d --wait
docker compose ps
curl -fsS http://127.0.0.1:8080/api/health
```

健康检查返回 `{"status":"ok","version":"2.0.0"}` 即表示前后端启动正常。

---

## 方式二：从源码本地构建（调试或自定义修改）

如果自行修改了代码，可通过 `docker-compose.build.yml` 覆盖文件在本地构建镜像：

```bash
git clone https://github.com/Hxjcc/PH-DL.git
cd PH-DL
install -m 600 .env.example .env
# 编辑 .env 填入 PHDL_ADMIN_PASSWORD
docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build --wait
```

> Rust 发布构建编译期内存与耗时较高，不建议在低配 VPS 上直接源码编译，推荐通过 GitHub Actions 构建镜像后在 VPS 拉取。

---

## 环境变量说明

完整模板见根目录 [`.env.example`](../.env.example)：

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `PHDL_VERSION` | `latest` | GHCR 镜像标签（支持 `latest`、`v2.0.0`、`2.0`、`2`、`sha-<12位>`） |
| `PHDL_BACKEND_IMAGE` | `ghcr.io/hxjcc/phdl-backend` | 后端镜像仓库地址（自托管镜像时可覆盖） |
| `PHDL_FRONTEND_IMAGE` | `ghcr.io/hxjcc/phdl-frontend` | 前端镜像仓库地址 |
| `PHDL_ADMIN_PASSWORD` | 无（必填） | Web 面板管理员密码 |
| `PHDL_ALLOW_INSECURE_DEFAULT_PASSWORD` | `false` | 仅限受控本地测试放行默认密码，生产环境勿开启 |
| `PHDL_SECRET_KEY` | 留空自动生成 | Cookie 签名密钥（建议 ≥ 32 字符；留空时自动生成并持久化到 `data/.secret_key`） |
| `PHDL_SESSION_TTL_HOURS` | `168` | 登录会话有效期（小时，默认 7 天） |
| `PHDL_BIND_IP` | `127.0.0.1` | 宿主机监听地址（配合本机反代保持 `127.0.0.1`；直连局域网/VPN 可改 `0.0.0.0`） |
| `PHDL_PORT` | `8080` | 宿主机映射端口 |
| `PHDL_COOKIE_SECURE` | `false` | HTTPS 访问时建议设为 `true`，启用 `Secure` Cookie |
| `PHDL_ALLOWED_ORIGINS` | 空 | 跨域或独立域名反代时的允许 Origin 列表（逗号分隔） |
| `PHDL_TRUSTED_PROXIES` | 空 | 信任的反向代理网段（逗号分隔 CIDR；留空仅信任回环与 Docker 内网网段；无前置反代且存在 Docker NAT 时可设 `none`） |
| `RCLONE_CONFIG_PATH` | `./data/rclone` | 宿主机 `rclone` 配置目录，挂载至容器 `/root/.config/rclone` |
| `PHDL_RCLONE_BIN` | `rclone` | 容器内 `rclone` 可执行文件路径 |
| `PHDL_UPLOAD_BUFFER_BUDGET_MB` | 空（自动） | `rclone` 上传共享缓冲预算（MiB），留空或 `auto` 时按可用内存自动适配 |
| `TZ` | `Asia/Shanghai` | 容器时区，直接影响每日定时追更触发时间 |

> `PHDL_ENABLE_DOCS` 仅为兼容 v1 `.env` 的保留项，v2 Rust 后端不提供 FastAPI `/docs`。

---

## 数据目录与 rclone 挂载

Compose 默认将部署目录下的 `./data` 挂载到后端容器 `/data`：

```text
data/
├── phdl.db              SQLite 数据库（WAL 模式，启动自动迁移 schema）
├── .secret_key          自动生成的会话签名密钥（未通过环境变量指定时）
├── downloads/           已完成下载（等待上传或本地保留）的视频文件
├── temp/                MP4 Range 断点文件与 HLS 分片临时目录
├── logs/                滚动应用日志
├── target_avatars/      目标头像本地缓存
└── rclone/              默认 rclone.conf 挂载目录（容器可回写刷新后的 token）
```

---

## 接入 OpenResty / Nginx 反向代理

在 OpenResty/Nginx 的 `http` 块中定义 WebSocket 连接头升级映射（参考 [Nginx WebSocket 代理文档](https://nginx.org/en/docs/http/websocket.html)）：

```nginx
map $http_upgrade $phdl_connection_upgrade {
    default upgrade;
    '' close;
}
```

在站点 HTTPS `server` 块中配置 `location /`（若调整了 `PHDL_PORT`，同步修改上游端口）：

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Forwarded-Host $http_host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $remote_addr;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $phdl_connection_upgrade;
    proxy_read_timeout 3600s;
    proxy_buffering off;
    client_max_body_size 20m;
}
```

- 上述 `127.0.0.1:8080` 适用于 OpenResty 运行在宿主机或使用 Docker `host` 网络的情况。
- 如果 OpenResty 运行在独立 Docker 容器的 bridge 网络中，请将其加入 PH-DL 所在网络并将 `proxy_pass` 指向 `http://phdl-frontend:80`（可通过 `docker inspect --format '{{range $name, $network := .NetworkSettings.Networks}}{{println $name}}{{end}}' phdl-frontend` 查看网络名）。重建前端容器后如使用静态解析需重载 OpenResty。

重载配置后通过域名验证：

```bash
curl -fsS https://phdl.example.com/api/health
```

---

## 升级、回滚与备份

### 日常升级

```bash
cd ~/ph-dl
docker compose pull
docker compose up -d --wait
```

若 `docker-compose.yml` 本身有新增环境变量或配置调整，先重新拉取最新的 `docker-compose.yml` 再执行上述命令。

### 锁定或回滚版本

在 `.env` 中将 `PHDL_VERSION` 修改为目标标签（例如 `v2.0.0` 或某个 `sha-xxxxxxxxxxxx`），再执行：

```bash
docker compose pull && docker compose up -d --wait
```

### 从 v1 (Python) 升级到 v2 (Rust)

v2 完全兼容 v1 的 `data/` 目录结构与 SQLite schema（自动检查并迁移至最新版本）。只需将部署目录的 `docker-compose.yml` 替换为 v2 版本、确保 `.env` 保留原有 `PHDL_ADMIN_PASSWORD` 与 `RCLONE_CONFIG_PATH`，然后执行 `docker compose pull && docker compose up -d --wait` 即可平滑接管历史记录、订阅目标与断点文件。

### 备份与运行约束

- **单实例约束**：同一份 `data/` 目录只能运行一个后端实例（定时调度与任务队列由单进程管理）。
- **备份建议**：做文件级备份前先执行 `docker compose stop backend`，再打包备份 `.env`、`data/` 与外部 `rclone` 配置目录；如需在线热备运行中的数据库，请使用 SQLite 的 `.backup` 命令。
