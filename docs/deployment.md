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

> **先确认数据库 schema。** `v2.1.0` 起 SQLite schema 为 **21**（`targets` 表新增 `known_pages` 列），`v2.0.0` 最高只支持 **20**；旧版打开版本更高的数据库时会拒绝启动，并提示“数据库版本为 …，当前程序最高支持 …，请升级程序或恢复匹配备份”。因此：**同 schema 版本之间可以只切换镜像标签回滚；跨 schema 降级必须先还原升级前对应的旧数据库备份，不能只改 `PHDL_VERSION`。**

| 程序版本 | 数据库 schema |
| --- | --- |
| `v2.0.0` | 20 |
| `v2.1.0` / `v2.1.1` | 21 |

数据库文件位于部署目录的 `data/phdl.db`（容器内为 `/data/phdl.db`，WAL 模式，同目录下还有 `phdl.db-wal` 与 `phdl.db-shm`）。

### 升级前检查与备份

每次升级前（尤其是 `v2.0.0` → `v2.1.x` 这类跨 schema 升级）按以下步骤操作：

1. **记录当前镜像版本与数据库 schema 版本。**

```bash
cd ~/ph-dl
docker compose ps
docker inspect --format '{{.Name}} {{.Config.Image}}' phdl-backend phdl-frontend
grep -E '^PHDL_(VERSION|BACKEND_IMAGE|FRONTEND_IMAGE)=' .env || true

# 数据库 schema 版本；v2.0.0 升级前应为 20，v2.1.x 应为 21
sqlite3 -readonly data/phdl.db 'PRAGMA user_version;'
```

宿主机没有 `sqlite3` 时，可用 Python 只读查询：

```bash
python3 -c "import sqlite3; print(sqlite3.connect('file:data/phdl.db?mode=ro', uri=True).execute('PRAGMA user_version').fetchone()[0])"
```

> 后端容器默认以 root 写入挂载目录；若当前用户对 `data/` 无读写权限，请在 `sqlite3`、`tar` 等命令前加 `sudo`，或切换到可访问 `data/` 的用户执行。不要为此放宽 `.env` 的文件权限。

2. **保存数据库与 `.env`。** 跨 schema 回滚最可靠的来源是停服后的一致性整包备份：

```bash
cd ~/ph-dl
STAMP=$(date +%Y%m%d-%H%M%S)
mkdir -p backups
umask 077
docker compose stop backend
tar -czf "backups/phdl-before-upgrade-${STAMP}.tgz" .env data
```

- `data/` 包含数据库、下载文件、断点临时文件与 `rclone` 配置；若 `RCLONE_CONFIG_PATH` 指向其他目录，请一并加入 `tar`。
- 备份包含账号、Cookie、密钥等敏感信息，请妥善保管。
- 若确实不能停服，可改用 SQLite 在线热备（WAL 下同样能取得一致的单文件数据库快照，但不包含 `downloads/`、`temp/` 文件）：

```bash
cd ~/ph-dl
STAMP=$(date +%Y%m%d-%H%M%S)
mkdir -p backups
umask 077
sqlite3 data/phdl.db ".backup 'backups/phdl-${STAMP}.db'"
cp -p .env "backups/phdl-env-${STAMP}.backup"
```

> 跨 schema 降级只能使用**升级前**产生、且 `PRAGMA user_version` 等于旧版支持上限（`v2.0.0` 为 20）的备份。新版本首次启动后会把数据库迁移到 21，此后用新库产生的备份不能再给只支持 20 的旧版使用。

3. **验证备份可读（沿用上一步同一 shell 会话中的 `STAMP`）。**

```bash
cd ~/ph-dl
tar -tzf "backups/phdl-before-upgrade-${STAMP}.tgz" | grep -E '^(\.env|data/phdl\.db)$'

CHECK_DIR=/tmp/phdl-backup-check
rm -rf "${CHECK_DIR}" && mkdir -p "${CHECK_DIR}"
tar -xzf "backups/phdl-before-upgrade-${STAMP}.tgz" -C "${CHECK_DIR}"
sqlite3 "${CHECK_DIR}/data/phdl.db" 'PRAGMA integrity_check; PRAGMA user_version;'
# 期望：ok 与升级前的 schema 版本（v2.0.0 升级前为 20）
rm -rf "${CHECK_DIR}"
```

使用 `.backup` 单文件时，直接执行 `sqlite3 "backups/phdl-${STAMP}.db" 'PRAGMA integrity_check; PRAGMA user_version;'`，同样应返回 `ok` 和升级前的版本。确认归档中包含 `.env` 与 `data/phdl.db`、校验无误后再开始升级。**不要用新版本程序打开备份副本做“验证”**：程序启动时会把副本迁移到新 schema，使它不再适合回滚。

### 日常升级

```bash
cd ~/ph-dl
docker compose pull
docker compose up -d --wait
```

若 `docker-compose.yml` 本身有新增环境变量或配置调整，先重新拉取最新的 `docker-compose.yml` 再执行上述命令。跨 schema 升级前请先完成上一节的检查、备份与可读性验证。`v2.0.0` 升级到 `v2.1.x` 后，数据库会在新版首次启动时自动迁移到 21，此后 `v2.0.0` 将无法再打开该库。升级完成后确认：

```bash
curl -fsS http://127.0.0.1:8080/api/health                 # version 应为目标版本
sqlite3 -readonly data/phdl.db 'PRAGMA user_version;'     # v2.1.x 应为 21
```

### 锁定版本

`PHDL_VERSION` 同时决定 `backend` 与 `frontend` 两个镜像的标签，切换时两者必须保持配对。生产环境建议在 `.env` 中锁定明确的版本标签，不要长期依赖 `latest`：

```dotenv
PHDL_VERSION=v2.1.1
```

发布工作流（[`.github/workflows/release.yml`](../.github/workflows/release.yml)）只在**正式语义化版本标签**（如 `v2.1.1`，满足 `^v[0-9]+\.[0-9]+\.[0-9]+$` 且前后端清单版本与标签一致）通过测试与冒烟后，才推进 `vX.Y.Z`、`X.Y`、`X` 与 `latest`：

- 预发布标签（如 `v2.1.1-rc.1`）只发布自身标签，不更新 `latest` / `X.Y` / `X`。
- 分支上的手动 `workflow_dispatch` 默认只发布 `sha-<12位>` 不可变标签；只有显式设置 `update_latest=true` 才会推进稳定别名。
- 早于现有稳定版本的回补发布只写精确版本标签，不更新任何稳定别名。

每次发布的工作流 Job Summary 会记录配套的后端/前端镜像 digest，可用于核对或精确定位回滚目标。

### 同 schema 版本回滚（v2.1.1 ↔ v2.1.0，schema 21）

`v2.1.1` 与 `v2.1.0` 的数据库 schema 同为 21，可直接修改 `PHDL_VERSION` 切换配套的前后端镜像，无需恢复数据库：

```bash
cd ~/ph-dl
# 推荐先保存当前状态（至少保存数据库与 .env）
STAMP=$(date +%Y%m%d-%H%M%S)
sqlite3 data/phdl.db ".backup 'backups/phdl-before-rollback-${STAMP}.db'"
cp -p .env "backups/phdl-env-before-rollback-${STAMP}.backup"

# 修改 .env：PHDL_VERSION=v2.1.0
docker compose pull && docker compose up -d --wait
curl -fsS http://127.0.0.1:8080/api/health       # version 应变为 2.1.0
```

- 必须通过同一个 `PHDL_VERSION` 成对切换前后端镜像，不能只回退其中一个。
- 切换后检查：`docker compose ps` 中两个容器均健康、`/api/health` 版本正确、目标与历史记录可正常打开、待上传与断点任务状态正常。
- 同 schema 仍建议保留切换前备份，以便切换后再回到原版本。

### 跨 schema 版本降级（v2.1.x schema 21 → v2.0.0 schema 20）

> **警告：不要直接回退镜像，也严禁手动改小 `PRAGMA user_version`。**
>
> - 直接把 `PHDL_VERSION` 改为 `v2.0.0` 时，旧版会在启动阶段发现数据库 `user_version=21` 高于自己支持的上限 20，拒绝启动并退出，服务无法恢复。
> - **严禁**执行 `PRAGMA user_version = 20`、修改数据库文件头或使用其他方式绕过版本检查。schema 21 新增了 `targets.known_pages` 等结构，手动改小版本号会让版本记录与真实表结构不一致，导致旧版读写异常甚至破坏数据。
> - 受支持的降级路径只有一条：先保存当前 schema 21 状态，再用**升级前对应 schema 20 的备份**恢复数据库。

1. **保存当前状态（schema 21）。** 停掉服务后备份当前 `.env` 与 `data/`，并记录当前版本和 schema 版本：

```bash
cd ~/ph-dl
STAMP=$(date +%Y%m%d-%H%M%S)
umask 077
mkdir -p backups
docker compose stop backend
sqlite3 data/phdl.db 'PRAGMA user_version;'        # 应为 21
tar -czf "backups/phdl-before-downgrade-${STAMP}.tgz" .env data
```

同时记录备份时间点之后发生的业务变化，供恢复后核对：新增的目标、已下载/已上传的视频、排队中的任务，以及 `data/temp` 中未完成的断点。升级前的备份不包含这些变化。

2. **确认要恢复的备份是 schema 20。** 选择升级前（或更早）产生、`PRAGMA user_version` 为 20 且 `integrity_check` 为 `ok` 的备份；验证方法见「升级前检查与备份」。切勿使用升级后产生的 schema 21 备份。

3. **停止服务，恢复旧数据库（沿用第 1 步同一 shell 会话中的 `STAMP`）。** 只恢复数据库与 `.env`，不要用旧归档整体覆盖 `data/downloads`、`data/temp`（其中可能包含备份之后新产生的文件）：

```bash
# 以下步骤遇到错误要停止。保持所有访问该目录的服务离线。
set -eu
umask 077
cd ~/ph-dl
docker compose down
RESTORE_DIR=$(mktemp -d ./backups/restore-XXXXXXXX)
ARCHIVE="backups/phdl-before-upgrade-<升级前备份时间戳>.tgz"
# 一起提取同一次备份中的主库和可选 WAL，不覆盖生产目录或下载文件。
tar -xzf "$ARCHIVE" -C "$RESTORE_DIR" --wildcards '.env' 'data/phdl.db*'
SOURCE="$RESTORE_DIR/data/phdl.db"
# 若使用在线单文件备份，用以下两行替代上面的 tar 和 SOURCE 赋值
# SOURCE="backups/phdl-<升级前备份时间戳>.db"
# cp -p "backups/phdl-env-<升级前备份时间戳>.backup" "$RESTORE_DIR/.env"
test -s "$SOURCE" && test -s "$RESTORE_DIR/.env" || exit 1
SNAPSHOT="$RESTORE_DIR/restore.db"
sqlite3 -bail "$SOURCE" ".backup '$SNAPSHOT'"
test "$(sqlite3 -bail "$SNAPSHOT" 'PRAGMA user_version;')" = 20
test "$(sqlite3 -bail "$SNAPSHOT" 'PRAGMA integrity_check;')" = ok
CHECK='SELECT count(*), max(id) FROM jobs; SELECT count(*) FROM videos; SELECT count(*) FROM targets;'
source_counts=$(sqlite3 -bail "$SOURCE" "$CHECK")
snapshot_counts=$(sqlite3 -bail "$SNAPSHOT" "$CHECK")
test "$source_counts" = "$snapshot_counts"
printf '%s\n' "$snapshot_counts"

# 保留现有库、WAL、共享内存和环境配置，禁止新旧文件混用
mkdir "$RESTORE_DIR/previous"
cp -p .env "$RESTORE_DIR/previous/"
for file in data/phdl.db data/phdl.db-wal data/phdl.db-shm; do
    if test -f "$file"; then mv "$file" "$RESTORE_DIR/previous/"; fi
done
cp -p "$SNAPSHOT" data/phdl.db
cp -p "$RESTORE_DIR/.env" .env
```

- 异常停机时，已提交的记录可能只在 `phdl.db-wal` 中。单独提取主库即使通过完整性检查也可能缺数据。保留原始归档，始终使用同一次备份生成独立快照。若任何步骤失败，保持停服，核对 `RESTORE_DIR` 中的原文件和备份后再继续。
- 确认 `.env` 中 `PHDL_VERSION=v2.0.0`。若升级时同时更新过 `docker-compose.yml`，回滚后请换回与 `v2.0.0` 匹配的 compose 文件；至少确认挂载路径、端口和必填环境变量兼容。

4. **启动 `v2.0.0` 并验证。**

```bash
cd ~/ph-dl
docker compose pull && docker compose up -d --wait
curl -fsS http://127.0.0.1:8080/api/health      # version 应为 2.0.0
sqlite3 -readonly data/phdl.db 'PRAGMA user_version; PRAGMA integrity_check;'   # 20 与 ok
docker compose logs --tail=100 backend          # 不应出现“数据库版本为 21”的拒绝启动日志
```

`/api/health` 返回 `{"status":"ok","version":"2.0.0"}`、数据库 `user_version` 为 20 且容器健康，说明旧版已接管。若仍被拒绝启动，依次检查：是否残留 schema 21 的 `-wal`/`-shm`、恢复的数据库是否确实是 schema 20、`PHDL_VERSION` 是否仍指向 `v2.1.x`。

5. **核对恢复后新增的下载、上传与断点状态。** 恢复旧备份会丢失备份时间点之后的数据库变更，而磁盘文件仍保留在 `data/` 中。以升级前备份文件为时间基准，列出之后变化的文件：

```bash
find data/downloads -type f -newer "backups/phdl-before-upgrade-<升级前备份时间戳>.tgz" -print
find data/temp -type f -newer "backups/phdl-before-upgrade-<升级前备份时间戳>.tgz" -print
```

逐项处理：

- **新增目标 / 订阅**：备份之后添加的目标在旧库中不存在，需要重新添加。
- **备份后已下载或已上传的视频**：旧库没有对应记录，下次追更可能重复下载/上传。对照网盘远端与上述文件列表处理。降级前保存的 schema 21 数据库位于 `$RESTORE_DIR/previous/phdl.db`，可用于只读查询这些记录。
- **下载断点**：`data/temp/` 中备份之后产生的 `.part` / HLS 分片不会被旧库中的任务引用，确认对应任务不再需要后清理，避免占用磁盘。
- **旧库中的待上传记录**：可能已在备份后上传成功但旧库仍显示未上传，恢复上传前先核对网盘，避免重复上传。

### 恢复演练与验证

建议在每次跨 schema 升级前（至少每季度）用一份升级前备份做恢复演练。演练**不要与生产实例同时运行**（`docker-compose.yml` 固定了容器名 `phdl-backend` / `phdl-frontend`，同一宿主机同时只能运行一套）：

```bash
# 在隔离主机（先拷入 docker-compose.yml 与备份归档），或停掉生产后的维护窗口内执行
# 演练 v2.0.0 时使用与该版本匹配的 docker-compose.yml
mkdir -p ~/phdl-restore-drill && cd ~/phdl-restore-drill
cp ~/ph-dl/docker-compose.yml .
tar -xzf ~/ph-dl/backups/phdl-before-upgrade-<升级前备份时间戳>.tgz
# 编辑 .env：PHDL_VERSION=v2.0.0；若端口与生产冲突，调整 PHDL_PORT（例如 18080）
docker compose up -d --wait --wait-timeout 120
curl -fsS http://127.0.0.1:8080/api/health      # version 应为 2.0.0（改过端口则用新端口）
sqlite3 -readonly data/phdl.db 'PRAGMA user_version; PRAGMA integrity_check;'   # 20 与 ok
```

演练通过标准：

- 旧版成功启动，`/api/health` 返回正常；
- 面板可以登录，目标、视频历史与任务记录可读，抽查数量与备份时一致；
- 待上传/断点条目与 `data/downloads`、`data/temp` 的对应关系合理；
- 演练结束后执行 `docker compose down`，并清理临时目录（其中包含账号与数据库等敏感信息）。

### 从 v1 (Python) 升级到 v2 (Rust)

v2 完全兼容 v1 的 `data/` 目录结构与 SQLite schema（自动检查并迁移至最新版本）。只需将部署目录的 `docker-compose.yml` 替换为 v2 版本、确保 `.env` 保留原有 `PHDL_ADMIN_PASSWORD` 与 `RCLONE_CONFIG_PATH`，然后执行 `docker compose pull && docker compose up -d --wait` 即可平滑接管历史记录、订阅目标与断点文件。从 v1 直接升级到 `v2.1.x` 会依次应用迁移并最终到 schema 21，升级前请按「升级前检查与备份」保存备份；日后降级回旧版本时，须按「跨 schema 版本降级」恢复对应备份。

### 备份与运行约束

- **单实例约束**：同一份 `data/` 目录只能运行一个后端实例。服务在恢复任务前绑定端口并锁定 `data/.phdl.lock`。锁随进程退出释放，空文件可以保留。运行时不要删除或替换锁文件。旧版本没有此锁，升级前仍需停止旧进程。
- **备份建议**：做文件级备份前先执行 `docker compose stop backend`，再打包备份 `.env`、`data/` 与外部 `rclone` 配置目录；如需在线热备运行中的数据库，请使用 SQLite 的 `.backup` 命令。升级前备份、schema 版本检查与恢复步骤见上文「升级前检查与备份」与「跨 schema 版本降级」。
