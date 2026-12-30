[![StrmCache — 网盘挂载缓存网关](docs/strmcache-banner.svg)](docs/strmcache-banner.svg)

[![StrmCache](https://img.shields.io/badge/StrmCache-v1.1.0-6366f1?style=for-the-badge)](https://github.com/Weang/StrmCache)
[![Python](https://img.shields.io/badge/Python-3.13%20%7C%20stdlib-3776ab?style=for-the-badge)](https://www.python.org/)
[![Deploy](https://img.shields.io/badge/Docker%20%7C%20NAS-ready-0ea5e9?style=for-the-badge)](https://github.com/Weang/StrmCache)
[![Release](https://img.shields.io/github/v/release/Weang/StrmCache?style=for-the-badge&color=22c55e)](https://github.com/Weang/StrmCache/releases)
[![Stars](https://img.shields.io/github/stars/Weang/StrmCache?style=for-the-badge&color=f59e0b)](https://github.com/Weang/StrmCache/stargazers)

# StrmCache

**网盘挂载缓存网关** —— 转发 LitePan / OpenList 的 STRM 播放地址，代理 Emby / Jellyfin / 飞牛影视媒体库，边播边缓存、下一集自动预取。

> **安全提示**：管理界面（默认 `5210`）为明文 HTTP 且**无登录认证**，「测试目标」会向所填地址发起请求，路由/反代监听 `0.0.0.0`。仅供局域网 / Tailscale 等可信网络内使用，**请勿将 5210 / 5302 / 5303 直接暴露到公网或配置端口转发**。

[快速开始](#快速开始) · [使用教程](#使用教程) · [缓存机制](#缓存机制) · [配置参考](#配置参考)

---

## 链路一览

```mermaid
flowchart LR
    A["网易爆米花 / Emby App<br/>Infuse / 飞牛 App"] --> B["StrmCache 媒体库反代<br/>:5303"]
    B --> C["LitePan 媒体库<br/>:8005"]
    B --> D["StrmCache 缓存引擎"]
    A -. "直接打开 STRM" .-> F["StrmCache 路由转发<br/>:5302"]
    F --> G["LitePan 播放网关<br/>:5211"]
    G --> H["网盘"]
    F --> D
    D --> E["本地缓存目录"]
```

- **STRM 直链**：`.strm` → StrmCache `5302` → LitePan `5211` → 网盘。
- **海报墙入口**：播放器连 StrmCache 媒体库反代 `5303` → LitePan 媒体库 `8005`；播放流被解析回底层 STRM 地址，与直链共用同一份缓存。

## 核心能力

| 模块 | 说明 |
|---|---|
| **STRM 路由转发** | 监听端口整站转发到目标，支持 HTTP 流式、Range、重定向、POST、WebSocket。 |
| **媒体库反向代理** | 反代 Emby / Jellyfin / 飞牛影视，播放流解析回底层 STRM 复用缓存与预取；非 STRM 本地文件直接透传。 |
| **索引优先两阶段缓存** | 先识别容器并只下载索引分块（MP4 `moov`、MKV `Cues`/`SeekHead`、FLV、AVI、TS），再下载音视频帧数据；截断时保留索引，起播直接命中本地。 |
| **播放缓存** | 命中播放路径的请求自动把整集拉到 100%，停止播放后保留；4MB 分块写入，已完成分块读本地，缺失分块边下边播。 |
| **下一集预取** | 拉取到触发进度按季/集号定位下一集预取，取到预取时长阈值后停止并保留。 |
| **手动预缓存** | 按文件夹（含子目录）或多选文件添加，全部 / 百分比 / 分钟三种目标；按添加批次分组，可整组暂停 / 继续 / 取消 / 重试，完成后自动移出。 |
| **按已缓存大小占用** | 不预分配整集大小，尾部索引分块暂存在 `data/meta`，部分缓存时磁盘占用≈已缓存大小，整集完成后自动合并。 |
| **缓存锁与 LRU** | 超上限按最早访问顺序淘汰，加锁的文件夹/文件永不淘汰；文件夹视图可按目录浏览、加锁。 |

## 快速开始

```yaml
services:
  strmcache:
    image: ghcr.io/weang/strmcache:latest   # 固定版本可改为 ghcr.io/weang/strmcache:1.1.0
    container_name: strmcache
    restart: unless-stopped
    init: true
    ports:
      - "5210:5210"   # 管理界面
      - "5302:5302"   # STRM 路由转发
      - "5303:5303"   # 媒体库反向代理
    environment:
      TZ: Asia/Shanghai
      CONFIG_PATH: /app/config/config.json
      DATA_DIR: /app/data
      WEB_DIR: /app/web
      ADMIN_PORT: "5210"
      STRM_ROOT: /strm
      ALLOWED_CACHE_ROOTS: "${CACHE_ROOT:-/data/cache}:${EXTRA_CACHE_ROOTS:-/data/cache}"
    volumes:
      - ./config:/app/config
      - ./data:/app/data
      - ${STRM_DIR:-./strm}:/strm:ro
      - ${CACHE_ROOT:-/data/cache}:${CACHE_ROOT:-/data/cache}
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"
```

创建 `.env`（可复制 `.env.example`）：

```bash
STRM_DIR=./strm                          # 宿主机 STRM 目录，只读挂载到 /strm
CACHE_ROOT=/data/cache                   # 缓存根目录，必须为绝对路径，容器内同路径挂载
```

`docker compose up -d` 后打开 `http://<宿主机IP>:5210`；升级用 `docker compose pull && docker compose up -d`。新增监听端口的路由/反代需在 `ports` 补充映射并重建容器；缓存只能建在 `CACHE_ROOT` 子目录下。

**飞牛 NAS 多盘**：如需把 `/vol2` 也作为缓存盘，叠加 `docker-compose.fnos.yml` 启动（会额外挂载 `/vol2` 并加入允许的缓存根目录）：

```bash
docker compose -f docker-compose.yml -f docker-compose.fnos.yml up -d
```

本地改代码后构建镜像时，叠加开发覆盖文件 `docker-compose.dev.yml`（覆盖为 `build: .`、`image: strmcache:dev`、`container_name: StrmCache-dev`）：

```bash
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --build
```

本机运行：`python3 app.py`（仅标准库，默认 `http://127.0.0.1:5210`）。

### 桌面版（macOS / Windows）

从 [Releases](https://github.com/Weang/StrmCache/releases) 下载安装包：

| 平台 | 安装包 | 说明 |
|---|---|---|
| macOS（Apple Silicon） | `StrmCache-1.1.0-macOS-arm64.dmg` | 打开后把 StrmCache 拖入「应用程序」 |
| Windows（x64） | `StrmCache-Setup-1.1.0-win-x64.exe` | 双击安装，无需管理员权限 |

- 启动后常驻系统托盘 / 菜单栏并自动用默认浏览器打开 `http://127.0.0.1:5210`；托盘菜单可「打开管理界面」「打开数据目录」「退出 StrmCache」。
- 配置与数据目录：macOS `~/Library/Application Support/StrmCache`，Windows `%APPDATA%\StrmCache`；默认缓存目录为 `~/Movies/StrmCache` / `~/Videos/StrmCache`，默认 STRM 目录 `~/Strm`，均可在页面中修改。
- 安装包未做代码签名：macOS 首次打开请右键「打开」，Windows 若出现 SmartScreen 提示请点「更多信息 → 仍要运行」。

## 使用教程

以 **飞牛 + LitePan + 网易爆米花** 为例（IP `192.168.1.1` 按实际替换）。

1. **部署**：按上方启动 StrmCache，`STRM_DIR` 指向 LitePan 生成 STRM 的宿主机目录，`CACHE_ROOT` 指向缓存盘。
2. **改 STRM 地址**：飞牛 LitePan 后台把播放地址前缀设为 `http://192.168.1.1:5302`，重新生成 STRM。内容形如 `http://192.168.1.1:5302/api/strm/play/1/.../xxx.mkv`，仍写 `:5211` 的不会经过缓存。
3. **路由转发**：新增 `LitePan`，监听 `5302`，目标 `http://192.168.1.1:5211`，启用并「测试」通过。
4. **缓存与预取**：STRM 目录 `/strm`（保存后点「重建 STRM 索引」确认条数 > 0），缓存目录 `<CACHE_ROOT>/StrmCache`（例如 `/data/cache/StrmCache`），刷新间隔 `5` 分钟，触发进度 `80%`，预取时长 `10` 分钟，并行数量 `2`，缓存上限按磁盘容量设置，保存即热生效。
5. **媒体库反代**：新增 `飞牛影视`，监听 `5303`，媒体库地址 `http://192.168.1.1:8005`，启用并「测试」通过。容器内不要填 `127.0.0.1`。

   > **提示**：如果只用飞牛播放器（飞牛 App）观看，可以跳过这一步的媒体库反代设置；只有网易爆米花、Infuse 等第三方播放器需要连接媒体库海报墙时才需要配置。
6. **爆米花连接**：资源库 → 添加文件源 → 媒体服务器，协议选第 5 步同款，地址 `192.168.1.1`，端口 `5303`，账号密码沿用 LitePan。已有媒体库的直接把端口从 `8005` 改为 `5303`，**不要填 `8005` 或 `5211`**。
7. **验证**：播放一集，首页「正在拉取的任务」出现该文件且速度在涨即生效；拉取到 80% 后下一集自动预取；首页可查看「已缓存文件」「文件夹视图」和添加「手动预缓存」。

**常见问题**

| 现象 | 排查 |
|---|---|
| 播放正常但没有缓存任务 | 爆米花仍连着 `8005`/`5211`，或 STRM 地址仍是旧前缀 |
| 「测试」失败 | 地址填错；容器内用了 `127.0.0.1`；目标服务未启用 |
| 新监听端口外部连不上 | `docker-compose.yml` 的 `ports` 未发布该端口 |
| 按分钟缓存无法获取时长 | 点击失败项「重试」；MKV 时长缺失已支持尾部估算 |
| 改动配置未生效 | 新增端口或挂载路径需重建容器 |

## 缓存机制

- **索引优先**：识别 MP4 / MKV / FLV / AVI / TS 并解析索引精确区间（失败则头部 1 块 + 末尾 3 块兜底），索引分块就绪后再下载帧数据；索引定位随元数据持久化，续传复用。
- **播放拉取**：播放命中后延迟 2 秒开始整集拉取；停止播放约 12 秒后转为普通缓存保留。
- **下一集预取**：拉取到触发进度后 4 路并发分块预取下一集，到时长阈值即停并保留。
- **手动预缓存**：分组与进度持久化在 `data/manual_jobs.json`，重启自动续传；播放到未缓存完的文件时显示「播放中暂停」，播放结束后达标则完成，否则自动继续；自动预取遇到同一文件会接管并移出对应手动任务。
- **空间管理**：缓存文件按 STRM 相对路径保存为真实视频名，元数据在 `data/meta/<key>.json`；超 `max_size_gb` 按 LRU 淘汰，加锁项跳过；不按时间清理，切换缓存目录不搬移旧文件。

## 配置参考

```json
{
  "cache": {
    "enabled": true,
    "prefetch_next": true,
    "play_prefix": "/api/strm/play/",
    "dir": "/data/cache/StrmCache",
    "strm_root": "/strm",
    "strm_refresh_minutes": 5,
    "trigger_percent": 80,
    "prefetch_minutes": 3,
    "parallel_caches": 2,
    "max_size_gb": 30
  },
  "routes": [
    { "name": "LitePan", "listen": 5302, "target": "http://192.168.1.1:5211", "enabled": true }
  ],
  "proxies": [
    { "name": "飞牛影视", "listen": 5303, "target": "http://192.168.1.1:8005", "enabled": true }
  ]
}
```

- `strm_refresh_minutes` 为 `0` 时关闭定时刷新，仅在启动与手动重建时刷新；配置保存即热生效。
- 管理界面采用明文 HTTP 且无登录认证，仅限局域网 / Tailscale 等可信网络使用，请勿暴露到公网。

---

Built for self-hosted media hoarders · 内网单用户自用工具
