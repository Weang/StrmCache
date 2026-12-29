[![StrmCache — 网盘挂载缓存网关](docs/strmcache-banner.svg)](docs/strmcache-banner.svg)

[![StrmCache](https://img.shields.io/badge/StrmCache-v1.0.0-6366f1?style=for-the-badge)](https://github.com/Weang/StrmCache)
[![Python](https://img.shields.io/badge/Python-3.13%20%7C%20stdlib-3776ab?style=for-the-badge)](https://www.python.org/)
[![Deploy](https://img.shields.io/badge/Docker%20%7C%20NAS-ready-0ea5e9?style=for-the-badge)](https://github.com/Weang/StrmCache)
[![Stars](https://img.shields.io/github/stars/Weang/StrmCache?style=for-the-badge&color=f59e0b)](https://github.com/Weang/StrmCache/stargazers)

# StrmCache

**网盘挂载缓存网关** —— 转发 LitePan / OpenList 的 STRM 播放地址，代理 Emby / Jellyfin / 飞牛影视媒体库，边播边缓存、下一集自动预取。

[快速开始](#快速开始) · [使用教程](#使用教程) · [缓存机制](#缓存机制) · [配置参考](#配置参考)

---

## 链路一览

```mermaid
flowchart LR
    A["网易爆米花 / Emby App<br/>Infuse / 飞牛 App"] --> B["StrmCache 媒体库反代<br/>:5303"]
    B --> C["LitePan 媒体库<br/>:8005"]
    B --> D["StrmCache 缓存引擎"]
    D --> E["本地缓存目录"]
    A -. "直接打开 STRM" .-> F["StrmCache 路由转发<br/>:5302"]
    F --> G["LitePan 播放网关<br/>:5211"]
    G --> H["网盘"]
    F --> D
```

- **STRM 直链**：播放器打开 `.strm` → StrmCache `5302` → LitePan `5211` → 网盘；播放路径命中后进入缓存与预取。
- **海报墙入口**：播放器连 StrmCache 的媒体库反代 `5303` → LitePan 媒体库 `8005`；播放流被 StrmCache 解析回底层 STRM 播放地址，与直链共用同一份缓存。

## 核心能力

| 模块 | 说明 |
|---|---|
| **STRM 路由转发** | 每条路由配置监听端口与目标地址，整站转发；支持 HTTP 流式转发、Range、重定向、POST 请求体、WebSocket 隧道。用于转发 LitePan、OpenList 等 STRM 指向的服务。 |
| **媒体库反向代理** | 面向 Emby / Jellyfin / 飞牛影视，填写监听端口与媒体库地址即可反代；播放流按条目解析回底层 STRM，复用路由转发的缓存与下一集预取；不在 STRM 索引中的本地文件直接透传；同时拦截客户端播放进度上报以校正预取时机。 |
| **索引优先两阶段缓存** | 先识别容器并只下载索引/头信息所在分块（MP4 `moov`、MKV `Cues`/`SeekHead`、FLV `onMetaData`、AVI `idx1`、TS 起始 PAT/PMT），索引就绪后再下载音视频帧数据；按目标截断时始终保留索引，起播直接命中本地。 |
| **播放缓存** | 命中播放路径前缀的请求自动把整集拉到 100%，停止播放后保留不主动删除；4MB 分块写入，已完成分块本地读、缺失分块回源边下边播。 |
| **下一集预取** | 播放拉取到触发进度（默认 80%）按 STRM 季/集号找下一集预取，取到预取时长阈值后停止并保留缓存；跨季、同目录混用命名前缀均可识别。 |
| **手动预缓存** | 按文件夹或单个 STRM 添加，全部 / 百分比 / 分钟三种目标；按「添加任务」分组显示总进度与速度，整组暂停 / 继续 / 取消 / 重试失败项，完成后自动移出。 |
| **按已缓存大小占用** | 缓存文件不预分配整集大小；尾部分块索引暂存在应用数据目录，部分缓存时主文件逻辑大小与磁盘占用都≈已缓存大小，整集完成后自动合并为完整视频。 |
| **缓存锁与 LRU** | 超过缓存上限只按最早访问顺序淘汰，被加锁的文件夹/文件永不参与淘汰；支持文件夹视图浏览与一键清空。 |
| **管理界面** | 单进程、仅 Python 标准库，自带 4 个页面（首页 / 路由转发 / 媒体库反代 / 缓存与预取），配置热更新，所有弹窗支持 Esc 关闭。 |

## 快速开始

### Docker Compose 部署 · 镜像标签：`latest`

```yaml
services:
  strmcache:
    build: .
    image: ${IMAGE_NAME:-strmcache:latest}
    container_name: ${CONTAINER_NAME:-StrmCache}
    restart: unless-stopped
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
      ALLOWED_CACHE_ROOTS: "${CACHE_ROOT:-/vol00/CACHE_DISK}:/vol2"
    volumes:
      - ./config:/app/config
      - ./data:/app/data
      - ${STRM_DIR:-/vol1/1000/Strm}:/strm:ro
      - ${CACHE_ROOT:-/vol00/CACHE_DISK}:${CACHE_ROOT:-/vol00/CACHE_DISK}
      - /vol2:/vol2
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"
```

创建 `.env`（可复制 `.env.example`）：

```bash
CONTAINER_NAME=StrmCache
IMAGE_NAME=strmcache:latest
STRM_DIR=/vol1/1000/Strm                 # 宿主机 STRM 目录，只读挂载到容器 /strm
CACHE_ROOT=/vol00/CACHE_DISK          # 缓存根目录，容器内以同一路径读写挂载
```

保存后执行 `docker compose up -d --build`，打开 `http://<宿主机IP>:5210`。

- 代码已打进镜像，只挂载 `config`、`data`、STRM 目录与缓存目录；更新代码后重建即可。
- 新增其他监听端口的路由/反代时，需在 `ports` 补充端口映射并重建容器。
- `.env` 默认按飞牛 fnOS 路径填写（`/vol1/1000/Strm`、外接盘 `/vol00/CACHE_DISK`），其他环境改成实际路径；缓存只能建在 `CACHE_ROOT` 的子目录下。

**首次配置要点**：按顺序配置「路由转发 → 媒体库反代 → 缓存与预取」，完整步骤见下方[使用教程](#使用教程)。

**本机直接运行**

```bash
python3 app.py
# 管理界面：http://127.0.0.1:5210
```

| 环境变量 | 本机默认 | 容器内 | 说明 |
|---|---|---|---|
| `CONFIG_PATH` | `<程序目录>/config/config.json` | `/app/config/config.json` | 配置文件路径 |
| `DATA_DIR` | `<程序目录>/data` | `/app/data` | 缓存元数据、手动任务、暂存索引目录 |
| `WEB_DIR` | `<程序目录>/web` | `/app/web` | 管理界面目录 |
| `ADMIN_PORT` | `5210` | `5210` | 管理界面 / API 端口 |
| `ALLOWED_CACHE_ROOTS` | `<程序目录>/cache` | `${CACHE_ROOT}:/vol2` | 允许写缓存的根目录，多个用 `:` 分隔 |
| `STRM_ROOT` | `/strm` | `/strm` | 首次生成配置时 `strm_root` 的默认值 |

**同步到飞牛 NAS（开发实例）**

```bash
NAS_HOST=<NAS_IP> ./scripts/deploy-nas.sh
```

脚本通过 SSH 将代码同步到 NAS 的 `/path/to/strmcache` 并重建 `StrmCache-dev` 容器（镜像 `strmcache:dev`，端口 `5210` / `5302` / `5303`）；`config/`、`data/`、`cache/`、`.env` 保留 NAS 现有内容不同步。可用 `NAS_HOST`、`NAS_USER`、`NAS_DIR`、`CONTAINER_NAME` 覆盖。

## 使用教程

以 **LitePan + 网易爆米花** 为例（示例 IP 为 `192.168.1.1`，按实际替换）。完成后：海报墙和直链播放都经过 StrmCache，播放时自动缓存，接近播完自动预取下一集。

### 0. 端口规划

| 组件 | 端口 | 作用 |
|---|---|---|
| StrmCache 管理界面 | `5210` | 后台配置与缓存状态 |
| StrmCache 路由转发 | `5302` | 承接 STRM 播放地址，转发到 LitePan 播放网关 |
| StrmCache 媒体库反代 | `5303` | 给网易爆米花连的媒体库地址 |
| LitePan 播放网关 | `5211` | LitePan 默认服务端口 |
| LitePan 媒体库反代 | `8005` | LitePan 对外提供的媒体库协议端点 |

### 1. 部署 StrmCache

按[快速开始](#快速开始)启动容器。`.env` 中 `STRM_DIR` 填 LitePan 生成 STRM 的**同一个宿主机目录**（只读挂载到容器 `/strm`），`CACHE_ROOT` 填缓存盘路径。

### 2. 让 LitePan 的 STRM 指向 StrmCache

打开 LitePan 后台，在 STRM / 播放地址相关设置里把播放地址前缀设为：

```
http://192.168.1.1:5302
```

重新生成或同步 STRM，使文件内容类似：

```
http://192.168.1.1:5302/api/strm/play/1/xxxx.../示例剧集 - S01E10.mkv
```

只需改前缀，后面的播放路径保持 LitePan 原样。若 STRM 仍写着 `:5211`，播放会直连 LitePan，不会经过缓存。

### 3. 配置路由转发与媒体库反代

进入 StrmCache「路由转发」页，添加一条路由并保存：

| 字段 | 填写 |
|---|---|
| 名称 | `LitePan` |
| 监听端口 | `5302` |
| 目标地址 | `http://192.168.1.1:5211` |
| 启用 | 开启 |

进入「媒体库反代」页，添加一条反代并保存：

| 字段 | 填写 |
|---|---|
| 名称 | `LitePan` |
| 监听端口 | `5303` |
| 媒体库地址 | `http://192.168.1.1:8005`（LitePan 媒体库反代端口，以 LitePan 后台为准） |
| 类型 | 与 LitePan 启用的协议一致：飞牛影视选「飞牛影视」，Emby 选「Emby」，Jellyfin 选「Jellyfin」 |
| 启用 | 开启 |

保存后点每行右侧「测试」：路由应提示「目标可达」，反代应提示「媒体库可达」。容器内不要填 `127.0.0.1`（那会指向容器自己），请填 NAS 局域网 IP。

### 4. 配置缓存与预取

进入「缓存与预取」页，按需调整后点击「保存并应用」：

| 配置项 | 推荐值 | 说明 |
|---|---|---|
| STRM 索引目录 | `/strm` | 与实际挂载一致；保存后点「重建 STRM 索引」确认条数 > 0 |
| 缓存目录 | `/vol00/CACHE_DISK/StrmCache` | 必须在允许目录下，磁盘空间足够 |
| 播放路径前缀 | `/api/strm/play/` | 默认即匹配 LitePan 播放地址，一般不用改 |
| STRM 索引定时刷新间隔 | `5` 分钟 | `0` 表示关闭定时刷新，仅在启动与手动重建时刷新 |
| 预取开关 | 开启 | 关闭后不自动预取下一集 |
| 触发进度 | `80` % | 当前集拉取到该进度即预取下一集 |
| 预取时长阈值 | `10` 分钟 | 下一集取到该时长后停止并保留；`0` 为拉满整集 |
| 手动预缓存并行数量 | `2` | 同时缓存的手动任务文件数（1~16） |
| 缓存上限 | 按磁盘容量，如 `512` GB | 超出后按最早访问顺序淘汰，已加锁文件除外 |

保存后缓存参数立即热生效，无需重启容器。

### 5. 网易爆米花连接 StrmCache

打开网易爆米花 →「资源库」→ 添加文件源 → 媒体服务器 → 选择与第 3 步一致的协议（「飞牛影视」或「Emby」），填写：

| 字段 | 填写 |
|---|---|
| 名称 | 任意，如 `StrmCache` |
| 协议 | `HTTP` |
| 地址 | `192.168.1.1`（StrmCache 所在 NAS 的局域网 IP） |
| 端口 | `5303` |
| 用户名 / 密码 | 媒体库 / LitePan 账号密码 |

确认添加并等待海报墙同步完成。已有 LitePan 媒体库的，直接把服务器端口从 `8005` 改成 `5303`，账号密码不用变。**不要填 `8005` 或 `5211`**，否则流量绕过 StrmCache，不会产生缓存和预取。

### 6. 确认缓存生效与日常使用

1. **验证链路**：打开一集播放，回到 StrmCache 首页「正在拉取的任务」，出现该文件且已缓存大小、下载速度在增长，说明已经走通。
2. **下一集预取**：当前集拉取到触发进度（默认 80%）后，下一集会出现「正在拉取的任务」并自动缓存；切到下一集时已完成分块直接读本地，未完成分块边下边播。
3. **查看与管理缓存**：首页「已缓存文件」显示每个文件的已缓存大小、百分比、视频总大小与缓存锁；「文件夹视图」可按目录逐层查看并给文件夹/文件加锁；「清空缓存」会删除缓存文件但保留配置与任务记录。
4. **手动预缓存**：首页切到「手动预缓存」→ 添加任务 → 选择 STRM 目录中的文件夹或单个 `.strm`，选择「全部缓存 / 缓存百分比 / 缓存几分钟」。任务按添加批次分组，点击行查看组内每个文件的进度与速度，支持整组暂停 / 继续 / 取消 / 移除和失败项重试；播放到未缓存完的手动任务会标记「播放中暂停」，播放结束后自动继续或收尾。
5. **其它设备/播放器**：手机、电视、PC 上的网易爆米花登录同一账号即可；Infuse、Emby App、飞牛 App 同样把媒体库服务器地址改为 `http://192.168.1.1:5303`。

### 常见问题

| 现象 | 排查 |
|---|---|
| 播放正常但首页没有任务 | 爆米花仍连着 `8005` / `5211`；改为 `5303`。或 STRM 内地址还是旧的 `5211`，回到第 2 步重新生成 |
| 媒体库反代「测试」失败 | 媒体库地址是否填错；容器内不能用 `127.0.0.1`，改 NAS 局域网 IP；确认 LitePan 媒体库反代已启用且端口可达 |
| 添加的监听端口外部连不上 | Docker 桥接网络下需在 `docker-compose.yml` 的 `ports` 中发布该端口并重建容器 |
| 按分钟缓存提示「无法获取视频时长」 | 已兼容 MKV `Duration` 缺失/为 0 的情况（扫描尾部 Cluster 时间戳估算）；确认源文件完整后点击失败项「重试」 |
| 缓存文件占用和已缓存大小不一致 | 主缓存文件只保留连续前缀，尾部索引分块暂存在 `data/meta/<key>.idx`，不占共享盘逻辑大小；整集缓存完成后自动合并 |
| 改了配置未生效 | 配置保存后热生效；涉及新增监听端口或挂载路径的修改需重建容器 |

## 缓存机制

- **索引优先两阶段**：所有缓存任务（播放拉取、下一集预取、手动预缓存）先按扩展名 / `Content-Type` / 文件头魔数识别容器，并用少量 Range 解析索引精确区间：MP4/MOV 为 `ftyp + moov`（头或尾），MKV/WebM 为 EBML 头 + `SeekHead/Info/Tracks` 与 `Cues`，FLV 为 `onMetaData`，AVI 为 `hdrl + idx1`，TS 为起始 PAT/PMT；无法识别时按「头部 1 块 + 末尾 3 块」（每块 4MB）兜底。**索引所在分块全部就绪后才开始下载帧数据分块**；按百分比/分钟截断时始终保留索引分块；索引定位结果随元数据持久化，续传复用。
- **播放拉取**：播放路径命中后后台延迟 2 秒开始整集拉取，避免抢占播放器首请求带宽；播放请求命中正在下载的同一分块会等待写入本地而非重复回源；停止播放约 12 秒后转为普通缓存保留，不自动删除。
- **下一集预取**：播放拉取到触发进度即按 STRM 季/集号定位下一集（支持跨季与同目录混用前缀），4 路 Range 并发按 4MB 分块预取；取到预取时长阈值后移出「正在拉取的任务」并保留缓存；开始播放该文件时自动转为播放拉取并拉满整集。
- **手动预缓存**：支持文件夹或单文件，按全部 / 百分比 / 分钟设置目标；分钟目标按时长换算字节数（MKV `Duration` 缺失时自动估算尾部时长）。任务组与已缓存进度持久化在 `data/manual_jobs.json`，重启后自动续传；开始播放未缓存完的文件时任务保留并显示「播放中暂停」，播放结束后达到目标则完成，否则自动继续；自动预取遇到同一文件时会接管并移出对应手动任务。失败项可整体重试或单文件重试，已缓存数据保留。
- **按已缓存大小占用**：缓存文件不预分配整集大小，按分块写入增长；位于连续前缀之外的索引分块写入 `data/meta/<key>.idx` sidecar，播放时透明合并读取，主缓存文件保持紧凑；整集缓存完成后自动合并回主文件并删除 sidecar。重启加载旧版稀疏缓存时会自动迁移收缩。
- **真实路径与纯视频目录**：缓存文件按 STRM 目录相对路径保存为真实视频名（扩展名取 URL / `Content-Type` 推断），缓存目录内只存视频；元数据在 `data/meta/<key>.json`，索引暂存在同目录 `<key>.idx`。手动删除任意缓存文件后首页立即按磁盘真实状态更新，再次使用会重新拉取。
- **空间管理**：超过 `max_size_gb` 按 LRU 淘汰，加缓存锁的文件夹/文件永不参与；不按过期时间清理；缓存目录必须在 `ALLOWED_CACHE_ROOTS` 子目录下且不能等于根目录；切换缓存目录不会自动搬移旧文件。
- **播放体验**：Range 请求实时转发，`TCP_NODELAY` + 即时可读小块输出；本地已完成分块直接返回，缺失部分边下边播。

## 配置参考

```json
{
  "cache": {
    "enabled": true,
    "prefetch_next": true,
    "play_prefix": "/api/strm/play/",
    "dir": "/vol00/CACHE_DISK/StrmCache",
    "strm_root": "/strm",
    "strm_auto_refresh": true,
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
    { "name": "LitePan", "listen": 5303, "target": "http://192.168.1.1:8005", "kind": "emby", "enabled": true }
  ]
}
```

- `strm_auto_refresh` 为兼容旧配置的派生字段：`strm_refresh_minutes > 0` 时为 `true`；仅设置 `strm_auto_refresh=false` 的旧配置会迁移为间隔 `0`。
- 界面保存时会校验并原子写入；配置文件损坏时自动备份为 `config.json.bad-<时间戳>` 并回退默认配置。
- 修改监听端口或目标地址后保存立即生效（动态启停并校验端口占用），无需重启容器。旧版配置中混在 `routes` 的媒体库反代会在首次启动时自动拆分到 `proxies`。

**管理 API**

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/config` | 当前配置 |
| PUT | `/api/config` | 提交完整配置或局部配置段，校验后写入并热生效 |
| GET | `/api/overview` | 监听状态、缓存统计、手动任务、已缓存文件与日志 |
| GET | `/api/browse?path=...` | 浏览服务器目录（选择缓存/STRM 目录） |
| GET | `/api/strm/browse?path=...` | 浏览 STRM 索引目录（目录 + `.strm`） |
| POST | `/api/action` | `clear_cache` / `refresh_index` / `test_target` / `manual_cache` / `manual_cancel` / `manual_delete` / `manual_pause` / `manual_resume` / `manual_retry` / `manual_batch_pause` / `manual_batch_resume` / `manual_batch_cancel` / `manual_batch_delete` / `manual_batch_retry` / `cache_protect` |

## 目录结构

```
StrmCache/
├── app.py                 # 主程序（管理服务 + STRM 路由转发 + 缓存引擎 + 媒体库反代调度）
├── media_proxy.py         # 媒体库协议模块（Emby/Jellyfin/飞牛影视 播放流与进度识别）
├── web/
│   ├── index.html         # 首页：正在拉取的任务 / 手动预缓存 / 已缓存文件
│   ├── routes.html        # 路由转发
│   ├── proxy.html         # 媒体库反代
│   ├── cache.html         # 缓存与预取
│   ├── common.js          # 公共脚本（配置读写、轮询）
│   └── style.css          # 公共样式
├── docs/
│   └── strmcache-banner.svg
├── scripts/
│   └── deploy-nas.sh      # 同步代码到 NAS 并重建 StrmCache-dev
├── Dockerfile             # python:3.13-alpine，仅标准库
├── docker-compose.yml
├── .env.example
└── README.md
```

## 说明与限制

- 「路由转发」与「媒体库反代」相互独立：`routes` 只做 STRM/网盘转发（播放缓存只作用于 `play_prefix` 路径），`proxies` 只做媒体库反代（播放缓存作用于媒体库播放流）；共用监听端口命名空间与同一套缓存引擎、STRM 索引。
- 下一集触发进度按播放器从 StrmCache 实际拉取的字节计算（不是播放时钟估算），短片一次性缓冲完也能触发；只要流量经过本网关就能统计，直连网盘则不经过。
- 正在播放的视频本身按播放器请求被动写入缓存，不额外发起请求；后台整集拉取与下一集预取才会主动并发下载。
- 「正在拉取的任务」只显示拉取中的任务：播放拉取到整集 100%、预取到时长阈值、或播放结束后移出列表，已缓存数据保留；正在手动缓存（含暂停）的文件只显示在「手动预缓存」，不重复出现在「已缓存文件」。
- 「文件夹视图」支持对文件夹或单文件加锁（持久化在 `data/protected.json`，文件夹加锁对其下所有文件生效）；空间满时 LRU 跳过受保护条目，手动「清空缓存」仍删除全部。
- 管理界面使用明文 HTTP 且无登录认证，仅限局域网 / Tailscale 等可信网络使用。
- 清理任务每 3 秒执行一次（保存播放中缓存元数据、播放结束后转长期缓存、仅超限时按 LRU 淘汰）；关闭「预取下一集」会停止进行中的预取。

---

Built for self-hosted media hoarders · 内网单用户自用工具
