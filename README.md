# proxy-selector

`proxy-selector` 为 SOCKS5、HTTP、Mixed（单端口 SOCKS5 + HTTP）、VMess、TCP 端口转发和 Linux TPROXY 请求匹配出口，再由出口策略筛选候选节点。支持 Shadowsocks、VLESS、SOCKS5 和 VMess 上游、多跳转发、直连、黑洞和虚拟输出。

## 运行

使用 Go 1.27.1 或更新版本。在 `outputs` 中配置上游和筛选策略，在 `input_groups` 中配置监听入口和路由。

```sh
cp examples/outputs.yaml config.yaml
./build.sh
./proxy-selector -c config.yaml
```

如需在目标机器启用内置测速服务端，可在 `config.yaml` 顶层添加 `probe_server` 配置块（支持仅运行测速服务端，也可与代理入口同进程运行）：

```sh
./proxy-selector -c examples/probe_server.yaml
```

顶层 `data` 必填，例如 `data: ./data`。相对路径以配置文件所在目录为基准，也可填写绝对路径。Geo 数据缓存保存在该目录的 `geodata/` 下，订阅缓存保存在 `subscriptions/` 下。缓存文件名包含源链接的 SHA-256，链接变更会使用对应的缓存。

将示例中的订阅地址和直配节点换成实际值。双入口示例在 `127.0.0.1:1080` 提供 SOCKS5，在 `127.0.0.1:8080` 提供 HTTP 代理。使用 `socks5h` 让域名通过节点解析。

```sh
curl --proxy socks5h://127.0.0.1:1080 https://example.com/
curl --proxy http://127.0.0.1:8080 http://example.com/
curl --proxy http://127.0.0.1:8080 https://example.com/
```

## 上游代理

`outputs` 中的每个输出用 `type` 指定类型，按需填写 `options`。使用 `input_groups` 时，每个输出需要唯一的 `key`。多种上游的配置见 [混合上游示例](examples/outputs.yaml)。

| 类型 | 配置 |
| --- | --- |
| `url` | `url` 填写订阅的 HTTP(S) 链接，`refresh` 默认 `6h`。明文和 Base64 列表可混合 `ss://`、`vless://`、`socks5://` 及 v2rayN Base64 JSON `vmess://` 链接。 |
| `socks5` | `server` 使用 `host:port`，`name` 可选。`username` 和 `password` 成对填写。支持 TCP CONNECT 和 UDP ASSOCIATE。 |
| `vmess` | 填写 `server` 和 `uuid`，可设置 `name`。`security` 默认 `auto`，`alter_id` 默认 `0`。`transport` 支持 `tcp`（默认）和 `ws`，均可启用 `tls`。 |
| `direct` | 使用本机 DNS 和出站路由转发 TCP 和 UDP。`options` 可省略或填写 `{}`。可由路由、虚拟输出或 `detour` 显式引用。 |
| `blackhole` | 关闭命中的 TCP 连接，静默丢弃 UDP 报文。`options` 可省略或填写 `{}`。由路由直接引用，命中后结束该请求。 |
| `virtual` | `output_key` 是有序的输出键列表，可引用代理、`direct` 和其他虚拟输出。合并候选时按连接配置和 `detour` 去重，保留最先出现的节点。 |

VMess 的 `server_name` 用于 TLS 校验，默认取服务器主机名。WebSocket 的 `ws_path` 默认 `/`，`ws_host` 默认取 `server`。启用 VMess 负载加密时，单个 UDP 数据报的负载上限为 15,000 字节。

启动时并发下载路由、虚拟引用和 `detour` 能到达的订阅。订阅至少含一个可构建的出站节点才会写入缓存。下载、校验或写盘失败时，启动使用同一链接的有效缓存。指向同一订阅输出的引用共用加载和刷新结果。每条订阅独立刷新，失败时保留该输出最近一次成功的节点和缓存。

首轮有任一可达输出拿到节点，或有路由指向 `blackhole`，服务即可启动。请求走到空输出时返回转发失败，待订阅刷新后恢复。

### 多跳代理

在静态代理或 `url` 输出上设置 `detour`，填写前置输出的 `key`。例如路由选中 `exit` 且 `exit` 设置 `detour: relay` 时，流量按 `本机 → relay → exit → 目标` 转发。前置代理也可以配置 `detour`。引用虚拟输出时使用它返回的候选顺序，配置加载时检查引用和循环。 [多跳、直连和黑洞示例](examples/detour.yaml) · [多跳与目标代理测速选择示例](examples/detour_lowest_latency.yaml)

前置策略根据后一跳的服务器主机和所需协议选路。SOCKS5 UDP 的控制连接和报文走同一条链。VMess 和 VLESS 的 UDP 由 TCP 承载，Shadowsocks 使用 UDP。每个最终候选共享 5 秒的前置尝试时间，请求总预算为 15 秒。配置的路径耗尽后，返回转发失败。

链式节点的健康检查通过实际前置路径进行。前置订阅刷新后重新探测相关节点。已有连接沿用已建立的路径，新连接根据当前候选选路。

## 代理入口

每个组需要非空的 `inputs` 和 `routers` 列表。`inputs` 中的每个条目用 `type` 选择协议，用 `options` 配置该入口。同组入口使用同一份路由规则。配置见 [多入口组示例](examples/inputs.yaml) · [Mixed 与 VMess 入口示例](examples/mixed_vmess.yaml)。

| 类型 | 转发能力 | 专属参数 |
| --- | --- | --- |
| `socks5` | TCP CONNECT、UDP ASSOCIATE | `listen` 默认 `127.0.0.1:1080`，`handshake_timeout` 默认 `30s`，`udp_idle_timeout` 默认 `2m` |
| `http` | HTTP/1.1 正向代理，HTTPS 通过 CONNECT 隧道转发 | `listen` 默认 `127.0.0.1:8080`，`read_header_timeout` 默认 `10s` |
| `mixed` | 单端口自动识别 SOCKS5（TCP CONNECT / UDP ASSOCIATE）与 HTTP/HTTPS CONNECT | `listen` 默认 `127.0.0.1:7890`，`handshake_timeout` 默认 `30s`，`read_header_timeout` 默认 `10s`，`udp_idle_timeout` 默认 `2m` |
| `vmess` | 纯 TCP VMess 服务端（支持 TCP、UDP 及 Mux/XUDP，不含 WS 与 TLS） | `listen` 默认 `127.0.0.1:10086`，`uuid` 必填，`alter_id` 默认 `0`，`handshake_timeout` 默认 `30s`，`udp_idle_timeout` 默认 `2m` |
| `frp_vmess` | 内嵌 `frpc` TCP 穿透的纯 TCP VMess 服务端（通过远端 `frps` 暴露 `remote_port`，支持 TCP、UDP 及 Mux/XUDP） | `frp` 子块配置 `server`、`remote_port`（必填）及可选 `token`/`user`/`proxy_name`/`transport`/`transport.tls`；顶层 VMess 参数同 `vmess`。 [FRP VMess 示例](examples/frp_vmess.yaml) |
| `tcp_forward` | 本地 TCP 端口转发至指定目标服务器端口（仅支持 TCP） | `listen` 与 `target` 均必填，格式为 `host:port`（`target` 支持域名、IPv4 和 IPv6，端口须为 `1-65535`）。 [TCP 端口转发示例](examples/tcp_forward.yaml) |
| `tproxy` | Linux 透明 TCP 和 UDP | `network` 可选 `tcp` 或 `udp`，省略时同时监听。`udp_idle_timeout` 默认 `2m`。 |

SOCKS5、HTTP 和 Mixed 可以逐入口配置 `listen`、`username` 和 `password`。HTTP 使用代理 Basic 认证，SOCKS5 使用用户名密码协商，Mixed 共用同一组凭据（用户名不能包含 `:`，且用户名和密码均不超过 255 字节）。对其他机器开放这些入口时建议填写用户名和密码。

### FRP VMess 入口

`frp_vmess` 适合部署在 NAT/内网环境下，通过内嵌 `frpc` 主动直连远端 `frps` 并在 `frps` 的 `remote_port` 上暴露 VMess 服务（进程内直接交接工作连接，无需监听本地端口，并保留外部客户端真实 `source_ip`）。完整示例见 [FRP VMess 示例](examples/frp_vmess.yaml)。

- **`frp` 子块**：
  - `server`（必填，`host:port`）与 `remote_port`（必填，`1-65535`）。
  - `token`（可选）、`user`（可选）、`proxy_name`（可选，省略时默认为 `vmess-<remote_port>`）。同一配置文件中不允许指向同一 `frps` 的重复 `remote_port` 或重复有效代理名。
  - `transport`（可选）：支持 `protocol`（默认 `tcp`，可选 `kcp`、`quic`、`websocket`、`wss`）、`tcp_mux`（默认 `true`）、`tcp_mux_keepalive_interval`、`pool_count`、`dial_server_timeout`、`dial_server_keepalive`、`heartbeat_interval`、`heartbeat_timeout`（超时与心跳字段均须为正整秒）、`use_encryption`、`use_compression`、`bandwidth_limit`（如 `500KB`、`2MB`）、`bandwidth_limit_mode`（`client` 或 `server`）。
  - `transport.tls`（可选）：`enable`（默认 `true`）、`disable_custom_tls_first_byte`（默认 `true`）、`server_name`、`trusted_ca_file`、`cert_file`、`key_file`（相对路径以配置文件所在目录为基准）。
- **VMess 参数**：顶层 `uuid`（必填）、`alter_id`（默认 `0`）、`handshake_timeout`（默认 `30s`）、`udp_idle_timeout`（默认 `2m`），与 `vmess` 入口一致。
- **异步建连与状态观测**：`frp_vmess` 固定启用后台异步登录与断线自动重连（`login_fail_exit: false`），远端 `frps` 暂不可达不会阻塞其他入口启动或导致主进程退出；`frp` 日志统一桥接至 `slog`（`component=frp`），可通过 `proxy-selector-ctl status` 查看通道状态（`connecting` / `running` / 错误信息），通过 `proxy-selector-ctl conns` 查看 `frp_vmess(vmess)` 活跃连接。

### Linux TPROXY

`listen` 使用字面 IP 和非零端口。每条入口监听一个地址族，双栈分别配置 `0.0.0.0:7893` 和 `[::]:7893`。路由匹配使用原始目的 IP 和端口，UDP 回复以该端点为源。示例使用 `127.0.0.1:1081` 上的 SOCKS5 上游。 [双栈入口示例](examples/tproxy.yaml)

监听进程需要 `CAP_NET_ADMIN` 或 `CAP_NET_RAW`。由部署方设置 nftables 和策略路由。以下规则仅捕获从 `lan0` 到两个示例目标地址的 TCP 和 UDP 流量。部署时将接口、目标地址、mark 和路由表号换成实际值。应用发起的上游连接走普通出站路由。 [Linux TPROXY 文档](https://docs.kernel.org/networking/tproxy.html) · [透明套接字权限](https://man7.org/linux/man-pages/man2/IP_TRANSPARENT.2const.html)

```nft
table inet proxy_selector {
    chain prerouting {
        type filter hook prerouting priority mangle; policy accept;
        iifname "lan0" ip daddr 203.0.113.80 meta l4proto { tcp, udp } tproxy to :7893 meta mark set 0x1 accept
        iifname "lan0" ip6 daddr 2001:db8::80 meta l4proto { tcp, udp } tproxy to :7893 meta mark set 0x1 accept
    }
}
```

给带标记的流量配置 IPv4 和 IPv6 本地路由，再应用捕获规则。 [nftables TPROXY 文档](https://netfilter.org/projects/nftables/manpage.html)

```sh
ip -4 rule add fwmark 0x1/0x1 lookup 100
ip -4 route add local 0.0.0.0/0 dev lo table 100
ip -6 rule add fwmark 0x1/0x1 lookup 100
ip -6 route add local ::/0 dev lo table 100
```

内核拦截可在隔离的 Linux 网络命名空间中验证。用 veth 将客户端连到代理，应用上述规则，并通过 SOCKS5 上游访问两个目标地址的回显服务。分别验证 IPv4 和 IPv6 的 TCP、UDP 数据往返，以及客户端看到的 UDP 回包源 IP 和端口与原始目的端点一致。

## 路由

`input_groups[].routers` 是按声明顺序匹配的平铺列表。每条规则的 `type` 指定匹配器，`options` 指定匹配参数，`output_key` 引用单个已定义出口。第一条命中的规则决定出口，重试范围限于该输出返回的节点。

| 类型 | `options` |
| --- | --- |
| `protocol` | `protocols` 填写 `tcp`、`udp` 或两者。HTTP 和 CONNECT 使用 `tcp`。 |
| `domain` | `domains` 填写要精确匹配的完整域名。 |
| `domain_suffix` | `domains` 填写域名后缀。`example.com` 匹配主域和各级子域。 |
| `domain_keyword` | `keywords` 填写可出现在域名任意位置的关键字。 |
| `domain_wildcard` | `patterns` 填写完整域名通配表达式，例如 `*.example.com`。`*` 匹配零个或多个字节，可跨分隔点。`?` 匹配一个字节。 |
| `domain_regex` | `patterns` 填写 regexp2 表达式，支持前瞻、后顾和反向引用。 |
| `cidr` | `cidrs` 填写 IPv4 或 IPv6 前缀。 |
| `ip_suffix` | `suffixes` 填写同地址族的 IP 后缀，例如 `192.0.2.43/13` 比较地址低 13 位。 |
| `geosite` | `groups` 填写 GeoSite 集合名称。`microsoft@cn` 筛选带相应属性的条目，`'!cn'` 匹配集合以外的域名。 |
| `geoip` | `codes` 填写 GeoIP 分类名称。`lan` 匹配私有、回环、链路本地、组播和未指定地址。DAT 模式支持 `'!CN'` 取反。 |
| `ip_asn` | `asns` 填写自治系统编号列表，例如 `[13335, 15169]`。 |
| `port` | `ports` 填写单个目的端口表达式字符串，例如 `'53'` 或 `'80/443,8000-8100'`。端口取值为 `1` 至 `65535`。`-` 包含区间两端，`/` 和 `,` 分隔多个端口或区间。 |
| `and` | `conditions` 填写非空条件列表，全部命中时匹配。 |
| `or` | `conditions` 填写非空条件列表，任一命中时匹配。 |
| `not` | `conditions` 填写一个条件，反转它的匹配结果。 |
| `all` | 匹配所有请求，可放在列表末尾作为默认路由。 |

域名参数使用非空字符串列表，任一项命中即匹配。匹配读取请求携带的域名，忽略大小写与末尾点。

逻辑路由的每个条件填写一个普通匹配器的 `type` 和 `options`。`and` 遇到首个失败条件即停止，`or` 遇到首个命中条件即停止。以下规则同时匹配域名后缀和目的端口。

```yaml
routers:
  - type: and
    options:
      conditions:
        - {type: domain_suffix, options: {domains: ["example.com"]}}
        - {type: port, options: {ports: '443/8000-8100,8443'}}
    output_key: main
  - {type: all, output_key: local}
```

在 Go 中使用 `config.RegisterRouter[Options](name, factory)` 扩展匹配方式。加载配置前注册类型，工厂接收解码后的 `Options`，返回 `routing.Matcher` 和 `error`。注册的匹配器可用于独立路由和逻辑条件，接收包含协议和目的地址的 `routing.Request`，并可被并发调用。

### IP 解析与 Geo 数据

目标为域名时，`cidr`、`ip_suffix`、`geoip` 和 `ip_asn` 默认通过系统解析器获取一个目标 IP，优先 IPv4。同一次选路中的规则和条件共享 DNS 查询结果与 Geo 数据快照。匹配器可设置 `options.no_resolve: true`，使用字面 IP 或前面已取得的 IP。DNS 查询最多使用 5 秒，并计入 15 秒建连预算。实际转发使用原始目的地址。

`geodata` 中的 `geosite`、`geoip`、`asn` 各自填写一个 HTTP(S) 链接。GeoSite 读取 DAT，GeoIP 根据内容识别 DAT 或 MMDB，ASN 读取 MMDB。`geoip` 只配置 `lan` 时使用内建匹配。可选填写 `geodata.output_key` 指定下载和刷新 Geo 数据所使用的出口（支持代理、`direct`、虚拟输出、`detour` 及带 `selection` 策略的出口，不能引用 `blackhole`）；配置后下载严格经该出口转发，不回退直连。

启动时优先加载路由需要的有效缓存，缓存缺失或损坏时下载。顶层 `geodata_refresh` 默认 `24h`，设为 `0s` 可关闭定时刷新。到期缓存可用于启动，并在后台刷新。新数据通过文件和路由集合校验后才替换缓存与内存快照。刷新失败时继续使用有效缓存。单份 Geo 文件上限为 128 MiB。 [Geo 数据配置示例](examples/geodata.yaml)

### 旧配置与迁移

只配置顶层 `inputs` 或 `socks5` 的旧式入口简写使用一条 `all` 路由，按声明顺序合并代理输出。单一输出可使用任意类型，混用 `direct` 或 `blackhole` 与其他输出时使用 `input_groups` 显式选路。省略入口时默认在 `127.0.0.1:1080` 启用 SOCKS5。顶层 `subscription` 等效于一条 `url` 输出，同时填写 `outputs` 和 `subscription` 会报告配置冲突。

迁移旧式子 `routers` 时，按原叶子顺序生成平铺规则。把通往每个叶子的匹配器按原顺序合并到一条 `and` 路由的 `conditions` 中，沿用该叶子的 `output_key`。

将旧入口组或顶层的 `selection` 移到输出。旧入口组引用多个输出时，用第一个虚拟输出按原顺序合并来源。多条策略可分到连续嵌套的虚拟输出上，每个输出配置一个策略，由路由引用最后一层。原来使用 `subscription` 的文件可将它改成带 `key` 的 `url` 输出。修改配置后重启进程。

升级缓存配置时，在顶层填写 `data`，将 `geodata` 的每个旧对象改成它的下载链接。原先读取本地订阅文件的配置需改用 HTTP(S) 订阅链接。

## 策略

提供候选的输出可在 `selection` 对象中配置一个 `strategy` 和对应的 `options`。配置策略的输出会探测所引用的节点，并在每次请求时筛选候选节点。省略策略时直接使用节点顺序或虚拟输出的合并顺序。多个路由引用同一输出时共用策略的探测、轮询和粘性状态。

全部策略均支持可选的公共过滤阈值：`max_latency`（默认 `0s` 不限）与 `min_bandwidth`（默认 `0` 不限，支持 `"20Mbps"`、`"5MB/s"` 或整数字节/秒；设置正值时须搭配启用下行测速的 `probe.type: speedtest`）。

| 策略 | 专属参数 | 行为 |
| --- | --- | --- |
| `sticky` | `ttl` 默认 `5m` | 同一目标主机的 TCP 和 UDP 优先复用此前成功的健康节点。绑定失效时按延迟选择。 |
| `lowest_latency` | `tolerance` 默认 `0s` | 按当前协议的最新延迟排序（`speedtest` 模式采用多次采样的 P50 中位数）。`tolerance` 设为正值时，仅当更快的节点延迟优势超过容差或当前节点失效才切换首选节点。 |
| `highest_bandwidth` | `tolerance` 默认 `0`（如 `"10Mbps"`） | 须搭配启用下行测速的 `probe.type: speedtest`。按实测下行带宽降序排列（带宽相同时按延迟升序）。`tolerance` 设为正值时，仅当更快节点带宽高出当前锁定节点超过容差或当前节点失效才切换。 |
| `round_robin` | `batch_size` 默认 `1` | 按传入的候选顺序轮询，每个节点连续分配一批新路径。TCP 和 UDP 各用一个游标。 |
| `failover` | `failback_delay` 默认 `0s` | 按传入的候选顺序回退。恢复的节点在等待期内排在候选尾部。 |

### 探测配置

探测参数位于 `selection.options.probe`，通过 `type` 选择探测类型（默认 `http`，支持 `http` 与 `speedtest`），具体探测参数位于 `probe.options`。配置见 [examples](examples/)（精确测速示例见 [speedtest.yaml](examples/speedtest.yaml)）。

**公共参数（`selection.options.probe`）**：

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `type` | `http` | 探测类型，支持 `http`（HTTP 链接检测）或 `speedtest`（对接目标机 `proxy-selector` 内置 `probe_server` 精确延迟/抖动/带宽检测）。 |
| `interval` | `60s` | 两轮探测之间的等待时间；设为 `0s` 可关闭定时轮询（仅响应节点更新与触发事件）。 |
| `timeout` | `http`: `5s`；`speedtest`: `max(15s, dl+ul+5s)` | 每个节点的单次探测超时。`speedtest` 开启带宽测速时须大于 `download_duration + upload_duration`。 |
| `udp_dns` | `1.1.1.1:53` | UDP DNS 探测服务器，格式为 IP 和端口，查询 `example.com.` 的 A 记录。显式设为 `""` 可关闭主动 UDP 探测（此时 UDP 选路复用 TCP 健康状态与指标）。 |
| `lazy` | `false` | 启用惰性探测后，仅在输出被路由命中时触发探测，空闲周期跳过定时轮询。 |
| `max_failed_times` | `5` | 单个节点连续转发建连失败达到该次数时，触发带冷却防抖的强制健康检查；设为 `0` 关闭。 |
| `concurrency` | `8` | 单轮探测的并发 worker 数量（`speedtest` 多节点模式下控制阶段 A 无负载 RTT 并发数）。 |

**`type: http` 专属参数（`selection.options.probe.options`）**：

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `url` | `https://www.gstatic.com/generate_204` | 经节点发起 HTTP 探测的目标地址。 |
| `method` | `get` | TCP 探测使用的 HTTP 方法，支持 `get` 或 `head`。 |
| `expected_status` | `200-299` | 期望的 HTTP 状态码表达式，支持 `*`、单值（`204`）、`/` 分隔（`200/302`）、`-` 区间（`200-299`）及组合（`200/302/400-503`）。 |
| `unified_delay` | `false` | 启用后复用同一连接发送两次 HTTP 请求，以第二次纯往返耗时作为延迟，消除不同协议握手开销差异；连接不可复用时自动回退首次耗时。 |

**`type: speedtest` 专属参数（`selection.options.probe.options`）**：

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `server` | 必填 | 目标机器 `probe_server` 监听地址，格式 `host:port`。 |
| `token` | 必填 | 强制 HMAC-SHA256 鉴权密钥，须与服务端一致（明文不在网络传输）。 |
| `ping_count` | `5` | 建立连接后连续 Ping/Pong 采样次数，统计 Min/Avg/P50/P95/Max 与抖动（Jitter），以 P50 作为主延迟。 |
| `download_bytes` | `8MiB` | 下行测速最大字节数（支持 `KiB`/`MiB`/`MB` 或整数）；设为 `0` 可关闭下行测速（仅测精确 RTT 与抖动）。 |
| `download_duration` | `3s` | 下行测速最大时长（先触达字节数或时长即停止）；设为 `0s` 关闭下行测速。 |
| `upload_bytes` | `0` | 上行测速最大字节数，默认 `0` 关闭以节省流量；开启后由服务端接收侧计算稳态速率回传。 |
| `upload_duration` | `0s` | 上行测速最大时长；仅设 `upload_bytes` 或 `upload_duration` 其一时另一项自动补齐默认上限（`8MiB` / `3s`）。 |
| `warmup_duration` | `200ms` | 带宽测速剔除 TCP 慢启动预热期的时长，设为 `0s` 关闭。 |
| `bandwidth_concurrency` | `1` | 多节点测速阶段 B（带宽测试）的最大并发数。默认 `1` 避免多节点同时拉流争抢本地链路导致测速失真。 |
| `bandwidth_interval` | `0s` | 带宽测速缓存间隔。`0s` 表示每轮都重测带宽；设为正值（如 `10m`）时，间隔内仅做轻量 RTT 采样并复用上次实测带宽。 |

多节点使用 `type: speedtest` 时，探测自动分为两个无干扰阶段：阶段 A 按 `concurrency` 并发执行无负载 RTT/抖动采样（快速淘汰不可达节点），阶段 B 仅对健康节点按 P50 延迟升序、受 `bandwidth_concurrency` 限制依次测量稳态带宽；单节点时自动在单连接上一次完成全流程。

策略在启动和关联订阅更新后触发探测（`lazy: true` 时在首次命中后触发），直接使用最新一次成功探测结果并保留最近 10 次探测历史。默认 `INFO` 日志会记录每轮探测汇总（含 `probe_type`、`best_tcp_latency`、`best_download`）、节点健康状态变化（含 `jitter`、`download`、`upload`）以及达到 `max_failed_times` 触发的强制探测；用 `-debug` 查看每次单节点完整探测明细（含建连、握手、RTT 各分位与带宽）。

## 内置测速服务端（`probe_server`）

`proxy-selector` 内置轻量级纯 TCP 二进制测速服务端，强制启用 HMAC-SHA256 Token 鉴权，不依赖 HTTP 协议与 TLS。通过在配置文件顶层添加 `probe_server` 块启用：

- **纯测速服务端模式**：配置文件仅包含 `probe_server` 块即可启动（可省略 `data`、`outputs` 和 `input_groups`）。
- **混合模式**：将 `probe_server` 块直接加入现有的代理配置文件，与 `vmess` / `socks5` / `http` / `mixed` / `tcp_forward` 等代理入口在同一进程与同一 systemd 服务中运行。

```sh
./build.sh
./proxy-selector -c examples/probe_server.yaml
```

完整配置项见 [examples/probe_server.yaml](examples/probe_server.yaml)，支持 `listen`（默认 `:9090`）、`token`（必填）、`max_conns`、`max_download_bytes`、`max_download_duration`、`max_upload_bytes`、`max_upload_duration`、`max_ping_count`、`idle_timeout`。

## 日志

默认无需任何配置即在 `INFO` / `WARN` 级别输出结构化访问日志，覆盖全部代理入口（`socks5`、`http`、`mixed`、`vmess`、`tcp_forward`、`tproxy`）的 TCP 与 UDP 请求：

- **默认输出事件**：
  - `request connected`（`INFO`）：路由并建立上游连接成功
  - `request blocked`（`INFO`）：请求命中 `blackhole` 出口被拦截
  - `request failed`（`WARN`）：无匹配路由或全部候选节点/路径建连失败
  - `proxy authentication failed`（`WARN`）：SOCKS5 / HTTP / Mixed 代理认证失败
- **核心字段**：`input`、`input_protocol`（`mixed` 入口区分实际协商的 `socks5`/`http`）、`http_method`、`input_group`、`protocol`（`tcp`/`udp`）、`source_ip`、`source_port`、`username`（启用认证时）、`domain`（请求携带域名时）、`destination`、`destination_ip`（纯 IP 请求时）、`resolved_ip`（路由规则触发 DNS 解析时）、`rule`（命中规则索引与类型，如 `routers[0]:domain_suffix`）、`output_key`、`node`、`detour_chain`（多跳链路，如 `Relay-HK -> Exit-US`）、`attempts`（故障切换重试次数）、`dial_duration`、`error`。
- **调试模式（`-debug` 或 `log.level: debug`）**：额外输出连接关闭统计 `connection closed`（`duration`、`upload_bytes`、`download_bytes`）、故障切换单次尝试明细 `upstream dial attempt failed`、握手/协议诊断日志与单节点完整探测明细。

可在 `config.yaml` 顶层添加可选 `log` 配置块调整日志级别和输出格式（命令行 `-debug` 优先于 `log.level`）：

```yaml
log:
  level: info   # debug | info | warn | error（默认 info）
  format: text  # text | json（默认 text）
```

## 外部控制（`proxy-selector-ctl`）

`proxy-selector` 内置本地 Unix Domain Socket 控制面（HTTP+JSON，**不开放网络端口**），搭配轻量命令行工具 `proxy-selector-ctl` 可在不停机情况下查看运行状态、节点探测结果、实时活跃连接，并手动触发探测、刷新订阅/Geo 数据及强制断开连接。

### 控制 Socket 配置

存在 `data` 目录时，服务端默认在 `<data>/control.sock` 自动开启控制 Socket（权限 `0660`，属主与属组及 `root` 可访问；安装包部署默认为 `/var/lib/proxy-selector/control.sock`）。可通过顶层 `control` 块自定义路径或显式关闭：

```yaml
control:
  enabled: true                             # 默认在配置 data 时为 true；设为 false 关闭
  socket: /var/lib/proxy-selector/control.sock  # 默认 <data>/control.sock；相对路径按配置文件目录解析
```

`proxy-selector-ctl` 按以下优先级自动发现控制 Socket：
1. `-s` / `--socket <path>`
2. `-c` / `--config <config.yaml>`
3. 环境变量 `PROXY_SELECTOR_SOCKET`
4. 自动检测 `/var/lib/proxy-selector/control.sock`、随后 `./data/control.sock`

### 常用命令

所有命令均支持 `--json` 输出原生 JSON 便于脚本处理：

```sh
# 查看服务总览（版本、PID、运行时长、监听入口、出口汇总、Geo 数据与活跃连接数）
proxy-selector-ctl status

# 查看全部出口状态、健康统计、最优节点与探测轮次
proxy-selector-ctl outputs

# 查看节点详细探测指标（延迟、抖动、带宽与失败计数）；加 --history 查看最近 10 次探测历史
proxy-selector-ctl nodes
proxy-selector-ctl nodes main --history

# 手动触发健康/测速探测（加 --wait 阻塞等待探测完成并展示最新汇总）
proxy-selector-ctl probe
proxy-selector-ctl probe main --wait

# 手动立即刷新订阅或 Geo 数据（不等待定时周期）
proxy-selector-ctl refresh subscriptions
proxy-selector-ctl refresh subscriptions main
proxy-selector-ctl refresh geodata
proxy-selector-ctl refresh geodata geosite

# 查看当前活跃的 TCP/UDP 连接及实时流量，支持多维筛选
proxy-selector-ctl conns
proxy-selector-ctl conns list --protocol tcp --output main --source-ip 192.168.1.10

# 强制断开指定连接 ID、满足筛选条件的连接或全部连接
proxy-selector-ctl conns close 12 15
proxy-selector-ctl conns close --output main
proxy-selector-ctl conns close --all

# 查看 SQLite 持久化的域名/IP 流量排行（需先在配置中开启 traffic_stats）
proxy-selector-ctl traffic --since 24h
proxy-selector-ctl traffic --since 7d --output main --suffix google.com --limit 20
proxy-selector-ctl traffic --merge-outputs --type domain --sort download

# 查看按小时或按天的流量趋势（支持按域名、后缀、出口筛选）
proxy-selector-ctl traffic history --since 24h --granularity hour
proxy-selector-ctl traffic history --since 30d --granularity day --domain example.com

# 手动清理历史流量记录
proxy-selector-ctl traffic prune --before 30d
proxy-selector-ctl traffic prune --domain example.com
proxy-selector-ctl traffic prune --all
```

## 域名流量统计（SQLite）

`proxy-selector` 支持将每个域名与纯 IP 目标的 TCP/UDP 转发流量持久化到本地 SQLite 数据库（基于纯 Go 驱动 `modernc.org/sqlite`，零 CGO 依赖）。该功能**默认关闭**，需在 `config.yaml` 顶层显式添加 `traffic_stats` 块开启：

```yaml
traffic_stats:
  enabled: true                 # 默认 false，需显式开启
  database: ./data/traffic.db   # 可选，默认 <data>/traffic.db；相对路径按配置文件目录解析
  retention_days: 30            # 可选，默认 30 天自动清理过期数据；设为 0 表示永久保留
  flush_interval: 10s           # 可选，默认 10s；内存增量批量刷入 SQLite 的周期
```

- **统计粒度与维度**：在 `domain_traffic_hourly` 表中按 UTC 小时时间桶（`bucket_start`）和 `(domain, output_key)` 聚合记录 `upload_bytes`、`download_bytes`、`connections` 与 `last_seen`，通过 `is_ip`（`0` 域名 / `1` 纯 IP，含 Linux TPROXY）区分目标类型；内部 Geo 数据下载与节点健康探测不计入统计。
- **低开销与一致性**：数据转发热路径仅做原子计数、无锁零分配；后台以 WAL 模式定期单事务批量 UPSERT 落盘，长连接跨小时流量可准确拆分至对应小时桶；通过 `proxy-selector-ctl traffic` 查询前会自动触发即时刷新，进程优雅退出时同步刷盘关闭。

## 验证

```sh
go vet -tags with_utls ./...
go test -tags with_utls ./...
go test -tags with_utls -race ./...
```

## 安装包部署（deb / rpm / tar.gz）

推送 `v*` 标签（如 `v0.1.0`）后，[release.yml](.github/workflows/release.yml) 会在 `amd64` 与 `arm64` 双架构的 **Ubuntu 24.04**、**Ubuntu 26.04**、**Debian 11** 和 **Rocky Linux 9** 容器内分别独立编译、打包并完成真实包管理器安装验收，发布 `proxy-selector` 的 `.deb`、`.rpm` 安装包与独立二进制 `.tar.gz` 压缩包（附带统一 `SHA256SUMS`）。

| 发行版 | `DISTRO` 标识 | 安装包格式 | 架构 |
| --- | --- | --- | --- |
| Ubuntu 24.04 | `ubuntu24.04` | `.deb` | `amd64`、`arm64` |
| Ubuntu 26.04 | `ubuntu26.04` | `.deb` | `amd64`、`arm64` |
| Debian 11 | `debian11` | `.deb` | `amd64`、`arm64` |
| Rocky Linux 9 | `rocky9` | `.rpm` | `amd64`、`arm64` |

```sh
# Ubuntu 24.04 / 26.04 / Debian 11（将 <version>、<distro> 与架构替换为实际值）
sudo apt-get install ./proxy-selector_<version>-1~<distro>_amd64.deb

# Rocky Linux 9
sudo dnf install ./proxy-selector-<version>-1.rocky9.x86_64.rpm

# 独立二进制压缩包（按需解压运行）
tar -xzf proxy-selector_<version>_<distro>_amd64.tar.gz
```

`proxy-selector` 安装包包含：
- 可执行文件：`/usr/bin/proxy-selector` 与 `/usr/bin/proxy-selector-ctl`（均支持 `-version` 查看版本）
- 配置文件：`/etc/proxy-selector/config.yaml`（升级时保留已有修改；完整示例位于 `/usr/share/doc/proxy-selector/examples/`，含 `probe_server.yaml`）
- 数据目录：`/var/lib/proxy-selector`
- systemd 服务：`/usr/lib/systemd/system/proxy-selector.service`（以 `proxy-selector` 系统用户运行，并预置 `CAP_NET_ADMIN`、`CAP_NET_RAW`、`CAP_NET_BIND_SERVICE` 权限以支持 Linux TPROXY）

编辑配置文件后启动并启用服务：

```sh
sudo systemctl enable --now proxy-selector
sudo journalctl -u proxy-selector -f
```

本地如已安装 [nFPM](https://nfpm.goreleaser.com/)，也可直接构建全部安装包与 `.tar.gz` 到 `dist/`（支持通过 `ARCHES`、`DISTRO`、`PACKAGERS`、`BUILD_TARBALLS` 按需筛选）：

```sh
./packaging/package.sh v0.1.0
# 例如仅打包 Ubuntu 24.04 amd64 的 deb 与 tar.gz：
DISTRO=ubuntu24.04 ARCHES=amd64 PACKAGERS=deb ./packaging/package.sh v0.1.0
```

## 容器部署（Docker / OCI，`amd64` & `arm64`）

推送 `v*` 标签后，[release.yml](.github/workflows/release.yml) 会同步在原生 `amd64` 与 `arm64` runner 上构建、实机验证并发布多架构容器镜像至 GitHub Container Registry（`ghcr.io/lakakala/proxy-selector`），同时支持 `linux/amd64`（x86_64）与 `linux/arm64`（aarch64）：

- **基础环境**：基于 Alpine Linux，内置 `ca-certificates`、`tzdata`、`/usr/bin/proxy-selector`、`/usr/bin/proxy-selector-ctl`、容器默认配置 `/etc/proxy-selector/config.yaml` 及完整配置示例 `/usr/share/doc/proxy-selector/examples/`。
- **默认用户与目录**：默认以非 root 用户 `proxy-selector`（固定 UID/GID `10001:10001`）运行，数据目录与控制 Socket 位于 `/var/lib/proxy-selector`。

### 快速运行

```sh
# 拉取并运行（Docker 会自动匹配当前主机的 amd64 或 arm64 架构）
docker run -d --name proxy-selector \
  --restart unless-stopped \
  -p 127.0.0.1:1080:1080/tcp \
  -p 127.0.0.1:1080:1080/udp \
  -p 127.0.0.1:8080:8080/tcp \
  -v "$(pwd)/config.yaml:/etc/proxy-selector/config.yaml:ro" \
  -v proxy-selector-data:/var/lib/proxy-selector \
  ghcr.io/lakakala/proxy-selector:latest
```

- **数据目录挂载权限**：使用 Docker 命名卷（如上例 `proxy-selector-data`）会自动继承镜像内 `10001:10001` 属主权限；若改为宿主机目录 Bind Mount（如 `-v "$(pwd)/data:/var/lib/proxy-selector"`），请提前执行 `mkdir -p data && chown -R 10001:10001 data`（或通过 `--user "$(id -u):$(id -g)"` 对齐权限）。自定义配置文件需对 `10001:10001` 可读（例如权限 `0644`），且监听地址建议设为 `0.0.0.0:<port>` 以便端口映射访问。
- **容器内控制面**：可直接通过 `docker exec` 调用内置的 `proxy-selector-ctl`：

```sh
docker exec proxy-selector proxy-selector-ctl status
docker exec proxy-selector proxy-selector-ctl nodes
docker exec proxy-selector proxy-selector-ctl probe --wait
```

- **Docker Compose**：完整示例见 [packaging/docker/compose.yaml](packaging/docker/compose.yaml)：

```sh
docker compose -f packaging/docker/compose.yaml up -d
```

- **纯测速服务端模式（`probe_server`）**：

```sh
docker run -d --name proxy-selector-probe \
  --restart unless-stopped \
  -p 9090:9090/tcp \
  -v "$(pwd)/probe_server.yaml:/etc/proxy-selector/config.yaml:ro" \
  ghcr.io/lakakala/proxy-selector:latest
```

- **Linux TPROXY 模式**：Linux 不会自动将 `--cap-add` 赋予非 root 进程的有效能力集，启用 TPROXY 时需以 root 身份并配合宿主机网络与能力集运行：

```sh
docker run -d --name proxy-selector \
  --restart unless-stopped \
  --network host \
  --user 0:0 \
  --cap-add NET_ADMIN \
  --cap-add NET_RAW \
  -v "$(pwd)/config.yaml:/etc/proxy-selector/config.yaml:ro" \
  -v proxy-selector-data:/var/lib/proxy-selector \
  ghcr.io/lakakala/proxy-selector:latest
```

### 本地多架构容器打包与验证

项目根目录的 [Dockerfile](Dockerfile) 采用多阶段构建：在 `$BUILDPLATFORM` 原生交叉编译双架构静态二进制并准备无架构依赖的证书、时区与用户目录，最终运行阶段无需执行 `RUN`，因此在任意 `amd64` 或 `arm64` 宿主机上**无需 QEMU 模拟**即可直接打包双架构镜像。可使用 [packaging/docker/build.sh](packaging/docker/build.sh) 与 [packaging/docker/verify.sh](packaging/docker/verify.sh) 进行本地构建、离线归档导出和冒烟验证：

```sh
# 1. 构建当前宿主机架构镜像并加载到本地 Docker，随后执行冒烟验证
./packaging/docker/build.sh --load -i proxy-selector -t dev -v 0.6.0
./packaging/docker/verify.sh proxy-selector:dev 0.6.0 "$(uname -m)"

# 2. 构建并导出同时包含 linux/amd64 与 linux/arm64 的多架构 OCI 归档包（离线分发）
./packaging/docker/build.sh \
  --platform linux/amd64,linux/arm64 \
  --oci-tar dist/proxy-selector-0.6.0-oci.tar \
  -v 0.6.0

# 3. 构建并推送双架构 Manifest List 到镜像仓库（需先 docker login）
./packaging/docker/build.sh \
  -i ghcr.io/lakakala/proxy-selector \
  -t 0.6.0 -t latest \
  -v 0.6.0 \
  --push
```

> 本地执行多架构 `--push` 或 `--oci-tar` 时，若默认 `docker` Buildx 驱动不支持多平台导出，可先创建 `docker-container` builder：
> `docker buildx create --name multiarch --driver docker-container --use && docker buildx inspect --bootstrap`

## 发布

```sh
git tag v0.1.0
git push origin v0.1.0
```

推送 `v*` 标签后会自动同时发布：
- GitHub Release：多发行版 `.deb` / `.rpm` 安装包、独立二进制 `.tar.gz` 与 `SHA256SUMS`。
- GHCR 多架构容器镜像（`ghcr.io/lakakala/proxy-selector`，含 `linux/amd64` 与 `linux/arm64`）：正式版推送 `<version>`、`v<version>`、`<major>.<minor>` 与 `latest`；包含 `-` 的预发布标签（如 `v0.1.0-rc.1`）会自动标记为 GitHub Prerelease，且容器镜像仅推送 `<version>` 与 `v<version>`，不会覆盖 `latest`。
