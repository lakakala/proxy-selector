# proxy-selector

`proxy-selector` 定时加载代理订阅，为 TCP 和 UDP 独立测量节点的可用性和延迟，并通过 SOCKS5 转发应用流量。支持 `agent-proxy` v2 的明文或 Base64 订阅格式，包括 Shadowsocks 和基于 TCP 的 VLESS。UDP 通过 Shadowsocks 原生 UDP 或 VLESS XUDP 转发。

## 运行

使用 Go 1.27.1 或更新版本。复制配置，把 `subscription.url` 改成订阅的 HTTP(S) 地址、本地路径或 `file:///绝对路径`。

```sh
cp examples/sticky.yaml config.yaml
go build -buildvcs=false -tags with_utls ./cmd/proxy-selector
./proxy-selector -c config.yaml
```

默认在 `127.0.0.1:1080` 监听。对其他机器开放时，配置 `socks5.listen`、`socks5.username` 和 `socks5.password`。使用 `socks5h` 让域名通过节点解析。

```sh
curl --proxy socks5h://127.0.0.1:1080 https://example.com/
```

## 策略

通过 `selection.strategy` 选择策略，配置在启动时读取。`selection.options` 使用选中策略的参数。

| 策略 | 专属参数 | 行为 |
| --- | --- | --- |
| `sticky`（默认） | `ttl` 默认 `5m` | 同一目标主机的 TCP 和 UDP 优先复用此前成功的健康节点。绑定失效时按延迟选择。 |
| `lowest_latency` | `max_latency` 默认 `0s`，表示不限 | 按当前协议的延迟排序。设为正值时只尝试平滑延迟不超过上限的节点。 |
| `round_robin` | `batch_size` 默认 `1` | 按订阅顺序轮询，每个节点连续分配一批新路径。TCP 和 UDP 各用一个游标。 |
| `failover` | `failback_delay` 默认 `0s` | 按订阅顺序回退。恢复的节点在等待期内排在候选尾部。 |

四种配置见 [examples](examples/)。探测参数配置在 `selection.options.probe` 下。

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `interval` | `60s` | 两轮探测之间的等待时间。 |
| `timeout` | `5s` | 每个节点的单次 TCP 或 UDP 探测超时。 |
| `tcp_url` | `https://www.gstatic.com/generate_204` | 经节点发起 HTTP GET，收到 2xx 响应头即为成功。 |
| `udp_dns` | `1.1.1.1:53` | UDP DNS 探测服务器，格式为 IP 和端口。探测查询 `example.com.` 的 A 记录。 |

策略在启动和订阅更新后触发探测，使用 20% 的最新样本权重计算平滑延迟。首轮探测尚无成功结果时，TCP 请求会收到 SOCKS5 失败回复。运行时刷新失败会保留当前节点池，现有路径继续使用原节点。用 `-debug` 查看每个节点的探测结果。

## 验证

```sh
go test -tags with_utls ./...
go test -tags with_utls -race ./...
```
