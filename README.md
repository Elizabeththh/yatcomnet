# YatComNet

面向超算互联网的科研数据分发原型。把一份数据发布到私有 Tracker 后，多个接收端可以从已持有数据的节点并行下载。接收端在校验每一块之后即可向其他节点提供该块。发布和接收可同时将数据导入私有 IPFS 网络，获取稳定的 UnixFS CID 并固定内容。

## 安装

仓库发布后，可在 Linux 上安装命令行工具，再使用 `yatcomnet help` 查看命令。

```bash
go install github.com/Elizabeththh/yatcomnet/cmd/yatcomnet@latest
yatcomnet help
```

如需在另一个 Go 模块中记录 YatComNet 的版本，可运行：

```bash
go get github.com/Elizabeththh/yatcomnet/cmd/yatcomnet@latest
```

运行实验还需要克隆本仓库以获得 Python 脚本和 Prefect 编排代码。

## 构建

需要 Linux 和 Go 1.23 或更高版本。核心传输仅依赖 Go 标准库。使用 IPFS 时，所有参与节点安装相同版本的 Kubo 并将 `ipfs` 加入 PATH。已联调版本为 v0.34.1。

```bash
mkdir -p bin
go build -o bin/yatcomnet ./cmd/yatcomnet
go test -race ./...
```

## 分发控制台

构建后启动实时演示。浏览器打开 [http://127.0.0.1:8765](http://127.0.0.1:8765)，进入「分发监控」，点击「启动演示」。程序会在本机生成临时数据与证书，启动一个私有 Tracker、一个源节点和三个接收端。输入文件为 24 MiB，各节点完成后核对整文件 SHA-256。退出后清理本轮临时数据。

```bash
bin/yatcomnet dashboard -demo
```

节点进度显示接收端已校验的数据块。拓扑中的传输边来自接收节点上报的实际来源字节数，青色线表示接收端间供给。使用 `-benchmark results/loopback/summary.csv` 可在实验对比页查看本地生成的结果。

也可以连接已有的私有 Tracker，监控 CLI 或实验室节点发布的任务。请打开终端输出的完整地址，其中含本次启动的访问令牌。命令行证书保留在服务器侧，控制台只监听本机回环地址。跨机器查看可使用 SSH 本地端口转发。

```bash
bin/yatcomnet dashboard -identity .demo/tracker -tracker https://127.0.0.1:9443
```

## 本机三节点演示

在项目目录运行。先初始化 CA、Tracker 身份和三个节点身份。每个运行实例使用独立的成员身份。重跑演示时可以选一个新的目录名。

```bash
mkdir .demo
bin/yatcomnet network init -authority .demo/ca
for name in tracker origin east west; do
  bin/yatcomnet network issue -authority .demo/ca -name "$name" \
    -hosts 127.0.0.1 -out ".demo/$name"
done
dd if=/dev/urandom of=.demo/dataset.bin bs=1M count=32 status=none
```

终端一启动 Tracker。任务清单持久化到 `.demo/tracker-data`。终端二发布数据，记录标准输出里的 `id`，并保持进程运行。

```bash
bin/yatcomnet tracker -identity .demo/tracker -data .demo/tracker-data
```

```bash
bin/yatcomnet publish -identity .demo/origin -store .demo/origin-cache \
  -file .demo/dataset.bin
```

在另外两个终端使用发布返回的任务 ID 启动 `east` 和 `west`。同一台机器上的节点默认监听随机本地端口。可以给本机源端添加 `-limit-upload 2097152`，便于观察接收端在下载期间转发数据。

```bash
task_id=粘贴发布返回的任务ID
role=east  # 另一个终端设为 west
bin/yatcomnet fetch -identity ".demo/$role" -store ".demo/$role-cache" \
  -id "$task_id" -out ".demo/$role.bin" -keep-seeding
```

```bash
bin/yatcomnet tasks -identity .demo/tracker
bin/yatcomnet status -identity .demo/tracker -id "$task_id"
sha256sum .demo/dataset.bin .demo/east.bin .demo/west.bin
```

`status` 显示各节点已验证的数据量、上传量和最后心跳。每个 `fetch` 完成时会输出各来源提供的字节数。设置 `YATCOMNET_DEBUG=1` 可同时记录批次大小和速率估计。标准输出承载 JSON 结果，诊断日志写到标准错误。

- 中断下载后，用原 `-store` 和任务 ID 重跑 `fetch`。系统重新校验缓存并下载缺失块。输出路径必须可新建，写好后才会出现最终文件。
- 下载完成后可用 `seed -identity … -store … -id …` 重新做种。也可以使用 `fetch -keep-seeding` 让节点在完成后继续服务。
- `fetch -mode fixed` 用于固定调度对照。可用 `-peers`、`-pipeline` 和 `-max-batch` 调整来源并发、每来源未完成的 16 KiB 请求数和自适应批次上限。

## 实验室部署

1. 管理机用 `network init` 生成私有 CA 和 `swarm.key`。用实际可达的成员 IP 或 DNS 为 Tracker 和每台节点签发证书。默认 Tracker 证书名是 `tracker`，可通过客户端参数 `-tracker-name` 指定其他名称。成员机接收自己的身份目录，CA 签名私钥保存在管理机。启用 Kubo 的节点还需要收到同一份 `swarm.key`。
2. Tracker 用 `-listen 10.0.0.5:9443` 监听专网地址，各命令通过 `-tracker https://10.0.0.5:9443` 访问它。节点用 `-listen 10.0.0.6:7000 -host 10.0.0.6` 绑定并通告专网地址。
3. 节点需要互相访问各自的数据 TCP 端口。启用 Kubo 时还要开放私有 Kubo Swarm TCP 端口，Kubo RPC 监听该用户 Kubo 仓库中的 Unix socket。Tracker 和节点使用同一信任域。域内成员可查询任务并请求分块。
4. 保留节点缓存和 Tracker 数据目录。Tracker 重启后载入已有任务，在线节点通过心跳重新注册。节点退出后其在线记录约六秒过期。当前原型按网络隔离数据，支持证书有效期。成员移除需要在网络层阻断或轮换 CA 和 Swarm Key。

## 私有 Kubo

为每台节点初始化独立仓库。单机模拟需给每个 Kubo 仓库指定不同的 Swarm 端口。

```bash
bin/yatcomnet kubo init -repo .demo/ipfs-origin -swarm-key .demo/ca/swarm.key \
  -listen 127.0.0.1 -swarm-port 4101
bin/yatcomnet kubo init -repo .demo/ipfs-east -swarm-key .demo/ca/swarm.key \
  -listen 127.0.0.1 -swarm-port 4102
```

在独立终端分别运行 `bin/yatcomnet kubo daemon -repo .demo/ipfs-origin` 和 `bin/yatcomnet kubo daemon -repo .demo/ipfs-east`。用 `kubo id -repo .demo/ipfs-origin` 查看源节点私有 TCP multiaddr，再建立连接。

```bash
bin/yatcomnet kubo connect -repo .demo/ipfs-east \
  -peer /ip4/127.0.0.1/tcp/4101/p2p/替换为源节点PeerID
```

发布时使用 `publish -kubo-repo .demo/ipfs-origin …`，任务会包含 CID。接收端可用 `fetch -kubo-repo .demo/ipfs-east …` 下载并固定相同 CID，也可用以下命令直接从 IPFS 私网取回文件。

```bash
bin/yatcomnet kubo restore -repo .demo/ipfs-east -identity .demo/east \
  -id "$task_id" -out .demo/restored.bin
```

测试真实 Kubo 节点间的 Bitswap 下载和不同密钥的握手拒绝。

```bash
YATCOMNET_KUBO_TEST=1 go test -race ./...
```

## 实验

### 本机与 NetEm

`scripts/` 提供独立的实验入口。先按前文构建 `bin/yatcomnet`。回环实验需要 Python 3.11 及以上和 curl。

```bash
python3 scripts/benchmark.py --nodes 1,3 --size-mib 8 --repeat 1 \
  --modes http,fixed,adaptive --out results/loopback
```

Linux NetEm 实验需要创建网络命名空间和配置流量控制的权限，以及 iproute2、ping、curl。SCP 对照还要求 OpenSSH 客户端和服务端。

```bash
sudo python3 scripts/benchmark.py --netem --nodes 1,10,50 --rtt-ms 50,100 \
  --size-mib 32 --repeat 3 --rate-mbit 100 --slow-mbit 25 --loss-pct 0.02 \
  --modes http,fixed,adaptive --out results/netem
```

结果目录中的 `summary.csv` 汇总每轮指标，`trials.jsonl` 保留各接收端的完成时刻和来源字节数。脚本用 SHA-256 校验接收文件。扩展场景和多机实验的参数可分别通过 `python3 scripts/scenarios.py --help`、`python3 scripts/extended_bench.py --help` 和 `python3 scripts/lan_bench.py --help` 查看。`extended_bench.py` 运行时需要 libtorrent 的 Python 绑定和通过 `--ipfs-bin` 指定的 Kubo 二进制。

### Prefect 编排

`exp/` 提供 Prefect 流程、实验矩阵和制图脚本。依赖通过 uv 安装，需要 Python 3.14 及以上。运行前先在项目根目录构建 Linux 二进制。

```bash
cd exp
mkdir -p _running
uv sync --locked
uv run --locked --no-sync python -m unittest discover -s tests
uv run --locked --no-sync python -m _run.yatcomnet --help
```

可使用现有 Prefect Server，或在 `exp/` 中运行 `uv run --locked --no-sync prefect server start`。默认 API 端口是 10000。针对部署运行，在相应主机上准备 `default`、`a100` 和 `mi100` Process Work Pool 与 worker，再执行：

```bash
uv run --locked --no-sync python -m _run.yatcomnet deploy
```

可先用本机回环实验验证编排流程。保持 Prefect Server 运行，从 `exp/` 执行：

```bash
printf '%s\n' '{"simulate":false,"nodes":[1],"modes":["http","adaptive"],"size_mib":1,"repeat":1}' > _running/smoke.json
uv run --locked --no-sync python -m _run.yatcomnet netem --debug --params _running/smoke.json
```

用 `distribute --params _running/cluster.json` 提交多机实验。参数包含 `hosts`、`origin`、`size_mib`、`repeat` 和 `timeout_s`。每台主机的配置至少提供可达的 `address`、Go 二进制路径 `binary` 及成员证书目录 `identity_dir`。成员证书名与 `hosts` 中的键相同，源主机另需 Tracker 证书。使用 SSH 的主机需配置 `ssh: true`、对应的 SSH 别名和远端可达的 `prefect_api_url`。

综合实验可用 `uv run --locked --no-sync python -m _run.yatcomnet.suite --help` 查看实验组、Docker 镜像和 Kubo 路径等参数。完成后运行 `uv run --locked --no-sync python -m _run.yatcomnet plot`，从本轮清单生成图表。默认实验结果写入 `exp/_running/yatcomnet/`。
