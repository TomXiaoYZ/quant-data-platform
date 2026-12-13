# QDP 部署

## 本地 Compose

从仓库根目录运行。变量名见 `compose/.env.example`。向当前进程注入本地凭据，
其中 PostgreSQL 密码须可直接用于 URL（例如仅含十六进制字符），两个签名相关的值
分别使用独立的 64 位十六进制字符串。PostgreSQL 和迁移容器均留在 Compose 网络中。

```sh
docker compose -p qdp-local -f deploy/compose/docker-compose.yml config --quiet
docker compose -p qdp-local -f deploy/compose/docker-compose.yml up --build -d
docker compose -p qdp-local -f deploy/compose/docker-compose.yml ps -a
curl --fail http://127.0.0.1:8080/readyz
```

| 服务 | 当前运行行为 | 内存上限 |
| --- | --- | --- |
| `postgres` | PostgreSQL 16 Alpine | 512 MiB |
| `qdp-init` | 使用平台目录迁移账本执行幂等迁移，成功退出后启动其余 QDP 服务 | |
| `qdp-serve` | `serve,query`，HTTP 和 Flight 仅映射至宿主机回环地址 | 1800 MiB |
| `qdp-worker` | `etl,maintainer`，ETL 为待命状态 | 1200 MiB |
| `qdp-runner` | `ingest`，执行流 WAL 压实，OOM 调整值为 -900 | 256 MiB |

当前版本的 `qdp-runner` 后续补齐 7×24 录制和模拟盘。服务端以 `/readyz` 检查
数据库可用性和角色状态，worker 和 runner 的健康检查覆核进程存活状态。
`qdp-state` 保存湖仓文件与查询溢出文件，`postgres-data` 保存目录。
`docker compose -p qdp-local -f deploy/compose/docker-compose.yml down` 停栈并保留卷。
确认卷内容可丢弃时加 `-v`，会同时删除本项目的目录与湖仓数据。

## GCP 与 AWS

两套模板各使用两个独立的 VM、VPC 和实例身份。研究机均为 4 GiB，实盘机均为 2 GiB。
研究机可以主动访问外部数据源，GCP 的 SSH 仅由 IAP 放行，AWS 的管理走 Session Manager。
GCP 实盘通过 Cloud NAT 使用固定 IP，AWS 实盘使用 Elastic IP。模板默认预留地址，也可
在对应变量里填写已有区域地址名称或分配 ID。两台实盘机均无入站放行规则。

将对应目录的 `terraform.tfvars.example` 复制到受控位置后填写，保留变量文件与状态在
私有环境。预先启用 GCP Compute Engine、IAP、OS Login、IAM、Cloud Storage 和
Secret Manager API，并为研究操作者提供项目和实例查询权限。AWS 研究操作者需要
限定到研究实例的会话权限。AWS 模板使用配有 SSM Agent 的 ARM64 Amazon Linux 2023。
需要与现有云环境对接时，由操作者核对组织级防火墙、IAM、配额、区域及镜像配置。

三只桶分别存放湖仓、各自使用独立对象名的新入站信箱消息、以及实盘回执。两侧桶均
限制公开访问、开启版本控制，保留非当前版本 30 天，并在 7 天后中止未完成的分片上传。
研究身份可管理湖仓对象、投递信箱和读取回执。实盘身份可读取信箱、写入回执和读取
自己那一个 Secret Manager 密钥对象。密钥负载由操作者通过云端受控入口注入，Terraform
仅维护容器及授权。

当前仓库提供可静态编译的 `qdp-exec` 库。实盘可执行入口由私有策略仓链接该库后随
单独的启动镜像注入，或者等 M5 发行。通过 `live_boot_image` / `live_ami_id` 指定该镜像。

## 无云凭据验证

需 Python 3.11+、Docker Compose v2 和 Terraform 1.8+。验证脚本把 Terraform 初始化与
故障注入放在自动清理的临时目录内，使用本地验证并下载公开 provider。

```sh
python3 -m pip install -r deploy/tests/requirements.txt
python3 deploy/tests/validate_deploy.py
```
