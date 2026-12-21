# MinIO Plus

## 从 GitHub 获取离线镜像

将改动提交至 Fork 默认分支后，在 GitHub Actions 中启用工作流，打开 **Build MinIO Plus**，点击 **Run workflow**。成功后下载名为 `minio-plus` 的 Artifact 并解压。推送 `v1.0.0` 这样的版本标签也会触发构建，并将两个 tar 和 SHA256SUMS 发布到 GitHub Releases。发布任务需要仓库允许 Actions 写入 Contents。

每个 tar 包含 `minio-plus:latest` 和版本标签。手动构建使用提交哈希前 12 位，发布构建使用 Git 标签。工作流会编译 Linux 二进制、构建镜像、重新导入、检查架构并启动容器，ARM64 使用 QEMU。

## 导入与运行

在包含全部产物的目录检查完整性。按 Docker 服务端架构选择一个 tar。同一主机导入另一个架构会重新指向同名标签。

```bash
sha256sum -c SHA256SUMS
docker info --format '{{.Architecture}}'
# x86_64
docker load -i minio-plus-linux-amd64.tar
# aarch64 环境改用 docker load -i minio-plus-linux-arm64.tar
```

在部署主机单独创建 minio.env 并限制读取权限。填写 MINIO_ROOT_USER 和 MINIO_ROOT_PASSWORD。需要读取已有 SM4 归档时，另填 MINIO_SM4_CTR_SECRET_KEY 和 MINIO_SM4_CTR_SECRET_IV，均为与历史数据匹配的 32 位十六进制字符串。不要把密钥提交到 Git、构建日志或镜像。旧 CTR 格式仅供兼容，缺少完整性验证，不应使用同一密钥和 IV 加密多份新数据。

```bash
docker run -d --name minio-plus \
  -p 9000:9000 -p 9001:9001 \
  -v /data/minio:/data --env-file minio.env \
  minio-plus:latest server /data --console-address ":9001"
curl -f http://127.0.0.1:9000/minio/health/ready
```

## 目录容量

容量统计默认开启。每个节点都可受理对象变更和批量删除。当前 Leader 在第一块本地数据盘的 `.minio.sys/capacity-pebble-v2` 下维护一个 Pebble 索引，按桶隔离。无需配置目录或桶名。首次启动自动为存量桶建立基线，保留 `--dir-usage-init` 仅供兼容。

集群 WAL 在文件变更前登记。Leader 等操作结束后，按桶和路径合并日志，核对当前对象状态。容量变更以绝对值增量保存，随任务游标一起切换桶清单。确认集群发布成功后才回收输入日志。重启时按清单顺序恢复，UUID 不用于排序。普通写入仍需集群具备写仲裁并能持久化日志。

每分钟检查快照。存在增量时，满 128 个增量块或距离上次快照达到 10 分钟后，从 Pebble 一致性视图按桶导出快照，每块最多 4096 条。保留前一代和衔接增量。恢复时校验块内容，当前快照损坏可尝试上一代。若没有完整恢复链，容量服务保持不可用，避免返回错误的零值。

查询由接入节点转发给 Leader。选主、索引恢复期间可能返回 HTTP 503。正常对象操作仍可通过集群日志登记。首次迁移会读取原共享分片，在新快照发布后回收旧分片。新格式不支持旧程序写入，同一集群应统一升级，避免混用新旧版本。

使用 DataUsageInfo 管理权限和 SigV4 签名调用 POST /minio/admin/v3/directory-usage。请求可为单个对象或数组，例如：

```json
{"bucket":"photos","prefixes":["","team/","team/album/"]}
```

返回各前缀的 size（原始字节数）和 count（文件数）。尚未建立基线的桶标记为 uninitialized。普通上传、覆盖和删除通过共享 WAL 登记，后台刷新统计快照，查询存在异步延迟。

### 批量删除 SDK 对接规范

由可信服务端使用 Root 凭证按 MinIO Admin SigV4 签名调用 POST /minio/admin/v3/directory-delete，不要向手机端分发 Root 凭证。迁移后的请求格式为单桶对象：

```json
{"Bucket":"photos","RequestID":"550e8400-e29b-41d4-a716-446655440000","Keys":["team/album/","team/cover.jpg"]}
```

1. RequestID 使用规范 UUID；超时重试必须复用同一 ID 和相同规范化路径。相同 ID 对应不同路径会拒绝。Keys 为空可查询任务进度。
2. Prefix 可选且必须以 / 结尾；Keys 以 / 结尾表示目录，否则表示文件。禁止空路径、桶根和版本桶。每单最多 100 万路径，请求体及路径总字节数不超过 128 MiB。
3. 路径排序去重后每 4096 条保存一个不可变分片；受理前先写任务票据，发布失败的未引用分片由后台回收。
4. 提交删除成功仅返回 JSON 字符串 `"success"`，HTTP 成功表示任务已持久化受理，不表示容量已更新或物理删除完成；参数错误或受理失败仍返回错误。重试继续复用原 RequestID。Keys 为空的进度查询仍返回任务 ID、状态、Total、Applied、Cleaned、Bytes、Files。每次请求仅处理一个桶。
5. 容量消费每批最多 1000 路径，从 Pebble 查询目标，按批提交容量变化和任务进度。空闲每 200 ms 检查任务票据，有积压连续消费。容量扣减完成后开始物理清理，按批对账并持久化清理进度，故障后允许重放未提交的一批。清理前对象仍可能经 S3 读取。同名新文件通过共享删除时间边界保护。

## 归档读取

- 普通 ZIP、TAR、TAR.GZ、TGZ 可通过 `GET /example/archive.tar/inside/test.txt?extract=true` 读取，或使用请求头 `X-Minio-Extract: true`。签名时包含查询参数。列出包内文件还需桶列表和归档读取权限。
- 历史 SM4-CTR 加密归档需在对象元数据中标记 `x-amz-meta-secret: tar` 或 `zip`。客户端直接请求 `GET /example/data.enc/inside/test.txt`，无需 extract 参数。必须有请求路径和实际归档的读取权限。普通同名对象优先。直接下载 data.enc 返回密文。
- 只在可信来源的归档上启用解密。并行解密可用 MINIO_DECRYPT_PARALLEL_ENABLED 调整。密钥更新后重建容器加载新的环境变量。

## 优化版验证

- 加密 ZIP 读取使用 Go 标准库检查文件头和数据，额外验证长度与 CRC32。解析目录及定位归档尾部时允许累计读取 32 MiB，超过限制会拒绝提取。CRC32 不能提供密码学认证。响应中途发现损坏时不会补齐 Content-Length，调用方应将短读视为失败。
- 加密 TAR 并行解密按偏移输出，单请求中等文件最多 8 个缓冲块，大文件最多 4 个。请求持有归档读锁，同名覆盖需等待。
- 使用 `go test -mod=readonly -tags=integration -v -count=1 -timeout=9m ./buildscripts/minio-plus` 在 Docker 中启动四个临时节点，验证并发写入、单节点停止及重新加入。测试使用 Go 标准库和 MinIO Go SDK 签名，通过 Docker CLI 管理临时容器。默认测试 minio-plus:latest，可通过 PLUS_IMAGE 指定其他标签。
