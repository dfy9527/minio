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

默认关闭。原生集群无需配置容量变量。Pebble 仅支持单节点、单存储池、一个或多个新建的非版本桶。建桶前同时配置 MINIO_CAPACITY_BUCKET（逗号分隔，例如 photos,documents）和 MINIO_CAPACITY_PATH（独立持久卷上的绝对目录），所有桶共享一个 Pebble 数据库。重启可调整顺序或追加新桶，保留已登记的桶和原索引。多节点或多池显式启用会拒绝启动。

旧的 --dir-usage-init 参数仅为启动兼容保留，不再扫描存量对象。升级前暂停提交批量删除，让旧版完成压缩清单的消费和物理清理。如仍有旧版压缩清单，新版会拒绝启动，请使用原版本继续处理后再升级。早期扫描统计索引不会自动迁移，请勿将新索引直接用于已有数据的桶。

使用 DataUsageInfo 管理权限和 SigV4 签名调用 POST /minio/admin/v3/directory-usage。请求可为单个对象或数组，例如：

```json
{"bucket":"photos","prefixes":["","team/","team/album/"]}
```

返回各前缀的 size（原始字节数）和 count（文件数）。批量查询中未配置的桶标记为 uninitialized。未启用统计时查询返回 HTTP 501。

普通上传、覆盖和删除在对象操作完成且有序变更日志可靠落盘后返回。容量查询只读取已提交快照。单个消费者按序处理，每批最多 1000 条日志，空闲时等待 200 ms，有积压则连续消费。200 ms 不是延迟上限。重启回放未结束或核对失败期间，统计可能暂不可用，受管桶会拒绝新的变更。不要在停用统计期间写入受管桶后再复用旧索引。

### 批量删除 SDK 对接规范

由可信服务端使用 Root 凭证，按现有 MinIO Admin 的 SigV4 方式签名。不要向手机端分发 Root 凭证。调用示例（展示签名前的 JSON）。

```http
POST /minio/admin/v3/directory-delete
Content-Type: application/json
Idempotency-Key: 550e8400-e29b-41d4-a716-446655440000

[
  {"Bucket":"photos","Paths":["team/album/","team/cover.jpg"]},
  {"Bucket":"documents","Paths":["archive/"]}
]
```

1. 业务只传桶名和路径数组，单桶也用数组。每组至少一个路径，桶必须已配置、已初始化且未开启版本控制。以 / 结尾表示目录，其他表示单个文件。禁止空路径和桶根 /。使用原始对象名，保留大小写，不做路径清理或 URL 二次编码。
2. MinIO 统一排序，合并同桶重复项并去除已选目录覆盖的子项。不同桶的同名路径独立。单次共 1 至 100 万项，去重前每个路径最多 1024 个 UTF-8 字节。传输体、解压后的 JSON、路径字节总数分别不超过 128 MiB。
3. SDK 可在 JSON 达到 1 MiB 时尝试 gzip 快速压缩，变小则添加 Content-Encoding: gzip。先压缩再签名，Content-Length 和 x-amz-content-sha256 使用最终传输字节。签名后不得重编码。
4. SDK 建议为每次新操作生成 UUID，放在 Idempotency-Key 请求头并参与签名。超时或断连时复用原值和相同清单，可改变顺序和压缩方式。相同 ID 对应不同规范化清单会被拒绝。省略该头时服务端自动生成 ID，此时不要自动重试，以免删除同名新上传对象。兼容旧单桶请求体 Bucket、RequestID、Prefix、Keys。
5. 任一组校验失败则整单拒绝。HTTP 200 和纯文本 success 表示所有桶的删除日志和请求幂等记录已在一次 Pebble 同步提交中持久化。每个去重后的目标写一条日志，目录无需展开。与普通变更共用消费队列，每批最多处理 1000 条，查询可能看到部分批次的结果。物理清理在整单扣减完成后启动，清理前对象仍可能经 S3 读取。

## 归档读取

- 普通 ZIP、TAR、TAR.GZ、TGZ 可通过 `GET /example/archive.tar/inside/test.txt?extract=true` 读取，或使用请求头 `X-Minio-Extract: true`。签名时包含查询参数。列出包内文件还需桶列表和归档读取权限。
- 历史 SM4-CTR 加密归档需在对象元数据中标记 `x-amz-meta-secret: tar` 或 `zip`。客户端直接请求 `GET /example/data.enc/inside/test.txt`，无需 extract 参数。必须有请求路径和实际归档的读取权限。普通同名对象优先。直接下载 data.enc 返回密文。
- 只在可信来源的归档上启用解密。并行解密可用 MINIO_DECRYPT_PARALLEL_ENABLED 调整。密钥更新后重建容器加载新的环境变量。

## 优化版验证

- 加密 ZIP 读取使用 Go 标准库检查文件头和数据，额外验证长度与 CRC32。解析目录及定位归档尾部时允许累计读取 32 MiB，超过限制会拒绝提取。CRC32 不能提供密码学认证。响应中途发现损坏时不会补齐 Content-Length，调用方应将短读视为失败。
- 加密 TAR 并行解密按偏移输出，单请求中等文件最多 8 个缓冲块，大文件最多 4 个。请求持有归档读锁，同名覆盖需等待。
- 使用 `go test -mod=readonly -tags=integration -v -count=1 -timeout=9m ./buildscripts/minio-plus` 在 Docker 中启动四个临时节点，验证并发写入、单节点停止及重新加入。测试使用 Go 标准库和 MinIO Go SDK 签名，通过 Docker CLI 管理临时容器。默认测试 minio-plus:latest，可通过 PLUS_IMAGE 指定其他标签。
