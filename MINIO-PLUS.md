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

历史数据首次部署或手动重建时，在启动命令末尾追加 `--dir-usage-init`。这是布尔开关，`/data` 是 MinIO 存储路径。日常启动去掉开关。新建桶自动从空索引开始。

- 全量重建扫描所有桶。每个桶重建时会暂停该桶写入，查询仍可读上一次成功快照。建议在维护窗口操作。累计约 8 MiB 的估算记录后将中间结果分批写入本机临时文件，按分片合并。请为 TMPDIR 预留足够的空间并限制访问。内存仍受最大分片和目录深度影响。成功后切换清单，失败保留原清单并重试。
- 所有节点应先升级到相同版本并同步时钟。推荐仅在一个节点带开关。分布式锁串行化重建，观察到相同完成标记的并发启动共享一次重建。滚动重启请让各节点设置相同的 MINIO_DIR_USAGE_INIT_ID，例如 rebuild-001。下一轮换新 ID。未设置时，在上一轮完成之后再次带开关启动会触发新一轮。
- 变更提交前批量持久化 WAL，首次写日志失败会换一个对象名重试，两次都失败时对应写入会失败。写入节点合并本机完成的批次，按对象当前状态更新各级目录并在发布后清理日志。主节点负责重放遗漏的日志。失败批次保留重试，空闲每 500 ms 检查日志，积压或节点离线时延迟会增加。故障切换期间查询可能超时，请重试。不要手动删除 .minio.sys 中的日志或快照。
- 统计当前可见对象的逻辑字节数和对象数，不包含历史版本、纠删码冗余或归档内部虚拟路径。

### 多桶批量查询

使用具备 DataUsageInfo 管理权限的凭证，对 `POST /minio/admin/v3/directory-usage` 进行 S3 SigV4 签名。请求体为 JSON 数组。

```json
[
  {"bucket":"test","prefixes":["","hls_test/"]},
  {"bucket":"video","prefixes":["2026","2026/12/"]}
]
```

响应示例

```json
[
  {"bucket":"test","status":"ready","items":[{"prefix":"","size":982229011,"count":2398},{"prefix":"hls_test/","size":982229011,"count":2398}]},
  {"bucket":"video","status":"ready","items":[{"prefix":"2026/","size":204800,"count":100},{"prefix":"2026/12/","size":102400,"count":50}]}
]
```

- 请求数组和每组 prefixes 都不能为空。空字符串代表桶根目录，其他前缀自动补齐末尾的 /。目录不存在时 size 和 count 均为 0。size 单位为字节，count 为对象数。
- 按输入顺序返回，重复桶和前缀均保留。每个桶读取同一份快照，跨桶不保证同一时刻。每个请求最多并发处理 8 个桶。每桶最多并行读取 16 个目录分片，每个节点的查询合计最多同时读取 32 个目录分片。请求中的桶和目录数量没有上限。
- 同一请求内，同桶的重复目录合并查询，每个涉及的分片最多读取一次。提取结果后释放分片引用，不跨请求缓存。重复查询会重新读取索引，大批量请求仍需内存保存前缀和返回结果。升级无需重建索引或新增配置。
- 合法批量请求返回 HTTP 200。桶不存在、未初始化或查询失败时，该组只返回 bucket 和 status，分别为 not_found、uninitialized 或 error。签名错误或参数非法时整个请求失败。
- 接口不设桶数、前缀数和专用请求体大小上限。通用 HTTP 限制、代理配置和服务器内存仍然适用。

### 兼容单桶查询

请求仍可传入单个对象 `{"bucket":"example","prefixes":["","a/","a/b/"]}`。就绪时返回原有的 status、generation、updatedAt 和 items。updatedAt 是快照更新时间。未建立索引时返回 `{"status":"uninitialized"}`。单桶错误保留原有 HTTP 状态码。

### 目录查询基准

运行 `go test -mod=readonly ./cmd -run '^$' -bench '^BenchmarkDirUsage$' -benchmem -benchtime=5x -count=2`。以下为 Windows AMD64、i5-13500HX、GOMAXPROCS=4 的两轮均值。每轮预热一次，再重复查询相同目录。使用内存对象层，包含清单和分片 JSON 解码，不含实际磁盘、网络和 HTTP 序列化。单目录场景从 1 万个目录中查 1 个，其余场景查询全部目录。

| 目录数 | 原版 → 新版耗时 (ms) | 累计分配 (MB/次) | 目录分片读取次数 |
| ---: | ---: | ---: | ---: |
| 1 | 0.397 → 0.378 | 0.280 → 0.284 | 0 → 1 |
| 10,000 | 4.27 → 7.73 | 2.90 → 4.82 | 0 → 1,024 |
| 50,000 | 21.33 → 32.61 | 10.88 → 20.81 | 0 → 1,024 |
| 100,000 | 127.26 → 65.24 | 50.81 → 41.99 | 1,024 → 1,024 |

原版为移除缓存前的多桶实现。前 3 组预热后可复用原缓存，10 万目录超过原缓存容量。取消缓存会增加重复查询的读取量，实际耗时取决于存储环境。累计分配量不代表峰值或常驻内存。

## 归档读取

- 普通 ZIP、TAR、TAR.GZ、TGZ 可通过 `GET /example/archive.tar/inside/test.txt?extract=true` 读取，或使用请求头 `X-Minio-Extract: true`。签名时包含查询参数。列出包内文件还需桶列表和归档读取权限。
- 历史 SM4-CTR 加密归档需在对象元数据中标记 `x-amz-meta-secret: tar` 或 `zip`。客户端直接请求 `GET /example/data.enc/inside/test.txt`，无需 extract 参数。必须有请求路径和实际归档的读取权限。普通同名对象优先。直接下载 data.enc 返回密文。
- 只在可信来源的归档上启用解密。并行解密可用 MINIO_DECRYPT_PARALLEL_ENABLED 调整。密钥更新后重建容器加载新的环境变量。

## 优化版验证

- 加密 ZIP 读取使用 Go 标准库检查文件头和数据，额外验证长度与 CRC32。解析目录及定位归档尾部时允许累计读取 32 MiB，超过限制会拒绝提取。CRC32 不能提供密码学认证。响应中途发现损坏时不会补齐 Content-Length，调用方应将短读视为失败。
- 加密 TAR 并行解密按偏移输出，单请求中等文件最多 8 个缓冲块，大文件最多 4 个。请求持有归档读锁，同名覆盖需等待。
- 用 `go test ./cmd -run '^$' -bench '^BenchmarkDirUsageMillion$' -benchtime=1x` 测试百万条模拟索引的分批归并。该基准不包含真实对象扫描与集群写入。
- 使用 `go test -mod=readonly -tags=integration -v -count=1 -timeout=9m ./buildscripts/minio-plus` 在 Docker 中启动四个临时节点，验证并发写入、单节点停止及重新加入。测试使用 Go 标准库和 MinIO Go SDK 签名，通过 Docker CLI 管理临时容器。默认测试 minio-plus:latest，可通过 PLUS_IMAGE 指定其他标签。
