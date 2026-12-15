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

- 全量重建扫描所有桶。每个桶重建时会阻塞该桶写入和统计查询，大桶可能导致请求超时，建议在维护窗口操作。内存需求随桶内对象和目录数量增长。成功后切换清单，失败保留原清单并重试。
- 所有节点应先升级到相同版本并同步时钟。推荐仅在一个节点带开关。分布式锁串行化重建，启动时间不晚于同一次成功完成时间的节点共享结果。重建完成后再次带开关启动会触发新一轮。
- 变更提交前批量持久化 WAL，日志不可用时对应写入会失败。后台消费者按对象当前状态更新各级目录并在发布后清理日志。空闲每 500 ms 检查日志，积压时延迟会增加。不要手动删除 .minio.sys 中的日志或快照。
- 统计当前可见对象的逻辑字节数和对象数，不包含历史版本、纠删码冗余或归档内部虚拟路径。

使用具备 DataUsageInfo 管理权限的凭证，对以下请求进行 S3 SigV4 签名。每次查询一个桶，支持 1 至 1000 个前缀，空字符串代表根目录。

```http
POST /minio/admin/v3/directory-usage
Content-Type: application/json

{"bucket":"example","prefixes":["","a/","a/b/"]}
```

未建立索引时返回 `{"status":"uninitialized"}`。就绪时返回 status、generation、updatedAt 和 items。每项包含 prefix、size（字节）和 count。updatedAt 是快照更新时间，不表示队列已清空。

## 归档读取

- 普通 ZIP、TAR、TAR.GZ、TGZ 可通过 `GET /example/archive.tar/inside/test.txt?extract=true` 读取，或使用请求头 `X-Minio-Extract: true`。签名时包含查询参数。列出包内文件还需桶列表和归档读取权限。
- 历史 SM4-CTR 加密归档需在对象元数据中标记 `x-amz-meta-secret: tar` 或 `zip`。客户端直接请求 `GET /example/data.enc/inside/test.txt`，无需 extract 参数。必须有请求路径和实际归档的读取权限。普通同名对象优先。直接下载 data.enc 返回密文。
- 只在可信来源的归档上启用解密。并行解密可用 MINIO_DECRYPT_PARALLEL_ENABLED 调整。密钥更新后重建容器加载新的环境变量。
