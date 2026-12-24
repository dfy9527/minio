# 容量索引本机对照与复测说明

基线为 `d24a9ea3e`。Windows amd64，Go 1.24.8，`prepareErasure(ctx, 4)` 使用同一台主机上的四个临时目录，不是四块独立磁盘。直接调用对象层，无 HTTP/TLS；“关闭”指同版本禁用容量统计，并非另一份上游发行版。默认 Go 为 386，且本机已展开的部分汇编头无法编译；使用本机模块发行包在临时目录重新展开 Go amd64 与同版本 simdjson-go v0.4.5，以临时 modfile 指向后者。未修改仓库依赖或系统配置。未配置可用的 C 编译器，未完成 race 检查。

## 上传与可见性

每组预热一轮，再轮换三种构建的运行次序，取三轮中位数。吞吐单位为对象/秒；延迟为本轮上传全部返回后，观察到目录数量和字节正确的等待时间，10 ms 轮询，不是逐对象延迟分位数。热点覆盖大小相同，不能用总量判断最后一笔是否已追平。

|对象/并发/请求|关闭|旧版|改造|旧→新追平 ms|旧→新上传 P95 ms|旧→新段数|旧→新回查数|
|---|---:|---:|---:|---:|---:|---:|---:|
|1 KiB / 1 / 80|235.7|68.3|90.3|62→46|41.38→13.00|80→80|80→0|
|1 KiB / 16 / 512|472.7|246.9|325.1|298→86|103.85→61.00|214→220|512→0|
|64 KiB / 16 / 256|511.0|268.8|341.1|375→130|155.97→181.77|118→102|256→0|
|1 MiB / 8 / 64|221.9|136.4|170.8|146→55|106.27→97.34|49→37|64→0|
|1 KiB / 16 / 256，16 个热点键|253.2|149.5|158.6|不适用|233.00→236.19|205→172|32→32|

本机波动明显，例如关闭统计的 64 KiB 三轮分别为 182.9、511.0、749.4。不能据此推断生产吞吐。试验 0、250 µs、1、4、8 ms 合批等待。4/8 ms 减少段数，但 512 个 1 KiB 请求的中位吞吐分别为 267.3、282.8，未显示继续延长等待的稳定收益。保留 1 ms，空闲消费者被唤醒时聚合 100 ms，已有积压不等待。小对象吞吐没有达到关闭容量的 90%，尤其串行请求仍须独立仲裁。分布式写入不使用单机结果缓存，不能套用零回查结果。

## 消费和删除

- 1,024 个真实 1 字节对象，16 并发先写入再排空（含登记段确认）。三轮写入 299.6 / 257.1 / 103.1，排空 1,431.6 / 1,397.4 / 974.5 个/秒。是短时积压实验，不代表持续并发能力。
- 同组逐键删除任务受理 15–17 ms，从提交开始至逻辑归零 27 / 29 / 257 ms。物理清理与 64 个新对象写入并行，至二者完成 2.21 / 2.38 / 3.77 秒。每轮 64 次快照加锁、打开 manifest 和根目录查询，轮内 P95 为 1.00–1.14 ms，P99 为 31.52–42.86 ms。结束后排空新增登记，独立 Walk 核对仅余 64 个新对象。先前串行/四路对照各两轮，清理阶段为 3.54–3.95 / 2.48–2.62 秒，前台 64 次写查为 0.87–0.91 / 0.81–1.08 秒，后台并发对前台影响仍需长测。
- **百万条合成索引，非百万真实对象**：100 万条 64 字节逻辑记录、每目录 1,000 条；真实 Pebble 和四目录纠删码持久化。原逐键 Get 扣减 49.03 秒，附 CPU 采样复跑 46.51 秒，主要耗时在 Pebble 点查与系统读取。复用迭代器后两轮建索引 4.01 / 4.02 秒，受理 1.33 / 1.13 秒，扣减 5.28 / 5.41 秒。校验 100 万条及 64,000,000 字节扣减、根归零、任务进入 cleaning。未测试百万真实对象物理清理、上亿存量全量检查点或多机崩溃。

## 复测

使用可用的 64 位 Go 环境以及独立临时盘，先确保临时盘有足够空间（本轮百万测试启动前要求至少 8 GiB）。仓库根执行，下列为 PowerShell 示例。对照旧版时在独立基线工作树只复制 `capacity_compare_test.go` 中 `TestCapacityDrainAndClean` 之前的公共计数器和 `TestCapacityCompare`，删除未使用的 `strconv` 导入。三种模式按轮换次序交错运行，每次 `-count=1`。

```powershell
$env:MINIO_TEST_CAPACITY_COMPARE='native' # 改为 on 测启用统计
 go test -vet=off ./cmd -run '^TestCapacityCompare$' -v -count=1
Remove-Item Env:MINIO_TEST_CAPACITY_COMPARE
$env:MINIO_TEST_CAPACITY_PERF='1'
 go test -vet=off ./cmd -run '^TestCapacityDrainAndClean$' -v -count=3
Remove-Item Env:MINIO_TEST_CAPACITY_PERF
$env:MINIO_TEST_CAPACITY_SYNTHETIC='1000000'
 go test -vet=off ./cmd -run '^TestCapacitySyntheticDelete$' -v -count=1
Remove-Item Env:MINIO_TEST_CAPACITY_SYNTHETIC
 go test -vet=off ./cmd -run '^Test(DirUsage|Capacity|SharedCapacity|UsageWAL|NormalizeDelete|ErasureDeleteObject|DeleteObjectsVersioned|PutObjectNoQuorum|CompleteMultipartUploadConditional|PutObjectConditional|ObjectCompleteMultipartUpload|RepeatPutObjectPart)' -count=1
```

40 项 Go 顶层回归测试通过。故障注入覆盖登记失败、取消、确认失败重放、任期切换、索引增量缺失及回退、任务中断、替代对象、部分掉盘与仲裁错误；不等于多机断电实测。生产验收还应记录持续混合流量、分片完成、尾延迟、积压年龄、全量检查点、冷恢复时间和资源开销。
