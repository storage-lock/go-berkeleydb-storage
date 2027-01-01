# Changelog

## v0.2.3
_发布日期：2027-01-01_

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25

## v0.2.2
_发布日期：2026-12-30_

- build: 依赖对齐到 go-storage v0.2.0 / go-storage-lock v0.3.8

## v0.2.0

### 新增：真实实现（此前是空壳占位）

基于嵌入式 B+ 树（`go.etcd.io/bbolt`，BerkeleyDB 的纯 Go 等价物）实现：
`CreateWithVersion` / `UpdateWithVersion` / `DeleteWithVersion` / `Get` / `List`。
CAS 由 bbolt 的**单写事务**保证——"读-比较-写"在同一排他事务内完成，
不再是用 sync.Mutex 保护空壳那种只在本进程内成立的假互斥。

**能力边界（如实声明）**：嵌入式数据库的锁只对同机打开同一文件的进程有效，
不能跨机器。跨机器协调请用 mysql/redis/etcd/cloud。不自称 CapabilityReliableTime，
需注入 TimeProvider。

验证：10 项语义测试全 PASS（含并发创建恰好 1 个成功）。

## v0.0.2
_发布日期：2026-10-24_

- build: require published go-events v0.0.5

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace

## v0.2.1
_发布日期：2026-12-30_

### 变更

- 依赖 go-storage v0.1.1 / go-storage-lock v0.3.2（抽象层契约收口）

