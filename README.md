# 探店笔记 · 本地生活服务社区

一个本地生活服务社区的后端单体应用：用户浏览探店笔记与商铺、关注他人、领券核销，并在秒杀活动中抢购优惠券。

项目主体基于公开教程实现，**核心工作是对秒杀链路的重构与验证**：把「时间窗口校验 + 库存扣减 + 一人一单」合并为单个 Lua 脚本原子执行，用 Redis Stream 做异步削峰落库，再以数据库唯一索引兜底，并用 JMeter 完整压测过超卖、重复下单与消息丢失三类问题。

技术栈：`Spring Boot 2.3` · `MyBatis-Plus 3.5.5` · `MySQL` · `Redis` · `Lua` · `JMeter`

---

## 1. 这个项目做了什么

### 1.1 业务能力

| 模块 | 说明 |
| --- | --- |
| 用户认证 | 手机号验证码登录，双拦截器（`RefreshTokenInterceptor` 续期 + `LoginInterceptor` 鉴权），登录态以 Hash 存在 Redis |
| 商铺查询 | 按类型分页、按 ID 查询详情，走 Redis 缓存 |
| 探店笔记 | 发布、详情、点赞、点赞排行榜（`ZSet`）、按时间线滚动分页 |
| 用户关注 | 关注/取关、是否关注、共同关注（`SINTER`） |
| 优惠券 | 普通券与秒杀券发放，秒杀券建券时预热库存与时间窗口到 Redis |
| 秒杀下单 | Lua 原子预检 + Stream 异步落库 + 唯一索引兜底 |
| 文件上传 | 图片按 UUID + 两级 Hash 目录落盘 |

签到的 Redis 位图工具、附近商铺的 `GEO` 工具已就绪，未挂 Controller。

### 1.2 秒杀主链路

请求进入后**不在接口内落库**，接口只做一次 Redis 原子操作并返回受理订单号：

```
客户端
  │  POST /voucher-order/seckill/{voucherId}
  ▼
VoucherOrderController
  │
  ▼
VoucherOrderServiceImpl.seckillVoucher()
  │  ① Java 侧生成订单号 redisIdWorker.nextId(...)
  │  ② 执行 seckill.lua（一次往返，原子）
  │
  ├─► Redis: seckill:meta:{voucherId}   校验活动时间窗口（HGET begin / end）
  ├─► Redis: seckill:stock:{voucherId}  库存是否 > 0
  ├─► Redis: seckill:order:{voucherId}  SISMEMBER 判断是否已下单
  │
  │  以上通过后，在同一段 Lua 内：
  │    INCRBY stock -1 → SADD order userId → XADD stream.orders
  │
  ▼
返回 Result.ok(orderId)   ← 受理凭证，订单此时尚未入库
  │
  ▼  （异步）
XREADGROUP GROUP g1 c1 阻塞拉取
  │
  ▼
handleVoucherOrder() → createVoucherOrder() → MySQL tb_voucher_order
  │  应用层 count 查重 → 插入（唯一索引兜底）→ ACK
  │
  └─► 失败消息进 PEL，重试上限 3 次、每次退避 1s，超限 ACK 丢弃并记录日志
```

Lua 脚本的六个返回码与 Java 侧文案一一对应：

| 返回值 | 含义 | 接口文案 |
| --- | --- | --- |
| `0` | 校验通过，已扣库存并入队 | —— 返回订单号 |
| `1` | 库存不足或未预热 | 库存不足 |
| `2` | 用户已下单 | 不能重复下单 |
| `3` | 活动未开始 | 秒杀尚未开始 |
| `4` | 活动已结束 | 秒杀已结束 |

### 1.3 一人一单的三层防护

单靠一层不够，因为并发窗口各不相同：

1. **Lua 内 `SISMEMBER`** —— 挡住同一用户连点、脚本重放，是主力
2. **落库前应用层 `count` 查重** —— 挡住消息重复投递
3. **数据库唯一索引 `uk_user_voucher`** —— 挡住前两层都漏掉的窗口（如多实例、事务快照读读不到刚插入的行）

第 3 层的 `DuplicateKeyException` 必须在事务方法**外层**捕获：在事务内捕获会让事务被标记 rollback-only，提交时抛 `UnexpectedRollbackException`，用户拿到 500。

### 1.4 消息可靠性

- **消费组随应用启动自建**，幂等忽略 `BUSYGROUP`，避免重启后 `XREADGROUP` 报 `NOGROUP`
- **PEL 重试有上限**：超过 3 次即 ACK 丢弃并打错误日志，防止单条毒消息把消费线程锁死在循环里
- **已知限制**：`handlePendingList()` 只由主消费线程的 `catch` 触发，进程崩溃重启后未 ACK 的消息不会丢失、但会滞留在 PEL 中，要等下一次消费异常才被顺带处理。彻底解决需在启动时主动扫 pending 或使用 `XAUTOCLAIM`。

### 1.5 缓存策略

商铺详情实现了三套方案用于取舍比较，实际启用**逻辑过期**（`ShopServiceImpl.java:58`）：

- **空值缓存**：缓存穿透，`CACHE_NULL_TTL = 2` 分钟
- **互斥锁重建**：`LOCK_SHOP_TTL = 10` 秒，保一致性但阻塞等待
- **逻辑过期**（启用）：写入时附带 `expireTime`，过期后由一个线程异步重建，其余请求直接返回旧数据 —— **用短暂脏读换取重建期不阻塞**

选择逻辑过期的依据：商铺详情的脏读只影响展示，不影响交易，秒杀的真实库存在 Redis 计数器里，不依赖这张缓存。

---

## 2. 压测结果

单机同机压测（应用与压测工具同机、回环网络、千行级数据），**数字仅用于验证逻辑正确性，不代表生产容量**。

环境：JDK 21.0.6 / Spring Boot 2.3.12 / MySQL 5.x / Redis / 200 线程

| 场景 | 配置 | 结果 |
| --- | --- | --- |
| **防超卖** | 库存 200，200 线程 × 5 循环 = 1000 请求（1000 个不同用户） | 成功 **200**、库存不足 **800**；DB 落库 **200 单 / 200 个不同用户**；`tb_seckill_voucher.stock = 0`；Redis 库存 **0**、已购集合 **200**。无超卖、无少卖 |
| **一人一单** | 30 用户 × 每人 4 路并发 = 120 线程（同一 token 重复打） | 成功 **30**、不能重复下单 **90**；DB **30 单 / 30 个不同用户**。唯一索引层未被触发，前两层已足够 |
| **异步吞吐** | 库存 100000，200 线程 × 5 循环 = 1000 请求 | **1000/1000 成功**，耗时窗口 **1.58 s**，峰值 **674.5 QPS**，平均 RT **18.8 ms**；Stream 投递 1000 条 → DB **1000 单**，零丢失零丢弃 |

延迟分布（场景三）：p50 **4 ms** / p90 **59 ms** / p95 **86 ms** / p99 **125 ms**

压测中发现并定位的容量边界：200 线程 `ramp=0` 瞬时齐发时出现 97 个 `Connection refused`，应用侧无异常日志 —— 判定为 Tomcat `accept-count`（默认 100）被打满，而非业务代码问题；ramp 改为 2 秒后错误归零。

---

## 3. 快速启动

### 3.1 环境要求

- JDK 8 或更高（本项目在 JDK 21 上编译运行，`maven-compiler-plugin` 锁定 `release 8`）
- Maven 3.6+
- MySQL 5.7+ / Redis 5+（需支持 Stream，即 Redis 5.0 及以上）

### 3.2 建库建表

```bash
mysql -uroot -p -e "CREATE DATABASE IF NOT EXISTS hmdp DEFAULT CHARSET utf8mb4;"
mysql -uroot -p hmdp < src/main/resources/db/hmdp.sql
```

SQL 里已包含秒杀所需的关键索引：

```sql
UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`)   -- tb_voucher_order
```

### 3.3 修改本地配置

`src/main/resources/application.yaml` 中的连接信息全部走环境变量，括号内为未设置时的默认值：

```yaml
server:
  port: ${SERVER_PORT:8088}
spring:
  datasource:
    url: ${MYSQL_URL:jdbc:mysql://127.0.0.1:3306/hmdp?useSSL=false&serverTimezone=UTC}
    username: ${MYSQL_USERNAME:root}
    password: ${MYSQL_PASSWORD:123456}
  redis:
    host: ${REDIS_HOST:127.0.0.1}
    port: ${REDIS_PORT:6379}
```

本地开发直接用默认值即可；密码不同时设一下环境变量，不必改动受版本控制的文件：

```bash
# Windows PowerShell
$env:MYSQL_PASSWORD = "你的密码"
# Linux / macOS
export MYSQL_PASSWORD=你的密码
```

### 3.4 启动

```bash
mvn spring-boot:run
```

或打包后运行：

```bash
mvn -DskipTests package
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
```

### 3.5 验证接口

登录拿 token（验证码会打日志并写入 `login:code:{phone}`）：

```bash
curl -X POST "http://localhost:8088/user/code?phone=13800000000"
curl -X POST http://localhost:8088/user/login \
  -H "Content-Type: application/json" \
  -d '{"phone":"13800000000","code":"123456"}'
```

后续请求带 `authorization: <token>` 头。

> 注意：`GET /voucher/list/{shopId}` **不在放行名单内**，必须携带 token，否则返回 401。

---

## 4. 接口一览

共 29 条路由。放行（无需登录）的只有 `/user/code`、`/user/login`、`/blog/hot`、`/blog/search`、`/blog/{id}`、`/shop/**`、`/shop-type/**`。

| 分类 | 路由 |
| --- | --- |
| 用户 | `POST /user/code`、`POST /user/login`、`POST /user/logout`（未实现）、`GET /user/me`、`GET /user/info/{id}`、`GET /user/{id}` |
| 商铺 | `GET /shop/{id}`、`GET /shop/of/type`、`GET /shop/of/name`、`POST /shop`、`PUT /shop` |
| 商铺类型 | `GET /shop-type/list` |
| 探店笔记 | `GET /blog/hot`、`GET /blog/{id}`、`GET /blog/likes/{id}`、`POST /blog`、`PUT /blog/like/{id}`、`GET /blog/of/me`、`GET /blog/of/user`、`GET /blog/of/follow` |
| 关注 | `PUT /follow/{id}/{isFollow}`、`GET /follow/or/not/{id}`、`GET /follow/common/{id}` |
| 优惠券 | `POST /voucher`、`POST /voucher/seckill`、`GET /voucher/list/{shopId}` |
| 秒杀下单 | `POST /voucher-order/seckill/{voucherId}` |
| 上传 | `POST /upload/blog`、`GET /upload/blog/delete` |

响应统一为：

```json
{ "success": true, "errorMsg": null, "data": {}, "total": null }
```

---

## 5. Redis Key 设计

| Key | 类型 | 用途 | TTL |
| --- | --- | --- | --- |
| `login:code:{phone}` | String | 登录验证码 | 2 分钟 |
| `login:token:{token}` | Hash | 登录用户信息（含 `id`） | 30 分钟，拦截器每次请求续期 |
| `cache:shop:{id}` | String(JSON) | 商铺详情，序列化为 `RedisData` 以承载 `expireTime` | 30 分钟 |
| `cache:shop:{id}`（空值） | String | 缓存穿透占位 | 2 分钟 |
| `lock:shop:{id}` | String | 缓存重建互斥锁 | 10 秒 |
| `seckill:stock:{voucherId}` | String | 秒杀库存计数器 | 活动结束后过期 |
| `seckill:order:{voucherId}` | Set | 已下单用户集合 | `EXPIREAT` 至活动结束 |
| `seckill:meta:{voucherId}` | Hash | 活动开始/结束时间戳 | 活动结束后过期 |
| `stream.orders` | Stream | 待落库的下单消息 | 不设 |
| `icr:{业务前缀}:{yyyy:MM:dd}` | String | 分布式 ID 自增计数器 | 2 天 |

> Lua 脚本内的三处 Key 前缀是硬编码字符串（`seckill:stock:` / `seckill:order:` / `seckill:meta:`），与 `RedisConstants` 中的常量重复定义，**修改前缀时需两边同步**。

---

## 6. 项目结构

```
tandian-note/
├── pom.xml
├── docs/
│   ├── project-overview.md          完整项目说明（技术栈、路由、表结构、核心机制）
│   ├── seckill-test-plan.md         秒杀测试方案（47 条功能用例 + 压测 + 容灾 R1~R7）
│   ├── seckill-evolution.md         秒杀方案 V1→V6 演进过程与每代的失败原因
│   └── microservice-migration.md    若拆微服务的完整改造方案（未实施，仅设计）
└── src/
    ├── main/
    │   ├── java/com/hmdp/
    │   │   ├── config/               MVC、Redis、MyBatis-Plus 配置
    │   │   ├── controller/           9 个 REST 控制器
    │   │   ├── dto/                  Result、ScrollResult、UserDTO...
    │   │   ├── entity/               11 张表对应实体
    │   │   ├── mapper/               MyBatis-Plus Mapper
    │   │   ├── service/              业务接口与实现（秒杀实现是重点）
    │   │   └── utils/                拦截器、Redis 工具、分布式 ID、锁
    │   └── resources/
    │       ├── application.yaml
    │       ├── seckill.lua           秒杀原子脚本（时间窗口 + 库存 + 一人一单）
    │       ├── Unlock.lua            原子解锁脚本
    │       ├── mapper/               手写 SQL
    │       └── db/hmdp.sql           建表与初始数据
    └── test/java/com/hmdp/
        └── SeckillFixVerifyTests.java  秒杀链路回归用例
```

---

## 7. 已知限制

1. **未上线**：本地可跑，无生产部署、无真实用户与流量，所有性能数字均为单机自测。
2. **无前端**：仓库只含后端，接口用 ApiPost / curl 验证。
3. **PEL 不会自动重放**：见 §1.4。
4. **"少卖不超卖"是主动取舍**：Lua 预扣成功但异步落库最终失败时，Redis 会比数据库多扣一件。超卖是资损，少卖只是少赚，选择接受并要求对账任务兜底（未实现）。
5. **秒杀结果只能同步拿到订单号**：无 `GET /order/result/{requestId}` 轮询接口，无法查询"排队中"状态。
6. **未完成模块**：博文评论（Controller 空实现）、用户登出（TODO）、签到与附近商铺（工具就绪未挂接口）。
7. **Redisson 依赖仍在但已无调用**：`RedisConfig` 中的 Bean 与 `pom.xml` 的依赖被注释掉的旧代码引用，为保留新旧对照而未删除。

---

## 8. 关于本项目的说明

业务主体（登录、商铺、笔记、关注、点赞、上传）基于公开教程项目实现，非原创。

本人完成的部分集中在**秒杀链路的改造与验证**：

- 将三段判断合并进 `seckill.lua` 原子执行，并把活动时间与库存改为建券时预热
- 接入 Redis Stream 异步落库，消费组改为随应用启动自建，PEL 增加重试上限与退避
- 为 `tb_voucher_order` 增加 `uk_user_voucher` 唯一索引，`DuplicateKeyException` 移到事务外层捕获
- **移除了原有的 Redisson 分布式锁**：Lua 已保证"判断 + 扣减"的原子性，锁纯属冗余；且锁在进程异常时不释放会让该用户持续被拒
- 三套缓存方案实现并对比后，选定逻辑过期
- 编写 JMeter 脚本完成三组压测，验证无超卖、无重复下单、无消息丢失

详细的取舍理由与可追问点见 [docs/project-overview.md](docs/project-overview.md) 第 11 章。
