# 黑马点评（hm-dianping）单体 → 微服务架构改造方案

> 面向读者：本项目作者本人（求职实习，已掌握 Nacos / Sentinel / RabbitMQ / Seata / Elasticsearch / Spring Cloud Gateway）。
> 写作原则：**每个改造点都从当前仓库里的真实代码出发**（类名、常量名、Redis key、Lua 返回码、表名、端口都按现状写），给出「现状 → 改成什么 → 为什么」；不确定的地方明确写出两种做法与适用条件；代价与风险如实标注。
>
> 现状基线：`D:\ideacode\hm-dianping\hm-dianping`，Spring Boot 2.3.12 + Java 8 语法（JDK 21 编译）、MySQL `hmdp` 库、Redis、MyBatis-Plus 3.5.5、Redisson 3.13.6、Hutool，端口 8088，单 Maven 模块（仓库里只有一个 `pom.xml`）。

---

## 0. TL;DR（先看这一节）

| 结论 | 内容 |
|---|---|
| 拆几个 | **6 个业务服务 + 1 个网关 + 1 个公共模块**：gateway、user（用户/社交）、shop（商铺/搜索读侧）、blog（博文/Feed/评论）、voucher（券与秒杀）、order（订单）、search（ES 检索，可选后置） |
| 秒杀链路 | **不引入 Seata AT**。保持「Redis Lua 预扣 + MQ 最终一致 + 定时对账兜底」，把 `stream.orders` 换成 RabbitMQ，把「投递次数 > 3 就丢弃」换成 DLX 死信队列 + 人工重放 |
| 最该先做的三件事 | ① 拆公共模块 + 网关统一鉴权（把 `RefreshTokenInterceptor`/`LoginInterceptor`/`UserHolder` 下沉）② 秒杀链路独立成服务（Redis key 归属清晰化 + Stream 换 RabbitMQ）③ Nacos 配置中心 + Sentinel 规则持久化（把 `application.yaml` 里的硬编码搬走） |
| 最大风险 | 不是技术风险，是**分布式事务与排障成本**：一次秒杀请求从 1 个进程变成跨 4 个进程，日志不聚合就没法查问题；对账任务不做就永远不知道少卖了多少 |
| 明确不拆 | 博文评论、图片上传、后台管理（`UploadController`、`BlogCommentsController`）—— 收益低、成本高 |

---

## 1. 现状盘点：改造的输入

### 1.1 代码资产清单（真实文件）

| 层 | 文件 | 说明 |
|---|---|---|
| 启动 | `com.hmdp.HmDianPingApplication` | 单进程，端口 8088 |
| 配置 | `com.hmdp.config.MybatisConfig` / `RedisConfig` / `CacheConfig` / `MvcConfig` / `WebExceptionAdvice` | `MvcConfig` 注册了两个拦截器，`CacheConfig` 造 `CacheClient`、`WebExceptionAdvice` 做全局异常兜底 |
| 拦截器 | `utils.RefreshTokenInterceptor`、`utils.LoginInterceptor`、`utils.UserHolder` | token 续期 + 登录校验 + ThreadLocal 传用户 |
| 缓存工具 | `utils.CacheClient`（`set` / `setWithLogicalExpire` / `handleCachePenetration` / `handleCacheBreakdown` / `CACHE_REBUILD_EXECUTOR` / `tryLock` / `unlock`）、`utils.RedisData` | 空值缓存、逻辑过期、互斥锁重建 |
| 锁 | `utils.Lock`、`utils.SimpleRedisLock`（`ID_PREFIX = UUID + "-"`、`Unlock.lua`） | 自研锁 + Lua 原子解锁（新版秒杀链路已不用它，Redisson 也不再是热路径） |
| ID | `utils.RedisIDWorker.nextId(String keyPrefix)` | `INCR "ID_PREFIX" + keyPrefix + ":" + yyyy:MM:dd`，`timestamp << 32 \| count` |
| 常量 | `utils.RedisConstants`、`utils.SystemConstants` | `SECKILL_STOCK_KEY` / `SECKILL_META_KEY` / `SECKILL_ORDER_KEY` / `CACHE_SHOP_KEY` / `BLOG_LIKED_KEY` / `FEED_KEY` / `SHOP_GEO_KEY` / `USER_SIGN_KEY` / `LOGIN_CODE_KEY` / `LOGIN_USER_KEY`；`IMAGE_UPLOAD_DIR` 硬编码本机 Nginx 路径 `D:\Nginx\...\html\hmdp\imgs\` |
| 脚本 | `resources/seckill.lua`、`resources/Unlock.lua` | 秒杀三段判序 + 解锁 |
| SQL | `resources/db/hmdp.sql` | 11 张表：`tb_user`、`tb_user_info`、`tb_shop`、`tb_shop_type`、`tb_blog`、`tb_blog_comments`、`tb_follow`、`tb_sign`、`tb_voucher`、`tb_seckill_voucher`、`tb_voucher_order`（含 `UNIQUE INDEX uk_user_voucher(user_id, voucher_id)`） |

### 1.2 秒杀链路的现状（本项目的核心资产，改造必须完整承接）

`service/impl/VoucherOrderServiceImpl.java`（555 行）：

| 机制 | 现状实现 |
|---|---|
| 入口 | `VoucherOrderController.seckillVoucher` → `POST /voucher-order/seckill/{id}`，**唯一购买入口** |
| 预热 | `VoucherController.addSeckillVoucher` → `POST /voucher/seckill` 建券时写 `seckill:stock:{voucherId}`（String=库存，TTL=endTime-now，`setIfAbsent` 防止把已扣减的库存重置回满）与 `seckill:meta:{voucherId}`（Hash，field `begin`/`end` 存毫秒时间戳，`putIfAbsent` 当幂等哨兵，TTL=endTime+1 天） |
| 原子判序 | `seckill.lua`：时间窗口 → 库存 → 一人一单。`now < begin → 3`（未开始）、`now > end → 4`（已结束）、库存 nil 或 `<=0 → 1`（库存不足，**nil 判断必须写在比较之前**，否则 Lua 对 nil 做比较直接抛错）、`SISMEMBER seckill:order:{voucherId} userId == 1 → 2`（重复下单）、否则 `INCRBY stockKey -1` + `SADD orderKey userId` + 首次加入时 `EXPIREAT orderKey floor(endTime/1000)` + `XADD stream.orders * userId .. voucherId .. id ..` → `0` |
| 返回码 | `parseSeckillCode(Long code)`：`null`→"秒杀券不存在"、`0`→成功、`1`→"库存不足"、`2`→"不能重复下单"、`3`→"秒杀尚未开始"、`4`→"秒杀已结束"；成功时 `Result.ok(orderId)` 同步返回订单号 |
| 异步落库 | `SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor()` 单线程 `while(true)`，`ReadOffset.lastConsumed()` + `block(1s)` 读单条 → `BeanUtil.fillBeanWithMap` → `createVoucherOrder(voucherOrder)` → `XACK` |
| 消费组 | `@PostConstruct` 里 `XGROUP CREATE stream.orders g1 $`，吞 `BUSYGROUP`；`SECKILL_ORDER_GROUP = "g1"`、`SECKILL_ORDER_CONSUMER = "c1"`、`queueName = "stream.orders"` |
| 事务落库 | `createVoucherOrder` 加 `@Transactional`：count 预检（命中打 info，旧版是 error）→ `UPDATE tb_seckill_voucher SET stock = stock - 1 WHERE voucher_id = ? AND stock > 0`（`.gt(stock,0).setSql("stock = stock -1")`）→ `save(voucherOrder)`；扣减失败/插入失败抛 `RuntimeException` |
| 一人一单 | 三重：Lua `SISMEMBER` + 应用层 count + DB `uk_user_voucher`；`DuplicateKeyException` **必须在外层非事务方法捕获**（事务方法内吞掉会 `UnexpectedRollbackException` 变成 500），捕获后降 info 并 ACK |
| PEL 重试 | `handlePendingList()` 用 `XPENDING(pending(queue, Consumer.from("g1","c1"), Range.unbounded(), 100L))` 读 `getTotalDeliveryCount()`，超过 `SECKILL_ORDER_MAX_RETRY = 3L` 就 `XACK` 丢弃 + error 日志；失败分支 sleep `SECKILL_ORDER_RETRY_SLEEP_MS = 1000L`（旧版 20ms，配合 `ReadOffset.from("0")` 立刻重读会疯狂重试，实测出现过"重试 1800 次"） |
| 展示层 | `GET /voucher/list/{shopId}` 查 DB 后用 `seckill:stock:{id}` **覆写**库存字段，key 不存在显示 0（售罄） |
| 已知取舍 | ① Redis 预扣与 DB 落库无强一致（失败时 Redis 比 DB 多扣 ⇒ 少卖不超卖）② 唯一索引导致取消/退款后不能再买同一券 ③ Redis 挂 = 预热数据丢失 = 该券秒杀不可用（不超卖但服务不可用） |

### 1.3 现状里已经存在的"微服务不适配点"（改造真正要动的地方）

| # | 现状 | 单体下没问题，拆开后的问题 |
|---|---|---|
| 1 | `RefreshTokenInterceptor` 从 `authorization` 头取 token、查 `login:token:{token}`、刷新 TTL、塞 `UserHolder` | 每个服务都要复制一遍拦截器；`UserHolder` 是 ThreadLocal，跨 Feign 调用天然丢失 |
| 2 | `RedisConstants` 里 key 前缀是**扁平字符串常量**，全项目共用一个 Redis | 服务边界模糊：谁写 `seckill:stock:`？谁有权删？拆开后必须定 key 归属与命名规范 |
| 3 | `RedisIDWorker.nextId("_SECKILL_VOUCHER_ORDER")`（line 354）与旧代码 `nextId("SECKILL_VOUCHER_ORDER")`（line 542，已注释）**前缀不一致**，且 key 字面量是 `"ID_PREFIX" + keyPrefix`（`"ID_PREFIX"` 是硬编码字符串不是常量） | 多服务各自 `new RedisIDWorker` 时前缀不统一会撞号；ID 生成必须收敛到公共模块 |
| 4 | `CacheClient` 是 Spring Bean，构造参数 `StringRedisTemplate`，被 `ShopServiceImpl`、`BlogServiceImpl` 直接用 | 想共用必须下沉到公共模块（或 starter），否则 5 份拷贝 |
| 5 | `SystemConstants.IMAGE_UPLOAD_DIR` 指向本机 `D:\Nginx\...\html\hmdp\imgs\` | 多实例部署时文件写到各自容器/机器，前端拿到 404 |
| 6 | `GET /voucher/list/{shopId}` 直接读 `seckill:stock:` 覆写 DB 库存 | 券服务与秒杀服务拆开后，这里要么留在券服务继续读同一个 Redis，要么改成 Feign 批量查 |
| 7 | `@PostConstruct` 自建消费组、单机单线程消费、`g1/c1` 写死 | 多实例部署时多个 JVM 抢同一个消费组（Stream 能扛，但 `c1` 名字写死会让 PEL 归属混乱） |
| 8 | 没有 logout（TODO） | 网关统一鉴权后，登出必须是"删 token + 网关校验失败"，反而更好做 |

---

## 2. 拆不拆、拆到多粗

### 2.1 拆的真实理由（面试可讲，别背八股）

| 理由 | 落到本项目的具体说法 |
|---|---|
| 故障隔离 | 秒杀开始瞬间的 CPU/连接池被 `VoucherOrderServiceImpl` 的消费线程 + Lua 抢占时，`/shop/{id}`、`/blog/hot` 会被一起拖慢（同一个 Tomcat 线程池 + 同一个 HikariCP 连接池）。拆开后可给秒杀服务单独的连接池与线程池 |
| 独立伸缩 | 秒杀的 QPS 是商铺查询的 100 倍量级，单体只能整体扩容（10 倍机器跑 1% 的流量） |
| 数据所有权清晰 | `seckill:stock:` / `seckill:order:` / `tb_seckill_voucher` / `tb_voucher_order` 都应该只有一个写者；单体里任何 Service 都能改 |
| 变更频率隔离 | 秒杀链路的 Lua、返回码、重试参数改动频繁，商铺/博文基本冻结；拆开后秒杀发版不影响其他模块 |
| 技术栈演进 | 搜索要上 ES、Feed 要上推拉结合、券要用 MQ —— 单体里塞这些依赖会让所有人的本地启动都变重 |
| **诚实的理由** | 这个体量（日活千级、单机 8088）**不需要微服务**。做的价值在于：把已掌握的那套组件用在真实业务上，并能在面试里讲清"拆了以后多了哪些问题、我怎么解决"。这一条要敢在面试里说 |

### 2.2 拆分粒度原则

1. **数据所有权优先于功能归类**：谁写这张表/这个 key，谁就是服务 Owner（见 §7.1）。
2. **变更频率同频的放一起**：博文、评论、点赞、Feed 都是典型的"内容 + 社交读扩散"，一起改动，合在 blog 服务里。
3. **强一致边界尽量不放跨服务**：`tb_seckill_voucher.stock` 与 `tb_voucher_order` 必须同一个库、同一个事务（现状的 `createVoucherOrder` 就是这个边界），所以券与订单的**写入侧**要么同库要么用最终一致。
4. **不要为了"看起来微服务"而拆出只有 2 个接口的服务**：`shop-type` 就 1 个接口，留在 shop 服务里当一个 package，不要单独立服务。

### 2.3 明确不拆的部分及理由

| 不拆 | 理由 |
|---|---|
| `BlogCommentsController` + `tb_blog_comments` | 只有 CRUD + 分页，无跨服务协作；独立出去只增加一次 Feign 跳转和一堆 DTO |
| `UploadController` + `IMAGE_UPLOAD_DIR` | 真正该做的是**换成对象存储（OSS/MinIO）**，而不是拆服务。拆成 upload 服务但还往本地磁盘写，等于把问题搬了个地方 |
| 后台管理接口（`POST /shop`、`PUT /shop`、`POST /voucher`、`POST /voucher/seckill`） | 可以留在各服务内用 `@PreAuthorize`/角色字段控制，不必单独 admin 服务；只有权限模型变复杂时才考虑 BFF |
| 签到 `sign:{userId}:{yyyyMM}`、关注 `follow:{userId}` Set | 与用户强耦合，放 user 服务，不拆"签到服务""关注服务" |

### 2.4 反方观点（必须写进文档的诚实标注）

- 单体 + 模块化包结构（`com.hmdp.module.shop`）+ 一个网关，能解决 80% 的收益，成本只有 20%。
- 微服务引入的**硬成本**：分布式事务、链路追踪、日志聚合、配置中心、注册中心、容器编排 —— 这些运维件自己不写代码，但要花掉你一半时间。
- 如果目标是"两周内出一份能演示的简历项目"，**先把网关 + Nacos + 秒杀服务独立做出来**（见 §11），别一次全拆。

---

## 3. 目标架构

### 3.1 总体架构图（Mermaid）

```mermaid
graph TB
    subgraph Client["客户端"]
        APP["移动端 / 浏览器<br/>authorization: token"]
    end

    subgraph Infra["基础设施"]
        NACOS["Nacos<br/>注册中心 + 配置中心"]
        REDIS["Redis<br/>缓存 / Lua 库存 / token"]
        MQ["RabbitMQ<br/>秒杀订单 / 死信 / 延迟"]
        ES["Elasticsearch<br/>商铺 / 券 / 博文检索"]
        MYSQL["MySQL<br/>hmdp_user / hmdp_shop / hmdp_blog / hmdp_trade / hmdp_order"]
        ZIPKIN["Zipkin / SkyWalking"]
        ELK["ELK / Loki"]
    end

    APP --> GW["gateway :9000<br/>路由 / 统一鉴权 / 限流 / 跨域"]

    GW --> USER["user-service :9001<br/>用户 / 登录 / 关注 / 签到"]
    GW --> SHOP["shop-service :9002<br/>商铺 / 商铺类型"]
    GW --> BLOG["blog-service :9003<br/>博文 / Feed / 点赞 / 评论"]
    GW --> TRADE["voucher-service :9004<br/>券 / 秒杀入口 / 预热"]
    GW --> ORDER["order-service :9005<br/>订单 / 落库 / 对账"]
    GW --> SEARCH["search-service :9006<br/>ES 检索"]

    TRADE -- "Lua 预扣成功后发消息" --> MQ
    MQ -- "seckill.order.queue" --> ORDER
    MQ -. "重试耗尽 → 死信" .-> DLQ["seckill.order.dlq"]
    ORDER -- "落库 / 扣减 stock" --> MYSQL
    ORDER -- "回写扣减结果" --> REDIS
    TRADE -- "Feign 批量查券" --> SEARCH
    BLOG -- "Feign 查用户昵称头像" --> USER
    SHOP -- "Feign 查店铺" --> USER
    USER -. "token 校验" .-> REDIS
    TRADE -. "seckill:stock / seckill:order / seckill:meta" .-> REDIS
    SEARCH --- ES

    USER & SHOP & BLOG & TRADE & ORDER & SEARCH & GW --> NACOS
    USER & SHOP & BLOG & TRADE & ORDER & SEARCH & GW -. "traceId" .-> ZIPKIN
    USER & SHOP & BLOG & TRADE & ORDER & SEARCH & GW -. "日志" .-> ELK
```

### 3.2 一次秒杀请求的完整链路（时序图）

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant GW as Gateway
    participant V as voucher-service
    participant R as Redis
    participant MQ as RabbitMQ
    participant O as order-service
    participant DB as MySQL(hmdp_trade/hmdp_order)

    C->>GW: POST /api/voucher-order/seckill/{id}<br/>authorization: token
    GW->>R: GET login:token:{token}（校验 + 续期）
    R-->>GW: userId
    GW->>GW: Sentinel 网关流控 + RequestRateLimiter 令牌桶
    GW->>V: 转发（Header: X-User-Id, X-Trace-Id）
    V->>V: Sentinel 热点参数限流（voucherId）
    V->>R: EVALSHA seckill.lua<br/>key: seckill:stock/meta/order:{id}
    alt code = 0
        R-->>V: 0（已 INCRBY -1 / SADD / XADD→MQ）
        V->>MQ: publish seckill.order.exchange<br/>rk=seckill.order.{voucherId}
        MQ-->>V: publisher confirm(ack)
        V-->>C: {"code":1,"data":{"requestId":"...","status":"QUEUING"}}
    else code = 1 / 2 / 3 / 4 / null
        R-->>V: 1 库存不足 / 2 重复下单 / 3 未开始 / 4 已结束 / null 券不存在
        V-->>C: 对应失败文案（秒杀已结束等）
    end
    MQ->>O: 投递（手动 ack, prefetch=1）
    O->>O: 幂等：requestId / uk_user_voucher
    O->>DB: BEGIN; UPDATE tb_seckill_voucher SET stock=stock-1<br/>WHERE voucher_id=? AND stock>0; INSERT tb_voucher_order; COMMIT
    alt 落库成功
        O->>MQ: basicAck
        O->>R: SET order:result:{requestId} = SUCCESS(orderId) EX 600
    else 业务失败（扣减失败/重复）
        O->>MQ: basicAck + 记录（不重试，属终态）
    else 系统异常（DB 挂了）
        O->>MQ: basicNack(requeue=false) → DLX
        O->>R: SET order:result:{requestId} = RETRYING
    end
    C->>GW: GET /api/order/result/{requestId}（轮询 500ms，最多 10 次）
    GW->>O: 转发
    O->>R: GET order:result:{requestId}
    O-->>C: QUEUING / SUCCESS(orderId) / FAILED(reason)
```

### 3.3 服务划分表

| 服务 | artifactId | 职责 | 对应现有代码 | 独立 schema | 端口 |
|---|---|---|---|---|---|
| 网关 | `hmdp-gateway` | 路由、统一鉴权、限流、跨域、灰度、日志 traceId 注入 | 替代 `MvcConfig`/`RefreshTokenInterceptor`/`LoginInterceptor` 的入口职责 | 无 | 9000 |
| 用户/社交 | `hmdp-user-service` | 验证码、登录、token、`/user/me`、`/user/info/{id}`、关注、共同关注、签到 | `UserController`、`UserServiceImpl`、`FollowController`、`FollowServiceImpl`、`UserInfo*` | `hmdp_user` | 9001 |
| 商铺 | `hmdp-shop-service` | 商铺详情/保存/修改、按类型/名称分页、商铺类型列表 | `ShopController`、`ShopServiceImpl`、`ShopTypeController`、`ShopTypeServiceImpl` | `hmdp_shop` | 9002 |
| 博文 | `hmdp-blog-service` | 发博、点赞、热门榜、Feed 推送与滚动分页、评论 | `BlogController`、`BlogServiceImpl`、`BlogCommentsController` | `hmdp_blog` | 9003 |
| 券/秒杀 | `hmdp-voucher-service` | 券 CRUD、秒杀券创建与**预热**、`POST /voucher-order/seckill/{id}` 的 Lua 闸门与投递、`/voucher/list/{shopId}` | `VoucherController`、`VoucherServiceImpl`、`SeckillVoucherServiceImpl`、`VoucherOrderServiceImpl.seckillVoucher/parseSeckillCode` | `hmdp_trade`（与 order 共库，见 §7.1） | 9004 |
| 订单 | `hmdp-order-service` | MQ 消费、`createVoucherOrder` 事务落库、订单查询/取消、结果查询、对账任务 | `VoucherOrderServiceImpl.createVoucherOrder/handlePendingList`、`VoucherOrderMapper` | `hmdp_order`（表在同一实例，见 §7.1） | 9005 |
| 搜索 | `hmdp-search-service` | ES 检索：商铺名称/分类、券名称、博文全文、附近商铺 | 新增（承接 `ShopServiceImpl.queryShopByType`/`queryShopByName` 的读侧） | 无（ES） | 9006 |
| 公共 | `hmdp-common` | `Result`、`UserDTO`、`RedisConstants`、`CacheClient`、`RedisIDWorker`、Feign 客户端接口、鉴权工具、MQ 常量 | `dto/`、`utils/` 的复用部分 | 无 | — |

> **端口/schema 说明**：9000-9006 是这个方案自己定的，不冲突即可；`hmdp_trade` 与 `hmdp_order` 是**同一 MySQL 实例上的两个 schema**，原因见 §7.1（`seckill:stock` 的 DB 侧扣减与订单插入必须在同一本地事务里）。

### 3.4 目录结构建议

```
hm-dianping/
├── pom.xml                      # <packaging>pom</packaging>，dependencyManagement 统一版本
├── hmdp-common/                 # 无 Spring Boot 启动类（或 optional=true 的 starter）
├── hmdp-gateway/
├── hmdp-user-service/
├── hmdp-shop-service/
├── hmdp-blog-service/
├── hmdp-voucher-service/
├── hmdp-order-service/
├── hmdp-search-service/
└── deploy/
    ├── docker-compose.yml       # mysql/redis/nacos/rabbitmq/es/zipkin
    └── nacos/                   # 导出的配置快照，便于一键恢复
```

> 迁移期建议：**保留原单体工程不动**，新工程建在 `D:\ideacode\hm-dianping-cloud`，用"新老双跑 + 网关按路径切流"的方式灰度（见 §9）。

---

## 4. 技术组件选型与配置

### 4.0 选型总表

| 能力 | 现状 | 改成 | 为什么（落到本项目） |
|---|---|---|---|
| 注册中心 | 无（Nginx/直连 8088） | **Nacos** | 6 个服务 + 网关，实例数随扩缩容变化，硬编码 IP 不可维护 |
| 配置中心 | `application.yaml` 提交进 Git | **Nacos Config** | 秒杀的重试参数（`SECKILL_ORDER_MAX_RETRY`）、限流阈值需要**不发版即可改** |
| 网关 | 无 | **Spring Cloud Gateway** | 把 `RefreshTokenInterceptor`+`LoginInterceptor` 的活挪到网关，6 个服务不用各写一遍 |
| 服务调用 | 进程内方法调用 | **OpenFeign + LoadBalancer** | `BlogServiceImpl` 查昵称头像、`ShopServiceImpl` 查店铺类型等跨服务读 |
| 流控熔断 | 无 | **Sentinel** | 秒杀入口必须有闸门；Feign 调用要能降级（用户服务挂了，博文列表不能整页 500） |
| 异步消息 | Redis Stream `stream.orders` / `g1` / `c1` | **RabbitMQ** | 原生 ack/nack/DLX/延迟/积压监控（对比见 §6.3） |
| 分布式事务 | 无（单库本地事务） | **Seata（仅非秒杀链路）** | 秒杀链路**不用**，见 §6.4 论证 |
| 搜索 | MySQL `LIKE` + Redis GEO | **Elasticsearch 7.x** | 名称/分类检索、附近商铺、博文全文与热度排序 |
| 缓存 | `CacheClient` + `StringRedisTemplate` | 同一个 Redis，**key 按服务归属** | 见 §4.7，不引入 Redis Cluster（数据量不够，先单实例 + 哨兵） |
| 分布式 ID | `RedisIDWorker.nextId("_SECKILL_VOUCHER_ORDER")` | 公共模块 `IdGenerator`（Redis 号段 / 雪花） | 现状前缀不统一，见 §7.5 |
| 链路追踪 | 无 | Micrometer Tracing + Zipkin（Spring Boot 2.3 用 **Sleuth + Zipkin**） | 一次秒杀跨 4 个进程，没有 traceId 无法排障 |
| 日志 | logback 控制台 + 本地文件 | ELK（或 Loki + Grafana） | 同上；至少要保证 traceId 出现在每行日志 |
| 容器化 | 本机 Nginx + 本地磁盘 | Docker Compose（先）/ K8s（后） | `IMAGE_UPLOAD_DIR` 硬编码本机路径必须先解决 |

> **版本对齐提醒**：现项目是 **Spring Boot 2.3.12 / Java 8 语法**。要上 Spring Cloud Alibaba，对应 **Spring Cloud Hoxton.SR12 + Spring Cloud Alibaba 2.2.x**（Nacos 2.x、Sentinel 1.8、Seata 1.4~1.7 都兼容）。若改用 Spring Boot 2.7 + Java 17，则用 Spring Cloud 2021.0.x + Alibaba 2021.0.x，Sleuth 换成 Micrometer Tracing。**两条路都行，但只能选一条**，混搭必然起不来。本方案默认走 **Hoxton.SR12 + Alibaba 2.2.9**（改动最小）。

### 4.1 Nacos（注册中心 + 配置中心）

#### 4.1.1 命名空间 / 分组 / dataId 规划

| 维度 | 规划 | 说明 |
|---|---|---|
| namespace | `hmdp-dev`、`hmdp-test`、`hmdp-prod` | 用**命名空间**做环境隔离（Nacos 的 namespace 就是物理隔离，比 group 更彻底） |
| group | `DEFAULT_GROUP`（业务）、`SEC_KILL_GROUP`（秒杀专属，便于单独审批）、`SENTINEL_GROUP`（规则） | group 用于同一环境内的**配置集合**划分 |
| dataId | `hmdp-{service}-{profile}.yaml`，如 `hmdp-voucher-service-prod.yaml` | 一服务一文件，避免共享文件被多人改冲突 |
| 共享 dataId | `hmdp-common-prod.yaml`（Redis/MQ/日志/Zipkin 通用段）、`hmdp-datasource-prod.yaml` | 通过 `shared-configs` 引入，改一次全服务生效 |

```yaml
# bootstrap.yaml（每个服务都要，注意：Nacos Config 必须放 bootstrap 阶段）
spring:
  application:
    name: hmdp-voucher-service
  profiles:
    active: ${PROFILE:dev}
  cloud:
    nacos:
      server-addr: ${NACOS_ADDR:127.0.0.1:8848}
      username: ${NACOS_USER:nacos}
      password: ${NACOS_PWD:nacos}
      discovery:
        namespace: ${NACOS_NS:hmdp-dev}
        group: DEFAULT_GROUP
        # 灰度：先给新版本实例打 metadata.version，网关按版本路由
        metadata:
          version: v2
          region: local
      config:
        namespace: ${NACOS_NS:hmdp-dev}
        group: DEFAULT_GROUP
        file-extension: yaml
        refresh-enabled: true
        shared-configs:
          - data-id: hmdp-common-${spring.profiles.active}.yaml
            group: DEFAULT_GROUP
            refresh: true
          - data-id: hmdp-datasource-${spring.profiles.active}.yaml
            group: DEFAULT_GROUP
            refresh: false      # 数据源不要热刷新，改连接池要重启
```

```yaml
# dataId: hmdp-voucher-service-prod.yaml —— 秒杀服务配置
server:
  port: 9004
seckill:
  order:
    max-retry: 3                 # 对应现在的 SECKILL_ORDER_MAX_RETRY = 3L
    retry-sleep-ms: 1000         # 对应 SECKILL_ORDER_RETRY_SLEEP_MS = 1000L
    queue: seckill.order.queue
    exchange: seckill.order.exchange
  preheat:
    enabled: true
    cron: "0 */5 * * * ?"        # 补偿预热：防 Redis 重启后 seckill:stock: 丢失
resilience4j:                    # 若用 Sentinel 则删掉，二选一
  enabled: false
```

#### 4.1.2 动态刷新与三个必须知道的坑

```java
@RestController
@RequestMapping("/inner/seckill")
@RefreshScope            // 配在 Bean 上，配置变更时重建该 Bean
public class SeckillConfigController {

    @Value("${seckill.order.max-retry:3}")
    private int maxRetry;                 // 要能刷新，必须 @RefreshScope + 非 final 字段

    @NacosValue(value = "${seckill.order.max-retry:3}", autoRefreshed = true)  // 也可用 Nacos 原生注解
    private int maxRetry2;
}
```

| 坑 | 现象 | 处理 |
|---|---|---|
| `@RefreshScope` 加在 `@Configuration` 上 | 只是想改一个值，结果整个配置类（含数据源、线程池）被重建 | 只给**真正需要热刷新的小 Bean** 加；参数用 `@ConfigurationProperties` + `@RefreshScope` 绑定 |
| `@Value` 在 `static`/构造器里用 | 刷新后不生效 | 改成 setter 注入或 `Environment.getProperty` 实时读 |
| 共享配置改了但没生效 | `shared-configs` 的优先级低于服务自身 dataId，被覆盖 | 优先级：`{app}-{profile}` > `{app}` > `extension-configs` > `shared-configs`（后面的低），冲突时以服务自身为准 |

**Nacos 挂了服务还能不能调用？** 能。客户端有**本地缓存**：注册信息缓存在 `${user.home}/nacos/naming/{ns}/failover`，配置缓存在 `${user.home}/nacos/config`。Nacos 全挂时：① 已有服务列表继续可用（只是拿不到新实例、感知不到下线）② 配置继续用本地快照 ③ **新启动的实例拿不到配置会启动失败**（可配 `config-on-empty: false` 用本地快照兜底）。所以 Nacos 至少要 3 节点集群 + 外部 MySQL，单机 Nacos 是新的单点。

**服务上下线**：临时实例（默认 `ephemeral: true`）用心跳，15s 未心跳标记不健康、30s 摘除；`spring.cloud.nacos.discovery.ephemeral: false` 走服务端主动探活，适合 K8s（Pod 频繁重建时心跳模式更省事）。

### 4.2 Spring Cloud Gateway

#### 4.2.1 路由与断言

```yaml
spring:
  cloud:
    gateway:
      discovery:
        locator:
          enabled: false          # 走显式路由，不要自动按服务名暴露（会绕过鉴权）
      default-filters:
        - StripPrefix=0
      routes:
        - id: user-service
          uri: lb://hmdp-user-service
          predicates:
            - Path=/api/user/**,/api/follow/**
          filters:
            - RewritePath=/api/(?<seg>.*), /$\{seg}   # 去掉 /api 前缀，兼容老前端
            - name: RequestRateLimiter
              args:
                key-resolver: "#{@ipKeyResolver}"
                redis-rate-limiter.replenishRate: 50     # 每秒放行令牌
                redis-rate-limiter.burstCapacity: 100    # 桶容量
                redis-rate-limiter.requestedTokens: 1
        - id: voucher-service
          uri: lb://hmdp-voucher-service
          predicates:
            - Path=/api/voucher/**,/api/voucher-order/**
        - id: order-service
          uri: lb://hmdp-order-service
          predicates:
            - Path=/api/order/**
        - id: shop-service
          uri: lb://hmdp-shop-service
          predicates: [Path=/api/shop/**, /api/shop-type/**]
        - id: blog-service
          uri: lb://hmdp-blog-service
          predicates: [Path=/api/blog/**, /api/upload/**]
        - id: search-service
          uri: lb://hmdp-search-service
          predicates: [Path=/api/search/**]
      globalcors:
        cors-configurations:
          '[/**]':
            allowedOriginPatterns: "*"       # 生产要写死域名
            allowedMethods: [GET, POST, PUT, DELETE, OPTIONS]
            allowedHeaders: "*"
            allowCredentials: true
            maxAge: 3600
        add-to-simple-url-handler-mapping: true   # 让 OPTIONS 预检也走 CORS 处理
```

> **注意**：Spring Cloud Gateway 基于 WebFlux，`gateway` 模块**不能引入 `spring-boot-starter-web`**，否则启动直接报 `Spring MVC found on classpath, which is incompatible with Spring Cloud Gateway`。公共模块 `hmdp-common` 如果依赖了 web，要拆出 `hmdp-common-web` 或用 `<optional>true</optional>`。

#### 4.2.2 统一鉴权（替代 `RefreshTokenInterceptor` + `LoginInterceptor`）

把现在的两段拦截器逻辑合并成一个 `GlobalFilter`：白名单直接放行，其余**先查 token 再续期**（现在的 `RefreshTokenInterceptor` 行为），校验通过后把 `userId` 塞进 Header 传给下游。

```java
@Component
@RequiredArgsConstructor
public class AuthGlobalFilter implements GlobalFilter, Ordered {

    private final StringRedisTemplate redis;   // 网关直连 Redis 校验 token
    private static final String LOGIN_USER_KEY = "login:token:";
    private static final long LOGIN_USER_TTL_MIN = 30L;   // RedisConstants.LOGIN_USER_TTL

    /** 与现在 LoginInterceptor 的 excludePathPatterns 等价 */
    private static final List<String> WHITE_LIST = List.of(
            "/api/user/code", "/api/user/login",
            "/api/shop/**", "/api/shop-type/**", "/api/blog/hot",
            "/api/search/**", "/actuator/**");

    @Override
    public Mono<Void> filter(ServerWebExchange ex, GatewayFilterChain chain) {
        String path = ex.getRequest().getURI().getPath();
        if (WHITE_LIST.stream().anyMatch(p -> new AntPathMatcher().match(p, path))) {
            return chain.filter(ex);
        }
        String token = ex.getRequest().getHeaders().getFirst("authorization");
        if (StrUtil.isBlank(token)) {
            return unauthorized(ex, "请先登录");
        }
        String key = LOGIN_USER_KEY + token;
        Map<Object, Object> userMap = redis.opsForHash().entries(key);
        if (userMap.isEmpty()) {
            return unauthorized(ex, "登录已过期");
        }
        // 续期：与 UserServiceImpl 保持一致
        redis.expire(key, LOGIN_USER_TTL_MIN, TimeUnit.MINUTES);

        // 关键：把用户信息以 Header 传下游，下游不再查 Redis（也避免 UserHolder 跨进程丢失）
        Long userId = Long.valueOf(userMap.get("id").toString());
        ServerHttpRequest req = ex.getRequest().mutate()
                .header("X-User-Id", String.valueOf(userId))
                .header("X-User-Nickname", URLEncoder.encode(userMap.get("nickName").toString(), StandardCharsets.UTF_8))
                .build();
        // 防伪造：下游只信任来自网关的请求，见 4.2.3
        return chain.filter(ex.mutate().request(req).build());
    }

    private Mono<Void> unauthorized(ServerWebExchange ex, String msg) {
        ServerHttpResponse resp = ex.getResponse();
        resp.setStatusCode(HttpStatus.UNAUTHORIZED);
        resp.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] body = JSONUtil.toJsonStr(Result.fail(msg)).getBytes(StandardCharsets.UTF_8);
        return resp.writeWith(Mono.just(resp.bufferFactory().wrap(body)));
    }

    @Override public int getOrder() { return -100; }
}
```

#### 4.2.3 内部调用不能被外部直接打

| 手段 | 做法 | 评价 |
|---|---|---|
| 路径隔离 + 网关不路由 | 内部接口统一 `/inner/**`，网关**没有任何路由指向它**；服务只在内网端口暴露 | 最简单，K8s/Compose 网络隔离下够用（**推荐**） |
| 内部请求头签名 | Feign 拦截器加 `X-Inner-Token: {共享密钥}`，服务端 Filter 校验 | 需要密钥轮换机制，别把密钥提交进 Git（放 Nacos + 环境变量） |
| mTLS / Service Mesh | Istio 等 | 这个项目规模属于过度设计 |

同时要**清掉外部传入的同名 Header**：网关必须覆写（`headers(h -> h.remove("X-User-Id"))` 再设置），否则用户自己伪造 `X-User-Id: 1` 就能越权。这一条是统一鉴权最常见的翻车点。

#### 4.2.4 限流与灰度

```java
@Configuration
public class RateLimiterConfig {
    /** 未登录按 IP 限流；已登录按 userId 限流（更公平，防止一个 IP 后面一堆用户） */
    @Bean
    public KeyResolver ipKeyResolver() {
        return ex -> Mono.just(ex.getRequest().getRemoteAddress().getAddress().getHostAddress());
    }
    @Bean
    public KeyResolver userKeyResolver() {
        return ex -> Mono.just(Objects.requireNonNullElse(
                ex.getRequest().getHeaders().getFirst("X-User-Id"), "anonymous"));
    }
}
```

| 场景 | 手段 | 配置 |
|---|---|---|
| 秒杀入口 | `RequestRateLimiter` + `userKeyResolver`（Redis 令牌桶，多网关实例共享） | `replenishRate=5, burstCapacity=10`（按压测调） |
| 全站兜底 | 同上的 `ipKeyResolver` | `replenishRate=100, burstCapacity=200` |
| 灰度 | 按 `metadata.version` 过滤实例 | 见下 |

```java
// 灰度：带 X-Version: v2 的请求只路由到 metadata.version = v2 的实例
@Bean
public ReactorServiceInstanceLoadBalancer grayLoadBalancer(
        NacosDiscoveryProperties props, Environment env) { /* 自定义 ReactiveLoadBalancer */ }
```
更省事的做法：**权重灰度**——在 Nacos 控制台给 v2 实例设 `weight=10`、v1 设 `weight=90`，网关用默认的加权轮询，观察指标后再全量。

### 4.3 OpenFeign + LoadBalancer

#### 4.3.1 接口签名（公共模块里放 `client` 包）

```java
// hmdp-common: com.hmdp.common.client.UserClient
@FeignClient(name = "hmdp-user-service", path = "/inner/user",
             configuration = FeignAuthConfig.class,
             fallbackFactory = UserClientFallbackFactory.class)
public interface UserClient {

    /** 单个用户（替代 BlogServiceImpl 里查 tb_user 拿昵称头像） */
    @GetMapping("/{id}")
    Result<UserDTO> getById(@PathVariable("id") Long userId);

    /** 批量：Feed 流一页 20 条博文，绝不能循环调 20 次 */
    @PostMapping("/batch")
    Result<Map<Long, UserDTO>> batchGet(@RequestBody Collection<Long> userIds);

    /** 共同关注：交给用户服务用 SINTER 算 */
    @GetMapping("/follow/common")
    Result<List<UserDTO>> commonFollow(@RequestParam("uid") Long uid, @RequestParam("targetId") Long targetId);
}
```

```java
// hmdp-voucher-service 调 order 服务查库存（用于 /voucher/list/{shopId} 的兜底）
@FeignClient(name = "hmdp-order-service", path = "/inner/order")
public interface OrderClient {
    @GetMapping("/result/{requestId}")
    Result<SeckillResultVO> result(@PathVariable("requestId") String requestId);

    @PostMapping("/stock/query")
    Result<Map<Long, Integer>> batchStock(@RequestBody List<Long> voucherIds);
}
```

#### 4.3.2 超时、重试、日志

```yaml
feign:
  sentinel:
    enabled: true                 # Feign 交给 Sentinel 管熔断降级（见 4.4）
  client:
    config:
      default:
        connectTimeout: 1000      # 连接超时 1s
        readTimeout: 3000         # 读超时 3s；秒杀链路内部调用不能超过网关超时
        loggerLevel: BASIC        # NONE/BASIC/HEADERS/FULL，FULL 会把 body 打进日志，只在排障时用
      hmdp-user-service:          # 按服务覆盖
        readTimeout: 800          # 用户信息读侧要快，慢就降级
        loggerLevel: BASIC
  compression:
    request.enabled: true
    response.enabled: true
```

| 主题 | 结论 |
|---|---|
| 重试 | **读接口**可重试（`Retryer.Default(100, 1000, 3)` + 幂等 GET）；**写接口（下单、扣库存、支付）禁止自动重试**，否则一次网络抖动生成多单。现状秒杀链路的可靠性靠 MQ 的 ack/死信，不靠 Feign 重试 |
| 与 Sentinel 冲突 | Feign 自带 `Retryer` 重试次数少（默认 5 次）会导致瞬时流量放大；用 Sentinel 时建议 `Retryer.NEVER_RETRY`，把重试交给 Sentinel 的熔断 + 上层业务 |
| 日志级别 | `Logger.Level` 是**每客户端**的；生产用 `BASIC`，排查时通过 Nacos 动态把某个 client 调成 `FULL`（Feign 的 Logger.Level 支持配置热更新） |
| 透传用户 | `RequestInterceptor` 里把当前 `UserContext`（网关传下来的 `X-User-Id`）和 `traceId` 塞进下游请求头，否则下游日志断链 |

```java
@Configuration
public class FeignAuthConfig {
    @Bean
    public RequestInterceptor userRelayInterceptor() {
        return template -> {
            Long uid = UserContext.getUserId();          // 从请求头或 ThreadLocal 取
            if (uid != null) template.header("X-User-Id", String.valueOf(uid));
            template.header("X-Inner-Token", InnerTokenHolder.get());   // 内部调用凭证
            String traceId = MDC.get("traceId");
            if (traceId != null) template.header("X-Trace-Id", traceId);
        };
    }
}
```

### 4.4 Sentinel

#### 4.4.1 规则类型与本项目落点

| 规则 | 用在哪 | 参数示例 |
|---|---|---|
| 流控·QPS 直接 | `POST /voucher-order/seckill/{id}` 保护自身线程池 | 单机 QPS 500（按压测定） |
| 流控·关联 | 券详情接口被秒杀挤占时，限制券详情 | `refResource=voucher-seckill` |
| 流控·链路 | 只想限制「从网关进来的」这条链路 | `limitApp` 配合 `WebCallbackManager` |
| 熔断·慢调用比例 | Feign 调 user-service（读侧） | RT>800ms 比例>50% 且请求数>10 → 熔断 10s |
| 熔断·异常比例 | Feign 调 ES | 异常比例>30% → 熔断 5s，降级走 MySQL `LIKE` |
| 热点参数 | `voucherId` 维度限流：单个券最多 200 QPS | 参数索引 0，例外项：热门券单独放宽 |
| 系统规则 | 单机 Load/CPU 兜底 | `highestSystemLoad=8` |

```java
@RestController
@RequestMapping("/voucher-order")
@RequiredArgsConstructor
public class VoucherOrderController {

    private final SeckillService seckillService;

    @PostMapping("seckill/{id}")
    @SentinelResource(value = "seckill",
            blockHandler = "seckillBlock",       // 被限流/熔断时走这个（签名要多一个 BlockException）
            fallback = "seckillFallback",        // 业务异常时走这个（可选）
            exceptionsToIgnore = BizException.class)
    public Result seckillVoucher(@PathVariable("id") Long voucherId) {
        return Result.ok(seckillService.seckill(voucherId, UserContext.getUserId()));
    }

    /** blockHandler 必须同参数 + 末尾多一个 BlockException，且同 Class */
    public Result seckillBlock(Long voucherId, BlockException ex) {
        log.warn("秒杀被限流 voucherId={} rule={}", voucherId, ex.getClass().getSimpleName());
        return Result.fail("当前排队人数过多，请稍后重试");
    }

    public Result seckillFallback(Long voucherId, Throwable t) {
        log.error("秒杀异常 voucherId={}", voucherId, t);
        return Result.fail("系统繁忙");
    }
}
```

| 关键点 | 说明 |
|---|---|
| `blockHandler` vs `fallback` | 前者只处理 `BlockException`（限流/熔断/授权/系统保护），后者处理业务异常；**两个都要写**，只写 fallback 会导致限流时走 fallback 而分不清是"被限流"还是"真故障" |
| 热点参数限流 | 用 `@SentinelResource` + `SphU.entry(res, EntryType.IN, 1, voucherId)`，或在 Sentinel 控制台配热点规则后由 `ParamFlowSlot` 自动生效；**必须显式传参数** |
| 与 Feign 整合 | `feign.sentinel.enabled=true` + `fallbackFactory`，能拿到异常原因；`fallback` 拿不到 |
| 规则持久化 | 控制台推的规则存在内存，重启即丢 ⇒ 必须持久化到 **Nacos**（`SENTINEL_GROUP`，dataId `hmdp-{service}-sentinel-flow.json`） |
| 网关流控 | 用 `sentinel-spring-cloud-gateway-adapter`，`GatewayFlowRule` 按 route id / API 分组 / 参数限流，比 `RequestRateLimiter` 功能多（能按 header、能熔断），**但同样需要持久化** |

```yaml
# 客户端接入 Sentinel 控制台
spring:
  cloud:
    sentinel:
      transport:
        dashboard: 127.0.0.1:8858
        port: 8719                 # 客户端与控制台通信端口，多实例需连续占用
      eager: true                  # 启动即注册，不等第一次请求
      datasource:
        flow:
          nacos:
            server-addr: ${NACOS_ADDR:127.0.0.1:8848}
            namespace: ${NACOS_NS:hmdp-dev}
            group-id: SENTINEL_GROUP
            data-id: hmdp-voucher-service-sentinel-flow.json
            data-type: json
            rule-type: flow
        degrade:
          nacos:
            server-addr: ${NACOS_ADDR:127.0.0.1:8848}
            namespace: ${NACOS_NS:hmdp-dev}
            group-id: SENTINEL_GROUP
            data-id: hmdp-voucher-service-sentinel-degrade.json
            data-type: json
            rule-type: degrade
```

```json
// SENTINEL_GROUP / hmdp-voucher-service-sentinel-flow.json
[
  { "resource": "seckill", "limitApp": "default", "grade": 1, "count": 500,
    "strategy": 0, "controlBehavior": 0, "clusterMode": false },
  { "resource": "/voucher/list/{shopId}", "limitApp": "default", "grade": 1,
    "count": 200, "strategy": 0, "controlBehavior": 2, "maxQueueingTimeMs": 200 }
]
```
> `grade`：0=线程数，1=QPS；`strategy`：0=直接，1=关联，2=链路；`controlBehavior`：0=快速失败，1=Warm Up，2=排队等待。秒杀入口用 `0`（快速失败，别让请求排队堆积），券列表用 `2`（削峰）。

### 4.5 RabbitMQ（通用约定；秒杀拓扑见 §6.3）

| 项 | 约定 |
|---|---|
| 序列化 | `Jackson2JsonMessageConverter`，`__TypeId__` 要限制（`DefaultJackson2JavaTypeMapper` 设白名单），否则反序列化漏洞 |
| 生产者可靠 | `publisher-confirm-type: correlated` + `publisher-returns: true` + `mandatory: true`；本地消息表兜底（见 §6.3） |
| 消费者可靠 | `acknowledge-mode: manual` + `prefetch: 1`（秒杀落库必须 1，避免单消费者囤积）；`retry.enabled: false`（不用 Spring 自带重试，用死信） |
| 幂等 | 每条消息带 `messageId`（= 现在的 `orderId` 或新 `requestId`），消费端 Redis `SETNX` + DB 唯一索引双保险 |
| 顺序 | 只有"同一 userId + 同一 voucherId"需要局部顺序 ⇒ 用 `routingKey = seckill.order.{voucherId}` + 单队列单消费者，或 `x-queue-type: quorum`；不要追求全局有序 |
| 监控 | `rabbitmq_prometheus` 插件 + Grafana 看 `queue_messages_ready`、`queue_messages_unacked`、publish/confirm/return 速率；**队列积压阈值告警**是秒杀兜底的第一道感知 |
| 延迟 | 两种：`x-message-ttl + x-dead-letter-exchange`（简单，但队列头阻塞会有延迟误差）；`rabbitmq_delayed_message_exchange` 插件（精确、可任意延迟，但需装插件）。本项目订单"15 分钟未支付自动取消"用插件版更省心 |

```java
@Configuration
public class MqConfig {
    @Bean public MessageConverter jsonConverter() { return new Jackson2JsonMessageConverter(); }

    // 秒杀订单：主队列 + 死信队列（见 §6.3 完整拓扑）
    @Bean public DirectExchange seckillExchange() {
        return ExchangeBuilder.directExchange("seckill.order.exchange").durable(true).build();
    }
    @Bean public Queue seckillQueue() {
        return QueueBuilder.durable("seckill.order.queue")
                .deadLetterExchange("seckill.dlx.exchange")
                .deadLetterRoutingKey("seckill.order.dead")
                .maxLength(200_000)                 // 兜底防爆
                .build();
    }
    @Bean public Binding seckillBinding() {
        return BindingBuilder.bind(seckillQueue()).to(seckillExchange()).with("seckill.order.*");
    }
}
```

### 4.6 Seata

**结论先说**：Seata 引入，但**只在非秒杀链路使用**（订单支付 + 余额扣减 + 券核销这类低 QPS 强一致场景）。秒杀主链路用「Redis 预扣 + MQ 最终一致 + 定时对账」，理由与数据见 §6.4。

### 4.7 Redis

| 方案 | 说明 | 推荐 |
|---|---|---|
| 单实例 + 多 db（现状） | `select 0/1/2` 分库，逻辑隔离 | 迁移期保留，但**不要用 db 当服务边界**（Redis Cluster 只有 db0） |
| 单实例 + key 前缀隔离 | `{service}:{domain}:{id}` | **推荐本期做法**：一个 Redis，靠前缀 + 归属表管理 |
| 主从 + 哨兵 | 高可用 | Redis 成为秒杀的单点，**必须**上哨兵或 Cluster；只少"不超卖"，但"服务不可用" |
| Redis Cluster | 分片 | 数据量不到，先不上；上了要注意 Lua 脚本的 key 必须在同一 slot（`seckill:stock:{id}`/`seckill:order:{id}` 用 `{id}` 做 hash tag 可解决） |

**key 归属表（谁能写）**：

| key | 模式 | Owner | 读方 |
|---|---|---|---|
| `login:code:{phone}` | String, TTL 2min | user | 无 |
| `login:token:{token}` | Hash, TTL 30min | user | **gateway**（校验 + 续期） |
| `cache:shop:{id}` | String(JSON)/空串, TTL 30min/2min | shop | shop |
| `cache:shop:type` | String(JSON) | shop | shop |
| `blog:liked:{blogId}` | ZSet | blog | blog |
| `feed:{userId}` | ZSet(score=时间戳) | blog | blog |
| `follow:{userId}` | Set | user | user |
| `sign:{userId}:{yyyyMM}` | BitMap | user | user |
| `shop:geo:{typeId}` | GEO | shop | shop / search |
| `seckill:stock:{voucherId}` | String | **voucher（预热+扣减）** | voucher、展示层 |
| `seckill:meta:{voucherId}` | Hash(begin/end) | **voucher（预热）** | voucher（Lua） |
| `seckill:order:{voucherId}` | Set(userId) | **voucher（Lua 写）** | voucher |
| `order:result:{requestId}` | String(JSON), TTL 10min | **order** | order、前端轮询 |
| `id:{biz}:{yyyy:MM:dd}` | String 自增 | 谁用谁申请（统一走 `IdGenerator`） | — |

> 拆分后 `seckill:*` 全部归 voucher-service 写、order-service 只在**对账/回补**时读（回补要用 `INCRBY` 补偿，见 §6.7）。跨服务改别人的 key 是微服务里最典型的耦合，必须靠约定 + Code Review 挡住。

### 4.8 分布式 ID

现状 `RedisIDWorker.nextId()` 继续可用，但要**收敛到公共模块**并把前缀改成枚举（见 §7.5）。是否换雪花取决于是否有"ID 里含时间、趋势递增、不依赖 Redis"的需求——秒杀订单 ID 用 Redis 号段/INCR 完全够，不需要上 Leaf。

### 4.9 链路追踪 / 日志 / 容器化 / 密钥

| 项 | 做法 |
|---|---|
| 追踪 | Spring Boot 2.3 → `spring-cloud-starter-sleuth` + `spring-cloud-sleuth-zipkin`；**关键改动**：MQ 生产/消费、Feign、Gateway 都要传播 traceId。RabbitMQ 需自己塞 header（`MessagePostProcessor` 写 `X-B3-TraceId`）；消费端用 `Tracer` 续接，否则秒杀链路在 MQ 处断链 |
| 采样率 | `spring.sleuth.sampler.probability=0.1`（生产 10%），压测时 0.01 |
| 日志 | logback pattern 里加 `[%X{traceId},%X{spanId}]`；Filebeat → Logstash → ES → Kibana。**至少要保证**：① 同一 traceId 能串起网关→voucher→MQ→order ② 秒杀失败日志带 `voucherId/userId/requestId` |
| 容器化 | `docker-compose.yml` 起 mysql/redis/nacos/rabbitmq/es/zipkin；应用用 Jib 或 Dockerfile 构建；K8s 后置（本项目 6 个服务用 Compose 更划算） |
| 密钥 | Nacos 里**不要存明文密码**：用环境变量占位 `${MYSQL_PWD}`，或 Nacos 加密插件；`hmdp-datasource-prod.yaml` 只写 `${MYSQL_PWD}`；`InnerTokenHolder` 的密钥同样走环境变量 |
| 配置快照 | `deploy/nacos/` 里导出所有 dataId 到 Git（Nacos 有导出功能），保证"集群挂了能重建"，同时可 review 配置变更 |

---

## 5. 逐模块迁移映射表

### 5.1 Controller → 目标服务

| 现有 Controller | 接口 | 目标服务 | 迁移动作 / 变化点 |
|---|---|---|---|
| `UserController` | `POST /user/code` | user | 直迁；短信通道抽 `SmsSender` 接口（现状大概率是打日志/假发送），加**同手机号 60s 限流**（现在只有 `login:code:{phone}` 2min TTL 兜底） |
| | `POST /user/login` | user | 直迁；token 仍用随机串 + `login:token:{token}` Hash；**新增** `POST /user/logout`（删 token，补掉现在的 TODO） |
| | `GET /user/me` | user | 改成读网关传下来的 `X-User-Id`（或内部 `GET /inner/user/{id}`），不再依赖 `UserHolder` |
| | `GET /user/info/{id}` | user | 对外保留；**新增内部接口** `GET /inner/user/{id}`、`POST /inner/user/batch` 供 blog/shop 服务白名单调用 |
| | `GET /user/{id}` | user | 与 `/user/info/{id}` 重复（现状两个都返回 `UserDTO`），建议**合并成一个**，前端同步改 |
| `ShopController` | `GET /shop/{id}` | shop | 直迁；`CacheClient.handleCachePenetration/handleCacheBreakdown` 下沉公共模块；`queryWithMutex`/`queryWithLogicalExpire` 两套实现保留，用 Nacos 开关选择（现状是代码里两套并存，线上只能有一个生效——**明确一个默认值**） |
| | `POST /shop`、`PUT /shop` | shop | 加 admin 角色校验（网关或服务内），并**发 MQ 事件 → 同步 ES**（今天没有 ES） |
| | `GET /shop/of/type` | shop → **search** | 现在的实现是「Redis GEO `shop:geo:{typeId}` + 距离排序分页（`SystemConstants.DEFAULT_PAGE_SIZE=5`/`MAX_PAGE_SIZE=10`）」。拆后：**主路径走 ES geo_distance 查询**（能组合类型 + 关键词 + 距离 + 排序），Redis GEO 保留为降级方案（ES 挂了回退） |
| | `GET /shop/of/name` | shop → **search** | 现在是 MyBatis-Plus `like` 模糊分页。迁到 ES `multi_match`（名称 + 类型名），带高亮；DB 的 `LIKE %x%` 无法走索引，是全表扫 |
| `ShopTypeController` | `GET /shop-type/list` | shop | 直迁；加本地 `Caffeine` 缓存（类型列表几乎不变，现在每次查 DB） |
| `BlogController` | `POST /blog` | blog | 直迁；Feed 推送从同步 `ZADD feed:{followerId}` 改成**推拉结合**（见 §5.4.4） |
| | `PUT /blog/like/{id}` | blog | 直迁；`blog:liked:{blogId}` ZSet 判重逻辑不变；`/blog/hot` 的榜单改由 ES 提供（见 §8.1） |
| | `GET /blog/hot` | blog → **search** | 现在按点赞数排序查 DB。数据量小可以保留 DB，但**热度应该带时间衰减**（`score = like*3 + comment*5 + exp(-age/24h)`），用 ES function_score 或 Redis ZSet 定时重算 |
| | `GET /blog/{id}` | blog | 直迁；`isBlogLiked` 需要当前 userId（来自网关头） |
| | `GET /blog/of/follow` | blog | 直迁；现在的 `queryBlogOfFollow(lastId, offset)` 用 `max+offset` 解决同分问题——**这段逻辑值得单独写单测**，迁移时最容易改坏 |
| | `GET /blog/likes/{id}`、`/blog/of/user`、`/blog/of/me` | blog | 直迁；`likes` 需要批量调 `UserClient.batchGet` 补昵称头像（**不要循环单查**） |
| `BlogCommentsController` | `/blog-comments/**` | blog | 直迁（不拆独立服务） |
| `FollowController` | `PUT /follow/{id}/{isFollow}` | user | 直迁；`follow:{userId}` Set 不变 |
| | `GET /follow/or/not/{id}` | user | 直迁 |
| | `GET /follow/common/{id}` | user | 直迁；`SINTER follow:{uid} follow:{targetId}`——**必须留在写 `follow:*` 的同一个服务**，否则需要跨服务取两个 Set 再求交，网络成本高且可能不一致 |
| `VoucherController` | `POST /voucher` | voucher | 直迁 + 发 MQ 同步 ES |
| | `POST /voucher/seckill` | voucher | **重点**：现在是同步 `setIfAbsent seckill:stock:` + `putIfAbsent seckill:meta:`。拆后仍由 voucher-service 做，但增加 ① 库写入与预热的一致性：先写库（本地事务）→ 事务提交后预热（`TransactionSynchronization#afterCommit`）→ 预热失败进补偿队列 ② 定时任务兜底重放未预热成功的券（见 §6.2） |
| | `GET /voucher/list/{shopId}` | voucher | 现在是「查 `tb_voucher` + 用 `seckill:stock:{id}` 覆写库存」。拆后**仍在 voucher-service**（它自己持有 `seckill:stock:` 的读权限）；若改成 order-service 主持久化库存，则需要 `OrderClient.batchStock` 一次批量查（禁止 N 次 Feign） |
| `VoucherOrderController` | `POST /voucher-order/seckill/{id}` | **voucher（入口）→ order（落库）** | 入口保留在 voucher-service：`UserContext.getUserId()` → Sentinel 热点限流 → `OrderClient`/内部 `IdGenerator` 生成 `requestId` + `orderId` → `EVALSHA seckill.lua` → 成功则发 MQ 并**立即返回 `{requestId, status:QUEUING}`**；order-service 消费后落库（详见 §6） |
| `UploadController` | `POST /upload/blog`、`GET /upload/blog/delete` | blog（暂留） | `SystemConstants.IMAGE_UPLOAD_DIR` 硬编码 `D:\Nginx\...` **必须先改成对象存储/MinIO 或共享卷**；否则 blog-service 多实例部署时图片写在不同机器上 |

### 5.2 Service / 工具类 → 归属

| 现有类 | 去向 | 说明 |
|---|---|---|
| `ShopServiceImpl` | shop | 拆出 `queryShopByType/queryShopByName` 的读侧到 search（或加策略开关，ES 不可用时回退） |
| `BlogServiceImpl` | blog | 内部 `queryById`/`isBlogLiked` 保留；查用户信息改 `UserClient` |
| `UserServiceImpl` | user | `sendCode`/`login`/`me`/`logout`(补) |
| `FollowServiceImpl` | user | `follow`/`isFollow`/`followCommons` |
| `VoucherServiceImpl` | voucher | 券 CRUD、`queryVoucherOfShop` |
| `SeckillVoucherServiceImpl` | voucher | 秒杀券创建 |
| `VoucherOrderServiceImpl` | **voucher + order 两个** | `seckillVoucher`/`parseSeckillCode`/`seckill.lua` → voucher；`createVoucherOrder`/PEL 处理 → order（换成 MQ 消费 + DLX） |
| `CacheClient`、`RedisData` | **hmdp-common** | 保持 API 不变（`handleCachePenetration`/`handleCacheBreakdown`/`setWithLogicalExpire`），只换包名；`CACHE_REBUILD_EXECUTOR` 的 10 线程池要改成可配置并加拒绝策略日志 |
| `RedisIDWorker` | **hmdp-common** | 改造成 `IdGenerator` 接口 + `RedisSegmentIdGenerator`（见 §7.5） |
| `SimpleRedisLock`、`Unlock.lua`、`Lock` | hmdp-common（或直接删） | 新链路已不用自研锁；保留只作为教学/降级备选，**别在新代码里用**。要用锁就用 Redisson（项目已有 3.13.6） |
| `UserHolder` | **hmdp-common（改造）** | 从 `ThreadLocal<UserDTO>` 改为 `UserContext`：由 `X-User-Id` 请求头填充的 `ThreadLocal<Long>`；Feign 拦截器自动透传 |
| `RefreshTokenInterceptor`、`LoginInterceptor` | **删除** | 逻辑搬到网关 `AuthGlobalFilter`；服务内只保留"从 Header 取 userId"的轻量解析器 |
| `MvcConfig` | 删除/缩小 | 只剩静态资源与参数解析器配置 |
| `WebExceptionAdvice` | **每个服务各一份**（公共模块提供父类） | 统一错误码：`401` 未登录、`403` 越权、`404` 不存在、`429` 限流、`500` 系统异常、`503` 熔断降级 |
| `SystemConstants.USER_NICK_NAME_PREFIX = "user_"` | user | 注册默认昵称 |
| `SystemConstants.IMAGE_UPLOAD_DIR` | blog（改造成对象存储配置） | 见上 |
| `RegexUtils`、`RegexPatterns`、`PasswordEncoder` | hmdp-common | 校验工具；`PasswordEncoder` 现状用于注册，登录走验证码 |
| `Result`、`UserDTO`、`LoginFormDTO`、`ScrollResult` | hmdp-common | `Result` 加 `requestId` 字段（秒杀异步化需要） |

### 5.3 表 → schema 归属

| 表 | 目标 schema | Owner 服务 | 备注 |
|---|---|---|---|
| `tb_user`、`tb_user_info` | `hmdp_user` | user | |
| `tb_follow`、`tb_sign` | `hmdp_user` | user | `tb_sign` 现状只写 Redis BitMap，DB 表可保留为归档 |
| `tb_shop`、`tb_shop_type` | `hmdp_shop` | shop | 同步到 ES |
| `tb_blog`、`tb_blog_comments` | `hmdp_blog` | blog | 同步到 ES |
| `tb_voucher`、`tb_seckill_voucher` | `hmdp_trade` | voucher | 券定义 + 秒杀库存（DB 侧权威库存） |
| `tb_voucher_order` | `hmdp_order` | order | **必须与 `tb_seckill_voucher` 同实例**（原因见下） |

> **为什么 `hmdp_trade` 与 `hmdp_order` 是同一 MySQL 实例的两个 schema，而不是两台库？**
> 因为 `createVoucherOrder` 的事务里同时做了「`UPDATE tb_seckill_voucher SET stock = stock - 1 WHERE voucher_id=? AND stock > 0`」和「`INSERT tb_voucher_order`」。跨实例就是分布式事务。现状用本地事务 + `uk_user_voucher` 保证的一致性是最强、最便宜的方案，**不要为了"库也要拆干净"把它拆成跨库事务**。
> 如果一定要拆到两台库：方案 A＝Seata AT（秒杀链路上 AT，性能不可接受，见 §6.4）；方案 B＝订单先落库、库存用 MQ 异步扣减 + 对账（引入少卖/超卖窗口，需要更强的对账）。**推荐：本期同实例分 schema，把它当作"逻辑分库"**。

### 5.4 五个典型重构点（before / after）

#### 5.4.1 登录与鉴权：拦截器 → 网关

| | 现状 | 改造后 |
|---|---|---|
| 校验位置 | `RefreshTokenInterceptor`（所有请求）+ `LoginInterceptor`（白名单外） | 网关 `AuthGlobalFilter`（白名单外全部校验） |
| 用户传递 | `UserHolder`（ThreadLocal，`UserDTO` 全量） | 请求头 `X-User-Id`（外加 `X-User-Nickname`），服务内 `UserContext` ThreadLocal |
| 续期 | 拦截器里 `expire(key, 30min)` | 网关里同样续期（**注意**：网关每次请求都查 Redis，是新的热点 key；可用本地 Caffeine 缓存 5s 降低 QPS，代价是登出后最多 5s 内仍可通过——要明确接受这个窗口，或者对 `/user/logout` 做主动失效广播） |
| 敏感接口 | 服务内 `UserHolder.getUser()` 判空 | 网关已拦；服务内**必须再校验一次** `X-User-Id` 与业务对象归属（例如"取消订单"要校验 `order.userId == X-User-Id`），别把授权全押在网关 |
| 内部接口 | 不存在 | `/inner/**` 不经过网关，靠网络隔离 + `X-Inner-Token` |

#### 5.4.2 共同关注：为什么留在 user 服务

现状 `FollowServiceImpl.followCommons`：`SINTER follow:{uid} follow:{targetId}` → 再 `listByIds` 查用户 → `UserDTO` 列表。
- 拆到独立"socail 服务"后，虽然 `follow:*` 归它，但**查用户要 Feign 回 user 服务**，形成 user ↔ social 双向依赖。
- 结论：**关注 + 签到 + 用户 都在 user 服务**，`SINTER` 用本地 `StringRedisTemplate` 执行，零跨服务调用。
- 只有一种情况该拆：社交要做独立推荐/关系链计算（粉丝数千万、关系链存图库），那是另一个量级。

#### 5.4.3 附近商铺：Redis GEO → ES geo_point（含分工）

现状 `queryShopByType(typeId, current, x, y)`：`GEOSEARCH shop:geo:{typeId} BYRADIUS ... ASC` + 距离填充。
- 改造后主路径：ES `geo_distance` + `type_id` 过滤 + `sort: _geo_distance`（能同时按名称/评分/券过滤，这是 Redis GEO 做不到的）。
- 保留 Redis GEO 的理由：① ES 集群挂了时的降级路径 ② 极热点商圈（如"国贸附近"）先用 Redis 挡一层，降低 ES 压力。
- 两者数据来源不同步的风险：GEO 由 shop-service 写，ES 由 Canal/MQ 同步——**允许短暂不一致**（附近商铺推荐场景可接受），但要监控差异率（见 §8.3）。

#### 5.4.4 Feed 推送：同步推 → 推拉结合

现状 `saveBlog` 里 `for (Long fid : followers) { ZADD feed:{fid} score=now member=blogId }` —— 粉丝多时是同步循环，发一条博文 O(粉丝数) 次 Redis 写，会拖慢发博接口。
改造：
- 粉丝数 < 阈值（如 1000）：**推模式**（异步 MQ `blog.feed.exchange` → blog-service 消费者批量 `ZADD`，用 pipeline）；发博接口立即返回。
- 粉丝数 ≥ 阈值：**拉模式**（大 V 的博文只写自己的发件箱 `outbox:{authorId}`，读时 `ZUNIONSTORE` 合并关注列表的发件箱）。
- `queryBlogOfFollow(lastId, offset)` 的 max+offset 语义**保持不变**，否则前端滚动分页会重复/漏数据。
- 代价：推拉混合后，读路径变复杂（要合并推箱与拉箱），并且**必须有离线补偿**（写 MQ 失败时粉丝 feed 缺一条，需要定时任务按 `tb_blog.create_time` 与 `feed:*` 对账）。

#### 5.4.5 缓存工具下沉：`CacheClient` 进公共模块

- 现在 `CacheConfig` 里 `new CacheClient(stringRedisTemplate)`，被 shop/blog 直接注入。
- 下沉方案：`hmdp-common` 里提供 `CacheClient` + `@AutoConfiguration`（Spring Boot 2.3 用 `spring.factories` 注册 `EnableAutoConfiguration`），并在公共模块里把 `CACHE_REBUILD_EXECUTOR` 的线程数、`CACHE_NULL_TTL`、`CACHE_SHOP_TTL` 改成 `@ConfigurationProperties("hmdp.cache")` 可配。
- **副作用**：`handleCacheBreakdown` 的逻辑过期实现依赖 `RedisData`（带 `expireTime` 字段），如果公共模块要泛化，注意序列化兼容（现在是 JSON 字符串存 `RedisData`，字段名改了就反序列化失败——历史缓存要能优雅丢弃，靠 TTL 自然过期或加版本前缀 `cache:shop:v2:{id}`）。

### 5.5 前端契约变化（要同步改前端）

| 变化 | 现状 | 改造后 |
|---|---|---|
| 路径前缀 | `/user/login`、`/shop/1` | `/api/user/login`、`/api/shop/1`（网关 RewritePath 去掉 `/api`；若不想改前端，网关不做 Rewrite，把老路径直接路由——**推荐后者，前端零改动**） |
| 鉴权头 | `authorization: {token}` | 不变（网关读取同名头），下游服务改读 `X-User-Id` |
| 秒杀返回 | `{"success":true,"data": 123456789}`（同步 orderId） | `{"success":true,"data":{"requestId":"...","status":"QUEUING"}}` + 轮询 `GET /api/order/result/{requestId}` |
| 错误码 | `Result.fail("库存不足")` 全 200 | 引入 HTTP 状态码：401/429 要有独立语义，前端才能区分"请重新登录"和"限流稍后再试" |
| 图片地址 | 本地 Nginx 路径 | 对象存储/CDN 域名 |

---

## 6. 秒杀链路的微服务化（重点章节）

> 这一节是本方案的核心：现有秒杀链路（Lua 三段判序 + Redis Stream 异步落库 + 三重一人一单 + PEL 重试上限）已经是单体能达到的较高水位，微服务改造**不能把这些丢了**，只能把它们重新分配归属，并把"自己造的轮子"换成中间件能力。

### 6.1 拆分后的职责与 key/数据归属

| 资产 | 现状位置 | 改造后 Owner | 谁可以读 | 变更点 |
|---|---|---|---|---|
| `seckill.lua` | `resources/seckill.lua`，由 `VoucherOrderServiceImpl` 加载 | **voucher-service** | — | 脚本搬到 `hmdp-voucher-service/src/main/resources/lua/seckill.lua`，用 `RedisScript` + `EVALSHA`/`DefaultRedisScript`（保持 `setLocation(new ClassPathResource("seckill.lua"))` 的写法即可，Spring 会自动 `SCRIPT LOAD` + `EVALSHA`） |
| `seckill:stock:{voucherId}` | 预热写、Lua 扣减 | **voucher-service（写）** | voucher（展示层）、order（对账/回补） | **归属不变**，但增加"回补接口"由 order-service 在对账时调用（不直接改 key） |
| `seckill:meta:{voucherId}` | 预热写 | **voucher-service** | voucher（Lua） | 不变 |
| `seckill:order:{voucherId}` | Lua `SADD` | **voucher-service** | voucher（Lua 判重） | 不变 |
| `tb_seckill_voucher.stock` | `createVoucherOrder` 里 `stock = stock - 1` | **order-service（写）** | voucher（读，展示兜底） | 事务边界跟着 order 走，见 §5.3 |
| `tb_voucher_order` | `createVoucherOrder` insert | **order-service** | order、voucher（Feign 批量查） | 唯一索引 `uk_user_voucher` 保留 |
| `ID_PREFIX...` 订单号 | `RedisIDWorker.nextId("_SECKILL_VOUCHER_ORDER")` | **hmdp-common `IdGenerator`** | 所有服务 | 前缀统一（见 §7.5） |
| `stream.orders` | `XADD` + 单机消费 | **删除** | — | 换成 RabbitMQ（§6.3） |

**入口放在 voucher-service 而不是 order-service 的理由**：
1. Lua 脚本要读 `seckill:stock/meta/order`，这三个 key 归 voucher，把入口放 order 会让 order 反过来依赖 voucher 的 key 语义；
2. 券的写（预热）与券的抢（Lua）在同一个服务里，**预热与开抢的时序能用本地代码保证**；
3. order-service 只做"落库 + 对账"，是最纯粹的写消费者，扩缩容独立（秒杀落库慢时只扩 order，不动入口）。

### 6.2 预热流程（从"建券时同步预热"到"事件驱动 + 定时兜底"）

现状：`POST /voucher/seckill` 在**同一个方法里**插 `tb_voucher`/`tb_seckill_voucher`、然后 `setIfAbsent seckill:stock:` 和 `putIfAbsent seckill:meta:`。单体下"先写库再写 Redis"，写 Redis 失败会让这个 HTTP 请求 500，但库已提交 —— 数据已经在，Redis 没预热，用户抢购时 Lua 读到库存 nil 返回 `1`（库存不足），**表现为"券卖不出去"**，且没有任何告警。

改造后的预热流程（仍在 voucher-service 内，但结构清晰 + 有兜底）：

```java
@Service
@RequiredArgsConstructor
public class SeckillVoucherService {

    private final VoucherMapper voucherMapper;
    private final SeckillVoucherMapper seckillVoucherMapper;
    private final StringRedisTemplate redis;
    private final PreheatTaskMapper preheatTaskMapper;   // 新增：预热任务表（本地可靠事件）

    /** 建券：① 本地事务写库 + 落一条预热任务 ② 事务提交后再真的预热（失败靠任务表重放） */
    @Transactional(rollbackFor = Exception.class)
    public Long createSeckillVoucher(VoucherDTO dto) {
        Voucher voucher = BeanUtil.copyProperties(dto, Voucher.class);
        voucherMapper.insert(voucher);
        SeckillVoucher sv = new SeckillVoucher()
                .setVoucherId(voucher.getId())
                .setStock(dto.getStock())
                .setBeginTime(dto.getBeginTime())
                .setEndTime(dto.getEndTime());
        seckillVoucherMapper.insert(sv);
        // 本地消息表：与业务同事务，保证"库里有券，就一定有预热任务"
        preheatTaskMapper.insert(new PreheatTask(voucher.getId(), PreheatStatus.PENDING));
        return voucher.getId();
    }

    /** 事务提交后立即预热（失败不回滚业务，交给重放任务） */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onCreated(SeckillVoucherCreatedEvent e) {
        try {
            doPreheat(e.getVoucherId());
            preheatTaskMapper.markDone(e.getVoucherId());
        } catch (Exception ex) {
            log.error("秒杀券预热失败，等待补偿 voucherId={}", e.getVoucherId(), ex);
        }
    }

    /** 幂等预热：与现状的 setIfAbsent / putIfAbsent 语义完全一致，重复调用不会把库存重置回满 */
    public void doPreheat(Long voucherId) {
        SeckillVoucher sv = seckillVoucherMapper.selectById(voucherId);
        long now = System.currentTimeMillis();
        long end = sv.getEndTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        long begin = sv.getBeginTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        if (end <= now) return;                                  // 已结束的券不预热

        String stockKey = RedisConstants.SECKILL_STOCK_KEY + voucherId;
        // 与现状一致：setIfAbsent —— 绝不覆盖已被 Lua 扣减过的库存
        redis.opsForValue().setIfAbsent(stockKey, String.valueOf(sv.getStock()),
                end - now, TimeUnit.MILLISECONDS);

        String metaKey = RedisConstants.SECKILL_META_KEY + voucherId;
        // 与现状一致：putIfAbsent 当幂等哨兵；不整体覆写，避免 begin/end 被改坏
        redis.opsForHash().putIfAbsent(metaKey, "begin", String.valueOf(begin));
        redis.opsForHash().putIfAbsent(metaKey, "end", String.valueOf(end));
        redis.expireAt(metaKey, new Date(end + TimeUnit.DAYS.toMillis(1)));
    }

    /** 定时兜底：每 5 分钟扫 PENDING 的预热任务，重放（幂等安全） */
    @Scheduled(cron = "${seckill.preheat.cron:0 */5 * * * ?}")
    public void replayPreheat() { /* select * from preheat_task where status=PENDING and retry<5 ... */ }
}
```

| 变化点 | 现状 | 改造后 | 为什么 |
|---|---|---|---|
| 预热时机 | 与建券同一个 HTTP 方法、同一段代码 | 建券（事务）→ AFTER_COMMIT 事件 → 预热 → 失败落任务表 | 现状"库成功 + Redis 失败"是静默故障；现在有任务表可重放、可告警 |
| 幂等语义 | `setIfAbsent` + `putIfAbsent` | **完全保留**（这是现状里最正确的设计，不要改） | 若改成 `set`（无条件覆写），会在活动进行中把库存重置回满 ⇒ 超卖 |
| Redis 重启后的恢复 | 无（"Redis 挂掉则预热数据丢失、该券秒杀直接不可用"） | 定时任务扫"未结束的秒杀券"重建 `seckill:stock`/`seckill:meta`（**注意**：必须用 `DB 库存 - 已成功订单数`，不能直接用 `tb_seckill_voucher.stock`… 其实可以用，因为 order-service 落库时会同步扣 DB 库存，DB 就是权威） | 把"Redis 挂 = 券不可用"降级为"最多 5 分钟不可用" |
| `seckill:order:{voucherId}` 丢失 | 无恢复手段 ⇒ 可能重复下单（靠 DB count + 唯一索引兜住） | 从 `tb_voucher_order` 按 `voucher_id` 重建 Set（活动进行中慎用，会有一致性窗口） | 恢复路径要有，但默认关闭（`seckill.recover.order-set=false`） |

> **投票/取舍**：预热重建"以 DB 为权威"最简单，但要求 `order-service` 的扣减是同步落库的（本方案正是这样）。如果将来 order 的落库也异步化（先写日志再批量刷盘），StockKey 的重建就必须用「Redis 预扣量 - 已落库订单量」推断，复杂度陡增——**这就是为什么本方案坚持"MQ 消费端同步落库"**。

### 6.3 Redis Stream → RabbitMQ 的等价替换

#### 6.3.1 现状的 Stream 用法与它的五个硬伤

现状（`VoucherOrderServiceImpl`）：`XADD stream.orders * userId ? voucherId ? id ?` + `XGROUP CREATE stream.orders g1 $` + 单线程 `while(true)` 消费 + `XPENDING` 算投递次数 + `SECKILL_ORDER_MAX_RETRY = 3L` 后 `XACK` 丢弃。

| 硬伤 | 具体表现 |
|---|---|
| 投递次数要自己算 | `XPENDING(pending(queue, Consumer.from("g1","c1"), Range.unbounded(), 100L))` 只取 100 条，**超过 100 条 PEL 时统计不全**；`getTotalDeliveryCount()` 需要自己判断与累加 |
| 没有死信概念 | "投递 3 次失败就 `XACK` 丢弃 + error 日志"——数据**真的丢了**，只能靠人看日志去补 |
| 消费者组语义弱 | 没有 prefetch、没有"消息级 ack 超时重投"的成熟语义，`c1` 名字写死导致多实例时 PEL 归属混乱 |
| 没有延迟能力 | 订单 15 分钟未支付自动取消这类需求，Stream 做不了（要自己写定时扫 ZSet） |
| 运维工具少 | Redis 没有"队列积压"的专门监控面板，`XLEN`/`XPENDING` 要自己写 Prometheus exporter；消息既没有 trace 也没有管理台可重放 |
| 混合风险 | 秒杀消息和生产用的 Redis **同一个实例**（缓存、token、GEO 都在这），队列积压会挤占缓存内存，甚至触发 `maxmemory` 淘汰把 `seckill:stock:` 淘汰掉 ⇒ **库存 key 消失 = 该券直接卖不动**（Lua 读 nil 返回 1）。这是现状最危险的一点 |

#### 6.3.2 目标拓扑

```
                         ┌────────────────────────────┐
   voucher-service       │  seckill.order.exchange     │      order-service
   (Lua 成功)  ──publish─▶│  direct, durable            │
                         └───────┬────────────────────┘
                                 │ rk = seckill.order.{voucherId}
                                 ▼
                    ┌──────────────────────────┐        ┌──────────────────────────┐
                    │ seckill.order.queue       │──nack─▶│ seckill.order.dlq         │
                    │ durable, prefetch=1       │        │ durable, 人工/定时重放     │
                    │ x-dead-letter-exchange    │        └──────────────────────────┘
                    └──────────┬───────────────┘                    ▲
                               │ consume(manual ack)                │
                               ▼                                    │
                    ┌──────────────────────────┐                    │
                    │ order-service 消费者       │──超过重试上限────────┘
                    │ 幂等 + 本地事务落库        │
                    └──────────┬───────────────┘
                               │ 失败(系统异常)
                               ▼
                    ┌──────────────────────────┐
                    │ seckill.retry.delay.queue │  TTL 5s，到期后由 DLX 回到主队列
                    │ (延迟重试，替代 20ms/1000ms 的 sleep) │
                    └──────────────────────────┘
```

| 组件 | 名字 | 参数 | 对应现状 |
|---|---|---|---|
| Exchange | `seckill.order.exchange` | direct, durable | `stream.orders` 这个 key 本身 |
| Queue | `seckill.order.queue` | durable, `prefetch=1`, `x-dead-letter-exchange=seckill.dlx.exchange`, `x-dead-letter-routing-key=seckill.order.dead`, `x-max-length=200000`（溢出丢弃到 DLX） | `g1/c1` 的消费组 |
| RoutingKey | `seckill.order.{voucherId}` | 便于按券排查 + 将来按券分片 | 消息体里的 `voucherId` 字段 |
| Message | `{requestId, orderId, userId, voucherId, createTime}` | JSON，含 `messageId`（Spring 的 `MessageProperties.MESSAGE_ID`） | Stream 的 `userId/voucherId/id` 三元组 |
| 死信 | `seckill.dlx.exchange` → `seckill.order.dlq` | durable，`x-message-ttl=7 天` | 现状的"3 次后 `XACK` 丢弃" |
| 延迟重试 | `seckill.retry.delay.queue`（`x-message-ttl=5000`, `x-dead-letter-exchange=seckill.order.exchange`, rk 回主队列） | 每级延迟不同 TTL，做阶梯重试（5s/30s/5min） | 现状 `SECKILL_ORDER_RETRY_SLEEP_MS = 1000L` 的 sleep 重试 |
| 结果回写 | Redis `order:result:{requestId}`（TTL 10min） | 供前端轮询 | 现状同步返回 orderId |

#### 6.3.3 生产者：本地消息表 + publisher confirm（解决"Lua 成功但消息没进 MQ"）

**最关键的一致性缺口**在改造后依然存在，而且比现状更值得处理：Lua 里 `INCRBY -1` + `SADD` 已执行，如果紧随其后的 `publish` 失败（网络/交换机不存在/broker 重启），库存被扣了但订单永远不会落库 ⇒ **少卖**（现状 Stream 版是同一个 Redis，`XADD` 在同一实例内，失败概率更低——这是 Stream 的一个真实优势，要承认）。

方案 A（推荐）：**Lua 里不 XADD，改为"扣减 + 记录待发送"**，再由应用层可靠发送

```java
// 1) Lua：扣减成功后把消息写进同实例的 List（与扣减同一个 Redis，命令原子）
//    redis.call('LPUSH', 'seckill:pending:msg:' .. voucherId, cjson.encode({...}))
// 2) 发送：后台线程 BRPOP 取出 → publish → confirm 成功才 LREM
// 3) 崩溃窗口：进程挂了消息还在 List 里，重启后继续发（at-least-once）
```

方案 B（更简单，代价是可接受的少卖）：直接 `rabbitTemplate` 发送 + `ConfirmCallback` 失败时**回补库存**（`INCRBY seckill:stock:{voucherId} 1` + `SREM seckill:order:{voucherId} userId`）并记录一条"发送失败"日志。

| | 方案 A：本地消息表/Redis List 中转 | 方案 B：confirm 失败即回补 |
|---|---|---|
| 一致性 | at-least-once，不丢（消费端要幂等） | 有极小窗口丢（confirm 回调本身失败/进程被杀） |
| 复杂度 | 高（多一个搬运线程 + 清理逻辑） | 低（一个 `ConfirmCallback` + 一次回补） |
| 适合 | 大促、券价值高、不能少卖 | 日常、能接受百万分之一少卖 |
| 与现状对比 | 相当于把 Stream 的"同实例原子写"保留下来，只是消费端换成 MQ | 相当于放弃原子性，用补偿兜底 |

> 诚实结论：**本期选方案 B**（有对账兜底，见 §6.7），方案 A 写进文档作为演进方向。面试时能讲清两者的取舍比只会说"用 MQ 就可靠了"更有说服力。

#### 6.3.4 消费者：手动 ack + 幂等 + DLX

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class SeckillOrderConsumer {

    private final VoucherOrderService orderService;

    @RabbitListener(queues = "seckill.order.queue",
            containerFactory = "seckillContainerFactory")   // ack=manual, prefetch=1, concurrency=4~8
    public void onMessage(SeckillOrderMessage msg, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        String requestId = msg.getRequestId();
        try {
            // 幂等第一道：Redis SETNX（requestId），TTL 24h
            Boolean first = redis.opsForValue().setIfAbsent("seckill:consume:" + requestId, "1", 24, TimeUnit.HOURS);
            if (Boolean.FALSE.equals(first)) { channel.basicAck(tag, false); return; }

            orderService.createVoucherOrder(msg);     // 内部：count 预检 + UPDATE stock>0 + INSERT
            // 结果回写（供前端轮询）
            redis.opsForValue().set("order:result:" + requestId,
                    JSONUtil.toJsonStr(OrderResult.success(msg.getOrderId())), 10, TimeUnit.MINUTES);
            channel.basicAck(tag, false);

        } catch (DuplicateKeyException e) {
            // 一人一单：uk_user_voucher 冲突。必须是"非事务方法"里捕获，见 §6.8
            log.info("重复下单 requestId={} userId={} voucherId={}", requestId, msg.getUserId(), msg.getVoucherId());
            redis.opsForValue().set("order:result:" + requestId,
                    JSONUtil.toJsonStr(OrderResult.fail("不能重复下单")), 10, TimeUnit.MINUTES);
            channel.basicAck(tag, false);             // 终态：ACK，不重试

        } catch (BizException e) {
            // 库存扣减失败（stock<=0）等业务终态
            log.warn("秒杀落库业务失败 requestId={} msg={}", requestId, e.getMessage());
            redis.opsForValue().set("order:result:" + requestId,
                    JSONUtil.toJsonStr(OrderResult.fail(e.getMessage())), 10, TimeUnit.MINUTES);
            channel.basicAck(tag, false);

        } catch (Exception e) {
            // 系统异常（DB 连接断了）：进死信 + 回写 RETRYING，绝不 requeue=true（会死循环打爆）
            log.error("秒杀落库系统异常，进入死信 requestId={}", requestId, e);
            redis.opsForValue().set("order:result:" + requestId,
                    JSONUtil.toJsonStr(OrderResult.retrying()), 10, TimeUnit.MINUTES);
            channel.basicNack(tag, false, false);     // requeue=false → DLX
        }
    }
}
```

```java
@Bean
public SimpleRabbitListenerContainerFactory seckillContainerFactory(ConnectionFactory cf,
                                                                    MessageConverter mc) {
    SimpleRabbitListenerContainerFactory f = new SimpleRabbitListenerContainerFactory();
    f.setConnectionFactory(cf);
    f.setMessageConverter(mc);
    f.setAcknowledgeMode(AcknowledgeMode.MANUAL);   // 手动 ack
    f.setPrefetchCount(1);                          // 秒杀必须 1，避免单消费者囤消息导致其他消费者空闲
    f.setConcurrentConsumers(4);
    f.setMaxConcurrentConsumers(16);
    f.setDefaultRequeueRejected(false);             // 关键：异常默认不 requeue，交给 DLX
    return f;
}
```

**死信队列的处理**（替代现状的"重试 3 次丢弃"）：

| 处理方式 | 做法 | 适用 |
|---|---|---|
| 定时重放 | 定时任务从 `seckill.order.dlq` 拉消息，检查 `order:result:` 与 DB 是否已有该订单；没有则重新 publish 到主队列（带 `retryCount+1`），超过 5 次转入人工表 | 默认策略 |
| 人工处理 | RabbitMQ 管理台 `Get messages` + 重投 | 量少、需人工判断 |
| 自动回补 | 若该券活动已结束且重放仍失败 ⇒ 回补 `seckill:stock` + `SREM seckill:order` 并给用户发失败通知 | 保证"不锁死用户的购买资格" |

> **对比现状**：现状 `SECKILL_ORDER_MAX_RETRY=3` 之后 `XACK` 丢弃 + error 日志 = 数据静默丢失；改造后消息进 DLQ 持久化 7 天 + 定时重放 + 可人工干预，**这是换 MQ 最实在的收益**。

#### 6.3.5 Stream vs RabbitMQ 对比表（面试可直接用）

| 维度 | Redis Stream（现状） | RabbitMQ（改造后） | 说明 |
|---|---|---|---|
| 消息可靠性 | `XADD` 与库存扣减同一实例、同一原子脚本，理论上更"强" | 需要 confirm + 本地消息表补齐 | **Stream 在这点上不输**，要如实说 |
| 重试语义 | 自己数 `XPENDING` 的 `getTotalDeliveryCount()`，且只取 100 条 | 原生 `nack` + DLX + 延迟队列阶梯重试 | MQ 完胜 |
| 死信 | 无（只能 ACK 丢弃） | `x-dead-letter-exchange` | MQ 完胜 |
| 延迟消息 | 无 | TTL+DLX 或 `delayed_message_exchange` 插件 | MQ 完胜 |
| 消费模型 | 消费者组有，但无 prefetch、无公平分发控制 | prefetch、并发消费者、QoS、单活消费者 | MQ 胜 |
| 顺序性 | 单 Stream 内天然有序 | 需要 `routingKey=voucherId` + 单队列 + `prefetch=1` | Stream 简单 |
| 运维 | `XLEN`/`XPENDING` 自己写监控；无管理台 | 管理台、`rabbitmq_prometheus`、队列积压/消费者数/`unacked` 现成 | MQ 完胜 |
| 资源隔离 | 与缓存/token 共用 Redis，`maxmemory` 淘汰可能删掉 `seckill:stock:` | 独立进程，互不影响 | MQ 完胜（**这是换掉它的最强理由**） |
| 引入成本 | 0（已在用） | 多一个中间件（Docker 一行）、多一套 confirm/ack/幂等代码 | Stream 胜 |
| 峰值吞吐 | Redis 单线程，`XADD` 会和其他命令抢 CPU | 可水平扩展（多队列 + 多消费者） | MQ 胜（量大时） |

**结论**：本项目的量级下 Stream 也能跑，换 MQ 的核心收益是**死信/延迟/监控/资源隔离**四件事，代价是"扣减与入队的原子性"要用 confirm + 对账补回来。这个取舍要在文档和面试里都讲明白。

#### 6.3.6 迁移步骤（不停机灰度）

| 步骤 | 动作 | 验收 |
|---|---|---|
| 1 | 建 Exchange/Queue/DLQ，order-service 同时消费 MQ 与 `stream.orders` | 老链路指标不变 |
| 2 | voucher-service 用开关 `seckill.mq.enabled=false/true` **双写**（Lua 继续 XADD，同时 publish MQ），order-service 按 `requestId` 幂等去重 | 两路消息都能落库且不重复 |
| 3 | 打开 `seckill.mq.enabled=true`、关闭 Stream 消费，观察 30 分钟 | DB 订单量、Redis 扣减量一致（对账任务校验，见 §6.7） |
| 4 | 删除 `stream.orders` 相关代码与 `XGROUP` 初始化 | 代码里搜不到 `XADD`/`XPENDING` |
| 5 | 回滚方案 | 开关拨回 `false`，Stream 消费线程恢复（代码保留一个版本周期） |

### 6.4 秒杀链路要不要用 Seata？——明确论证

#### 6.4.1 结论

**秒杀主链路不要用 Seata AT。** 用「Redis Lua 预扣（事实上的准入） + MQ 最终一致 + 定时对账兜底」。Seata 引入到**订单支付/退款/券核销**这类低 QPS、必须强一致的链路。

#### 6.4.2 为什么 AT 不能放在秒杀主链路

| 成本项 | 具体机制 | 在本项目的后果 |
|---|---|---|
| 全局锁 | AT 在**本地事务提交前**就要拿全局锁（`lock_table` 记录 `xid + table + pk`），提交后才释放；同一行（`tb_seckill_voucher.voucher_id=?`）会被串行化 | 秒杀**所有请求打的都是同一行库存**（热门券就一行），全局锁把并发变成串行：单机 QPS 从 Lua 的几万降到几百 |
| 额外 RT | 一次 AT 全局事务 = 注册分支 + 拿全局锁 + 写 undo_log + 两次 RPC 到 TC | 单次下单 RT 从 ~10ms 涨到 30~80ms；秒杀的成功量被 RT 直接限制 |
| undo_log 写放大 | 每次 `UPDATE tb_seckill_voucher` 前要 `SELECT` 前置镜像并写 `undo_log` 行 | 库存行被高频更新，undo_log 表迅速膨胀（百万级行），需要定期清理，否则查询变慢 |
| TC 单点与新故障域 | TC 挂了/Raft 抖了，整个下单链路不可用 | 支付链路不可用是可以接受的（重试即可），秒杀期间**任何额外依赖都是风险** |
| 与"少卖不超卖"目标不符 | AT 能保证强一致，但本项目的核心诉求是**抗住高并发 + 不超卖**，少卖已经用对账兜底 | 用 AT 是"用最贵的方案解决一个已经用便宜方案解决的问题" |
| 回滚代价 | 全局回滚要按 undo_log 逆向补偿，且补偿期间全局锁仍在 | 秒杀失败率高（库存不足是常态），如果每个失败都走全局事务，等于给"失败"也付了事务成本 |

> 数字上的直觉（估算，需压测验证）：Lua 预扣路径单机可支撑 5k~20k QPS（取决于 Lua 复杂度与网络），AT 路径同一行热点更新大约 300~1500 QPS 且随并发升高而恶化（锁等待）。**差一个数量级**。

#### 6.4.3 什么场景才该用 Seata（反例，面试常问）

| 场景 | 请求量级 | 一致性要求 | 该用什么 |
|---|---|---|---|
| 用户下单支付：`tb_voucher_order` 状态改"已支付" + `tb_user_info` 扣余额 + 券核销 | 低（个位数 QPS） | **强一致**（钱不能错） | **Seata AT**（同库多表时甚至不需要，用本地事务；跨库/跨服务时用 AT） |
| 跨服务的"发券给用户"（券服务 + 用户服务） | 低 | 最终一致可接受 | MQ + 幂等 |
| 秒杀库存扣减 + 订单创建 | 极高 | 不超卖 + 少卖可对账 | **不用 Seata**：Redis 预扣 + MQ + 对账 |
| 退款：订单状态 + 余额 + 券状态回滚 | 低 | 强一致 | AT 或 TCC（TCC 更可控，但要写三个方法） |
| 跨三个以上服务、含外部 HTTP 调用（银行/支付网关） | 低 | 需要补偿而非回滚 | **SAGA**（长事务、步骤可补偿） |

#### 6.4.4 AT / TCC / SAGA / XA 四种模式对照与本项目落位

| 模式 | 一致性 | 侵入性 | 隔离性 | 性能 | 适合放哪（本项目） |
|---|---|---|---|---|---|
| **AT**（自动补偿，基于 undo_log 反向 SQL） | 最终一致（读未提交级别，有脏读风险） | **最低**（一个 `@GlobalTransactional`） | 全局锁写隔离，读不隔离 | 中（全局锁 + undo_log） | 支付/退款/券核销——**跨库多表、低 QPS、要求强一致的写场景** |
| **TCC**（Try-Confirm-Cancel，三段式） | 最终一致，业务自己保证 | 高（要写 3 个方法 + 防悬挂/空回滚） | 由业务自己控制（Try 里冻结资源） | **高**（无全局锁，Try 只做预留） | 若一定要给秒杀做跨服务强一致：**TCC 比 AT 合适**（Try=冻结库存，Confirm=扣减+建单，Cancel=释放冻结）。但本方案不推荐这么做，因为并发下"冻结"仍然是热点行 |
| **SAGA**（长事务 + 补偿） | 最终一致 | 中（每步写补偿） | 无隔离 | 高 | 跨多服务、含外部调用的退款/开票流程；本项目暂时用不上 |
| **XA**（数据库层两阶段提交） | **强一致** | 低（靠驱动） | 强（锁到全局提交） | **最低**（同步阻塞、锁持有时间长） | 只在"必须强一致且量极小"（如财务对账写两库）时才用；秒杀绝对不用 |

**面试话术**：AT 的价值是"**不改业务代码就能拿到最终一致**"，代价是全局锁 + undo_log + TC 依赖；所以它适用于**跨库的低频强一致写**。高并发热点写（秒杀库存）天然不适配任何全局事务，因为全局事务的本质是"用串行化换一致性"，而秒杀恰恰要靠"把一致性判断前移到 Redis 单线程原子操作"来换取吞吐。

#### 6.4.5 Seata 落地细节（部署 + 配置 + 三个经典坑）

| 角色 | 部署 | 本项目 |
|---|---|---|
| TC（事务协调者） | 独立部署 `seata-server`，`file` 模式（单机）或 `db` 模式（集群，三张表 `global_table`/`branch_table`/`lock_table`）+ Nacos 注册 | Docker 起一个 TC，注册到 Nacos，`store.mode=db` |
| TM（事务发起方） | 加 `@GlobalTransactional` 的服务 | order-service（支付链路） |
| RM（资源管理器） | 每个参与的分支服务，`DataSourceProxy` 代理数据源 + 每个库建 `undo_log` 表 | order-service、user-service（余额）、voucher-service（券核销） |

```yaml
# 应用侧 seata 配置（放在 Nacos 的 hmdp-common-{profile}.yaml）
seata:
  enabled: true
  application-id: ${spring.application.name}
  tx-service-group: hmdp_tx_group
  service:
    vgroup-mapping:
      hmdp_tx_group: default          # 要与 TC 的 cluster 名一致
    grouplist:
      default: 127.0.0.1:8091
  registry:
    type: nacos
    nacos:
      server-addr: ${NACOS_ADDR}
      namespace: ${NACOS_NS}
      group: SEATA_GROUP
      application: seata-server
  config:
    type: nacos
    nacos:
      server-addr: ${NACOS_ADDR}
      group: SEATA_GROUP
      data-id: seataServer.properties
  # 只在支付链路打开；秒杀服务的 @GlobalTransactional 会被下面的开关兜住
```

```sql
-- 每个参与全局事务的库都要建（order/user/voucher）
CREATE TABLE IF NOT EXISTS `undo_log` (
  `branch_id`     BIGINT       NOT NULL COMMENT 'branch transaction id',
  `xid`           VARCHAR(128) NOT NULL COMMENT 'global transaction id',
  `context`       VARCHAR(128) NOT NULL COMMENT 'undo_log context',
  `rollback_info` LONGBLOB     NOT NULL COMMENT 'rollback info',
  `log_status`    INT(11)      NOT NULL COMMENT '0:normal status,1:defense status',
  `log_created`   DATETIME(6)  NOT NULL COMMENT 'create datetime',
  `log_modified`  DATETIME(6)  NOT NULL COMMENT 'modify datetime',
  UNIQUE KEY `ux_undo_log` (`xid`, `branch_id`)
) ENGINE = InnoDB AUTO_INCREMENT = 1 DEFAULT CHARSET = utf8mb4 COMMENT ='AT transaction mode undo table';
```

```java
// 支付链路的正确用法：全局事务只包住"必须一起成功"的跨库写，别把 Feign 调用和 MQ 发送包进来
@GlobalTransactional(name = "pay-voucher-order", rollbackFor = Exception.class, timeoutMills = 30_000)
public void pay(Long orderId, Long userId, BigDecimal amount) {
    orderService.markPaid(orderId);                 // hmdp_order 库
    accountService.deductBalance(userId, amount);   // hmdp_user 库（Feign → user-service）
    voucherService.writeOff(orderId);               // hmdp_trade 库（Feign → voucher-service）
}
```

| 经典坑 | 现象 | 处理 |
|---|---|---|
| **空回滚** | TC 在 Try 未收到时要求 Cancel（Try 请求超时但实际没执行） | Cancel 里先查"是否已有 Try 记录"，没有就只写一条"已回滚"的空记录返回成功（TCC 场景） |
| **悬挂** | Cancel 先到、Try 后到 ⇒ Try 的资源永远没人释放 | Try 前检查"是否已有 Cancel 记录"，有则拒绝执行；或给事务记录加状态机 + 唯一索引（`xid` 唯一） |
| **幂等** | TC 重试导致同一分支被调多次 | 分支操作按 `xid + branchId` 建唯一索引；AT 由框架保证，TCC 要自己写 |
| **AT 脏读** | 全局事务未提交时其他事务读到中间态 | 关键读加 `SELECT ... FOR UPDATE`（`@GlobalLock`）或改用 TCC |
| **undo_log 膨胀** | 表越来越大 | 定时任务清理 `log_created < now-7d` 且状态为已完成的记录；监控表行数 |
| **超时与重试** | `@GlobalTransactional` 默认 60s 超时，超时后触发全局回滚，但业务可能已成功 | 超时时间必须大于所有分支 RT 之和；下游接口必须可重入 |
| **把慢调用包进全局事务** | 事务持有全局锁时间被拉长 | **Feign 调用放在全局事务的最后一步**；能异步的（发通知、加积分）放出事务外 |

### 6.5 限流分层：四道闸门，为什么一道都不能少

| # | 闸门 | 位置 | 实现 | 拦截的东西 | 失败语义 | 现状有没有 |
|---|---|---|---|---|---|---|
| 1 | 网关层 | `hmdp-gateway` | Sentinel 网关流控（按 route + 参数）/ `RequestRateLimiter` Redis 令牌桶 | 恶意刷单、脚本、超量正常用户 | 429「当前排队人数过多」 | ❌（单体没有网关） |
| 2 | 服务层 | voucher-service `seckill` 资源 | Sentinel 热点参数限流（按 `voucherId`）+ 快速失败 | 单个热门券打爆整个服务；保护 Tomcat 线程池与 Redis 连接池 | 429/降级文案 | ❌ |
| 3 | Redis Lua 层 | `seckill.lua` | 库存为 nil/`<=0 → 1`、`SISMEMBER → 2`、时间窗口 3/4 | **业务无效请求**（没库存、重复下单、未开始） | 返回码交给前端提示 | ✅（现状已有） |
| 4 | DB 层 | `createVoucherOrder` | `UPDATE ... WHERE stock > 0` + `uk_user_voucher` | 前 3 道都漏掉的（消息重投、对账回补、人为操作） | 抛异常 → ACK/进 DLQ | ✅（现状已有） |

**为什么四道都要（数量级论证）**：

```
100 万用户点"立即抢"  →  网关限流（按 userId 5 QPS、按 IP 100 QPS）
                       ⇒ 20 万请求进入                          [闸门 1]
20 万请求 → 热点参数限流（单券 500 QPS × 4 实例 = 2000 QPS 放行）
                       ⇒ 只有约 2 万次真正执行 Lua             [闸门 2]
2 万次 Lua → 库存 5000 ⇒ 1.5 万次被库存闸门挡掉（返回 1）
                       → 5000 次扣减成功、少量重复下单被 SISMEMBER 挡   [闸门 3]
5000 条 MQ 消息 → 落库：DB 库存 = 5000（不会多卖），
                  即使重复消费也被 uk_user_voucher 与 stock>0 挡住    [闸门 4]

没有闸门 1/2：20 万请求全打到 Redis，Redis 单线程被打满 ⇒ 整个应用的缓存/token 全部变慢（缓存雪崩型故障）；
没有闸门 3：DB 要处理 20 万次"没库存"的请求（这条路径会走 MQ + 事务），秒杀服务与 DB 同时崩；
没有闸门 4：一旦 Redis 数据被误删/回滚/对账回补出错，就直接超卖，无法兜底。
```

| 配错闸门的典型后果 | 说明 |
|---|---|
| 网关限流阈值 > 服务端承载 | 网关只是"延缓"，真正的保护在服务层；两级阈值要满足 `网关放行 ≤ Σ 实例 × 单机 QPS 阈值` |
| 服务层用线程数模式 | 秒杀是短请求，用 QPS 模式更准；线程数模式会因为下游慢（Redis/DB 抖动）反而提前触发 |
| 热点参数限流不设例外项 | 大促主推券需要单独放宽（`ParamFlowRule` 的 `paramFlowItemList` 给特定 `voucherId` 更大 `count`） |
| 令牌桶 `burstCapacity` 设太大 | 允许瞬时突发（令牌桶的目的就是允许突发），秒杀场景应让 `burstCapacity` 接近 `replenishRate`（如 10 : 5），否则等于没限流 |

### 6.6 前端排队与秒杀结果查询（同步 orderId → 异步 requestId）

现状 `seckillVoucher` 返回 `Result.ok(orderId)`——**"抢到了"= Redis 预扣成功，但 DB 还没落库**。这个语义在单体里就不严谨（用户看到订单号，去订单列表可能查不到），微服务下更明显（多了一次 MQ 与跨进程）。

改造：**两段式**

```java
// 1) 抢购：立即返回 requestId（不返回 orderId，因为订单还没落库）
POST /api/voucher-order/seckill/{voucherId}
→ { "success": true, "data": { "requestId": "b7f2...", "status": "QUEUING" } }

// 2) 结果查询：前端 300~500ms 轮询一次，最多 10 次
GET /api/order/result/{requestId}
→ { "status": "QUEUING" }                                   // 还在队列里
→ { "status": "SUCCESS", "orderId": 1234567890123 }         // 落库成功
→ { "status": "FAILED", "reason": "库存不足" }               // 终态失败
```

| 实现要点 | 说明 |
|---|---|
| `requestId` 生成 | `IdGenerator` 的字符串形态（`yyyyMMdd + 雪花/自增`），**必须由 voucher-service 生成并随消息传递**，不能用 MQ 的 messageId（不便排查且不可控格式） |
| 结果存储 | Redis `order:result:{requestId}`（TTL 10min）。**不需要**为结果查询建表——它是短生命周期的过程状态，用户不会 10 分钟后还查 |
| 轮询 vs SSE/WebSocket | 轮询实现简单、可穿透 CDN、失败可重试；SSE 实时但要把 order-service 的事件推到网关（多一跳）。**推荐轮询**（10 次 × 500ms = 5s 覆盖 99% 场景） |
| 客户端体验 | 前端先展示"排队中（第 N 位）"，可在 Redis 里维护 `seckill:queue:size:{voucherId}`（可选，成本低但意义有限） |
| 超时兜底 | 轮询 10 次仍是 `QUEUING` ⇒ 前端提示"结果稍后可在订单列表查看"，同时后端上报告警（说明消费积压） |
| 兼容旧行为 | 也可以让 `POST /order/result` 的长轮询（`DeferredResult` 挂 2s，有结果立即返回）减少请求数，代价是网关连接数上升 |

**另一种做法（A/B 对比）**：

| | A：立即返回 requestId + 轮询（推荐） | B：保持同步返回 orderId |
|---|---|---|
| 语义 | 诚实（"排队中"） | 误导（订单可能落库失败） |
| 入口 RT | 极低（只有 Lua + publish），入口能扛更高 QPS | 需要等 MQ 或 DB，RT 高 |
| 前端改动 | 需要改（多一个轮询接口） | 零改动 |
| 适合 | 秒杀/大促 | 内部工具、低并发券 |

> 折中方案 C：**入口同步返回 requestId，但后端在 MQ 消费成功后通过 WebSocket 推送结果**（前端不改轮询逻辑也能拿到）。复杂度更高，本期不做。

### 6.7 超卖与少卖的兜底

#### 6.7.1 现状的三个已知问题与对应兜底

| 现状问题 | 本质 | 兜底设计 |
|---|---|---|
| Redis 预扣比 DB 多扣（消息丢了）⇒ 少卖 | 两个数据源的差值无人监控 | **对账任务**：`Redis 预扣量 = initialStock - LLEN(GET seckill:stock:{id})`... 更准确的是 `initialStock - currentStock`，与 `SELECT count(*) FROM tb_voucher_order WHERE voucher_id=?` 比对，差值 = 少卖量 |
| Redis 挂掉 → 预热数据丢失 → 券不可用 | 单点无恢复 | 预热重放任务（§6.2）+ 券状态接口返回"系统维护中"而不是"库存不足"（**区分运维故障与业务售罄**，现状两者都返回 `1`/"库存不足"，会让用户误以为卖完了） |
| 队列积压无人知 | 没有监控 | RabbitMQ `queue_messages_ready > 10000` 或 `queue_messages_unacked > 5000` 告警；同时给 `stream`/MQ 消费者打 JVM 埋点（消费速率、失败率） |

#### 6.7.2 对账表与任务设计

```sql
-- 秒杀对账快照（order-service 的 hmdp_order 库）
CREATE TABLE `tb_seckill_reconcile` (
  `id`             BIGINT       NOT NULL AUTO_INCREMENT,
  `voucher_id`     BIGINT       NOT NULL COMMENT '秒杀券id',
  `biz_date`       DATE         NOT NULL COMMENT '账期',
  `db_stock_left`  INT          NOT NULL COMMENT 'DB侧剩余库存 tb_seckill_voucher.stock',
  `db_order_cnt`   INT          NOT NULL COMMENT 'DB侧订单数（不含已取消）',
  `redis_stock_left` INT        NULL     COMMENT 'Redis侧 seckill:stock 的值，key不存在为NULL',
  `redis_order_cnt`  INT        NULL     COMMENT 'Redis侧 SCARD seckill:order:{id}',
  `diff_type`      TINYINT      NOT NULL DEFAULT 0 COMMENT '0一致 1少卖(Redis扣多) 2多卖/异常(DB多) 3Redis数据丢失',
  `diff_qty`       INT          NOT NULL DEFAULT 0 COMMENT '差异数量',
  `handle_status`  TINYINT      NOT NULL DEFAULT 0 COMMENT '0待处理 1已回补 2已忽略 3人工处理中',
  `create_time`    DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time`    DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_voucher_date` (`voucher_id`, `biz_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='秒杀库存对账表';
```

```java
/** 每 5 分钟对进行中的活动对账；活动结束后做一次终账 */
@Scheduled(fixedDelay = 5 * 60 * 1000)
public void reconcile() {
    for (SeckillVoucher sv : seckillVoucherMapper.listRunning()) {
        Long vid = sv.getVoucherId();
        int initStock   = sv.getInitStock();                    // 新增字段或从 tb_voucher 取
        Integer redisLeft = Optional.ofNullable(redis.opsForValue().get(SECKILL_STOCK_KEY + vid))
                                    .map(Integer::valueOf).orElse(null);
        int dbLeft   = sv.getStock();
        int dbCnt    = voucherOrderMapper.countValid(vid);      // status not in (4,6) 已取消/已退款
        int redisCnt = Optional.ofNullable(redis.opsForSet().size(SECKILL_ORDER_KEY + vid))
                               .map(Long::intValue).orElse(0);

        // 判定：少卖 = Redis 已扣但 DB 未落库
        int redisDeducted = initStock - (redisLeft == null ? initStock : redisLeft);
        int diff = redisDeducted - dbCnt;                       // >0 ⇒ 少卖 diff 张
        if (diff > 0) {
            saveReconcile(vid, DiffType.LESS_SOLD, diff);
            // 回补策略（见下）
        }
        if (redisLeft == null) {                                // Redis key 消失 = 预热丢失
            saveReconcile(vid, DiffType.REDIS_LOST, dbLeft);
            seckillVoucherService.doPreheat(vid);               // 立即重建
        }
        // 记录快照，供 Grafana 画差值曲线
    }
}
```

#### 6.7.3 库存回补：必须幂等且限流

| 决策 | 说明 |
|---|---|
| 回补什么 | `INCRBY seckill:stock:{voucherId} 1`（回补 1 张）+ `SREM seckill:order:{voucherId} userId`（**释放该用户的购买资格**，否则这个用户永远抢不到——现状的"唯一索引导致退款后不能再买"问题在这里被部分解决） |
| 什么时候回补 | ① MQ publish 失败（confirm 回调）② 消息进 DLQ 且重放 5 次仍失败且活动未结束 |
| 幂等 | 回补前先写 `seckill:refund:{requestId}`（`SETNX`），只有第一次生效；对账表 `uk_voucher_date` 防重复入账 |
| **不能**回补的情况 | ① 活动已结束（`now > end`，此时 `seckill:stock:` 可能已过期，`INCRBY` 会**创建一个没有 TTL 的 key**，必须用 Lua 检查 meta 再决定）② 订单已落库（重复回补 = 超卖） |
| 建议做法 | 回补也写成一个 Lua 脚本（检查 `EXISTS meta` + `now < end` + `SETNX refund` 标志）——**与扣减同样原子**，避免"回补时活动刚好结束"造成脏 key |

> 结论：**回补比扣减更难写对**。如果时间有限，宁可"少卖不自动回补，只告警 + 人工"，也不要写一个会超卖的回补逻辑。这一条要写进文档与面试答案。

#### 6.7.4 监控指标清单（Prometheus + Grafana）

| 指标 | 来源 | 告警阈值（示例） |
|---|---|---|
| `rabbitmq_queue_messages_ready{queue="seckill.order.queue"}` | rabbitmq_prometheus | > 10000 持续 1min |
| `rabbitmq_queue_messages_unacked` | 同上 | > 5000 |
| `hmdp_seckill_lua_total{code="0"/"1"}` | 自定义 Counter（Lua 返回码） | `code=1` 占比异常下跌（说明 Redis 库存 key 丢失） |
| `hmdp_seckill_publish_fail_total` | ConfirmCallback | > 0 立即告警 |
| `hmdp_seckill_reconcile_diff{voucherId}` | 对账任务 | > 0 持续 10min |
| `hmdp_order_consume_latency_seconds` | 消费者埋点（`createTime` → 落库时间） | P99 > 3s |
| `redis_used_memory` / `evicted_keys` | redis_exporter | `evicted_keys > 0` **紧急**（可能淘汰 `seckill:*`） |
| DLQ 深度 | 管理 API | > 0 告警 |

### 6.8 微服务下"一人一单"的四重保障

| 层 | 机制 | 现状 | 改造后 |
|---|---|---|---|
| 1 | Lua `SISMEMBER seckill:order:{voucherId} userId` | ✅ 已有 | 不变（voucher-service） |
| 2 | 应用层 count 预检（`this.count(eq userId, eq voucherId)`） | ✅ 已有（info 日志） | 不变（order-service，注意：**这个 count 在事务里，读的是本事务快照，真正的并发保护是第 4 层**） |
| 3 | 消费端 Redis `SETNX seckill:consume:{requestId}` | ❌（Stream 靠 ACK 语义） | **新增**：MQ 是 at-least-once，重复投递必然发生，必须按 `requestId` 幂等 |
| 4 | DB 唯一索引 `uk_user_voucher(user_id, voucher_id)` | ✅ 已有 | 不变（**最关键的一层**，也是"退款后不能再买"这个已知取舍的根源） |

**`DuplicateKeyException` 的捕获位置（现状已踩过的坑，务必保留）**：

```java
// ✗ 错误：在 @Transactional 方法内吞掉异常
@Transactional
public void createVoucherOrder(VoucherOrder o) {
    try { this.save(o); }
    catch (DuplicateKeyException e) { log.info("重复下单"); }   // 事务已被标记 rollback-only
}   // → 提交时抛 UnexpectedRollbackException → 用户看到 500

// ✓ 正确：在外层非事务方法捕获
public void handle(SeckillOrderMessage msg) {     // 不带 @Transactional
    try {
        self.createVoucherOrder(msg.toOrder());   // 注入自身代理调用，让 @Transactional 生效
    } catch (DuplicateKeyException e) {
        log.info("重复下单 requestId={} userId={}", msg.getRequestId(), msg.getUserId());  // 降级为 info
    }
}
```

> **为什么"必须在非事务方法里捕获"要写进文档**：这是本项目真实踩过的坑（现状代码注释里就写着"旧版用 error 级别会污染日志"+"必须在外层捕获"）。微服务化只是换了触发源（MQ 重投代替 PEL 重放），这个约束一点没变。
> **另一个等价方案**：用 `INSERT ... ON DUPLICATE KEY UPDATE` 或 `INSERT IGNORE`，把"重复"变成 SQL 层面的正常分支，就完全不需要捕获异常。代价是 MyBatis-Plus 要写自定义 SQL，且要判断 affected rows（0 行 = 已存在）。**两种都行**：捕获异常改动小，`INSERT IGNORE` 语义更干净。

### 6.9 容量与压测（目标值，需实测校准）

| 环节 | 目标 | 压测方式 | 瓶颈预判 |
|---|---|---|---|
| 网关 | 单实例 3000 QPS（纯转发） | `wrk`/`JMeter` 打 `/api/shop/1` | 网关是 Netty，先撞 Redis（token 校验）；用本地缓存 + 连接池 |
| Lua 预扣 | 单实例 Redis 5000~15000 QPS | `redis-benchmark -n 100000 EVALSHA ...` 或直接压秒杀接口 | Redis 单线程 + Lua 脚本复杂度（现状脚本含 `SISMEMBER`+`INCRBY`+`SADD`+`XADD`，比纯 INCR 慢） |
| MQ 落库 | 4 消费者 × 200 TPS = 800 TPS | 灌消息进队列看消费速率 | DB 单个热点行的 `UPDATE`（同一 `voucher_id`），并发更新同一行会有行锁排队 |
| 端到端 | 5000 库存券在 10s 内抢完不出错 | JMeter 5000 并发线程 | 关注"少卖量"「DLQ 深度」「P99 落库延迟」三个指标 |

> **DB 行锁提醒**：`UPDATE tb_seckill_voucher SET stock=stock-1 WHERE voucher_id=? AND stock>0` 是**单行热点更新**，多消费者并发时会在 InnoDB 行锁上排队。4 个消费者时这不是问题（800 TPS 远低于单行更新上限，单行热点大约可到 2000~4000 TPS），但如果消费者扩到 32 个，反而会因为锁等待让吞吐下降。**正确做法：消费者数控制在 4~8，靠 MQ 队列缓冲而不是靠堆消费者**。若真要做到几万 TPS，需要"库存分桶"（`tb_seckill_voucher_stock_0..9` 十行，Lua 按 userId 取模选桶）——那是另一个量级的设计，本项目不做。

---

## 7. 数据与一致性

### 7.1 库拆分方案

| schema | 表 | Owner | 实例 | 说明 |
|---|---|---|---|---|
| `hmdp_user` | `tb_user`、`tb_user_info`、`tb_follow`、`tb_sign` | user | DB-A | `tb_sign` 可只留归档 |
| `hmdp_shop` | `tb_shop`、`tb_shop_type` | shop | DB-A | |
| `hmdp_blog` | `tb_blog`、`tb_blog_comments` | blog | DB-A | |
| `hmdp_trade` | `tb_voucher`、`tb_seckill_voucher`、`tb_preheat_task` | voucher | DB-A | |
| `hmdp_order` | `tb_voucher_order`、`tb_seckill_reconcile`、`tb_idempotent` | order | DB-A | 与 `hmdp_trade` **同实例**（见 §5.3） |

> 五个 schema 在**同一 MySQL 实例**上是完全合理的过渡形态：它已经提供了"代码所有权清晰 + 将来能一键迁到独立实例"的收益，而没有引入跨实例事务。等某张表真的成为瓶颈（比如订单表单表过亿），再单独迁实例并用对账/Seata 处理跨库。

**迁移步骤（每个 schema 都走这四步，可回滚）**：

| 步骤 | 动作 | 回滚 |
|---|---|---|
| 1. 建库建表 | 用 `mysqldump --no-data` 导出表结构到新 schema，加 `Flyway`/`Liquibase` 版本化管理（现状 `resources/db/hmdp.sql` 是一次性导入脚本，**没有版本管理**，改表靠手工） | 删 schema |
| 2. 双写 | 老单体同时写老库和新库（`AbstractRoutingDataSource` 或直接两个 `DataSource` 的 Service 包装） | 关闭双写开关 |
| 3. 存量同步 | `INSERT INTO new.tb_shop SELECT * FROM hmdp.tb_shop`（数据量小，停写 5 分钟即可；数据量大的表用 `pt-online-schema-change` 或按 id 分批） | 重跑 |
| 4. 切读 → 切写 | 新服务读新库并校验（行数 + 抽样比对），确认后停老单体的写 | 回切老单体（保留一个版本周期） |

**必须现在就补的两件事**：① **Flyway/Liquibase 管理 schema 变更**（否则 6 个服务各自的表结构变更没人管）；② 每个 schema 的 `undo_log`（如果用 Seata）。

### 7.2 跨库查询的四种解法与落位

| 解法 | 机制 | 适用 | 本项目落点 | 代价 |
|---|---|---|---|---|
| **冗余字段** | 建表时把常用字段冗余进来（`tb_blog` 存 `author_nickname`/`author_icon`） | 读多写少、字段几乎不变 | `tb_voucher_order` 冗余 `voucher_title`（用户看订单列表不需要跨服务查券） | 昵称改了要刷历史数据（用户改昵称这类场景不适合，**现状 `BlogServiceImpl` 是实时查用户**，保持实时查更正确） |
| **Feign 聚合**（BFF/服务端拼接） | 主服务查自己的数据，再批量调其他服务补齐 | 需要实时、字段少、能批量 | `BlogServiceImpl` 查博文 → `UserClient.batchGet(authorIds)` 补昵称头像；`ShopServiceImpl` 查商铺 → 券服务补券列表用 `OrderClient.batchStock(voucherIds)` | 多一次 RPC（P99 +几十 ms）；**必须批量 + 并行 + 降级**（查不到就显示"未知用户"，不能让整页 500） |
| **ES 宽表** | 把跨服务字段索引到 ES 文档里 | 检索、排序、分页、模糊匹配 | 商铺/券/博文的搜索与列表（§8） | 数据同步延迟（秒级）；**只用于读侧，不做业务决策** |
| **读模型 / CQRS** | 订阅变更事件，维护专门的查询库 | 复杂列表、多条件组合 | `/blog/hot` 热度榜（Redis ZSet 或 ES） | 复杂度最高，本期只在热度榜用轻量版 |

**具体接口落位**：

| 接口 | 现状 | 拆后 | 做法 |
|---|---|---|---|
| `GET /shop/{id}` | 单库 + `cache:shop:{id}` | shop-service | 单库，无跨服务（`CacheClient` 逻辑不变） |
| `GET /shop/of/type`（附近商铺） | Redis GEO | search-service / shop-service | ES `geo_distance` 主路径；Redis GEO 降级（§8.4） |
| `GET /blog/{id}` | 查博文 + 查用户 + `isBlogLiked` | blog-service | Feign `UserClient.getById`（**单条**可接受，列表必须批量） |
| `GET /blog/of/follow` | `ZREVRANGE feed:{uid}` + 查博文 + 查用户 | blog-service | feed 与博文同库（都在 `hmdp_blog`），只需 Feign 补用户 → 一次批量调用 |
| `GET /blog/hot` | 按点赞数查 DB | blog-service + ES | 热度分由定时任务算好写 ES/Redis；**不要每次请求实时聚合点赞数** |
| `GET /voucher/list/{shopId}` | 查券 + 覆盖 `seckill:stock:` | voucher-service | 券与 `seckill:stock:` 同服务，无跨服务（这是把入口放 voucher 的附带好处） |
| `GET /order/result/{requestId}` | 不存在 | order-service | 读 Redis（§6.6） |
| `GET /user/me` | `UserHolder` | user-service | 读网关传来的 `X-User-Id` |

### 7.3 分布式事务边界（哪条链路需要什么）

| 业务链路 | 涉及数据 | 需要什么 | 选型 |
|---|---|---|---|
| 秒杀：`seckill:stock` 扣减 → 订单落库 | Redis + `hmdp_trade` + `hmdp_order` | 不超卖 + 少卖可对账 | **Redis 预扣 + MQ 最终一致 + 对账**（**不用 Seata**，§6.4） |
| 支付：订单状态 + 余额 + 券核销 | `hmdp_order` + `hmdp_user` + `hmdp_trade` | 强一致（涉及钱） | **Seata AT**（`@GlobalTransactional`） |
| 券核销 | 订单状态 + 券状态 | 单库 | 本地事务（**能用本地事务就别上分布式事务**） |
| 发券给用户（运营活动） | 券 + 用户券包 | 最终一致 | MQ + 幂等 |
| 博文发布 → 粉丝 feed | `tb_blog` + `feed:*` | 最终一致（丢一条可接受，能重建） | MQ 异步 + 定时对账 |
| 商铺/券变更 → ES | MySQL + ES | 最终一致 | Canal/MQ 同步 + 定时全量校验 |
| 用户注销 → 清所有服务数据 | 4 个 schema | 最终一致（编排型） | SAGA（若真要做；本期不做，直接返回"不支持注销"更诚实） |

> **判断口诀**：能用一个库的本地事务解决 ⇒ 就用本地事务（哪怕跨 schema，只要同实例且不用分布式事务语义）；不能，且**涉及钱/不可重试的资源** ⇒ 强一致（AT/TCC）；不能，且**可补偿/可重试/不怕短暂不一致** ⇒ MQ 最终一致 + 对账。**分布式事务是最后手段，不是默认选项。**

### 7.4 通用最终一致性表设计（幂等 + 对账 + 补偿）

```sql
-- 幂等表：所有"必须只生效一次"的操作都过这张表
CREATE TABLE `tb_idempotent` (
  `id`           BIGINT       NOT NULL AUTO_INCREMENT,
  `biz_type`     VARCHAR(32)  NOT NULL COMMENT '业务类型：SECKILL_ORDER/FEED_PUSH/ES_SYNC',
  `biz_key`      VARCHAR(128) NOT NULL COMMENT '业务唯一键：requestId/orderId/表名+主键',
  `status`       TINYINT      NOT NULL DEFAULT 0 COMMENT '0处理中 1成功 2失败',
  `result`       VARCHAR(512) NULL COMMENT '结果摘要',
  `create_time`  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time`  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_type_key` (`biz_type`, `biz_key`)     -- 靠这个索引保证幂等，而不是靠"先查后插"
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='幂等表';

-- 本地消息/事件表（可选，用于搜索同步与 Feed 推送）
CREATE TABLE `tb_event_outbox` (
  `id`          BIGINT       NOT NULL AUTO_INCREMENT,
  `event_type`  VARCHAR(32)  NOT NULL,
  `payload`     JSON         NOT NULL,
  `status`      TINYINT      NOT NULL DEFAULT 0 COMMENT '0待发送 1已发送 2失败',
  `retry`       INT          NOT NULL DEFAULT 0,
  `next_time`   DATETIME     NULL COMMENT '下次重试时间（指数退避）',
  `create_time` DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  KEY `idx_status_next` (`status`, `next_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='本地消息表';
```

| 一致性模式 | 用在哪 | 关键点 |
|---|---|---|
| 本地消息表（事务内写任务 + 异步投递） | 建券预热（§6.2）、ES 同步、Feed 推 | 与业务同事务写任务行，保证"业务成功必有任务" |
| 幂等消费（Redis SETNX + DB 唯一索引） | 秒杀落库、券发放 | 唯一索引是最后防线，Redis 只是减少 DB 压力 |
| 对账（定时比对两侧数量/状态） | 秒杀库存、ES 文档数、feed 条数 | **必须有业务意义明确的差值定义**（少卖/多卖/丢失三种），不能只说"不一致" |
| 补偿（回补/重放） | 库存回补、DLQ 重放、ES 重建 | 补偿必须幂等 + 有上限 + 可人工接管 |

### 7.5 分布式 ID

| 方案 | 原理 | 优点 | 缺点 | 本项目适用性 |
|---|---|---|---|---|
| **Redis INCR（现状）** | `INCR id:{biz}:{yyyy:MM:dd}`，`timestamp << 32 \| count` | 已实现、趋势递增、按天分段、无重复 | 依赖 Redis（挂了就不能下单）；每次下单多一次 RTT；**`INCR` 与秒杀 Lua 是两次 Redis 调用，不是原子的** | 现状够用，**继续用**，但收敛到公共模块 |
| **雪花 Snowflake** | 时间戳 + 机器号 + 序列号 | 本地生成、无网络、性能极高 | 依赖机器时钟（回拨要处理）；机器号要分配（K8s 里 Pod 重建要重新分配）；**64 位没有业务含义** | 订单 ID 可以用；但时间回拨问题必须处理（`leaf` 的 `snowflake` 或美团 Leaf-segment） |
| **号段模式（Leaf-segment）** | 每次从 DB 取一个号段（如 1000 个）缓存在内存，用完再取 | 无 Redis 依赖、DB 压力小（1000 倍）、趋势递增、容灾好 | 需要额外表 + 双 buffer 防取号阻塞；重启会浪费一段 | **推荐做订单 ID 的演进方案**（表 `tb_leaf_alloc(biz_tag, max_id, step, ...)`） |
| **美团 Leaf（双号段 + 雪花）** | 号段 + 雪花双模式 | 生产验证、带监控 | 需要单独部署 Leaf 服务 | 这个项目体量**不需要**引入独立服务；把号段模式的思路自研 30 行即可 |

**现状的两个具体问题与修法**：

```java
// 现状：utils/RedisIDWorker.java
public long nextId(String keyPrefix){
    ...
    Long count = stringRedisTemplate.opsForValue().increment("ID_PREFIX" + keyPrefix + ":" + date);
    //                                        ^^^^^^^^^^ 硬编码字面量，不是常量；且不同调用方前缀不同
}
// 调用点 1（现行）：nextId("_SECKILL_VOUCHER_ORDER")    ← 带下划线
// 调用点 2（旧代码）：nextId("SECKILL_VOUCHER_ORDER")   ← 不带下划线
```

| 问题 | 后果 | 修法 |
|---|---|---|
| `"ID_PREFIX"` 是字面量 | 想换前缀要全项目搜字符串 | 抽成 `IdConstants.KEY_PREFIX = "id:"` |
| 两处前缀不一致（`_SECKILL_VOUCHER_ORDER` vs `SECKILL_VOUCHER_ORDER`） | 旧数据与新数据的 ID 序列**不属于同一段**；若两段代码先后在生产跑过，可能出现 `timestamp<<32 \| count` 的 count 冲突（同一毫秒内两段各自从 1 开始） | 统一成一个枚举 `BizType.SECKILL_VOUCHER_ORDER`，并把它写进 `hmdp-common`；上线前核对历史 ID 的最大 count |
| ID 生成散落在各服务 | 3 个服务各自 `INCR`，前缀写错就撞号 | **只在 `hmdp-common` 提供 `IdGenerator`**，各服务注入使用；`SECKILL` 订单 ID 由 voucher-service 生成（因为入口在它那里），随消息传给 order-service |

```java
// hmdp-common
public interface IdGenerator {
    long nextId(BizType bizType);
    String nextRequestId();          // 秒杀用：yyyyMMddHHmmss + 6 位随机/自增
}

public enum BizType {
    SECKILL_VOUCHER_ORDER("seckill:order"),
    VOUCHER_ORDER("voucher:order"),
    BLOG("blog"),
    SHOP("shop");
    private final String key;
    BizType(String key) { this.key = key; }
    public String key() { return key; }
}

@Component
@RequiredArgsConstructor
public class RedisIdGenerator implements IdGenerator {
    private static final long BEGIN_TIMESTAMP = 1735689600L;      // 2025-01-01，固定纪元
    private static final int COUNT_BITS = 32;
    private final StringRedisTemplate redis;

    @Override
    public long nextId(BizType bizType) {
        LocalDateTime now = LocalDateTime.now();
        long ts = now.toEpochSecond(ZoneOffset.UTC) - BEGIN_TIMESTAMP;
        String key = "id:" + bizType.key() + ":" + now.format(DateTimeFormatter.ofPattern("yyyy:MM:dd"));
        long count = redis.opsForValue().increment(key);
        redis.expire(key, Duration.ofDays(2));      // 现状没有设 TTL，key 会永久堆积
        return ts << COUNT_BITS | count;
    }
}
```

> **迁移提醒**：从 `nextId("_SECKILL_VOUCHER_ORDER")` 换到 `BizType.SECKILL_VOUCHER_ORDER`（key 变了）意味着**新的 ID 序列从 1 重新开始**，但 `timestamp << 32` 部分会随纪元继续增长，所以不会与历史 ID 冲突（除非纪元设置得比历史时间戳更早）。**上生产前必须验证**：取历史订单 ID 的最高位时间戳，确保新纪元 `BEGIN_TIMESTAMP` 使得 `ts_new > ts_old` 对同一物理时刻成立。这是最容易被忽视的一次性风险。

---

## 8. Elasticsearch 的落位

### 8.1 哪些查询迁到 ES

| 接口 | 现状实现 | 迁 ES 的理由 | 迁法 | 保留 DB 的理由（反向） |
|---|---|---|---|---|
| `GET /shop/of/name` | MyBatis-Plus `like '%name%'` | 前后模糊无法走索引，全表扫；无高亮、无相关度、无拼音/分词 | ES `multi_match`（name + type name）+ `highlight` | 无 |
| `GET /shop/of/type`（含附近） | Redis GEO 按距离 + 类型过滤 | GEO 只能按距离，不能再叠加"名称关键词/评分/是否有券/营业中" | ES `bool` + `geo_distance` + `sort: _geo_distance` | Redis GEO 作为降级 |
| 商铺列表排序（评分、销量） | DB `ORDER BY` | 多字段组合排序 + 分页深翻页（`from+size` 上限 10000） | ES `search_after` 深分页 | 小数据量可留 DB |
| 券搜索（`/voucher/list/{shopId}` 的扩展） | 按 shopId 查全部 | 需要"按券名/面额/有效期"搜索 | ES 文档：券 + 秒杀状态 | 券列表按 shopId 查是主键查询，**保留 DB**，ES 只做搜索入口 |
| `GET /blog/hot` | DB 按点赞数排序 | 热度需要时间衰减 + 多因子（赞/评/浏览） | ES `function_score`（`gauss` 时间衰减 × `log1p(likes)`） | 数据量小时可留 DB + 定时 Redis ZSet |
| 博文全文检索（新功能） | 无 | 需要分词（IK）搜标题/内容 | ES `ik_max_word` 索引 + `ik_smart` 搜索 | 无 |
| `GET /blog/{id}`、`GET /user/me`、订单/库存 | — | **不迁** | 主键/事务查询留 MySQL | 强一致读必须走 DB |

### 8.2 索引与 mapping

**索引命名**：`hmdp_shop_v1`、`hmdp_voucher_v1`、`hmdp_blog_v1`（带版本号，重建索引时用 **alias 切换**：`hmdp_shop` → `hmdp_shop_v2`，原子切换零停机）。

```json
// PUT hmdp_shop_v1
{
  "settings": {
    "number_of_shards": 1,
    "number_of_replicas": 0,
    "analysis": {
      "analyzer": {
        "ik_index": { "type": "custom", "tokenizer": "ik_max_word", "filter": ["lowercase"] },
        "ik_search": { "type": "custom", "tokenizer": "ik_smart", "filter": ["lowercase"] }
      }
    }
  },
  "mappings": {
    "properties": {
      "id":        { "type": "long" },
      "name":      { "type": "text", "analyzer": "ik_index", "search_analyzer": "ik_search",
                     "fields": { "keyword": { "type": "keyword", "ignore_above": 128 } } },
      "typeId":    { "type": "long" },
      "typeName":  { "type": "keyword" },
      "subTitle":  { "type": "text", "analyzer": "ik_index", "search_analyzer": "ik_search" },
      "address":   { "type": "text", "analyzer": "ik_index", "search_analyzer": "ik_search" },
      "avgPrice":  { "type": "scaled_float", "scaling_factor": 100 },
      "score":     { "type": "half_float" },
      "sold":      { "type": "integer" },
      "comments":  { "type": "integer" },
      "location":  { "type": "geo_point" },
      "hasSeckill":{ "type": "boolean" },
      "updateTime":{ "type": "date", "format": "yyyy-MM-dd HH:mm:ss||epoch_millis" }
    }
  }
}
```

```json
// PUT hmdp_blog_v1 —— 热度排序 + 全文检索
{
  "mappings": {
    "properties": {
      "id":        { "type": "long" },
      "userId":    { "type": "long" },
      "title":     { "type": "text", "analyzer": "ik_index", "search_analyzer": "ik_search" },
      "content":   { "type": "text", "analyzer": "ik_index", "search_analyzer": "ik_search" },
      "liked":     { "type": "integer" },
      "comments":  { "type": "integer" },
      "createTime":{ "type": "date" }
    }
  }
}
```

```json
// 热度排序查询：点赞 + 评论 + 24 小时时间衰减
GET hmdp_blog/_search
{
  "query": {
    "function_score": {
      "query": { "match_all": {} },
      "functions": [
        { "gauss": { "createTime": { "origin": "now", "scale": "24h", "decay": 0.5 } }, "weight": 2 },
        { "field_value_factor": { "field": "liked", "modifier": "log1p", "factor": 1.5 } },
        { "field_value_factor": { "field": "comments", "modifier": "log1p", "factor": 2.0 } }
      ],
      "score_mode": "sum", "boost_mode": "multiply"
    }
  },
  "sort": [ { "_score": "desc" }, { "id": "desc" } ],   // 加 id 兜底，避免同分抖动导致分页重复
  "size": 10
}
```

```json
// 附近商铺 + 关键词 + 类型，深分页用 search_after
GET hmdp_shop/_search
{
  "query": {
    "bool": {
      "filter": [
        { "term": { "typeId": 1 } },
        { "geo_distance": { "distance": "3km", "location": { "lat": 39.908, "lon": 116.397 } } }
      ],
      "must": [ { "multi_match": { "query": "火锅", "fields": ["name^3", "subTitle", "typeName^2"] } } ]
    }
  },
  "sort": [ { "_geo_distance": { "location": { "lat": 39.908, "lon": 116.397 }, "order": "asc", "unit": "m" } }, { "id": "asc" } ],
  "search_after": [ 812.5, 12345 ],
  "size": 5
}
```

> **深分页提醒**：现状 `SystemConstants.DEFAULT_PAGE_SIZE = 5`、`MAX_PAGE_SIZE = 10` 的普通分页用 `from+size` 没问题（`from+size ≤ 10000`）；一旦要做"翻很久"的列表，必须换成 `search_after`（带唯一排序键）+ `PIT`（point-in-time），否则会撞 `Result window is too large`。

### 8.3 MySQL → ES 同步方案

| 方案 | 机制 | 优点 | 缺点 | 结论 |
|---|---|---|---|---|
| **Canal 订阅 binlog** | 伪装 slave 拉 binlog → 解析 → 投 MQ/直写 ES | 业务代码零侵入、**不丢**（binlog 是权威）、能拿到 before/after | 多一个组件、要维护位点、DDL 变更要处理、Canal 挂了要补数 | **推荐**（生产做法） |
| **MQ 双写** | 业务事务提交后发消息，消费者写 ES | 简单、可控、能和现有 MQ 复用 | **业务代码侵入**；事务提交后进程崩溃 ⇒ 丢事件（需要本地消息表补齐）；删除/批量改容易漏 | 适合"写入路径少"的场景（本项目商铺/券的写很少，**可行**） |
| **Logstash JDBC 定时拉** | `jdbc` input + 时间戳增量 + `doc_as_upsert` | 配置化、不用写代码 | 只能靠 `update_time` 增量，**物理删除拿不到**；延迟分钟级 | 适合兜底全量重建，不适合实时同步 |
| **应用层直接双写 ES** | 写库后直接写 ES | 无中间组件 | 分布式写放大（DB 与 ES 都可能失败）、无回滚、双写不一致 | 不推荐 |

**本项目建议（分阶段）**：

| 阶段 | 做法 |
|---|---|
| 一期 | **MQ 双写**：`shop`/`voucher`/`blog` 的写接口在**事务提交后**（`TransactionSynchronization#afterCommit`）发 `es.sync.exchange` 消息，search-service 消费并 `bulk` 写入；失败进 DLQ + 定时补偿 |
| 二期 | 引入 **Canal**（数据量变大、写路径变多、需要保证不漏），MQ 双写降级为补偿通道 |
| 兜底 | 每天凌晨 **全量重建**：`mysqldump` → Logstash/自研脚本 → 重建到 `hmdp_shop_v2` → alias 原子切换（同时校验文档数） |

**一致性校验**：

| 校验项 | 方法 | 频率 |
|---|---|---|
| 文档数 vs 表行数 | ES `_count` vs `SELECT count(*)` | 每小时 |
| 抽样字段比对 | 随机 100 条，比对 `name/typeId/stock` | 每天 |
| 差异修复 | 差异 id 列表写进 `tb_event_outbox`，触发单条重建 | 自动 |

> 删除的处理：MySQL 物理删除时，ES 侧要用 `delete` 而不是 upsert；如果业务是逻辑删除（加 `deleted` 字段），filter 里必须带上 `deleted=false`——**现状项目没有逻辑删除字段，评论/博文删除要注意**（`BlogCommentsController` 里如果有物理删除，同步方案必须支持 delete 事件，Canal 天然支持，MQ 双写需要显式发删除事件）。

### 8.4 与 Redis GEO（`shop:geo:{typeId}`）的分工

| 维度 | Redis GEO（现状） | ES（新增） |
|---|---|---|
| 查询能力 | 只能"按半径/矩形 + 距离排序"，过滤条件只有 typeId（因为它就是 key 的一部分） | `geo_distance` + 任意 bool 条件（关键词、评分、是否有券、营业状态）+ 高亮 + 相关度 |
| 延迟 | < 1ms | 10~50ms |
| 数据同步 | 由 `ShopServiceImpl` 写（`GEOADD`） | Canal/MQ |
| 容量 | 受 Redis 内存限制（与缓存/秒杀共用，**内存压力大**） | 独立 |
| 定位 | **降级路径 + 极热点商圈的快速过滤** | 主路径 |

**分工方案**：
1. 默认走 ES（能组合条件、结果更准）。
2. ES 不可用（哨兵熔断触发）⇒ `ShopService` 降级调本地 `shop:geo:{typeId}`（`GEOSEARCH` + 距离），返回结果标注"简化搜索"。
3. 双写：商铺新增/修改时**同时**写 `shop:geo:{typeId}`（现状已有）与发 ES 同步消息；`GEOADD` 失败不回滚业务（可重建），ES 同步失败进本地消息表重试。
4. 一致性：Redis GEO 与 ES 允许短暂不一致（附近推荐场景），但**必须**有"每日重建 GEO"任务（`GEOSEARCH` 结果与 ES 抽样比对，差异超阈值告警）。

---

## 9. 改造路线图（6 个阶段，每阶段可独立上线）

| 阶段 | 目标 | 交付物 | 验收标准（可演示） | 人天 | 风险 | 回滚 |
|---|---|---|---|---|---|---|
| **P0 基建**（1 周） | 环境与骨架 | `docker-compose.yml`（mysql/redis/nacos/rabbitmq/es/zipkin）、父 pom + `hmdp-common`、Nacos namespace/group/dataId 规划、Sleuth+Zipkin 接入 | 一个 demo 服务注册到 Nacos、从 Nacos 读到配置、改配置不重启生效、Zipkin 能看到调用链 | 3~5 | 版本兼容（Boot 2.3 + Hoxton.SR12 + Alibaba 2.2.x）容易踩坑 | 环境独立，不影响老单体 |
| **P1 网关 + 公共模块**（1 周） | 把鉴权挪到网关 | `hmdp-gateway`（路由/鉴权/限流/跨域）、`CacheClient`/`Result`/`UserContext` 下沉、老单体接入（老单体作为 `hmdp-monolith` 注册到 Nacos，被网关代理） | 前端把请求从 `:8088` 换成 `:9000`，功能不变；未登录访问 `/blog/{id}`（需登录）返回 401；`/shop/1` 免登录正常 | 5~7 | **鉴权行为变化**（白名单漏配 ⇒ 前端大面积 401） | 前端换回 `:8088`，老单体直连（网关无状态） |
| **P2 秒杀链路独立**（1.5~2 周） | 把核心亮点拆出来 | `hmdp-voucher-service` + `hmdp-order-service`、`seckill.lua` 迁移、Stream → RabbitMQ、`requestId` 异步结果查询、DLQ、对账任务 | 压测 5000 库存券：不超卖、DLQ = 0、对账差值为 0；故意 kill order-service 再拉起，消息不丢（进 DLQ 后重放成功） | 8~12 | **这是风险最高的阶段**：Lua key 归属、消息可靠性、幂等要一次性做对；一旦出错影响"能不能买"（比超卖更糟） | 开关 `seckill.mq.enabled=false` 回退 Stream 消费；老单体保留秒杀代码一个版本周期 |
| **P3 业务服务拆分**（1.5~2 周） | user / shop / blog 三个服务 | 三个服务 + 各自 schema + Flyway、Feign 客户端 + 降级、跨库查询改造（批量接口）、灰度切流（Nacos 权重 10% → 100%） | 老单体停止承载这三块流量；`/blog/of/follow` 与新服务结果逐条比对一致；Feign 熔断演练（停 user-service，博文列表仍能返回，昵称显示"未知用户"） | 8~12 | 跨库查询延迟上升；Feed 分页语义被改坏（**必须先写回归用例**） | 权重切回老单体；新服务只读不写一段时间 |
| **P4 搜索 + ES**（1 周） | 检索能力升级 | `hmdp-search-service`、三个索引 mapping、Canal 或 MQ 双写、别名切换、`/shop/of/name` 与附近商铺走 ES、Redis GEO 降级 | 搜索"火锅"能在 50ms 内返回高亮结果；ES 停掉后附近商铺仍可用（降级成功）；文档数与表行数一致 | 5~7 | 同步延迟导致"刚改的商铺搜不到"；分词不当导致召回差 | 路由切回 MySQL/Redis 实现（保留开关 `search.es.enabled`） |
| **P5 治理与收尾**（1 周） | 可观测 + 加固 | Sentinel 规则持久化到 Nacos、全链路压测报告、Grafana 秒杀看板、ELK 日志聚合、链路追踪覆盖率、Seata 接入支付链路（若有） | 一次秒杀全链路可在 Kibana 用 traceId 串起来；限流规则在 Nacos 改完立即生效；压测报告有 P99 与少卖量 | 5~7 | 规则配错导致误限流（**先在压测环境验证**） | 规则回滚（Nacos 有历史版本） |

**合计约 35~50 人天**（一个人做，含学习与调试时间）。如果只有周末，按 §11 砍。

**每阶段的"可演示结果"（面试时能讲的东西）**：

| 阶段 | 演示脚本 |
|---|---|
| P0 | 打开 Nacos 控制台改 `seckill.order.max-retry`，日志里值变了，不用重启 |
| P1 | Postman 不带 token 打 `/api/blog/1` → 401；带上过期 token → 401；网关日志里有 traceId |
| P2 | JMeter 5000 并发抢 5000 张券；JVM/DB/Redis 三个地方数据一致；kill order-service 后消息进 DLQ，重启后重放成功，订单补齐 |
| P3 | 停掉 user-service，`/api/blog/hot` 仍有返回（降级），用户名显示兜底文案 |
| P4 | 搜"烤鸭"带高亮；把 ES 容器停掉，附近商铺走 Redis GEO 仍可用 |
| P5 | Kibana 里输入一个 traceId，看到 gateway → voucher → rabbitmq → order 的完整链路与耗时分解 |

---

## 10. 收益 / 成本 / 风险对照表

| 维度 | 收益 | 成本 | 风险 | 缓解 |
|---|---|---|---|---|
| 可用性 | 秒杀不再拖垮商铺/博文；单模块故障可降级 | 中间件从 2 个（MySQL/Redis）变 7 个，**故障点变多** | Nacos/MQ/ES 任一挂掉都可能影响主链路 | Nacos 三节点；MQ 镜像/仲裁队列；ES 有降级路径；Redis 哨兵 |
| 性能 | 秒杀链路独立扩容；ES 替代 `LIKE` 全表扫 | 一次请求多 1~3 次网络跳转（网关 + Feign + MQ） | 入口 RT 反而变高（但秒杀改异步后入口 RT 更低） | 批量 Feign、不过度拆、网关不过度加 Filter |
| 一致性 | 库存边界清晰（DB 与 Redis 各有明确 Owner） | 分布式事务/最终一致复杂度 | 少卖、ES 延迟、Feed 丢消息 | 对账任务 + DLQ + 重建索引 + 监控告警 |
| 开发效率 | 模块边界清晰、独立发版、可按服务并行开发 | 本地启动变重（7 个中间件）、调试要跨进程、日志分散 | 新人上手门槛高；**本地开发体验明显变差** | docker-compose 一键起；本地用 `dev` profile 关掉部分服务（Feign 用 mock 降级） |
| 排障 | 链路追踪 + 日志聚合后定位更快 | 需要搭 ELK/Zipkin 并保证 traceId 全程透传（MQ、Feign、网关都要改） | traceId 在 MQ 处断链 ⇒ 链路追踪白搭 | 生产者 `MessagePostProcessor` 塞 `X-B3-TraceId`，消费者手动续接；验收时**专门测一次跨 MQ 的链路** |
| 简历/面试 | 有真实的拆分取舍、踩坑与量化数据可讲 | 时间投入 35~50 人天 | 时间不够只做了一半反而讲不清 | 按阶段交付，每阶段都能独立讲（P2 是最大亮点） |
| 简历的**反效果**风险 | — | 面试官会追问"你这点流量为什么要拆" | 答不好显得盲目跟风 | 准备 §2.4 的反方观点与诚实答案（"业务不需要，但我要验证这套架构在真实秒杀场景下的边界"） |

---

## 11. 如果只有 2 周，优先做哪三件事

| 优先级 | 做什么 | 为什么是它 | 工作量 | 验收 |
|---|---|---|---|---|
| **第一** | **秒杀链路独立成服务 + Stream 换 RabbitMQ + 异步结果查询**（P2 的核心部分，网关可以先用 Nginx 临时转发） | 这是这个项目唯一的"技术亮点"，也是面试最会被追问的部分。把它做到"能讲清 Stream 与 MQ 的取舍、能演示 DLQ 重放、有对账数据"，比拆十个 CRUD 服务有价值 | 6~8 天 | 压测报告 + DLQ 重放演示 + 对账差值为 0 的截图 |
| **第二** | **网关统一鉴权 + Nacos 配置中心**（P1 的最小版） | 一个动作就能讲出"`RefreshTokenInterceptor` → `AuthGlobalFilter`"、"`UserHolder` 跨进程丢失"这两个真实问题；Nacos 配置中心让秒杀参数可视化调参 | 3~4 天 | 前端改 baseURL 后功能不变；Nacos 改配置不重启生效 |
| **第三** | **Sentinel 限流 + 链路追踪**（P5 的最小版） | 秒杀是"必须有限流"的场景，Sentinel 热点参数限流按 `voucherId` 是能直接讲的项目细节；traceId 串起 网关→voucher→MQ→order 是排障能力的证明 | 3~4 天 | 限流触发日志 + Zipkin/Kibana 里的一条完整链路 |

**明确砍掉**（2 周内不做）：ES 搜索、Seata、库拆分成独立实例、K8s、Feed 推拉结合、灰度发布。理由：这些要么收益低（ES 对这个数据量）、要么成本高（Seata + 拆库）、要么讲了也没人深问（K8s 部署一个 6 服务项目）。

---

## 12. 面试问答附录（22 问）

**Q1：为什么拆服务，而不是加机器？**
加机器不能解决"故障域耦合"（秒杀把 Tomcat 线程池和 HikariCP 连接池占满，商铺查询一样挂）和"变更频率不同"（改秒杀 Lua 要重启整个应用）。但**要先承认**：这个体量加机器确实更划算，拆的收益在架构层面（隔离、独立伸缩、数据所有权），成本在分布式复杂度。诚实的答案是："业务上不需要，我想验证这套架构在秒杀场景的边界，并且把已掌握的组件用在真实业务上。"

**Q2：Nacos 挂了，服务还能互相调用吗？**
能。Nacos 客户端有本地缓存：注册信息在 `${user.home}/nacos/naming`，配置快照在 `${user.home}/nacos/config`。Nacos 全挂时已有调用继续、配置继续用快照；但拿不到新实例、感知不到下线（会出现调用已死实例 ⇒ 靠 Feign 重试 + Sentinel 熔断兜住），新启动的实例可能拿不到配置启动失败。所以 Nacos 生产要三节点 + 外置 MySQL。

**Q3：为什么用 Nacos 而不是 Eureka + Config？**
一套组件同时解决注册与配置，控制台好用，支持命名空间/分组/权重/灰度，配置变更推送是长轮询（秒级）。Eureka 已停止维护（2.x 闭源），Spring Cloud Config 需要 Git + Bus 才能刷新。代价：Nacos 是阿里系组件，社区生态不如 Eureka 老牌（但 2.x 已经很成熟）。

**Q4：Seata AT 的全局锁和死锁怎么理解？**
AT 在执行分支的本地事务时，`UPDATE` 前会向 TC 申请该行的全局锁（记录在 `lock_table`，key = `resourceId + tableName + pk`），**本地事务提交后才释放**该分支的锁（全局事务提交/回滚时释放）。所以同一行的两个全局事务会互相等待 ⇒ 如果两个全局事务以不同顺序更新多行（A: 行1→行2，B: 行2→行1），就会死锁。Seata 有 `lock.retryInterval`、`lock.retryTimes` 与全局超时（默认 30s，可配 `@GlobalTransactional(timeoutMills)`），超时后回滚释放锁，但**业务上表现为失败**。避免办法：热点行不要用 AT；多行更新保证顺序一致；缩短全局事务（把慢调用移出）。

**Q5：MQ 消息丢失怎么答？**
三段分别答：
- 生产者：`publisher-confirm-type: correlated` + `publisher-returns: true` + `mandatory: true`，confirm 失败回调里落库/回补；更强的做法是本地消息表（与业务同事务写任务行，异步投递，成功才标记）。本项目秒杀入口是"Lua 扣减 + publish"，所以必须用 confirm 失败回补库存（§6.3.3）。
- Broker：队列/exchange `durable` + 消息 `persistent`（Spring AMQP 默认持久）+ 镜像/仲裁队列（`x-queue-type: quorum`）。
- 消费者：`acknowledge-mode: manual`，业务成功才 `basicAck`；失败 `basicNack(requeue=false)` 进 DLX，**绝不用 `requeue=true`**（会死循环）。

**Q6：消息重复怎么答（幂等）？**
"至少一次"是 MQ 的默认语义，重复必然发生。三道：① 消费端 Redis `SETNX biz:key`（快速挡掉绝大部分重复）② 数据库唯一索引（`uk_user_voucher` / `uk_idempotent(biz_type,biz_key)`）作为最终防线 ③ 业务状态机（订单已是"已支付"就不再处理）。**关键点**：唯一索引冲突要在**非事务方法**里捕获，否则事务已 rollback-only，提交时抛 `UnexpectedRollbackException`（本项目真实踩过）。

**Q7：消息顺序怎么保证？**
只在必要范围内保证：本项目秒杀只需要"同一用户对同一券"的顺序 ⇒ `routingKey = seckill.order.{voucherId}` + 单队列单消费者（或 `x-queue-type: quorum` + 单活消费者）。全局有序要牺牲吞吐，且 RabbitMQ 单队列本身就是吞吐上限。另外要注意：`prefetch=1` + 多消费者仍会乱序，需要真正的顺序时必须"一个队列一个消费者"。

**Q8：为什么把 Redis Stream 换成 RabbitMQ？**
Stream 的优势是"扣减与入队在同一个 Redis 实例、同一个 Lua 里原子完成"，这点 MQ 做不到（需要 confirm + 补偿）；但 Stream 缺死信、缺延迟消息、投递次数要自己用 `XPENDING` 数（且只取 100 条统计不全）、没有管理台与积压监控、消费者组语义弱，最要命的是**和生产缓存共用 Redis，`maxmemory` 淘汰可能把 `seckill:stock:` 淘汰掉导致券卖不动**。换 MQ 换来的是死信/延迟/监控/资源隔离，代价是要用 confirm + 对账补回原子性。

**Q9：秒杀为什么不用 Seata？**
三个理由：① 秒杀所有请求打同一行库存，AT 的全局锁会把并发串行化（单行热点 + 全局锁大约几百 QPS，比 Lua 预扣低一个数量级）② undo_log 写放大与 TC 依赖都是秒杀期间不能接受的额外故障域 ③ 我们只需要"不超卖 + 少卖可对账"，用"Redis 预扣 + MQ 最终一致 + 对账"就够了。Seata 放在支付链路（订单 + 余额 + 券核销，低 QPS 强一致）。

**Q10：微服务下怎么保证一人一单？**
四层：Lua `SISMEMBER seckill:order:{voucherId}`（挡住 99.9%）→ 消费端 `SETNX requestId` → 应用层 count 预检 → DB 唯一索引 `uk_user_voucher`。**唯一索引是唯一的绝对保证**，前三层都是减少无谓的 DB 压力。代价：退款/取消后不能再买同一券（要支持的话需要"逻辑唯一索引"：把 `voucher_id` 换成 `voucher_id + order_status` 或者加"已作废"标记列，但那样唯一约束就失效了，得退回应用层 + 分布式锁）。

**Q11：Sentinel 和 Hystrix 的区别？**
Hystrix 基于线程池/信号量隔离，线程池隔离会额外占线程（默认 10 个/依赖）且不支持限流 QPS 语义；已停止维护。Sentinel 基于滑动窗口统计（LeapArray），支持 QPS/线程数流控、Warm Up、排队等待、关联/链路流控、热点参数限流、系统自适应保护，规则可动态推送到 Nacos，控制台能实时看 QPS/RT/异常。代价：Sentinel 的熔断只有"慢调用比例/异常比例/异常数"三种（Hystrix 也差不多），且规则持久化要自己接 Nacos。

**Q12：网关限流和业务限流怎么分工？**
网关限流是"**入口闸门**"：按 IP/userId/路径做粗粒度限流，保护的是整个集群不被流量打垮，它不知道库存、不知道券的状态。业务限流是"**语义闸门**"：热点参数限流按 `voucherId`（同一个券的 QPS 上限不同）、Redis Lua 库存闸门（没库存就直接挡）、DB 条件更新（最终兜底）。四道闸门的阈值关系必须是"逐层收紧"，网关放行量 ≤ 服务端承载上限，否则网关只是个减速带。

**Q13：为什么秒杀入口改成返回"排队中"？**
因为"抢到"≠"下单成功"。现状 `Result.ok(orderId)` 返回的 orderId 只是 Redis 预扣成功，DB 还没落库（消费线程在 `while(true)` 里异步处理）。异步化后：入口 RT 只包含"Lua + publish"，能扛更高并发；用户看到"排队中"而不是拿着一个查不到的订单号；失败时能明确告知原因（库存不足/重复下单）。代价是前端要加轮询 + 后端要维护 `order:result:{requestId}`。

**Q14：Redis 预扣和 DB 落库不一致怎么办？**
分方向：Redis 多扣（消息丢）＝**少卖**，用对账任务发现（`Redis 已扣量 - DB 订单数 > 0`），可选自动回补（回补脚本必须原子检查活动未结束 + 幂等标志）；DB 多扣（不可能，除非人为改数据）＝超卖，靠 DB 的 `WHERE stock > 0` 与唯一索引挡住。**对账任务的价值**是把"我们不知道丢了多少"变成"每天 8:00 有一张差值表"。

**Q15：分布式 ID 用哪种？**
订单 ID 用"时间戳 + 自增"：现在 Redis `INCR` 按天生成（`timestamp << 32 | count`），够用、趋势递增、便于分库（按时间）。缺陷是强依赖 Redis、每次下单多一次 RTT、`count` 每天重置。演进方案是**号段模式**（内存里缓存 1000 个号，DB 只承担 1/1000 的压力，无 Redis 依赖，重启浪费一段可接受）。雪花适合"必须本地生成、极致性能"的场景，但要处理时钟回拨与机器号分配（K8s 里的实例编号）。**不引入 Leaf 独立服务**，号段模式 30 行代码即可。

**Q16：跨库查询怎么解决？举一个具体例子。**
`GET /blog/{id}` 要返回作者昵称头像：① 主查询走 blog 库（同库，无跨服务）② 调 `UserClient.batchGet(authorIds)` 批量补用户（列表页 20 条只发 1 次 RPC）③ 失败降级（昵称显示"未知用户"，头像用默认图），**绝不让用户服务的问题导致博文详情 500**。不适合冗余字段（用户改昵称要刷历史数据），不适合 ES（详情页要实时）。检索类场景才用 ES 宽表。

**Q17：为什么 `UPDATE ... WHERE stock > 0` 和唯一索引都要留？**
`WHERE stock > 0` 防超卖（即使 Redis 数据被误删、消息重投、对账回补出错，DB 也不会扣成负数）；唯一索引防重复下单（并发下应用层 count 查不到别的未提交事务，唯一索引是唯一可靠的）。两者都留 = 最后一道防线不依赖任何应用逻辑。代价是热点行的行锁排队（消费者数控制在 4~8，别堆到几十）。

**Q18：`@Transactional` 里 Feign 调用要注意什么？**
① **长事务**：Feign 的 RT 不可控（用户服务慢 1s，你的事务就持有 1s 的行锁/连接），要把远程调用移出事务（先查数据 → 再开事务写）。② **事务不回滚远程调用**：Feign 成功但本地事务回滚 ⇒ 远程已经改了数据（需要 TCC/补偿，或把远程调用放到最后一步）。③ **`@Transactional` 自调用失效**：`this.createVoucherOrder()` 不走代理，必须注入自身或拆类（现状代码用 `AopContext.currentProxy()` 解决过，改造后建议拆成两个 Bean 更清晰）。

**Q19：怎么保证 Redis 缓存和 DB 的一致性？**
现状 `CacheClient` 是标准的"缓存旁路"：写库后删缓存（或延迟双删），读不到再建缓存，穿透用空值缓存（`CACHE_NULL_TTL = 2min`），击穿用互斥锁或逻辑过期（`handleCacheBreakdown` + `CACHE_REBUILD_EXECUTOR`）。微服务化后要点：① 缓存 key 归属要明确（只有 Owner 服务能删/写）② 跨服务的缓存更新用 MQ 广播失效（`cache.invalid.exchange`，fanout）③ 逻辑过期的 `RedisData` 结构变更要加版本前缀，否则历史缓存反序列化失败。

**Q20：为什么库存 key 一定要 TTL，且不能被淘汰？**
`seckill:stock:{voucherId}` 的 TTL = `endTime - now`，是为了活动结束自动清理，避免 key 永久堆积；`seckill:meta:` 是 `endTime + 1 天`（给对账和展示层留时间窗）。但**绝不能被 `maxmemory` 淘汰**：Redis 淘汰掉库存 key 后 Lua 读到 nil 返回 1（库存不足），用户看到"卖完了"而 DB 里还有库存 ⇒ 少卖且无告警。措施：① `maxmemory-policy` 设为 `volatile-lru` 并给缓存 key 都设 TTL（不能是 `allkeys-lru` 无差别淘汰）② 秒杀期间监控 `evicted_keys > 0` 立即告警 ③ 更彻底：秒杀用的 Redis 与缓存 Redis 分开（现状的隐患之一）。

**Q21：分布式限流为什么用 Redis 令牌桶而不是 Guava RateLimiter？**
Guava 是**单机**限流，6 个网关实例意味着实际放行 6 倍阈值。Redis + `RequestRateLimiter` 用 Lua 脚本在 Redis 里做令牌桶，多实例共享同一份令牌，全局精确（代价：每次限流判断一次 Redis 调用，所以网关侧通常按"用户/IP"维度 + 本地缓存短时窗口做两级）。

**Q22：这个改造做完，你觉得哪里最容易先出问题？**
（诚实回答）**Feed 与跨库查询的语义变更**最容易出错，因为它们不是"加功能"而是"改行为"：`queryBlogOfFollow` 的 `max + offset` 同分处理、`isBlogLiked` 依赖当前用户、附近商铺排序从 GEO 距离换成 ES 距离（`_geo_distance` 与 `GEOSEARCH` 的排序在有同距离点时的顺序不同）。所以 P3 阶段我要先写"新老结果逐条比对"的回归脚本，而不是靠肉眼点几下。

---

## 13. 附录

### 13.1 Redis key 命名规范（微服务版）

```
{domain}:{entity}:{id}               例：cache:shop:1、seckill:stock:10
{domain}:{entity}:{id}:{sub}         例：seckill:meta:10（Hash，field begin/end）
{domain}:{userId}:{yyyyMM}           例：sign:1001:2026-10
临时/过程态：{domain}:{state}:{bizKey} 例：order:result:{requestId}、seckill:consume:{requestId}、seckill:refund:{requestId}
ID 自增：id:{bizType}:{yyyy:MM:dd}     例：id:seckill:order:2026:10:09
```

| 规则 | 说明 |
|---|---|
| 必须带 Owner 域名前缀 | 便于 Grafana 按前缀看内存占用，也便于 Redis Cluster 迁移 |
| 所有 key 必须有 TTL | 除了 `follow:{userId}` 这类"关系数据"（可设 30 天并续期）；`id:*` 现状没 TTL，要补 `expire` |
| 禁止跨服务写别人的 key | 需要跨服务失效时用 MQ 广播（`cache.invalid.exchange`） |
| 大 key 警惕 | `seckill:order:{voucherId}` 是 Set，10 万库存就是 10 万成员（约 4~8MB）；`feed:{userId}` ZSet 同理；要监控 `MEMORY USAGE` |
| 热 key | `login:token:{token}`（网关每次请求都查）、`seckill:stock:{voucherId}`（所有抢购都打）——前者可加网关本地缓存 5s，后者尽量在 Lua 里一次搞定（现状已经是） |

### 13.2 上线前检查清单（秒杀专项）

| # | 检查项 | 通过标准 |
|---|---|---|
| 1 | Lua 脚本 key 与代码常量一致 | `seckill:stock:` / `seckill:meta:` / `seckill:order:` 三处常量值统一在 `hmdp-common` 的 `RedisConstants` |
| 2 | 库存 nil 判断在比较之前 | 代码 review 时专门看这一行（现状脚本已正确，迁移时最容易改坏） |
| 3 | 预热幂等 | 连续调两次 `doPreheat`，库存不被重置回满（`setIfAbsent` 仍生效） |
| 4 | Redis 淘汰策略 | `maxmemory-policy` 不是 `allkeys-lru`；监控 `evicted_keys` |
| 5 | 消费者 ack 模式 | `MANUAL` + `prefetch=1` + `defaultRequeueRejected=false` |
| 6 | DLQ 已建且有消费者 | 手动投一条毒消息，确认进 DLQ |
| 7 | 一人一单 | 同一用户并发 100 次抢同一券，DB 只有 1 条订单，`DuplicateKeyException` 被捕获且日志是 info |
| 8 | 对账任务 | 造一条"Redis 已扣、MQ 未投递"的数据，对账能报少卖 1 |
| 9 | 限流 | 压测到阈值时返回 429/排队文案，而不是 500 |
| 10 | 监控面板 | 队列深度、消费延迟、Lua 返回码分布、`publish_fail`、`reconcile_diff` 五张图都有 |
| 11 | 回滚开关 | `seckill.mq.enabled`、`search.es.enabled`、`gateway.auth.enabled`（灰度期留一个"跳过鉴权"的应急开关，但要能告警其被使用） |
| 12 | ID 生成 | 新旧 ID 序列不冲突（§7.5 的纪元校验） |

### 13.3 一句话总结

**这个改造真正的工作量不在"把 9 个 Controller 分到 6 个服务里"，而在三件事**：① 把秒杀链路的可靠性从"自己数投递次数"升级成"死信 + 延迟 + 监控 + 对账"；② 把鉴权、用户上下文、缓存工具从"每个进程一份"收敛到"网关 + 公共模块一层"；③ 为每一次"异步"配上对账与告警——没有对账的最终一致，本质上就是"不知道有没有丢数据"。






