# hm-dianping：本地生活服务平台（单体版）

> 本文档描述的是**当前代码的真实状态**，不是课程原版。第 8.4 节记录了秒杀链路从 V1 到 V2 的完整改造过程与取舍，代码里被改造掉的老实现全部以块注释形式原地保留（可在 IDE 里新旧对照）。
>
> 文档版本：2026-10 | 对应代码：`hm-dianping/src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`（555 行）

---

## 1. 项目简介

一个本地生活服务点评平台（类似大众点评的到店业务），单体 Spring Boot 应用，覆盖 **用户认证、商铺检索与多级缓存、探店博文与 Feed 流、用户关注与共同关注、签到、附近商铺、优惠券秒杀** 等模块。

项目的差异化在于**秒杀链路被完整重构成了一套可在生产语境下讨论的异步方案**：Redis Lua 原子预检做流量闸门、Redis Stream 做异步削峰落库、数据库唯一索引兜底一人一单、消费组自建与 PEL 死信上限兜住消息可靠性。相比课程原版（`synchronized` 单机锁 + 纯 DB 秒杀），这一版能回答"绕过前端直接调接口怎么办""Redis 和数据库库存对不上怎么办""消息重复/丢失怎么办"这些面试必问的问题。

**定位**：单体应用，不引入消息中间件、不引入注册中心，所有"分布式"能力（分布式锁、分布式 ID、限流闸门、消息队列）都由 Redis 承担。

---

## 2. 技术栈

| 技术 | 用途 | 版本 |
|------|------|------|
| Spring Boot | 应用主框架 | 2.3.12.RELEASE |
| Java | 开发语言 | 编译级别 1.8（实际用 JDK 21 编译运行） |
| Maven | 构建工具 | maven-compiler-plugin 3.11.0（source/target 1.8 + release 8） |
| MySQL | 关系型数据库 | 5.x（驱动 `mysql-connector-java` 5.1.47） |
| MyBatis-Plus | ORM 框架 | **3.5.5** |
| Redis / Spring Data Redis | 缓存、分布式锁、分布式 ID、Stream 消息队列 | Lettuce 5.3.7（`spring-data-redis` 2.3.9） |
| Redisson | 分布式锁（**当前秒杀链路已不使用**，仅商铺缓存重建等场景保留依赖） | 3.13.6 |
| Hutool | 工具集（`BeanUtil.fillBeanWithMap` 等） | 5.7.17 |
| Lombok | 简化 Java Bean | **1.18.36**（升级以支持 JDK 21 编译） |
| Apache Commons Pool2 | Redis 连接池 | - |
| JUnit 5 | 单元/集成测试 | 5.6.3（`spring-boot-starter-test`） |

### Maven 依赖清单

```xml
<dependencies>
    <dependency>spring-boot-starter-web</dependency>
    <dependency>spring-boot-starter-data-redis</dependency>
    <dependency>commons-pool2</dependency>
    <dependency>spring-boot-starter-aop</dependency>
    <dependency>mybatis-plus-boot-starter (3.5.5)</dependency>
    <dependency>mysql-connector-java (5.1.47, runtime)</dependency>
    <dependency>lombok (1.18.36, optional)</dependency>
    <dependency>hutool-all (5.7.17)</dependency>
    <dependency>redisson-spring-boot-starter (3.13.6)</dependency>
    <dependency>spring-boot-starter-test (test)</dependency>
</dependencies>
```

---

## 3. 项目目录结构

```
hm-dianping/
├── PROJECT_OVERVIEW.md                      # 本文档
├── SECKILL_TEST_PLAN.md                     # 秒杀链路测试方案（用例 / 压测 / 容灾）
├── MICROSERVICE_MIGRATION.md                # 单体 → 微服务改造方案
└── hm-dianping/
    ├── pom.xml
    └── src/
        ├── main/
        │   ├── java/com/hmdp/
        │   │   ├── HmDianPingApplication.java          # Spring Boot 启动类
        │   │   ├── config/
        │   │   │   ├── CacheConfig.java                # RedisTemplate 序列化配置
        │   │   │   ├── MvcConfig.java                  # 拦截器注册（双层认证）
        │   │   │   ├── MybatisConfig.java              # MyBatis-Plus 分页插件
        │   │   │   ├── RedisConfig.java                # RedissonClient Bean
        │   │   │   └── WebExceptionAdvice.java         # 全局异常处理
        │   │   ├── controller/                         # 9 个
        │   │   │   ├── BlogCommentsController.java     # 博文评论（空实现）
        │   │   │   ├── BlogController.java             # 探店博文
        │   │   │   ├── FollowController.java           # 用户关注（已实现）
        │   │   │   ├── ShopController.java             # 商铺
        │   │   │   ├── ShopTypeController.java         # 商铺类型
        │   │   │   ├── UploadController.java           # 文件上传
        │   │   │   ├── UserController.java             # 用户
        │   │   │   ├── VoucherController.java          # 优惠券
        │   │   │   └── VoucherOrderController.java     # 优惠券订单（秒杀唯一入口）
        │   │   ├── dto/
        │   │   │   ├── LoginFormDTO.java               # 登录表单
        │   │   │   ├── Result.java                     # 统一返回 {success, errorMsg, data, total}
        │   │   │   ├── ScrollResult.java               # 滚动分页结果（list / minTime / offset）
        │   │   │   └── UserDTO.java                    # 用户 DTO（脱敏）
        │   │   ├── entity/                             # 10 个表实体
        │   │   ├── mapper/                             # 10 个 Mapper（VoucherMapper 带 XML）
        │   │   ├── service/                            # 11 个接口 + impl/
        │   │   └── utils/
        │   │       ├── CacheClient.java                # 通用缓存客户端（穿透 / 逻辑过期）
        │   │       ├── LoginInterceptor.java           # 登录态校验（order=1）
        │   │       ├── RefreshTokenInterceptor.java    # token 恢复 + 续期（order=0）
        │   │       ├── Lock.java / SimpleRedisLock.java# 基于 SETNX 的分布式锁（课程演示用）
        │   │       ├── PasswordEncoder.java            # 密码加密
        │   │       ├── RedisConstants.java             # 全部 Redis Key 与前缀常量
        │   │       ├── RedisData.java                  # 逻辑过期包装（data + expireTime）
        │   │       ├── RedisIDWorker.java              # 分布式 ID 生成器
        │   │       ├── RegexPatterns.java / RegexUtils.java
        │   │       ├── SystemConstants.java            # 分页大小等
        │   │       └── UserHolder.java                 # ThreadLocal 用户持有
        │   └── resources/
        │       ├── application.yaml                    # 主配置
        │       ├── seckill.lua                         # ★ 秒杀原子脚本
        │       ├── Unlock.lua                          # 分布式锁释放脚本（校验持有者）
        │       ├── db/hmdp.sql                         # 建表 + 种子数据
        │       └── mapper/VoucherMapper.xml            # queryVoucherOfShop
        └── test/java/com/hmdp/
            ├── HmDianPingApplicationTests.java
            ├── saveRedisDate.java                      # 缓存预热工具类测试
            └── SeckillFixVerifyTests.java              # ★ 秒杀改造回归测试（3 个用例）
```

---

## 4. 配置文件

### application.yaml

```yaml
server:
  port: 8088

spring:
  application:
    name: hmdp
  datasource:
    driver-class-name: com.mysql.jdbc.Driver
    url: ${MYSQL_URL:jdbc:mysql://127.0.0.1:3306/hmdp?useSSL=false&serverTimezone=UTC}
    username: ${MYSQL_USERNAME:root}
    password: ${MYSQL_PASSWORD:123456}
  redis:
    host: ${REDIS_HOST:127.0.0.1}
    port: ${REDIS_PORT:6379}
    lettuce:
      pool:
        max-active: 10
        max-idle: 10
        min-idle: 1
        time-between-eviction-runs: 10s
  jackson:
    default-property-inclusion: non_null      # null 字段不参与序列化

mybatis-plus:
  type-aliases-package: com.hmdp.entity

logging:
  level:
    com.hmdp: debug                            # 本地开发全量业务日志
```

### Redis Key 设计（`RedisConstants.java` 权威清单）

| Key / 前缀 | 结构 | 用途 | TTL |
|------------|------|------|-----|
| `login:code:{phone}` | String | 手机验证码 | 2 分钟 |
| `login:token:{token}` | Hash | 登录用户信息（UserDTO 各字段） | 30 分钟，每次请求续期 |
| `cache:shop:{id}` | String(JSON) | 商铺缓存 | 30 分钟 |
| `cache:shop:{id}` = `"null"` | String | 商铺空对象，防缓存穿透 | 2 分钟 |
| `lock:shop:{id}` | String | 缓存重建互斥锁 | 10 秒 |
| **`seckill:stock:{voucherId}`** | String | **秒杀库存余量（权威值，展示层也读它）** | **endTime - now** |
| **`seckill:meta:{voucherId}`** | Hash | **`begin` / `end` 毫秒时间戳，供 Lua 做时间闸门** | **endTime + 1 天** |
| **`seckill:order:{voucherId}`** | Set | **已下单用户集合，Lua 里做一人一单预检** | **EXPIREAT = endTime**（在 Lua 内首次 SADD 时设置） |
| **`stream.orders`** | Stream | **秒杀订单消息队列，消费组 `g1` / 消费者 `c1`** | 无（不设过期） |
| `ID_PREFIX_SECKILL_VOUCHER_ORDER:{yyyy:MM:dd}` | String | 分布式 ID 当日自增序列 | 无 |
| `blog:liked:{blogId}` | ZSet | 博文点赞用户（score = 时间戳） | 无 |
| `feed:{userId}` | ZSet | 粉丝收件箱（score = 博文发布时间戳） | 无 |
| `follow:{userId}` | Set | 关注列表，共同关注用 `SINTER` | 无 |
| `shop:geo:{typeId}` | GEO | 商铺地理位置 | 无 |
| `sign:{userId}:{yyyyMM}` | BitMap | 用户签到 | 无 |

> ⚠️ `SECKILL_ORDER_KEY` 常量在 Java 侧目前**没有任何引用**（`seckill:order:` 只在 Lua 脚本里拼接），保留是为了 Key 清单完整。

---

## 5. 业务模块

### 5.1 用户模块 ✅

- 手机验证码登录/注册：`POST /user/code` 生成 6 位验证码（日志打印 + 存 Redis 2 分钟）→ `POST /user/login` 校验后生成随机 token，把 `UserDTO` 以 Hash 结构写入 `login:token:{token}`，返回 token 给前端。
- 双层拦截器认证（`MvcConfig`）：
  - `RefreshTokenInterceptor`（order=0，拦 `/**`，放行 `/user/code`、`/user/login`）：解析请求头 `authorization` → 查 Redis → 命中则 `UserHolder` 存入 ThreadLocal 并**续期 30 分钟**；
  - `LoginInterceptor`（order=1，拦 `/**`，放行 `/user/code`、`/user/login`、`/blog/hot`、`/blog/search`、`/blog/{id}`、`/shop/**`、`/shop-type/**`）：`UserHolder.getUser()` 为空则返回 401。
- 密码加密工具 `PasswordEncoder`（MD5 + 盐），但种子里用户 `password` 基本是空串，**实际只能用验证码登录**。
- ❌ 登出 `POST /user/logout` 是 TODO 占位，直接返回 `Result.fail("功能未完成")`。

### 5.2 商铺模块 ✅

`ShopServiceImpl` 里三种缓存方案并列实现，可对照：

| 方案 | 方法 | 解决的问题 | 代价 |
|------|------|-----------|------|
| 空值缓存 | `queryWithPassThrough(Long)` | 缓存穿透 | 额外内存 + 短 TTL 期间数据不一致 |
| 互斥锁重建 | `queryWithMutex(Long)` | 缓存击穿 | 未抢到锁的线程要等待、重试，吞吐下降 |
| 逻辑过期 + 异步重建 | `queryWithLogicalExpire(Long)` | 缓存击穿（高可用版） | 需预热、返回短时间脏数据 |

配套：`saveShopToCache(Long, Long)`、`tryLock(String)` / `unLock(String)`、`CACHE_REBUILD_EXECUTOR`（10 线程池做异步重建），`update(Shop)` 时删缓存。

### 5.3 探店博文模块 ✅

- `POST /blog` 发布：写库后**推送给粉丝**——查 `tb_follow` 拿到粉丝 id 列表，逐个 `ZADD feed:{fanId} <时间戳> <blogId>`；用 `saveBlog` 的返回时间戳当 score，保证同一毫秒多条博文也能正确排序。
- `GET /blog/of/follow?lastId=&offset=` 滚动分页：`ZREVRANGEBYSCORE feed:{me} <lastId> 0 WITHSCORES LIMIT offset 2`，返回 `ScrollResult{list, minTime, offset}`。**offset 是解决"多条博文 score 相同"的关键**：下一次请求要跳过上一次末尾同分的记录。
- `PUT /blog/like/{id}` 点赞：`ZSCORE blog:liked:{blogId} {userId}` 判重（已赞则取消），`ZADD` 记时间戳，`GET /blog/likes/{id}` 取 `ZRANGE ... 0 4` 前 5 名，`tb_blog.liked` 只在点赞/取消时同步。
- `GET /blog/hot` 热门榜：按 `liked` 倒序分页，返回时逐条 `isBlogLiked` 填充 `isLike` 标记。

### 5.4 优惠券 & 秒杀模块 ✅（核心，详见 8.4）

- `POST /voucher` 建普通券，`POST /voucher/seckill` 建秒杀券（同时写 `tb_voucher` + `tb_seckill_voucher`，**并执行 Redis 预热**）。
- `GET /voucher/list/{shopId}` 查询商铺券列表，秒杀券库存**以 Redis 为准**（见 8.4.5）。
- `POST /voucher-order/seckill/{id}` 秒杀下单，返回分布式订单 ID。
- 分布式订单 ID：`RedisIDWorker`，`时间戳(秒) << 32 | Redis 当日自增`。

### 5.5 关注模块 ✅

- `PUT /follow/{id}/{isFollow}` 关注/取关：写 `tb_follow` + `SADD/SREM follow:{me}`。
- `GET /follow/or/not/{id}` 是否已关注。
- `GET /follow/common/{id}` **共同关注**：`SINTER follow:{me} follow:{他}`，再用 `userService.listByIds` 组装用户信息。
- Feed 推送依赖本模块的 `tb_follow` 表。

### 5.6 文件上传 ✅

`POST /upload/blog` 上传博文图片，UUID 重命名后按文件名 Hash 散列目录存储，返回可访问路径；`GET /upload/blog/delete` 删除。

### 5.7 博文评论 ❌

`BlogCommentsController` 与 `BlogCommentsServiceImpl` 都是**空实现**（无任何接口方法），表 `tb_blog_comments` 已在库中。这是本项目唯一明确未做的业务模块。

### 5.8 用户签到 / 附近商铺 ☑️（工具层已具备）

- 签到：`sign:{userId}:{yyyyMM}` BitMap，`SETBIT` 第 N 天、`BITFIELD` 统计连续签到天数（`RedisConstants.USER_SIGN_KEY`）。
- 附近商铺：`shop:geo:{typeId}` GEO，`GEOADD` 写坐标、`GEOSEARCH` 按距离排序（`RedisConstants.SHOP_GEO_KEY`）。
- 两者常量与缓存工具已就绪，未挂到独立 Controller 上。

---

## 6. API 路由表

| 方法 | 路由 | 功能 | 需登录 |
|------|------|------|--------|
| POST | `/user/code` | 发送手机验证码 | ✗ |
| POST | `/user/login` | 验证码登录，返回 token | ✗ |
| POST | `/user/logout` | 登出（**未实现**） | ✓ |
| GET | `/user/me` | 获取当前登录用户 | ✓ |
| GET | `/user/info/{id}` | 用户详情（清空 createTime/updateTime） | ✓ |
| GET | `/user/{id}` | 用户基本信息（脱敏为 UserDTO） | ✓ |
| GET | `/shop/{id}` | 商铺详情（多级缓存） | ✗ |
| POST | `/shop` | 新增商铺 | ✓ |
| PUT | `/shop` | 更新商铺（删缓存） | ✓ |
| GET | `/shop/of/type` | 按类型分页查商铺 | ✗ |
| GET | `/shop/of/name` | 按名称分页查商铺 | ✗ |
| GET | `/shop-type/list` | 商铺类型列表（缓存） | ✗ |
| POST | `/blog` | 发布探店博文（推送给粉丝） | ✓ |
| PUT | `/blog/like/{id}` | 点赞 / 取消点赞 | ✓ |
| GET | `/blog/of/me` | 我的博文 | ✓ |
| GET | `/blog/of/user?id=` | 指定用户的博文 | ✓ |
| GET | `/blog/hot` | 热门博文（按点赞） | ✗ |
| GET | `/blog/{id}` | 博文详情（含 isLike） | ✗ |
| GET | `/blog/likes/{id}` | 博文点赞 Top5 | ✗ |
| GET | `/blog/of/follow?lastId=&offset=` | **关注流滚动分页** | ✓ |
| PUT | `/follow/{id}/{isFollow}` | 关注 / 取关 | ✓ |
| GET | `/follow/or/not/{id}` | 是否已关注 | ✓ |
| GET | `/follow/common/{id}` | 共同关注 | ✓ |
| POST | `/upload/blog` | 上传博文图片 | ✓ |
| GET | `/upload/blog/delete` | 删除图片 | ✓ |
| POST | `/voucher` | 新增普通优惠券 | ✓ |
| POST | `/voucher/seckill` | 新增秒杀券（含 Redis 预热） | ✓ |
| GET | `/voucher/list/{shopId}` | 商铺优惠券（秒杀券库存读 Redis） | ✓ |
| POST | `/voucher-order/seckill/{id}` | **抢购秒杀券（唯一购买入口）** | ✓ |
| - | `/blog-comments/**` | 博文评论（**空实现**） | - |

**拦截器排除路径**（`MvcConfig.java:22-29`）：`/user/code`、`/user/login`、`/blog/hot`、`/blog/search`、`/blog/{id}`、`/shop/**`、`/shop-type/**`。

**统一返回结构**（`dto/Result.java`）：`{ success: Boolean, errorMsg: String, data: Object, total: Long }`，成功用 `Result.ok(data)`，失败用 `Result.fail("中文提示")`。

---

## 7. 数据库表结构

库名 `hmdp`，建表与种子数据在 `hm-dianping/src/main/resources/db/hmdp.sql`。

| 表 | 说明 | 关键点 |
|----|------|--------|
| `tb_user` | 用户 | `phone` 唯一索引 `uniqe_key_phone`（索引名就是课程里的拼写）；种子 id 1~231 |
| `tb_user_info` | 用户详情 | 粉丝数 / 关注数 / 积分 / 等级 |
| `tb_shop` | 商铺 | `type_id`、经纬度 `x`/`y`、`avg_price`(分)、`score`(评分×10)、`sold`、`comments` |
| `tb_shop_type` | 商铺类型 | `sort` 排序 |
| `tb_blog` | 探店博文 | `images` 逗号分隔最多 9 张、`liked`、`comments` |
| `tb_blog_comments` | 博文评论 | `parent_id` / `answer_id` / `status`（表已建，业务未实现） |
| `tb_voucher` | 优惠券 | `type` 0=普通 1=秒杀；`status` 1=上架 2=下架 3=过期；金额单位**分** |
| `tb_seckill_voucher` | 秒杀券 | PK `voucher_id`（与 tb_voucher 一对一）、`stock`、`begin_time`、`end_time` |
| `tb_voucher_order` | 订单 | PK `id` 由 RedisIDWorker 生成（`@TableId(type = IdType.INPUT)`，**非自增**）；**`UNIQUE INDEX uk_user_voucher(user_id, voucher_id)`** |
| `tb_follow` | 关注关系 | `user_id` / `follow_user_id` |

**`tb_voucher_order.status` 语义**：1=未付款、2=已付款、3=已核销、4=已取消、5=退款中、6=已退款。
**`tb_voucher_order.pay_type`**：1=余额、2=支付宝、3=微信。

> ⚠️ **`uk_user_voucher` 是第二批改造新增的唯一索引**（`hmdp.sql:1266` 附近），老库需要手工执行：
> ```sql
> ALTER TABLE tb_voucher_order ADD UNIQUE INDEX uk_user_voucher (user_id, voucher_id);
> ```
> 索引存在与否直接决定"一人一单"的 DB 层兜底是否生效，部署新环境后建议用 `SHOW INDEX FROM tb_voucher_order;` 确认。

---

## 8. 核心机制详解

### 8.1 用户认证流程

```
请求 → RefreshTokenInterceptor（order=0，拦 /**，放行 /user/code、/user/login）
     ├─ 从 Header["authorization"] 取 token
     ├─ 查 Redis login:token:{token}
     │   ├─ 命中 → UserDTO 写入 UserHolder(ThreadLocal)，并 expire 续期 30 分钟
     │   └─ 未命中 → 直接放行（不拦）
     └─ afterCompletion：UserHolder.removeUser() 清理 ThreadLocal
      → LoginInterceptor（order=1）
        ├─ ThreadLocal 有用户 → 放行
        └─ 无用户 → 401 未登录
```

设计要点：**"要不要登录"与"有没有登录"解耦**。刷新拦截器负责"能识别就识别"，校验拦截器只负责"必须有身份"，这样公开接口（如 `/blog/{id}`）也能拿到当前用户来填充 `isLike` 字段。

### 8.2 商铺缓存策略

```
queryById(id)
  └─ queryWithPassThrough / queryWithMutex / queryWithLogicalExpire
       ├─ 命中非空 → 返回
       ├─ 命中空串 "null" → 返回"数据不存在"（穿透防护）
       └─ 未命中 →（互斥锁版）SETNX lock:shop:{id} → 成功者查库写缓存，失败者 sleep 重试
                  （逻辑过期版）缓存里存 RedisData{data, expireTime}，已过期则丢给
                                CACHE_REBUILD_EXECUTOR 异步重建，当前请求先返回旧数据
```

### 8.3 分布式 ID 生成

```java
// RedisIDWorker.nextId(String keyPrefix)
long timestamp = now.toEpochSecond(ZoneOffset.UTC) - 1640995200L;   // 相对 2022-01-01 的秒数
String date = now.format(DateTimeFormatter.ofPattern("yyyy:MM:dd"));
long count = stringRedisTemplate.opsForValue()
        .increment("ID_PREFIX" + keyPrefix + ":" + date);            // 当日自增，天然按天隔离
return timestamp << 32 | count;                                      // 高 32 位时间 + 低 32 位序列
```

- 秒杀订单用的前缀是 `_SECKILL_VOUCHER_ORDER`，所以 key 形如 `ID_PREFIX_SECKILL_VOUCHER_ORDER:2026:10:09`。
- 全局唯一性来自 `<<32` 的时间高位 + 每日重置的自增低位；单日上限 2³²，足够。
- ⚠️ 现有代码里 `"ID_PREFIX"` 是**字符串字面量笔误**（本意应是常量），改名时要连 Redis 里的老 key 一起考虑。

### 8.4 ★ 秒杀链路（V2，重点章节）

#### 8.4.1 全景流程

```
① 建券预热  POST /voucher/seckill
   └─ VoucherServiceImpl.addSeckillVoucher
        ├─ save(tb_voucher)  +  save(tb_seckill_voucher)      @Transactional
        └─ preheatSeckillVoucher(seckillVoucher)              ← 事务内的 Redis 写
             ├─ 四项校验全部前置：voucherId==null / stock==null||<0 / endTime==null / ttl<=0
             │   （任一不满足就 log.warn 后 return，杜绝"半截预热"）
             ├─ metaKey: putIfAbsent("begin", 毫秒戳) 当幂等哨兵 → 成功才补 "end" 并 expireAt(endTime+1天)
             └─ stockKey: setIfAbsent(stock, TTL = endTime - now)   ← 必须是 setIfAbsent，用 set 会把已扣库存重置回满

② 抢购        POST /voucher-order/seckill/{id}
   └─ seckillVoucher(voucherId)
        ├─ userId = UserHolder.getUser().getId()
        ├─ orderId = redisIdWorker.nextId("_SECKILL_VOUCHER_ORDER")
        ├─ EVAL seckill.lua  [stockKey, orderKey, metaKey]  [voucherId, userId, orderId, nowMillis]
        └─ parseSeckillCode(code) → 非 0 直接返回中文提示；0 → Result.ok(orderId)  ← 同步返回，不等落库

③ 异步落库    VoucherOrderHandler（单线程常驻，@PostConstruct 启动）
   └─ XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 1000 STREAMS stream.orders >
        ├─ 读到 → toVoucherOrder(mapRecord) → handleVoucherOrder(voucherOrder) → XACK
        └─ 抛异常 → handlePendingList() 重放 PEL（带投递次数上限）

④ 建单事务    createVoucherOrder(VoucherOrder)   @Transactional
        ├─ count 预检：该 user + voucher 是否已有订单（乐观快路径，命中记 info 日志）
        ├─ UPDATE tb_seckill_voucher SET stock = stock - 1
        │     WHERE voucher_id = ? AND stock > 0              ← 条件更新防 DB 层超卖
        └─ this.save(tb_voucher_order)                        ← 撞 uk_user_voucher 抛 DuplicateKeyException

⑤ 展示        GET /voucher/list/{shopId}
   └─ 查 DB（LEFT JOIN tb_seckill_voucher）→ 对 type==1 的券用 seckill:stock:{id} 覆盖 stock
        └─ key 不存在 → stock = 0（视为售罄）
```

#### 8.4.2 `seckill.lua` 的判定顺序与返回码

脚本入参：`ARGV[1]=voucherId`、`ARGV[2]=userId`、`ARGV[3]=orderId`、`ARGV[4]=当前毫秒时间戳`（由 Java 传入，而不是在 Lua 里调 `TIME`，避免主从/脚本缓存带来的一致性歧义）。

判定顺序 **时间窗口 → 库存 → 一人一单**：

| 顺序 | 判定 | 返回码 | 后端文案 |
|------|------|--------|----------|
| ① | `GET stockKey` 非空时读 `HGET metaKey begin/end`；`now < begin` | `3` | 秒杀尚未开始 |
| ② | 同上，`now > end` | `4` | 秒杀已结束 |
| ③ | 库存为 `nil` 或 `<= 0`（**`not stock` 必须写在比较之前**，否则 Lua 对 nil 做算术比较会抛错、被 Java 吞成 500） | `1` | 库存不足 |
| ④ | `SISMEMBER orderKey userId == 1` | `2` | 不能重复下单 |
| ⑤ | `INCRBY stockKey -1` + `SADD orderKey userId`（首次加入时 `EXPIREAT orderKey floor(endTime/1000)`，Set 的 TTL 只能在 Lua 里设）+ `XADD stream.orders * userId .. voucherId .. id ..` | `0` | 成功，返回 orderId |
| - | `code == null`（脚本没拿到结果） | `null` | 秒杀券不存在 |

**为什么把时间闸门放在最前面**：前端隐藏按钮只是渲染时刻的快照，接口可以被 ApiPost / curl 直接调用，券 id 又是自增可遍历的。所以"能不能买"必须由服务端在**请求时刻**判定，而不是靠前端展示逻辑。同时判序把"库存/重复"放在时间之后，也让正常秒杀场景（绝大多数请求是抢不到）在库存闸门就被挡掉，减少后续 Redis 往返。

**为什么库存判定排在重复判定之前**：秒杀高峰期的绝大多数无效请求是"抢不到库存"，库存闸门命中率更高，先拦掉可以少一次 `SISMEMBER`。副作用是**库存为 0 时同一用户重复请求返回的是"库存不足"而不是"不能重复下单"**——这是预期行为，测试时要按这个预期断言。

#### 8.4.3 一人一单的三重保障

| 层 | 机制 | 拦住什么 | 失败后的表现 |
|----|------|---------|-------------|
| ① Redis（Lua） | `SISMEMBER seckill:order:{voucherId}` | 同一用户短时间内重复点击、脚本重放 | 直接返回"不能重复下单"，不进队列 |
| ② 应用层 | `createVoucherOrder` 里的 `count` 预检 | 消息重复投递、PEL 重放 | `log.info("用户{}对券{}已有订单，跳过重复建单")`，不写库 |
| ③ 数据库 | `UNIQUE INDEX uk_user_voucher(user_id, voucher_id)` | **多实例/并发下 ① ② 都漏掉的窗口**（REPEATABLE READ 快照读可能两个实例同时读到 0 条） | 抛 `DuplicateKeyException`，被外层捕获降级为 `log.info("用户{}对券{}重复下单，已忽略")` 并正常 ACK |

**关键实现细节（面试高频）**：`DuplicateKeyException` **必须在外层方法 `handleVoucherOrder`（非事务）捕获**，不能在 `@Transactional` 的 `createVoucherOrder` 里吞掉。原因：Spring 在事务方法内部抛异常时已经把事务标记为 rollback-only，即便你在方法内 catch 掉、方法正常返回，提交阶段依然会抛 `UnexpectedRollbackException`，用户拿到 500。而且 catch 顺序必须把 `DuplicateKeyException` 放在 `Exception` 之前，否则会被 `Exception` 先接住，消息转而进入 `handlePendingList` 无限重试。

**已弃用的方案**：V1 用 Redisson `RLock lock = redissonClient.getLock("lock:order:" + userId)` + `tryLock()` 串行化建单。弃用理由：Lua 的 `SADD` 已经保证同一 `(user, voucher)` 不会产生两条消息；而 `tryLock()` 失败时旧代码只 `log.error("一人只能下一单")` 然后 return，消息**既不 ACK 也不重试**，是一条静默丢单路径。加锁还让每个建单都要多一次 Redis 往返 + 锁续期线程。

#### 8.4.4 异步落库与消息可靠性

- **消费组自建**：应用 `@PostConstruct` 阶段执行 `XGROUP CREATE stream.orders $ g1`，捕获 `BUSYGROUP` 异常后打 info 日志"秒杀订单消费组已存在，跳过创建"。**没有这一步时，换一台干净的 Redis 启动会一直报 `NOGROUP`**：用户看到"抢购成功"但订单永远不落库。
- **主消费路径**：`ReadOffset.lastConsumed()` + `block(1s)` + `count(1)`，单线程顺序消费，日志可读、行为可预测。
- **PEL 重放（`handlePendingList`）**：消费异常时把未 ACK 的消息重新捞出来处理。**注意它是"被动触发"的**——只在主消费线程 `catch` 到异常时才会被调用，进程崩溃重启并不会自动扫 PEL，未 ACK 的消息虽然不丢（留在 PEL 里）但会**一直滞留**，直到下一次消费异常才被顺带重放。要主动兜住这个窗口需要启动时扫 pending 或用 `XAUTOCLAIM` 认领，属于已知待办（见 10 章）。三个关键点：
  - **投递次数上限**：用 `XPENDING`（`pending(queue, Consumer.from("g1","c1"), Range.unbounded(), 100L)`）读 `getTotalDeliveryCount()`，超过 `SECKILL_ORDER_MAX_RETRY = 3`（即第 4 次投递）就 `XACK` 丢弃并打 error 日志 `订单消息重试{}次仍失败，已丢弃: {}`。否则一条"毒消息"（例如缺 `user_id` 字段导致的 `DataIntegrityViolationException`）会永久卡住消费线程。
  - **退避节流**：失败分支必须 sleep。`ReadOffset.from("0")` 会**立刻**把 PEL 里的消息重读回来（`block(1s)` 对此不生效），所以 sleep 是唯一的节流阀。`SECKILL_ORDER_RETRY_SLEEP_MS = 1000L` 保证重试是"1 秒 1 次、共 3 次"；早期用 `Thread.sleep(20)` 时实测达到过每秒 50 次重试，日志里出现过"重试 1800 次仍失败"的夸张数字，重试次数这个指标完全失去意义。
- **仍未做的加固**（已被有意砍掉，见 8.4.7）：批量消费 / 批量落库、对账自愈任务、`@PreDestroy` 停消费线程、Stream 长度上限（`MAXLEN`）。

#### 8.4.5 库存的两个视图与一致性取舍

| | Redis `seckill:stock:` | MySQL `tb_seckill_voucher.stock` |
|---|---|---|
| 角色 | **权威闸门**：所有抢购判定都走它 | **账本**：最终成交量的依据 |
| 写入时机 | 建券预热（`setIfAbsent`）、Lua `INCRBY -1` | 建券时写一次、建单事务里 `stock = stock - 1` 条件更新 |
| 展示 | `GET /voucher/list/{shopId}` 用它的值覆盖返回字段 | 前端**不直接读**（`VoucherMapper.xml` 的 `queryVoucherOfShop` 虽然 `LEFT JOIN` 了它，但结果会被 Redis 值覆盖） |
| TTL | endTime - now（活动结束自动回收） | 永久 |

一致性策略是**"宁可少卖，不可超卖"**：

- 正常路径下每成功一单，Redis 与 DB 各减 1，两者一致。
- 如果 Lua 预扣成功但异步落库最终失败（毒消息被丢弃、DB 抖动），**Redis 会比 DB 多扣 1** ⇒ 少卖一件，不会超卖。这是刻意接受的不一致，用"少卖"换"绝对不超卖"。
- 手动改 Redis 库存（压测造数据）时**必须同步改 `tb_seckill_voucher.stock`**，否则两者偏离。
- **Redis 挂掉或券未预热**：`GET stockKey` 为 nil ⇒ Lua 返回"库存不足"，该券秒杀直接不可用。这是一种"快速失败"而不是"降级到 DB 直连"，因为降级到 DB 就退回了 V1 的超卖风险模型。
- ⚠️ 已知代价：加上 `uk_user_voucher` 后，**订单取消/退款也不能再买同一张券**（数据库层永久限制）。真要支持复购，需要把唯一索引改成"部分索引"或在订单表上加状态维度（如 `(user_id, voucher_id, status)` 或删除标记列）。

#### 8.4.6 V1 → V2 对照（代码里两版都留着）

| 维度 | V1（课程原版，代码中以块注释保留） | V2（当前生效） |
|------|-----------------------------------|----------------|
| 流量入口 | 请求直接进 DB | Redis Lua 原子预检，DB 只承接通过闸门的请求 |
| 一人一单 | `synchronized (userId.toString().intern())`（单机有效）→ 后改 Redisson 分布式锁 | Lua `SADD` + count 预检 + DB 唯一索引 |
| 库存扣减 | `UPDATE ... WHERE stock > 0`（每单一次 DB 往返） | Lua `INCRBY -1` 预扣，DB 条件更新做二次校验 |
| 下单耗时 | 同步等建单事务提交 | Lua 执行完即返回 orderId，落库异步 |
| 时间校验 | 无（依赖前端隐藏按钮） | Lua 内基于 `seckill:meta:` 的毫秒时间戳闸门，返回码 3/4 |
| 库存预热 | 无（`SECKILL_STOCK_KEY` 定义了但从未使用） | 建券时预热 stock + meta，`setIfAbsent` 幂等 |
| 消息重复 | 无消息队列 | `DuplicateKeyException` 兜底 + info 日志降级 |
| 失败消息 | - | PEL 重放 + 投递次数上限 3 + 1 秒退避 |
| 消费组 | - | `@PostConstruct` 自建，吞 BUSYGROUP |
| 展示库存 | 读 DB | 读 Redis，key 不存在显示 0 |
| 无效注解 | `seckillVoucher` 上挂着 `@Transactional`（只跑 Lua 不碰 DB，纯浪费） | 已删除 |

#### 8.4.7 有意不做的部分（及理由）

| 未做项 | 理由 |
|--------|------|
| 批量消费 / 批量落库（`COUNT 10` + 批量 INSERT） | Lua 预扣后已经同步返回 orderId，落库是纯异步可追赶的；批量会引入批量 ACK 的部分失败回滚问题，复杂度翻倍而收益在当前量级看不见 |
| 对账自愈任务 + PEL 死信表 | 与"少卖不超卖"的取舍重复，属于真正的运维体系（告警 + 人工介入）范畴 |
| ShedLock / XXL-JOB 定时任务框架 | 与"单体不引中间件"的定位自相矛盾，单实例用 `@Scheduled` 就够 |
| 引入 RabbitMQ | 同上；Stream 已经提供消费组语义，代价是得自己实现投递次数上限 |
| `MAXLEN` 限制 Stream 长度 | 消息被 ACK 后仍留在 Stream 里，理论上会无限增长。当前量级下用 `XTRIM`/`XADD MAXLEN ~` 会引入"裁剪掉未消费消息"的风险，暂不加 |

---

## 9. 开发完成度

| 模块 | 完成度 | 备注 |
|------|--------|------|
| 用户登录注册 | 95% | 验证码登录完整；登出是 TODO |
| 商铺查询 & 缓存 | 100% | 防穿透 + 互斥锁/逻辑过期两种防击穿 |
| 探店博文 | 100% | 发布、详情、点赞榜、Feed 滚动分页 |
| 用户关注 | 100% | 关注/取关/是否关注/共同关注（`SINTER`） |
| 优惠券管理 | 100% | 普通券 + 秒杀券，含 Redis 预热 |
| **秒杀下单** | **100%** | Lua 闸门 + Stream 异步 + 唯一索引 + PEL 上限；回归测试 3 用例全绿 |
| 文件上传 | 100% | UUID + Hash 散列目录 |
| 用户签到 / 附近商铺 | 60% | 常量与缓存工具就绪，未挂 Controller |
| 博文评论 | 0% | `BlogCommentsController` 空实现 |
| 用户登出 | 0% | TODO 占位 |

---

## 10. 已知限制与后续可做项

1. **未用真实前端**：仓库里没有任何页面文件，所有接口都用 ApiPost 验证。`GET /voucher/list/{shopId}` 的库存覆盖逻辑只能通过接口返回体观察。
2. **Lua 里的 Key 前缀是硬编码**：`'seckill:stock:'..voucherId`、`'seckill:order:'..`、`'seckill:meta:'..` 三处与 `RedisConstants` 里的常量重复。改前缀时必须**两边同步**，否则 Lua 会读写到一套不存在的 key。
3. **`SECKILL_ORDER_KEY` 在 Java 侧无引用**（`seckill:order:` 只在 Lua 里拼），是保留的"清单完整性"常量，定义处已注明由 `seckill.lua` 使用。
4. **PEL 里的消息不会在重启时自动重放**：`handlePendingList()` 只由主消费线程的 `catch` 触发。进程崩溃重启后未 ACK 的消息不丢、但会滞留在 PEL 中，要等下一次消费异常才被顺带处理。彻底解决需要在 `@PostConstruct` 里主动扫 pending 或用 `XAUTOCLAIM` 认领超时消息。
5. **`RedisIDWorker` 里的 `"ID_PREFIX"` 是字面量笔误**，不影响唯一性（只是计数 key 的形态），但读代码的人会困惑。
6. **`CacheConfig` 里注册了裸 `RedisTemplate`**，`ShopServiceImpl` 同时注入它与 `StringRedisTemplate`；`RedisConfig` 里的 `RedissonClient` Bean 与 `pom.xml` 的 Redisson 依赖**保留未删**（被注释掉的旧代码仍引用）。
7. **VoucherOrderServiceImpl 里的块注释是刻意保留的**：`handleVoucherOrder` 的 Redisson 锁版本、`private IVoucherOrderService proxy` 字段、`AopContext.currentProxy()` 调用、`handlePendingList` 的 20ms 版本、`createVoucherOrder` 的 error 级日志版本，都以 `/* ==== 旧版：... ==== */` 形式原地保留，用于新旧对照。
8. **可做未做**：博文评论模块、登出、秒杀结果查询接口（`GET /order/result/{requestId}`，把同步返回 orderId 改成"排队中 + 轮询"）、VIP 关单（超时未支付回补库存并对账）、Stream `MAXLEN` 与积压监控。

> 秒杀链路的**测试方法、用例清单、压测与容灾方案**见 [SECKILL_TEST_PLAN.md](SECKILL_TEST_PLAN.md)；**改成微服务架构的完整方案**见 [MICROSERVICE_MIGRATION.md](MICROSERVICE_MIGRATION.md)。

---

## 11. 面试可讲点与高频追问

### 11.1 三个"我有意识做过取舍"的亮点（主动抛，别等问）

1. **一人一单不是"加了把锁"，而是三层递进的防线**：Redis `SISMEMBER`（挡住 99% 的重复点击）→ 应用层 count 预检（挡住消息重投）→ DB 唯一索引（挡住多实例并发下前两层都漏掉的窗口）。而且我能说清**为什么把 `DuplicateKeyException` 放在事务方法外面 catch**——放里面会因为事务被标记 rollback-only 而在提交时抛 `UnexpectedRollbackException`，用户拿到 500。
2. **我砍掉了 Redisson 锁，理由是它引入了静默丢单**：旧代码 `tryLock()` 失败只打一行 error 就 return，消息既不 ACK 也不重试，订单永久消失；而 Lua 的 `SADD` 已经保证同一 `(user, voucher)` 不会产生两条消息。**"删掉一个分布式锁"比"加一个分布式锁"更能体现判断力**。
3. **我承认了"少卖不超卖"的一致性取舍**：Lua 预扣成功但异步落库最终失败时，Redis 会比数据库多扣。我选择接受它，因为超卖是资损、少卖只是少赚；并且我会说清怎么兜（对账任务 + 库存回补）。

### 11.2 秒杀链路（必问）

**Q1：怎么防止超卖？**
四道闸门，从快到慢：① Lua 脚本里 `GET` 库存判断 + `INCRBY -1` 是**单线程原子执行**，Redis 命令之间不会插入其他请求；② 库存不存在或 ≤0 直接返回"库存不足"，压根不进 DB；③ 建单事务里 DB 扣减带条件 `UPDATE ... SET stock = stock - 1 WHERE voucher_id = ? AND stock > 0`，影响行数为 0 就抛异常回滚；④ 数据库层 `stock` 列无符号/业务校验兜底。
**追问"为什么不只用 DB 条件更新"**：那是 V1 的做法，每单一次 DB 往返，DB 直接承接全部流量，QPS 上限就是 DB 的上限。

**Q2：一人一单怎么做的？多实例下还成立吗？**
见 11.1 第 1 点。补一句关键细节：**MySQL 默认 REPEATABLE READ 下 `count` 是快照读**，两个实例可能同时读到 0 条，所以应用层校验在并发下**必然存在窗口**，唯一索引才是最终正确性的保证——这句话能立刻区分"背过八股"和"真想过并发"。

**Q3：为什么用 Redis Stream 而不是 RabbitMQ / Kafka？**
- 项目定位是单体、不引中间件，Stream 是 Redis 自带的、有消费组（`XREADGROUP`）、有 ACK 和 PEL（Pending Entries List）语义，够用。
- **代价我也说清**：Stream 没有原生死信队列、没有延迟消息、没有投递次数上限——所以"超过 3 次就丢弃"得我自己用 `XPENDING` 读 `getTotalDeliveryCount()` 实现。如果换 RabbitMQ，这部分是 `x-dead-letter-exchange` + `x-message-ttl` 声明一下就有。
- 面试官接着会问"那你为什么不换"，答案：**当前量级下换 MQ 的收益（省 50 行代码）小于成本（多一个中间件要运维、要保证可用性）**，但如果这个项目要上生产，我会换成 MQ。

**Q4：消息丢了怎么办？重复了怎么办？**
- **丢**（消费者拿到消息但处理失败）：Redis Stream 不会自动重投，未 ACK 的消息留在 PEL 里，我在消费异常时主动 `handlePendingList()` 重放。应用重启后 PEL 依然存在，所以消息不会因为进程挂掉就消失——**但要诚实说明：重启本身不会触发重放，得等下一次消费异常才会被捞出来，中间这段时间消息是滞留状态**。
- **重复**（消息被投递多次，比如 ACK 前进程重启）：靠数据库唯一索引兜底，重复的那条抛 `DuplicateKeyException`，被外层捕获、降级成 info 日志，然后正常 ACK——**注意是 ACK 而不是让它继续重试**，否则重复消息会被无限重放。
- 补一句"毒消息"处理：投递次数 > 3 就 ACK 丢弃 + error 日志告警，避免一条坏消息把消费线程永久卡死。

**Q5：用户看到"抢购成功"但订单没落库，算 bug 吗？**
不算，但要说清边界：接口返回的 `orderId` 是 Lua 生成并 `XADD` 进队列的**受理凭证**，不是"订单已入库"的凭证。异步落库是设计目标（把 DB 从同步链路里摘出去）。**真正该做而我没做的是给前端一个查询接口**（`GET /order/result/{orderId}` 或轮询订单状态），让"受理"和"成功"在 UI 上可区分——这是我知道的下一步。

**Q6：为什么时间校验必须写在服务端？**
前端的隐藏/置灰只是**渲染时刻的快照**，不是**请求时刻的校验**：接口能被 ApiPost/curl 直接调用，券 id 又是自增可遍历的，而且"上货（预热）"和"开抢（beginTime）"本来就是两件事——预热一写就把库存放进 Redis，如果 Lua 不看时间，预热那一刻就能抢。判序上我把时间闸门放在库存之前，就是为了让"还没开始"这个状态优先于一切。

**Q7：`not stock` 为什么要写在比较之前？**
Lua 里对 `nil` 做算术比较会直接抛错，而这个错会被 Java 端的 `try/catch` 吞成 HTTP 500。写 `if (not stock) or (tonumber(stock) <= 0)` 才能让"券不存在/未预热"优雅地返回"库存不足"（或按需返回"券不存在"）。**这是我在测试"未预热就抢购"时踩出来的**。

**Q8：`Thread.sleep(20)` 改成 1000ms，为什么？**
因为 `ReadOffset.from("0")` 重放 PEL 时**每次都会立刻把消息读出来**，`block(1s)` 根本不生效，`while(true)` 转得飞快——失败分支的 sleep 是唯一节流阀。20ms 意味着每秒 50 次重试，我实测见过日志里"重试 1800 次仍失败"，重试次数这个指标完全失去意义。改成 1 秒后日志时间戳是 `08.968 → 09.996 → 11.003`，严格 1 秒一轮、共 3 轮，行为可预测。

**Q9：消费组为什么要代码里创建？**
`XREADGROUP` 要求消费组必须已存在，否则报 `NOGROUP`。课程原版靠手工在 redis-cli 里执行 `XGROUP CREATE`，结果是**换一台干净的 Redis 启动，用户会看到"抢购成功"但订单永远不落库**。我在 `@PostConstruct` 里自建并吞掉 `BUSYGROUP` 异常，保证部署即用。

**Q10：库存为什么预热的时候要用 `setIfAbsent` 而不是 `set`？**
预热可能被重复触发（重复提交建券、运维重跑脚本）。用 `set` 会把 Redis 里**已经扣减过的库存重置回满**，直接导致超卖。`setIfAbsent` 保证只有第一次写有效——这就是"预热幂等"。

### 11.3 缓存与 Redis 基础（必问）

**Q11：缓存穿透、击穿、雪崩分别怎么处理？**
穿透（查不存在的数据）：缓存空对象 `"null"` + 短 TTL 2 分钟（本项目做法），或者布隆过滤器。击穿（热点 key 过期瞬间）：互斥锁重建（`queryWithMutex`）或逻辑过期 + 异步重建（`queryWithLogicalExpire`），**我两种都实现了**，能说清互斥锁"保证一致但牺牲可用性（要等待）"、逻辑过期"保证可用性但返回短时间脏数据"的取舍。雪崩（大量 key 同时过期）：TTL 加随机抖动、多级缓存、限流降级。（本项目没做雪崩防护，如实说。）

**Q12：逻辑过期方案里，返回旧数据的同时异步重建，怎么保证只有一个线程去重建？**
抢 `lock:shop:{id}`，抢到的线程才丢给 `CACHE_REBUILD_EXECUTOR`（10 线程池），其余线程直接返回旧数据不等待——**这正是它和互斥锁方案的本质区别：互斥锁让请求等待，逻辑过期让请求先走**。

**Q13：Feed 流滚动分页为什么需要 `offset`？**
`feed:{userId}` 是 ZSet，score 是博文发布时间戳（毫秒）。如果同一毫秒有多条博文，它们的 score 完全相同，下一次请求用 `ZREVRANGEBYSCORE <max> 0 LIMIT 0 2` 会**把上一页末尾那条重复读出来**。所以返回 `ScrollResult{list, minTime, offset}`：`minTime` 是上一页最后一条的 score，`offset` 是"这个 score 已经读过几条"，下次从 `offset` 开始跳过。这是典型的**用 score 做游标 + 用 offset 处理同分**。

**Q14：共同关注怎么实现？**
`SINTER follow:{me} follow:{他}`，Redis Set 求交集在服务端完成，比两次查询再在 JVM 里求交集少一次网络往返和一次内存开销。

**Q15：分布式 ID 为什么不用自增主键 / UUID？**
自增主键在分库分表下会冲突、且会暴露业务量；UUID 无序，作为 InnoDB 聚簇索引会导致页分裂、写入性能差。本项目的方案是 `时间戳(秒) << 32 | Redis 当日自增`：**趋势递增（利于 B+ 树顺序写入）+ 全局唯一 + 单日 2³² 容量**，且用 Redis 承担自增，天然按天隔离。

**Q16：登录为什么用双层拦截器？**
把"能不能识别用户"和"是否必须登录"解耦：`RefreshTokenInterceptor` 拦所有路径（除了登录接口），能识别就放进 ThreadLocal 并**续期 token**；`LoginInterceptor` 只管"ThreadLocal 里没有用户就 401"。这样公开接口（如 `/blog/{id}`）也能拿到当前用户来填充 `isLike` 字段——**这是业务需求倒逼出来的设计，不是一个拦截器写不出来**。

### 11.4 数据库与并发（可能追问）

**Q17：加唯一索引会有什么副作用？**
订单取消/退款之后，这个用户**再也买不了同一张券**（数据库层是永久限制）。这是我明确知道并接受的代价，因为当前业务没有复购场景；要支持的话得把约束改成带状态维度（例如 `(user_id, voucher_id, status)` 或在退款时软删除订单行）。

**Q18：`@Transactional` 在什么情况下会失效？**
本项目里有一处真实案例：`seckillVoucher` 方法上原本挂着 `@Transactional`，但它**只执行一段 Lua、完全不碰数据库**，这个注解纯属浪费（还要额外开一个数据库连接）——已删除。其他常见失效场景：同类内部方法自调用、方法不是 public、异常被 catch 掉没抛出、抛的是受检异常但没配 `rollbackFor`。
**另一处相关设计**：异步消费线程里要调用带 `@Transactional` 的 `createVoucherOrder`，必须通过**注入的代理对象**（`@Autowired private IVoucherOrderService voucherOrderService`）调用，直接 `this.createVoucherOrder(...)` 会绕过代理导致事务失效。代码里早期还用 `AopContext.currentProxy()` 把代理存成成员变量，那个字段从未被读取，已注释保留。

**Q19：怎么保证接口幂等？**
三层：Redis 层（`seckill:order` 集合 + Lua 原子判定）、应用层（count 预检）、DB 层（唯一索引）。**核心思想是把幂等约束尽量往"原子操作"上放**，凡是"先查后写"的两步操作在并发下都有窗口。

**Q20：如果 Redis 挂了会怎样？**
秒杀链路**快速失败**：预热的库存 key 读不到，Lua 返回"库存不足"，用户抢不到但**不会超卖**。我明确没有做"降级到直连数据库"，因为那等于退回 V1 的超卖风险模型。其他模块：登录态丢失（用户被登出）、商铺缓存未命中会走 DB（有穿透/击穿防护），属于可接受降级。

**Q21：Stream 的消息被 ACK 之后还会留在 Stream 里吗？**
会。`XACK` 只从 PEL 里移除，消息本身仍在 Stream 中，所以理论上 Stream 会无限增长。当前量级下我没加 `MAXLEN`，因为 `XADD MAXLEN ~` 有裁剪掉未消费消息的风险，需要配合 `XTRIM MINID` 按已确认位点清理才安全——这是我知道的待办。

### 11.5 一句话总结模板（自我介绍时用）

> 我做过一个本地生活服务的单体项目，业务上覆盖商铺缓存、Feed 流、关注和优惠券秒杀。**重点是我把秒杀链路从"单机 `synchronized` + 直连数据库"重构成了"Redis Lua 原子预检 + Redis Stream 异步落库 + 数据库唯一索引兜底"**，并且配套写了消费组自建、PEL 死信上限和退避重试；同时我删掉了原来的 Redisson 分布式锁，因为它会带来静默丢单。整个过程我保留了新旧两版代码可以对照，也整理了一份完整的测试方案。
