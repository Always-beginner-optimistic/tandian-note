# 秒杀链路测试方案（hm-dianping）

> 文档定位：被测项目已实现并手工验证过一轮，本文档是**系统化的补测方案**。所有"预期结果"以代码现状为准，与代码里的中文提示**一字不差**。
>
> | 项目 | 值 |
> | --- | --- |
> | 被测工程 | `D:\ideacode\hm-dianping\hm-dianping`（Spring Boot 2.3.12 + Java 8；§3.7 的实测是在 JDK 21 上跑的） |
> | 服务端口 | `8088`（`application.yaml` → `server.port`） |
> | MySQL | `127.0.0.1:3306/hmdp`，账号 `root/123456`，驱动 `com.mysql.jdbc.Driver`，`serverTimezone=UTC` |
> | Redis | `127.0.0.1:6379`，Lettuce 连接池 `max-active=10 / max-idle=10 / min-idle=1` |
> | 日志级别 | `logging.level.com.hmdp: debug`（验证码、消费组、幂等日志都靠它观察） |
> | 手工测试工具 | **ApiPost**（不是 Postman） |
> | 自动化基线 | `D:\ideacode\hm-dianping\hm-dianping\src\test\java\com\hmdp\SeckillFixVerifyTests.java`（约 470 行） |
> | 命令格式约定 | Java 侧 `/` 开头的路径；Redis 命令一律给 `redis-cli` 原样可粘贴形式；`EXISTS` 是**唯一返回整数**的命令（`0/1`），`GET` 返回 `(nil)` |
> | 实测记录 | **§3.7 已有一轮单机实测结果**（2026-12-09，JMeter 5.6.3，三场景全过） |

## 0. 被测链路一句话全景

```
POST /voucher-order/seckill/{id}   （唯一购买入口，需 authorization 头）
  └─ VoucherOrderServiceImpl.seckillVoucher()
       ├─ RedisIDWorker.nextId("_SECKILL_VOUCHER_ORDER")   ← 先取号，再执行脚本
       ├─ EVALSHA seckill.lua  voucherId userId orderId now(毫秒)
       │    ├─ 1 时间窗口：begin/end 来自 HGET seckill:meta:{id}
       │    ├─ 2 库存闸门：(not stock) or tonumber(stock)<=0 → 1
       │    ├─ 3 一人一单：SISMEMBER seckill:order:{id} userId
       │    └─ 4 成功：INCRBY stock -1 → SADD order → EXPIREAT order → XADD stream.orders *
       ├─ parseSeckillCode(code)  0=成功 / 1=库存不足 / 2=不能重复下单 / 3=秒杀尚未开始 / 4=秒杀已结束 / null=秒杀券不存在
       └─ 成功 → Result.ok(orderId) 立即返回（不等落库）
后台 SECKILL_ORDER_EXECUTOR（单线程）VoucherOrderHandler
  └─ XREADGROUP g1 c1 COUNT 1 BLOCK 1000 STREAMS stream.orders >
       └─ createVoucherOrder() @Transactional：count 预检 → UPDATE ... WHERE stock>0 → INSERT
            └─ 成功 XACK；DuplicateKeyException 在事务外捕获 → INFO "重复下单，已忽略" → 正常 ACK
       └─ 异常 → handlePendingList()：XPENDING 取投递次数，>3 则 XACK 丢弃 + ERROR "已丢弃"
```

**Redis 中与秒杀相关的 key 清单（权威参照，来自 `RedisConstants` 与 `seckill.lua`）**

| key | 类型 | 谁写 | 期望内容 | TTL |
| --- | --- | --- | --- | --- |
| `seckill:stock:{voucherId}` | String | `VoucherServiceImpl.preheatSeckillVoucher` `setIfAbsent`（Lua `INCRBY -1` 后续扣减） | 剩余库存数字字符串，允许为 `0` | `endTime - now`（建券时刻），活动结束自动回收 |
| `seckill:meta:{voucherId}` | Hash | 同上 `putIfAbsent("begin")` + `put("end")` | `begin` / `end` 两个 field，值为**毫秒**时间戳字符串 | `endTime + 1 天` |
| `seckill:order:{voucherId}` | Set | **只有 Lua 写**（`SADD`） | 已下单的 `userId` 字符串集合 | 首次 `SADD` 成功时 `EXPIREAT floor(end/1000)` |
| `stream.orders` | Stream | Lua `XADD *` | field `userId` / `voucherId` / `id` | 无（常驻） |
| `stream.orders` 的消费组 `g1` / 消费者 `c1` | Stream meta | `@PostConstruct createGroupIfAbsent()` `XGROUP CREATE ... $` | `XINFO GROUPS stream.orders` 能看到 `g1` | 无 |
| `ID_PREFIX_SECKILL_VOUCHER_ORDER:{yyyy:MM:dd}` | String | `RedisIDWorker.nextId` `INCR` | 当日订单计数（从 1 开始） | 无 |
| `login:code:{phone}` | String | `UserServiceImpl.sendCode` | 6 位验证码 | 2 分钟 |
| `login:token:{token}` | Hash | `UserServiceImpl.login` | `id` / `nickName` / `icon` | 30 分钟，被请求刷新 |

**`{voucherId}` 占位符说明（重要）**：`tb_voucher.id` 是 `AUTO_INCREMENT`，券 id 是**运行期通过建券接口生成的自增 id**。历史约定里 **13 是正常券、14 是已过期券**，但**每次重新建库 / 重新灌种子数据后 id 都会变**。因此本文档所有 `{voucherId}` 都是占位符，**按实际 id 替换**。取实际 id 的方法：

```sql
-- 取一张"上架 + 有库存 + 未结束"的秒杀券 id（正常券）
SELECT v.id, v.shop_id, sv.stock, sv.begin_time, sv.end_time
FROM tb_voucher v JOIN tb_seckill_voucher sv ON v.id = sv.voucher_id
WHERE v.status = 1 AND sv.end_time > NOW() AND sv.stock > 0
ORDER BY sv.end_time DESC;

-- 取一张已经过期的秒杀券 id（endTime 已过去）
SELECT v.id, sv.end_time FROM tb_voucher v JOIN tb_seckill_voucher sv ON v.id = sv.voucher_id
WHERE sv.end_time < NOW() ORDER BY sv.end_time DESC;

-- 店铺 id（展示层用例用），秒杀券列表接口按 shop_id 查
SELECT DISTINCT shop_id FROM tb_voucher WHERE type = 1;
```

下文用 `{voucherId}` = 正常秒杀券 id、`{expiredVoucherId}` = 已过期秒杀券 id、`{shopId}` = 秒杀券所属店铺 id、`{token}` = 登录后拿到的 token、`{userId}` = 当前登录用户 id。

---

## 1. 测试环境准备

### 1.1 启动顺序

| 顺序 | 动作 | 验证命令 / 观察点 | 不通过的典型现象 |
| --- | --- | --- | --- |
| 1 | 启动 MySQL（3306） | `mysql -uroot -p123456 -e "SELECT 1"` | 应用启动报 `Communications link failure` |
| 2 | **确认库表已导入**（首次或重建库时） | `mysql -uroot -p123456 hmdp < src\main\resources\db\hmdp.sql` | 表不存在 → `Table 'hmdp.tb_voucher' doesn't exist` |
| 3 | 启动 Redis（6379） | `redis-cli ping` → `PONG` | 应用能起（Lettuce 懒连接），但**第一次秒杀/登录即 500**，日志 `Unable to connect to Redis` |
| 4 | 启动应用 | IDEA 跑 `HmDianPingApplication`，或 `mvn -q spring-boot:run` | 启动日志必须出现 `Tomcat started on port(s): 8088` |
| 5 | 检查消费组是否就绪 | 启动日志搜 `创建秒杀订单消费组` 或 `秒杀订单消费组已存在，跳过创建` | 两条都没有 → `@PostConstruct` 没跑，秒杀落库会全程 `NOGROUP` |
| 6 | 灌基础数据 | 建券接口 + 登录拿 token（见 1.4 / 1.5） | — |

> `redis-cli` 在 Windows 下若出现中文乱码，加 `--no-raw`；`stream.orders` 的 field 建议用 `XRANGE stream.orders - +` 全量看，而不是 `GET`。

### 1.2 依赖检查清单（逐条打勾）

```sql
-- [ ] 1. 库存在且编码正确
SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='hmdp';

-- [ ] 2. 秒杀链路必需的四张表都在
SELECT TABLE_NAME FROM information_schema.TABLES
WHERE TABLE_SCHEMA='hmdp'
  AND TABLE_NAME IN ('tb_voucher','tb_seckill_voucher','tb_voucher_order','tb_user');

-- [ ] 3. 唯一索引 uk_user_voucher 必须存在（一人一单第三重保障的物理基础）
SHOW INDEX FROM tb_voucher_order;
--     期望：Key_name 列里能看到 uk_user_voucher，且 Non_unique=0，Seq_in_index 有 1(user_id) 和 2(voucher_id) 两行
SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME
FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA='hmdp' AND TABLE_NAME='tb_voucher_order' AND INDEX_NAME='uk_user_voucher';
--     期望：2 行，NON_UNIQUE=0，SEQ_IN_INDEX=1→user_id、2→voucher_id

-- [ ] 3.1 如果唯一索引不存在，必须先补（否则 B9 用例无法成立，且并发下会真超卖）
--     ALTER TABLE tb_voucher_order ADD UNIQUE INDEX uk_user_voucher (user_id, voucher_id);
--     注意：加索引前要先清理历史重复数据，否则 ALTER 会失败（1062 Duplicate entry）

-- [ ] 4. 券表可写（AUTO_INCREMENT 正常）
SHOW TABLE STATUS FROM hmdp LIKE 'tb_voucher';   -- 期望 Auto_increment 存在且 > 0

-- [ ] 5. 当前是否已有脏数据（每次开测前应接近 0）
SELECT COUNT(*) AS order_cnt FROM tb_voucher_order;
SELECT COUNT(*) AS seckill_voucher_cnt FROM tb_seckill_voucher;

-- [ ] 6. 秒杀库存不允许为负（任何时候都应为真，压测后必查）
SELECT voucher_id, stock FROM tb_seckill_voucher WHERE stock < 0;   -- 期望：空结果
```

```bash
# [ ] 7. Redis 连通性
redis-cli -h 127.0.0.1 -p 6379 ping                 # 期望 PONG
redis-cli -h 127.0.0.1 -p 6379 info server | findstr redis_version
# [ ] 8. Redis 没开成只读副本 / 没把 stream 命令禁用
redis-cli -h 127.0.0.1 -p 6379 command info xadd    # 期望：返回 arity/flags，不是 (nil)
# [ ] 9. 关键 key 的初始存在性（按实际券 id）
redis-cli EXISTS seckill:stock:13                   # 期望 1（已预热）或 0（未预热/已过期）
redis-cli TTL   seckill:stock:13                    # 期望 >0
redis-cli TYPE  seckill:meta:13                     # 期望 hash
redis-cli TYPE  seckill:order:13                    # 期望 set（没人抢过则为 none）
redis-cli TYPE  stream.orders                       # 期望 stream
redis-cli XINFO GROUPS stream.orders                # 期望 name=g1，consumers>=1，pending 数字合理
# [ ] 10. Redis 内存与持久化（压测前记录基线）
redis-cli INFO memory | findstr used_memory_human
redis-cli INFO stats  | findstr instantaneous_ops_per_sec
```

> **[必须人工确认]** 第 3 项 `uk_user_voucher` 是 B9「数据库唯一索引兜底」用例的前置条件，也是"不超卖"的硬保障。索引缺失时本方案中所有"一人一单"的结论都不成立，必须先补索引再测。

### 1.3 建库 / 重建库注意事项

```bash
# 重建库（会清掉所有券与订单；券 id 会重新分配，本文档所有 {voucherId} 都要重新取）
mysql -uroot -p123456 -e "DROP DATABASE IF EXISTS hmdp; CREATE DATABASE hmdp DEFAULT CHARACTER SET utf8mb4;"
mysql -uroot -p123456 hmdp < D:\ideacode\hm-dianping\hm-dianping\src\main\resources\db\hmdp.sql

# ⚠️ 重建库后 Redis 里可能还残留旧券的 key，必须一并清掉，否则新券 id 与旧 key 撞车
redis-cli --scan --pattern "seckill:*" | ForEach-Object { redis-cli DEL $_ }   # PowerShell
# 或交互式：redis-cli
#   > EVAL "for _,k in ipairs(redis.call('KEYS','seckill:*')) do redis.call('DEL',k) end return 1" 0
```

> **[必须人工确认]** 重建库后 **必须重启应用**：`createGroupIfAbsent()` 只在 `@PostConstruct` 跑一次；如果 `stream.orders` 被清空而应用没重启，`XREADGROUP` 会一直抛 `NOGROUP`（B24/B25 用例专门覆盖这一点）。

### 1.4 登录拿 token（password 为空串，只能用验证码登录）

种子用户的 `password` 字段是**空字符串**，因此**不能用密码登录，必须走验证码**。验证码是随机的 6 位数字，只在两个地方能看到：应用日志（`logging.level.com.hmdp: debug`）和 Redis。

**步骤 1：发验证码（无需登录、无需 token）**

```
POST http://127.0.0.1:8088/user/code?phone=13612345678
```
- ApiPost 里选 `POST`，URL 上直接带 query 参数 `phone`（对应 `@RequestParam("phone")`，**不是** JSON body）。
- 期望响应：`{"success":true}`。
- 手机号必须是合法 11 位（`RegexUtils.isPhoneInvalid`），否则返回 `{"success":false,"errorMsg":"手机号格式错误"}`。

**步骤 2A：从日志抄验证码**

应用控制台搜 `发送验证码成功，验证码：`，拿到 6 位数字，2 分钟内有效。

**步骤 2B（推荐，稳定）：直接从 Redis 读**

```bash
redis-cli GET login:code:13612345678      # 期望：6 位数字字符串
redis-cli TTL login:code:13612345678      # 期望：<= 120 秒
```

**步骤 3：登录换 token**

```
POST http://127.0.0.1:8088/user/login
Content-Type: application/json

{"phone":"13612345678","code":"<步骤2拿到的验证码>"}
```
- 响应：`{"success":true,"data":"<32位无横线UUID>"}`，`data` 就是 token。
- 错误响应：验证码不符 → `{"success":false,"errorMsg":"验证码错误"}`；格式不对 → `验证码格式错误`。

**步骤 4：在 ApiPost 里把 token 塞进后续请求头**

推荐用**环境变量 + 前置脚本**，一次配置全线复用：

1. 新建环境 `hmdp-local`，加变量 `baseUrl = http://127.0.0.1:8088`、`token = `（留空）。
2. 打开 `POST {{baseUrl}}/user/login` 这个请求，在 **「后置脚本 / 断言脚本」** 里加一行（ApiPost 用 `apt` 对象）：

```javascript
// 登录请求的后置脚本：把 token 写进环境变量
var res = apt.response.json;
if (res && res.success) {
    apt.variables.set("token", res.data);   // 之后所有请求用 {{token}} 引用
    console.log("token = " + res.data);
}
```

3. 其余请求在 **Headers** 里加：

| Header | Value | 说明 |
| --- | --- | --- |
| `authorization` | `{{token}}` | **小写头名**，与 `RefreshTokenInterceptor` 里 `request.getHeader("authorization")` 对应 |
| `Content-Type` | `application/json` | 只有带 JSON body 的请求需要 |

4. 或者最土但最稳的办法：把 token 直接粘到 Headers 的 `authorization` 里（token 30 分钟有效，被请求会续期，一般够一轮测试）。

**步骤 5：验证 token 可用**

```
GET http://127.0.0.1:8088/user/me      Header: authorization: <token>
```
- 期望：`{"success":true,"data":{"id":<userId>,"nickName":"user_xxx","icon":""}}`。
- 无 token / token 过期：HTTP **401**，空响应体（`LoginInterceptor` 里 `response.setStatus(401); return false;`，**不是** 500，也**不是** `Result.fail`）。这一点非常重要：401 说明"没带 token"，`{"success":false,"errorMsg":"库存不足"}` 才说明"带了 token 但业务被拒"。

### 1.5 如何造数据

#### 1.5.1 建秒杀券（接口，会自动预热 Redis）

```
POST http://127.0.0.1:8088/voucher/seckill
Header: authorization: <token>       （/voucher/** 不在放行名单里，必须登录）
Content-Type: application/json
```

**正常券（开始时间在过去、结束时间在未来 → 应预热）**

```json
{
  "shopId": 1,
  "title": "秒杀测试券-正常",
  "subTitle": "测试专用",
  "rules": "测试数据，测试后清理",
  "payValue": 100,
  "actualValue": 200,
  "type": 1,
  "status": 1,
  "stock": 100,
  "beginTime": "2026-01-01T00:00:00",
  "endTime": "2026-12-31T23:59:59"
}
```

- `type` 必须为 `1`（秒杀券）；`stock`、`beginTime`、`endTime` 是 `Voucher` 上的 `@TableField(exist = false)` 字段，**只在建券时用一次**，写进 `tb_seckill_voucher`，不落在 `tb_voucher`。
- 时间格式：`yyyy-MM-ddTHH:mm:ss`（Jackson 默认 `LocalDateTime` 反序列化）。**只写 `yyyy-MM-dd` 会反序列化失败**。
- 响应：`{"success":true,"data":<新券id>}` —— **这个 `data` 就是 `{voucherId}`**。

**已过期券（endTime 在过去 → ttl<=0，预期"不预热"）**

```json
{
  "shopId": 1,
  "title": "秒杀测试券-已结束",
  "subTitle": "测试专用",
  "rules": "测试数据，测试后清理",
  "payValue": 100,
  "actualValue": 200,
  "type": 1,
  "status": 1,
  "stock": 10,
  "beginTime": "2025-01-01T00:00:00",
  "endTime": "2025-01-02T00:00:00"
}
```
- 期望：接口**正常返回 `success:true` 和新 id**（不报错），但**Redis 里不写任何 key**，日志打 `秒杀券{}已经结束，不再预热`。

**未开始券（beginTime 在未来 → 有预热但时间闸门拒绝）**

```json
{
  "shopId": 1, "title": "秒杀测试券-未开始", "subTitle": "测试专用", "rules": "测试数据",
  "payValue": 100, "actualValue": 200, "type": 1, "status": 1, "stock": 10,
  "beginTime": "2030-01-01T00:00:00", "endTime": "2030-12-31T23:59:59"
}
```

**构造相对时间的小工具**（避免手算绝对日期）

```powershell
# 未来 1 小时 / 过去 1 小时（毫秒时间戳，给 HSET seckill:meta 用）
[int64]((Get-Date).ToUniversalTime().AddHours(1).Subtract([datetime]'1970-01-01')).TotalMilliseconds
[int64]((Get-Date).ToUniversalTime().AddHours(-1).Subtract([datetime]'1970-01-01')).TotalMilliseconds
# 未来 1 小时 / 过去 1 小时的 yyyy-MM-ddTHH:mm:ss（给建券 body 用）
(Get-Date).AddHours(1).ToString('yyyy-MM-ddTHH:mm:ss')
(Get-Date).AddHours(-1).ToString('yyyy-MM-ddTHH:mm:ss')
```

#### 1.5.2 直接建券（SQL 兜底，用于造"未预热"场景）

SQL 方式**不会触发预热**（预热逻辑只在 `addSeckillVoucher` 里），正好用来验证"没预热就抢 = 库存不足"：

```sql
-- 造一张"DB 有库存但 Redis 没预热"的券（B3 用例专用）
INSERT INTO tb_voucher (shop_id, title, sub_title, rules, pay_value, actual_value, type, status)
VALUES (1, '秒杀测试券-未预热', '测试专用', '测试数据', 100, 200, 1, 1);
SET @vid = LAST_INSERT_ID();
INSERT INTO tb_seckill_voucher (voucher_id, stock, begin_time, end_time)
VALUES (@vid, 50, NOW(), DATE_ADD(NOW(), INTERVAL 1 DAY));
SELECT @vid AS voucherId;   -- 记下这个 id，Redis 里应当完全没有它的 key
```

#### 1.5.3 多用户（并发/一人一单用例需要）

```sql
-- 造 20 个测试用户，手机号连续，便于批量发验证码登录
INSERT INTO tb_user (phone, password, nick_name, icon, create_time, update_time)
SELECT CONCAT('139000000', LPAD(n, 2, '0')), '', CONCAT('user_test_', n), '',
       NOW(), NOW()
FROM (SELECT 1 n UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5
      UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9 UNION SELECT 10
      UNION SELECT 11 UNION SELECT 12 UNION SELECT 13 UNION SELECT 14 UNION SELECT 15
      UNION SELECT 16 UNION SELECT 17 UNION SELECT 18 UNION SELECT 19 UNION SELECT 20) t
ON DUPLICATE KEY UPDATE update_time = NOW();   -- tb_user.phone 有唯一索引 uniqe_key_phone

SELECT id, phone FROM tb_user WHERE phone LIKE '139000000%' ORDER BY phone;
```
- 每个用户都要走 1.4 的验证码登录拿各自 token（`login:token:{token}` 30 分钟有效，足以完成一轮并发测试）。

### 1.6 Redis 中应该看到的 key 与期望值

以"券 `{voucherId}`、库存 100、`beginTime = 2026-01-01 00:00:00`、`endTime = 2026-12-31 23:59:59`、刚建完券"为例。

| key | 检查命令 | 期望输出 | 备注 |
| --- | --- | --- | --- |
| stock | `redis-cli GET seckill:stock:{voucherId}` | `"100"` | 字符串，**不是** hash |
| stock TTL | `redis-cli TTL seckill:stock:{voucherId}` | 略小于 `(endTime - now)` 秒 | 应 ≈ 到 `2026-12-31 23:59:59` 的剩余秒数 |
| stock 存在性 | `redis-cli EXISTS seckill:stock:{voucherId}` | `1` | 过期券必须为 `0` |
| meta 类型 | `redis-cli TYPE seckill:meta:{voucherId}` | `hash` | — |
| meta 内容 | `redis-cli HGETALL seckill:meta:{voucherId}` | `begin` → `(endTime=2026-01-01 的毫秒戳)`；`end` → `(2026-12-31 23:59:59 的毫秒戳)` | 值是**毫秒**，13 位数字 |
| meta TTL | `redis-cli TTL seckill:meta:{voucherId}` | 比 stock 的 TTL **多 86400 秒左右** | = `endTime + 1 天` |
| order 集合 | `redis-cli TYPE seckill:order:{voucherId}` | 抢之前 `none`；抢成功后 `set` | **只有 Lua 会创建它**，建券不创建 |
| order 成员 | `redis-cli SMEMBERS seckill:order:{voucherId}` | 已成功下单的 `userId` 列表 | 数量应等于 DB 里该券的订单数 |
| order TTL | `redis-cli TTL seckill:order:{voucherId}` | 首次 `SADD` 后 ≈ 到 `endTime` 的剩余秒数 | 由 `EXPIREAT floor(end/1000)` 设置 |
| stream | `redis-cli XLEN stream.orders` | 稳态应回落到 `0`（消费完就 ACK，条目仍在但 pending=0） | 见下条 |
| stream 内容 | `redis-cli XRANGE stream.orders - +` | 每条含 `userId` / `voucherId` / `id` 三个 field | `id` 与接口返回的 `orderId` 一致 |
| 消费组 | `redis-cli XINFO GROUPS stream.orders` | 一行 `name=g1`，`consumers>=1`，`pending=0`（稳态） | `pending>0` 说明有消息没 ACK |
| PEL | `redis-cli XPENDING stream.orders g1 c1` | `0` 或空（第一行是总数） | 稳态必须是 `0` |
| 订单计数 | `redis-cli GET ID_PREFIX_SECKILL_VOUCHER_ORDER:{yyyy:MM:dd}` | 当日下单次数（每成功一单 +1） | 日期格式带冒号，如 `2026:02:14` |

**TTL 期望值区间算法（用例 B18 用）**：设 `endTime` 的毫秒时间戳为 `E`，当前毫秒为 `N`，则

- `TTL seckill:stock:{id}` ∈ `[ (E - N)/1000 - 5 , (E - N)/1000 + 1 ]`
- `TTL seckill:order:{id}` ∈ 同上区间（两者都对齐 `endTime`）
- `TTL seckill:meta:{id}` ∈ `[ TTL(stock) + 86400 - 5 , TTL(stock) + 86400 + 1 ]`

用一条命令把三者一次性打出来对照：

```bash
redis-cli --no-raw EVAL "local v=ARGV[1] local s=redis.call('TTL','seckill:stock:'..v) local o=redis.call('TTL','seckill:order:'..v) local m=redis.call('TTL','seckill:meta:'..v) return {s,o,m,m-s}" 0 {voucherId}
# 期望第 4 个数 ≈ 86400
```

### 1.7 测试后如何清理与还原

**原则**：每轮测试结束，Redis 库存与 DB 库存必须**对齐到同一个语义**——DB 的 `stock` 是"未被 Redis 预扣过的账面库存"，Redis 的 `stock` 是"实时可抢库存"。两者不一致时，以**已成功订单数**为基准做还原。

```sql
-- 步骤 1：看清现状（把这几条的输出记下来，作为还原依据）
SELECT voucher_id, COUNT(*) AS sold FROM tb_voucher_order GROUP BY voucher_id;
SELECT voucher_id, stock FROM tb_seckill_voucher WHERE voucher_id = {voucherId};

-- 步骤 2：删掉测试订单（把 userId 换成测试用户）
DELETE FROM tb_voucher_order WHERE user_id IN (SELECT id FROM tb_user WHERE phone LIKE '139000000%');
-- 或按订单 id 精确删：DELETE FROM tb_voucher_order WHERE id = <orderId>;

-- 步骤 3：把 DB 库存恢复到"扣减前"的值，或直接对齐成想要的值
--   3a. 精确恢复：DB 库存 = Redis 库存 + 该券订单数
UPDATE tb_seckill_voucher sv
SET sv.stock = (SELECT CAST(COALESCE((SELECT 1),0) AS UNSIGNED))   -- 占位，实际用下面两条
WHERE sv.voucher_id = {voucherId};
```

**最直接可靠的做法（推荐）**：先定一个目标值 `TARGET`，然后**两边都写成 `TARGET`，并清空该券的已购集合与测试订单**：

```sql
-- 还原 DB：库存写回 TARGET，删掉该券的全部测试订单
DELETE FROM tb_voucher_order WHERE voucher_id = {voucherId};
UPDATE tb_seckill_voucher SET stock = 100 WHERE voucher_id = {voucherId};   -- 100 = TARGET
SELECT voucher_id, stock FROM tb_seckill_voucher WHERE voucher_id = {voucherId};
```

```bash
# 还原 Redis：库存写回 TARGET，清掉已购集合（必须清，否则"一人一单"会拦住复用同一用户）
redis-cli SET seckill:stock:{voucherId} 100 KEEPTTL
#   ↑ KEEPTTL 保留预热时设置的 TTL；若 redis 版本 < 6.0 不支持 KEEPTTL，改用手工补 TTL：
#   redis-cli SET seckill:stock:{voucherId} 100
#   redis-cli EXPIREAT seckill:stock:{voucherId} <endTime的秒级时间戳>   # 例：1798675199

redis-cli DEL seckill:order:{voucherId}          # 允许同一用户重新测试
redis-cli GET seckill:stock:{voucherId}          # 期望 "100"
redis-cli EXISTS seckill:order:{voucherId}       # 期望 0
```

**清掉测试用完的券（连 Redis 一起）**

```sql
DELETE FROM tb_seckill_voucher WHERE voucher_id = {voucherId};
DELETE FROM tb_voucher        WHERE id = {voucherId};
-- 批量清理测试券（标题带"测试"的）
DELETE sv FROM tb_seckill_voucher sv JOIN tb_voucher v ON v.id = sv.voucher_id WHERE v.title LIKE '%测试%';
DELETE FROM tb_voucher WHERE title LIKE '%测试%';
```

```bash
redis-cli DEL seckill:stock:{expiredVoucherId} seckill:meta:{expiredVoucherId} seckill:order:{expiredVoucherId}
# 全量清理秒杀相关 key（谨慎：会把所有券的已购集合一起清掉，只适合测试库）
redis-cli --scan --pattern "seckill:*" | ForEach-Object { redis-cli DEL $_ }
redis-cli --scan --pattern "ID_PREFIX_SECKILL_VOUCHER_ORDER:*" | ForEach-Object { redis-cli DEL $_ }
```

**清理 stream（只在需要重置队列时做）**

```bash
redis-cli XINFO GROUPS stream.orders          # 先看 pending 数
# 只删 group（保留消息，重启应用会自动重建 group；$ 起点意味着旧消息不会被消费）
redis-cli XGROUP DESTROY stream.orders g1
# 彻底重置（⚠️ 会丢消息；删完后必须重启应用，否则 NOGROUP）
redis-cli DEL stream.orders
```

> **[必须人工确认]** 还原动作的正确性无法由接口断言验证——必须在还原后**再手工执行一遍 1.6 的 key 检查表**，确认 `GET seckill:stock:` 与 `SELECT stock` 的目标值一致、`seckill:order:` 已删除。否则下一轮用例会带着脏状态跑，出现"莫名库存不足 / 莫名不能重复下单"。

### 1.8 已有自动化测试基线（引用，可直接跑）

| 项 | 内容 |
| --- | --- |
| 文件 | `D:\ideacode\hm-dianping\hm-dianping\src\test\java\com\hmdp\SeckillFixVerifyTests.java`（约 470 行，`@SpringBootTest`） |
| 运行命令 | `mvn -q test -Dtest=SeckillFixVerifyTests`（或 IDEA 里右键 Run） |
| 硬前提 | **MySQL 与 Redis 都必须活着**，且库里要有一张已预热、有库存、未结束的秒杀券；`tb_voucher_order` 里要有一条已有订单（用例 2 依赖） |
| 断言语义 | 用 logback `ListAppender` 挂到 `com.hmdp.service.impl.VoucherOrderServiceImpl` 抓日志做级别/文案断言；用 `DataSource` 直连 JDBC 校验落库与库存；用 `opsForStream()` 灌毒消息并读 `PendingMessage.getTotalDeliveryCount()`；每个用例 `finally` 里还原数据 |
| 用例 1 | 毒消息超过重试上限被丢弃后，**新消息仍能正常落库**（对应本文档 B22/B23） |
| 用例 2 | count 预检命中时打 **INFO**（`用户{}对券{}已有订单，跳过重复建单`），不再打旧版 ERROR `当前用户不是第一单`（对应 B10） |
| 用例 3 | 展示层库存来自 Redis：DB 99 / Redis 写 136 → 接口返回 136；删 key → 返回 0（对应 B33/B34） |
| **不能覆盖的部分** | 真·并发（同一用户 20 并发、5000 并发抢 100 库存）、超卖判定、TTL 区间、Redis/MySQL 宕机、应用重启后的 PEL 重放 —— 这些**只能靠第 3 章压测与第 4 章容灾用例人工/工具执行** |

---

## 2. 功能测试用例表

### 2.0 接口返回文案对照表（预期结果的唯一权威）

返回体是 `Result` 结构：`{success, errorMsg, data, total}`（`com.hmdp.dto.Result`）。`errorMsg` 为 `null` 时因 `spring.jackson.default-property-inclusion: non_null` **不会出现在 JSON 里**。

| Lua 返回码 | `parseSeckillCode` 分支 | HTTP 响应体（精确） | 额外副作用 |
| --- | --- | --- | --- |
| `0` | 继续下单流程 | `{"success":true,"data":<orderId>}` | Redis 库存 -1、`SADD` 已购集合、`XADD` 消息；**立即返回，不等落库** |
| `1` | `default` 分支 | `{"success":false,"errorMsg":"库存不足"}` | 无 |
| `2` | `case 2` | `{"success":false,"errorMsg":"不能重复下单"}` | 无 |
| `3` | `case 3` | `{"success":false,"errorMsg":"秒杀尚未开始"}` | 无 |
| `4` | `case 4` | `{"success":false,"errorMsg":"秒杀已结束"}` | 无 |
| `null` / 其他 | `code == null` → `Result.fail("秒杀券不存在")` | `{"success":false,"errorMsg":"秒杀券不存在"}` | 无 |

**其他固定文案（同样一字不差，测试时按字面匹配）**

| 场景 | 精确文案 | 出处 |
| --- | --- | --- |
| 券没有预热（`seckill:stock` key 不存在） | `库存不足`（**不是** 500，**不是** `秒杀券不存在`） | `seckill.lua:38` 的 `(not stock)` 与 `tonumber(stock) <= 0` 合并成返回码 1 |
| 库存为 0 时同一用户再抢 | `库存不足`（**不是** `不能重复下单`） | 判序：库存闸门在 `SISMEMBER` 之前 |
| 未带 token | HTTP **401**，无 body | `LoginInterceptor.preHandle` |
| Redis 不可用导致 Lua 执行失败 | HTTP **500**，日志 `Lua脚本执行失败` + 堆栈 | `seckillVoucher` 的 `catch (Exception e)` 里 `throw new RuntimeException(e)` |
| DB 扣减失败（stock 已被扣到 0） | 接口仍返回成功（`success:true` + orderId），落库失败在后台线程 | `createVoucherOrder` 抛 `秒杀券扣减失败` → 消费线程打 `处理订单异常` |
| 消费线程撞唯一索引 | 接口无感知；日志 **INFO** `用户{}对券{}重复下单，已忽略` | `handleVoucherOrder` 的 `catch (DuplicateKeyException e)` |
| 幂等预检命中 | 接口无感知；日志 **INFO** `用户{}对券{}已有订单，跳过重复建单` | `createVoucherOrder` 的 `count >= 1` 分支 |
| 毒消息超限 | 日志 **ERROR** `订单消息重试{}次仍失败，已丢弃: {}` | `handlePendingList` |

### 2.1 用例总览（47 条功能用例：A 组 6 + B 组 10 + C 组 3 + D 组 5 + E 组 5 + F 组 4 + G 组 3 + H 组 3 + I 组 3 + J 组 3 + K 组 2）

| 编号 | 用例名称 | 优先级 | 可自动化 | 章节 |
| --- | --- | --- | --- | --- |
| B1 | 正常建券自动预热（stock/meta 双写） | P0 | 可（部分） | 2.2 |
| B2 | 库存为 0 的券建券仍预热，抢购返回库存不足 | P0 | 可 | 2.2 |
| B3 | 未预热券抢购返回"库存不足"而不是 500/券不存在 | **P0** | 可 | 2.2 |
| B4 | stock 为负的券跳过预热（并说明 DB 约束） | P1 | 需人工 | 2.2 |
| B5 | endTime 在过去（ttl<=0）→ 不预热且接口不报错 | P0 | 可 | 2.2 |
| B6 | endTime 为空 → 跳过预热、不写 TTL | P1 | 需人工 | 2.2 |
| B7 | beginTime 为空 → 只 warn，不写时间闸门（时间闸门失效，有库存即放行） | **P0** | 可 | 2.2 |
| B8 | 重复预热幂等：`setIfAbsent` 不覆盖已扣减库存 | **P0** | 可 | 2.2 |
| B9 | meta 过期时间 = endTime + 1 天；`putIfAbsent` 不覆盖 begin | P1 | 可 | 2.2 |
| B10 | 预热四项校验前置：非法入参不留"半截预热"数据 | P1 | 需人工 | 2.2 |
| A1 | Lua 返回 0：成功下单 | P0 | 可 | 2.3 |
| A2 | Lua 返回 1：库存不足 | P0 | 可 | 2.3 |
| A3 | Lua 返回 2：不能重复下单 | P0 | 可 | 2.3 |
| A4 | Lua 返回 3：秒杀尚未开始 | P0 | 可 | 2.3 |
| A5 | Lua 返回 4：秒杀已结束 | P0 | 可 | 2.3 |
| A6 | 券不存在（`GET seckill:stock` 不存在）时的响应映射 | P1 | 可 | 2.3 |
| C1 | 判序：库存为 0 时同一用户再抢 → "库存不足"（不是"不能重复下单"） | **P0** | 可 | 2.4 |
| C2 | 判序：时间未到 + 有库存 → "秒杀尚未开始" | **P0** | 可 | 2.4 |
| C3 | 判序：时间已过 + 有库存 + 新用户 → "秒杀已结束"（不是"库存不足"） | P0 | 可 | 2.4 |
| D1 | 一人一单第一重：`SISMEMBER` 命中 | P0 | 可 | 2.5 |
| D2 | 一人一单第二重：绕过 Redis 集合后由 count 预检拦下（INFO 日志） | **P0** | 可 | 2.5 |
| D3 | 一人一单第三重：绕过 Redis + count 后由唯一索引拦下（INFO"重复下单，已忽略" + 正常 ACK） | **P0** | 可 | 2.5 |
| D4 | `UK` 冲突时不重试、不卡线程，`XPENDING` 回到 0 | **P0** | 可 | 2.5 |
| D5 | 取消/退款后的订单仍占唯一索引 → 不能再买同一券（已知取舍） | P1 | 可 | 2.5 |
| E1 | begin 边界之前（手动 HSET begin 为未来毫秒戳）→ 尚未开始 | P0 | 可 | 2.6 |
| E2 | begin 边界之后（HSET begin 为过去毫秒戳）→ 放行 | P0 | 可 | 2.6 |
| E3 | end 边界之前（HSET end 为未来毫秒戳）→ 放行 | P0 | 可 | 2.6 |
| E4 | end 边界之后（HSET end 为过去毫秒戳）→ 已结束 | P0 | 可 | 2.6 |
| E5 | meta 被整体删除但 stock 仍在 → 时间闸门失效、仍可下单（一致性缺口） | **P0** | 可 | 2.6 |
| F1 | 异步落库：接口返回 orderId 后 ≤3s 内 `tb_voucher_order` 可查到 | P0 | 可 | 2.7 |
| F2 | `XPENDING stream.orders g1 c1` 回到 0、`XACK` 生效 | P0 | 可 | 2.7 |
| F3 | 消息 field 完整性：stream 里 userId/voucherId/id 与订单行一致 | P1 | 可 | 2.7 |
| F4 | 订单号与 stream 里 id 一致、`ID_PREFIX_...` 计数递增 | P1 | 可 | 2.7 |
| G1 | 重启应用（group 已存在）→ 无 NOGROUP，日志"消费组已存在，跳过创建" | P0 | 需人工 | 2.8 |
| G2 | 清空 Redis 后首次启动 → 自建消费组成功 | P0 | 需人工 | 2.8 |
| G3 | 重启后 PEL 里的消息被重放并落库（不丢消息） | **P0** | 需人工 | 2.8 |
| H1 | 毒消息（只有 id/voucherId，无 userId）3 次重试约 1 秒一轮，第 4 次丢弃并 ACK | **P0** | 可（基线用例 1） | 2.9 |
| H2 | 毒消息不阻塞消费线程：丢弃后新消息仍能落库 | **P0** | 可（基线用例 1） | 2.9 |
| H3 | 毒消息丢弃耗时区间（约 3 秒，而不是 25 秒以上） | P1 | 可 | 2.9 |
| I1 | 展示层：DB 与 Redis 库存不一致时接口返回 Redis 值 | P0 | 可（基线用例 3） | 2.10 |
| I2 | 展示层：删除 stock key 后接口返回 0 | P0 | 可（基线用例 3） | 2.10 |
| I3 | 展示层：普通券（type=0）不受覆写逻辑影响 | P0 | 可 | 2.10 |
| J1 | 同一用户并发 20 次 → 只有 1 条订单 | **P0** | **不可（需压测）** | 2.11 |
| J2 | 不同用户并发抢最后 1 件 → 恰好 1 人成功，DB stock 不为负、Redis stock=0 | **P0** | **不可（需压测）** | 2.11 |
| J3 | 未带 token 抢购 → HTTP 401（不是 500） | P0 | 可 | 2.11 |
| K1 | `TTL seckill:stock / order / meta` 落在期望区间 | P1 | 可 | 2.12 |
| K2 | stock TTL 到期后 key 自动回收，抢购返回"库存不足" | P1 | 需人工 | 2.12 |

### 2.2 建券与预热用例（B 组）

#### B1 正常建券自动预热 —— P0

- **前置**：MySQL/Redis 正常，应用已启动，已拿到 `{token}`。
- **步骤**：
  1. ApiPost `POST {{baseUrl}}/voucher/seckill`，Header `authorization: {{token}}`，Body 用 1.5.1 的"正常券"JSON（`stock=100`，`beginTime` 过去、`endTime` 未来）。记下响应 `data` = `{voucherId}`。
  2. `redis-cli GET seckill:stock:{voucherId}`；`redis-cli TTL seckill:stock:{voucherId}`。
  3. `redis-cli HGETALL seckill:meta:{voucherId}`；`redis-cli TTL seckill:meta:{voucherId}`。
  4. `redis-cli TYPE seckill:order:{voucherId}`。
  5. 查 DB：`SELECT * FROM tb_seckill_voucher WHERE voucher_id = {voucherId};`
- **预期结果**：
  - 接口：`{"success":true,"data":{voucherId}}`。
  - Redis：`stock` = `"100"`（String），`TTL` > 0 且 ≈ `(endTime - now)` 秒；`meta` 是 hash，`begin`/`end` 为 13 位毫秒戳；`TTL(meta)` ≈ `TTL(stock) + 86400`。
  - Redis：`seckill:order:{voucherId}` **不存在**（`TYPE` 返回 `none`）—— 该集合只由 Lua 创建。
  - DB：`tb_voucher` 有新行（`type=1`），`tb_seckill_voucher` 有对应行，`stock=100`，`begin_time`/`end_time` 与入参一致。
- **覆盖代码点**：`VoucherServiceImpl.addSeckillVoucher` / `preheatSeckillVoucher`（`setIfAbsent` 分支）；`RedisConstants.SECKILL_STOCK_KEY` / `SECKILL_META_KEY`。

#### B2 库存为 0 的券仍要预热 —— P0

- **前置**：同 B1。
- **步骤**：
  1. 建券 body 里把 `"stock": 0`（`beginTime` 过去、`endTime` 未来）。
  2. `redis-cli GET seckill:stock:{voucherId}`。
  3. 用 `{token}` 调 `POST /voucher-order/seckill/{voucherId}`。
- **预期结果**：
  - Redis：`GET` 返回 `"0"`，**key 存在**（`EXISTS` = 1）。
  - 抢购响应：`{"success":false,"errorMsg":"库存不足"}`。
  - 说明：**特意写 0 而不是不写**，让 Lua 走到返回码 1（"库存不足"）而不是把这张券当成"不存在的活动"。
- **覆盖代码点**：`preheatSeckillVoucher` 的 `stock == null || stock < 0` 校验（`0` 应放行）；`seckill.lua` 的 `tonumber(stock) <= 0`。

#### B3 未预热券抢购返回"库存不足"而不是 500 —— P0（回归点）

- **前置**：用 1.5.2 的 SQL 造一张 `tb_seckill_voucher` 有库存但**从未预热**的券。
- **步骤**：
  1. `redis-cli EXISTS seckill:stock:{voucherId}`。
  2. `POST /voucher-order/seckill/{voucherId}`（带 token）。
- **预期结果**：
  - `EXISTS` = **0**，`TYPE` = `none`。
  - 响应：`{"success":false,"errorMsg":"库存不足"}`，HTTP **200**（不是 500）。
  - 这是"`not stock` 判断前置"的回归点：如果将来有人把 `tonumber(stock)` 提到 `not stock` 判断之前，`tonumber(nil)` 会抛 Lua 错误 → 500。
- **覆盖代码点**：`seckill.lua:38` `if (not stock) or (tonumber(stock) <= 0) then return 1`；`VoucherOrderServiceImpl.parseSeckillCode` 的 `default` 分支。

#### B4 stock 为负的券跳过预热 —— P1（需人工确认）

- **前置**：直连 MySQL 客户端。
- **步骤**：
  1. 尝试 `INSERT INTO tb_seckill_voucher (voucher_id, stock, begin_time, end_time) VALUES ({voucherId}, -1, NOW(), DATE_ADD(NOW(), INTERVAL 1 DAY));`
  2. 若插入成功，另用一条改动过的调用路径或直接观察日志：把该行 `stock` 改成 `-1` 后，复用 `preheatSeckillVoucher` 的触发条件（重新调一次 `POST /voucher/seckill` 不适用，因为会新生成 id）。
- **预期结果**：
  - `tb_seckill_voucher.stock` 列定义是 `int(8) NOT NULL`（**不是 UNSIGNED**），因此负数**能插进去**；此时预热分支必须走 `log.warn("秒杀券{}库存异常，跳过预热", voucherId)`，`seckill:stock:{voucherId}` **不写入**。
  - 接口不报错。
- **说明 / [必须人工确认]**：正常通过 `POST /voucher/seckill` 无法造出负库存（JSON 里传 `-1` 只能靠人为构造），因此这条用例属于**代码审查 + 日志观察**，不是纯接口黑盒用例。DB 侧也没有 `CHECK (stock >= 0)` 约束，属于已知缺口（见第 6 章）。
- **覆盖代码点**：`preheatSeckillVoucher` 的 `if (stock == null || stock < 0)`。

#### B5 endTime 在过去（ttl<=0）→ 不预热且不报错 —— P0

- **前置**：同 B1。
- **步骤**：
  1. Body 用 1.5.1 的"已过期券"JSON（`endTime = 2025-01-02T00:00:00`）。记下 `{expiredVoucherId}`。
  2. `redis-cli EXISTS seckill:stock:{expiredVoucherId}`、`redis-cli EXISTS seckill:meta:{expiredVoucherId}`。
  3. 查 DB：`SELECT * FROM tb_seckill_voucher WHERE voucher_id = {expiredVoucherId};`
  4. 观察应用日志：搜 `已经结束，不再预热`。
- **预期结果**：
  - 接口：`{"success":true,"data":{expiredVoucherId}}` —— **成功返回，不报错**（这一点容易误判成 bug，实际是设计：预热失败不影响建券）。
  - Redis：两个 `EXISTS` 都 = **0**；**没有任何** `seckill:stock:` / `seckill:meta:` key。
  - DB：`tb_voucher` 与 `tb_seckill_voucher` 都**正常写入**（`stock=10`，`end_time` 是过去时间）。
  - 日志：WARN `秒杀券{expiredVoucherId}已经结束，不再预热`。
  - 若强行抢购该券：`{"success":false,"errorMsg":"库存不足"}`（因为没预热 → `not stock` → 返回码 1）。**不会**返回"秒杀券不存在"，也**不会**返回"秒杀已结束"。
- **覆盖代码点**：`preheatSeckillVoucher` 的 `ttl <= 0` 分支（注释明确写了"也避免 `SET ... EX` 传非正数导致 Redis 报错"）；`seckill.lua` 的时间闸门只在 `if stock then` 内部生效。

#### B6 endTime 为空 → 跳过预热 —— P1（需人工确认）

- **前置**：直连数据库。
- **步骤**：
  1. `POST /voucher/seckill` 的 JSON **不传 `endTime`**（`tb_seckill_voucher.end_time` 是 `NOT NULL DEFAULT '0000-00-00 00:00:00'`，因此要么插入 `0000-00-00`，要么在严格模式下报错）。
  2. 观察返回值与日志。
- **预期结果**：
  - 若 DB 接受了 `0000-00-00`：日志 WARN `秒杀券{}没有结束时间，无法确定预热key的TTL，跳过预热`，Redis 无 key。
  - 若 MySQL 严格模式拒绝 `0000-00-00`：接口 500，`WebExceptionAdvice` 兜底返回 `{"success":false,"errorMsg":"出错了"}`（见 `config/WebExceptionAdvice.java`）。
  - **两种结果都记录为"通过"**，本用例目的是确认"endTime 为空不会写出没有 TTL 的库存 key"。
- **说明 / [必须人工确认]**：`0000-00-00` 是否可写取决于 MySQL 的 `sql_mode`（`NO_ZERO_DATE`/`STRICT_TRANS_TABLES`），必须在目标环境实测一次并记录。
- **覆盖代码点**：`preheatSeckillVoucher` 的 `if (endTime == null)`。

#### B7 beginTime 为空 → 只 warn、不写时间闸门 —— P0

- **前置**：同 B1。
- **步骤**：
  1. `POST /voucher/seckill`，JSON **不传 `beginTime`**，`stock=5`，`endTime` 未来。
  2. `redis-cli HGETALL seckill:meta:{voucherId}`、`redis-cli EXISTS seckill:meta:{voucherId}`。
  3. 立刻抢购（时间上"本应尚未开始"，但因为没时间闸门，应当直接放行）。
- **预期结果**：
  - 日志：WARN `秒杀券{}缺少开始时间，本次不写时间闸门`。
  - Redis：`seckill:meta:{voucherId}` **不存在**（`putIfAbsent` 未执行，`end` 也不会写）；`seckill:stock:{voucherId}` **存在**且 = `"5"`。
  - 抢购：`{"success":true,"data":<orderId>}` —— **放行**。这是"不写时间闸门"的必然结果：Lua 里 `beginTime`/`endTime` 都是 `false`，两个 `if` 都进不去。
  - DB 侧 `begin_time` 会被写成 `0000-00-00` 或插入失败（同 B6 的 sql_mode 依赖）。
- **覆盖代码点**：`preheatSeckillVoucher` 的 `else { log.warn("秒杀券{}缺少开始时间，本次不写时间闸门", voucherId); }`；`seckill.lua` 的 `local beginTime = false` 初值。

#### B8 重复预热幂等：不覆盖已扣减库存 —— P0

- **前置**：一张正常券 `{voucherId}`，库存 100，已预热。
- **步骤**：
  1. `redis-cli SET seckill:stock:{voucherId} 37`（模拟已经扣到 37；`SET` 会清掉 TTL，见下方"预期"第 4 点）。
  2. 触发第二次预热。**当前代码只有一个触发点**（`addSeckillVoucher`，建券时），所以最可靠的复现方式是**在 IDEA 里对该服务类跑一次同参数的调用**（或用 DB 直接改 `tb_seckill_voucher` 后重新走接口 —— 注意重新走 `POST /voucher/seckill` 会生成**新 id**，不是同一张券）。
  3. `redis-cli GET seckill:stock:{voucherId}`。
- **预期结果**：
  - `GET` 仍然返回 `"37"`，**没有被重置回 `"100"`** —— 这是 `setIfAbsent` 的核心价值，用 `set` 会直接造成"预扣失效 → 超卖"。
  - 同理 `HSET seckill:meta:{voucherId} begin <未来戳>` 后再触发预热，`begin` 字段**不会**被覆盖（`putIfAbsent` 只对 `begin` 生效，`end` 是 `put`，**会被覆盖**——这是已知的非对称行为，如实记录）。
- **说明 / [必须人工确认]**：此用例依赖"重复触发预热"的入口，目前生产代码没有第二个入口（注释里写了"预热可能被重复触发（接口重试、将来的定时任务）"）。**必须人工确认**：要么在测试期临时加一个调用点，要么接受"静态代码审查 + 单条 Redis 命令验证"的结论并标注为未端到端覆盖。
- **覆盖代码点**：`stringRedisTemplate.opsForValue().setIfAbsent(stockKey, stock.toString(), Duration.ofMillis(ttl))`；`opsForHash().putIfAbsent(metaKey, "begin", ...)`。

#### B9 meta 过期时间 = endTime + 1 天；`begin` 不被覆盖 —— P1

- **前置**：B1 已执行，拿到 `{voucherId}`。
- **步骤**：
  1. `redis-cli TTL seckill:stock:{voucherId}` → 记 `S`。
  2. `redis-cli TTL seckill:meta:{voucherId}` → 记 `M`。
  3. `redis-cli HGET seckill:meta:{voucherId} end` 与 `endTime` 的毫秒戳比对。
  4. `redis-cli HSET seckill:meta:{voucherId} begin 99999999999999` 后再次触发预热（同 B8 的前提），观察 `begin` 是否被改回真实值。
- **预期结果**：
  - `M - S` ∈ `[86395, 86401]`（≈ 86400 秒，即"比库存 key 多留一天，避免边界上读不到"）。
  - `HGET end` 的值 = `endTime` 转换后的毫秒时间戳（`epochMillis(endTime)`），可逆算校验。
  - 第 4 步：`begin` 保持 `99999999999999` 不变（`putIfAbsent` 语义）。
- **覆盖代码点**：`stringRedisTemplate.expireAt(metaKey, Date.from(endTime.plusDays(1).atZone(ZoneId.systemDefault()).toInstant()))`；`VoucherServiceImpl.epochMillis`。

#### B10 四项校验前置，不留半截预热 —— P1（需人工确认）

- **前置**：代码可读 + 日志可观察。
- **步骤**：按 B4/B5/B6 的构造，观察 Redis 中**是否只写了一半**。
- **预期结果**：
  - `voucherId == null` / `stock == null || stock < 0` / `endTime == null` / `ttl <= 0` 四种情况下，**meta 与 stock 一个都不写**（不是"写了 meta 不写 stock"）。
  - 四类 WARN 文案分别精确为：`秒杀券缺少id，跳过预热` / `秒杀券{}库存异常，跳过预热` / `秒杀券{}没有结束时间，无法确定预热key的TTL，跳过预热` / `秒杀券{}已经结束，不再预热`。
- **说明 / [必须人工确认]**：`voucherId == null` 分支在建券流程里不可达（`save(voucher)` 之后 MyBatis-Plus 一定回填 id），只做代码审查记录。
- **覆盖代码点**：`preheatSeckillVoucher` 步骤 0 的四段 `return`。

### 2.3 Lua 六个返回码用例（A 组）

#### A1 返回 0：成功下单 —— P0

- **前置**：`{voucherId}` 已预热、`subscribe` 时间窗内、`stock > 0`、当前 `{userId}` 未买过。
- **步骤**：
  1. `redis-cli GET seckill:stock:{voucherId}` → 记 `S0`。
  2. `POST /voucher-order/seckill/{voucherId}`（带 token）。记响应 `data` = `orderId`。
  3. `redis-cli GET seckill:stock:{voucherId}` → `S1`。
  4. `redis-cli SISMEMBER seckill:order:{voucherId} {userId}`。
  5. `redis-cli XLEN stream.orders`、`redis-cli XRANGE stream.orders - + COUNT 1`（或 `XREVRANGE stream.orders + - COUNT 1` 看最后一条）。
  6. 等 3 秒后查 DB：`SELECT * FROM tb_voucher_order WHERE id = {orderId};`
- **预期结果**：
  - 接口：`{"success":true,"data":<orderId>}`（`orderId` 是 `long`，JSON 里是数字，形如 `5656383400000000001`）。
  - Redis：`S1 = S0 - 1`；`SISMEMBER` 返回 **1**；`seckill:order:{voucherId}` 出现且 `TTL` ≈ 到 `endTime` 的剩余秒数；stream 尾部多出一条含 `userId`/`voucherId`/`id` 的消息，`id` 与响应一致。
  - DB：`tb_voucher_order` 在 **≤3 秒**内出现该行（单线程消费 + `block(1s)`，正常在 1 秒内），`user_id`/`voucher_id` 正确；`tb_seckill_voucher.stock` 减 1。
  - 日志：无 ERROR。
- **覆盖代码点**：`seckill.lua` 步骤 4（`INCRBY`/`SADD`/`EXPIREAT`/`XADD`）；`VoucherOrderServiceImpl.seckillVoucher` → `Result.ok(orderId)`。

#### A2 返回 1：库存不足 —— P0

- **前置**：`{voucherId}` 已预热，`seckill:stock:{voucherId}` 被置为 `0`（或该券库存已抢空）。
- **步骤**：
  1. `redis-cli SET seckill:stock:{voucherId} 0 KEEPTTL`。
  2. 用一个**没买过**的 `{token2}` 调 `POST /voucher-order/seckill/{voucherId}`。
- **预期结果**：
  - 响应：`{"success":false,"errorMsg":"库存不足"}`。
  - Redis：`seckill:stock` 仍为 `"0"`（**没有**变成 `-1`）；`SISMEMBER seckill:order:{voucherId} {userId}` = **0**（没写已购集合）；`XLEN stream.orders` 不变（没发消息）。
  - DB：订单表无新增。
- **覆盖代码点**：`seckill.lua` 步骤 2；`parseSeckillCode` 的 `default` 分支。

#### A3 返回 2：不能重复下单 —— P0

- **前置**：某 `{userId}` 已成功购买 `{voucherId}`，且 `seckill:order:{voucherId}` 仍包含该 userId（**不要**在两次请求间删集合），库存仍 > 0。
- **步骤**：
  1. 确认 `redis-cli SISMEMBER seckill:order:{voucherId} {userId}` = `1`。
  2. 确认 `redis-cli GET seckill:stock:{voucherId}` > 0。
  3. 同一 `{token}` 再调一次 `POST /voucher-order/seckill/{voucherId}`。
- **预期结果**：
  - 响应：`{"success":false,"errorMsg":"不能重复下单"}`。
  - Redis：库存**未变**（仍是同一个值）；`SCARD seckill:order:{voucherId}` 未变；stream 无新消息。
  - DB：`SELECT COUNT(*) FROM tb_voucher_order WHERE user_id={userId} AND voucher_id={voucherId};` 仍为 **1**。
- **覆盖代码点**：`seckill.lua` 步骤 3（`SISMEMBER`）；`parseSeckillCode` 的 `case 2`。

#### A4 返回 3：秒杀尚未开始 —— P0

- **前置**：`{voucherId}` 的 `seckill:meta:begin` 是**未来**毫秒戳（可手工构造），且 `seckill:stock` 存在且有库存。
- **步骤**：
  1. `redis-cli HSET seckill:meta:{voucherId} begin <now+1小时的毫秒戳> end <now+2小时的毫秒戳>`
     （毫秒戳用 1.5.1 的 PowerShell 命令生成）。
  2. `redis-cli GET seckill:stock:{voucherId}` 确认 > 0。
  3. `POST /voucher-order/seckill/{voucherId}`（带 token）。
- **预期结果**：
  - 响应：`{"success":false,"errorMsg":"秒杀尚未开始"}`。
  - Redis：库存**未变**、`seckill:order:{voucherId}` **没有被创建**、stream 无新消息。
  - 「未开始」优先于「一人一单」：即使该用户已买过，也返回"秒杀尚未开始"（时间窗口是第一判序）。
- **覆盖代码点**：`seckill.lua:27-30`；`parseSeckillCode` 的 `case 3`。

#### A5 返回 4：秒杀已结束 —— P0

- **前置**：`seckill:meta:end` 是**过去**毫秒戳，且 `seckill:stock` 存在且有库存（构造方式：`SET` 一个未来的 `endTime` 券，然后手工把 `end` 改成过去时间；**不要**靠键过期，那样 `stock` 也没了）。
- **步骤**：
  1. `redis-cli HSET seckill:meta:{voucherId} end <now-1小时的毫秒戳>`
  2. `redis-cli GET seckill:stock:{voucherId}` 确认 > 0。
  3. `POST /voucher-order/seckill/{voucherId}`。
- **预期结果**：
  - 响应：`{"success":false,"errorMsg":"秒杀已结束"}`。
  - 关键：**不是** `库存不足`（说明时间闸门排在库存闸门之前，且 `stock` 存在才判时间）。
  - Redis 库存未变、无 stream 消息。
- **覆盖代码点**：`seckill.lua:31-34`；`parseSeckillCode` 的 `case 4`。

#### A6 券不存在时的响应映射 —— P1

- **前置**：任意一个**不存在的券 id**，例如 `999999999`。
- **步骤**：
  1. `redis-cli EXISTS seckill:stock:999999999` → `0`。
  2. `POST /voucher-order/seckill/999999999`。
- **预期结果**：
  - 响应：`{"success":false,"errorMsg":"库存不足"}`（返回码 1）—— 因为 `stock` 不存在时 Lua 在库存闸门就返回 1，**走不到** `code == null` 分支。
  - 因此 `parseSeckillCode` 里 `"秒杀券不存在"` 是**防御性兜底分支**：只有当脚本返回 `null` 或非 0~4 的数值时才可能命中（例如 Lua 被改坏、脚本返回了别的数字）。**如实标注**：该文案在正常业务路径下**不可达**，属于代码审查项，不是可构造的黑盒用例。
  - Redis：没有任何 key 被创建；DB 无变化。
- **覆盖代码点**：`parseSeckillCode` 的 `if (code == null) return Result.fail("秒杀券不存在");`（说明为兜底）。

### 2.4 判序验证（C 组）

#### C1 库存为 0 时同一用户再抢 → "库存不足" —— P0（重点回归）

- **前置**：`{userId}` 已经成功购买过 `{voucherId}`（`seckill:order` 里有他）。
- **步骤**：
  1. `redis-cli SET seckill:stock:{voucherId} 0 KEEPTTL`（把库存打光）。
  2. `redis-cli SISMEMBER seckill:order:{voucherId} {userId}` 确认 = `1`。
  3. 同一 token 调 `POST /voucher-order/seckill/{voucherId}`。
- **预期结果**：
  - 响应：`{"success":false,"errorMsg":"库存不足"}` —— **必须是这个**，**不是**"不能重复下单"。
  - 原因（正是判序决定的预期行为）：Lua 先判库存（`tonumber(stock) <= 0 → return 1`），再判 `SISMEMBER`（`return 2`）。库存为 0 时永远先撞库存闸门。
  - 这一条如果返回"不能重复下单"，说明判序被改动过，**必须判定为回归失败**。
- **覆盖代码点**：`seckill.lua` 步骤 2 在步骤 3 之前（`return 1` 早于 `SISMEMBER`）。

#### C2 时间未到 + 有库存 → "秒杀尚未开始" —— P0

- **前置**：`seckill:stock` > 0、`seckill:meta.begin` 为未来、`seckill:order` 为空。
- **步骤**：同 A4 的构造，另加 `redis-cli EXISTS seckill:order:{voucherId}` 断言。
- **预期结果**：`{"success":false,"errorMsg":"秒杀尚未开始"}`；`EXISTS seckill:order:{voucherId}` 仍为 `0`（**没有**因为"时间未到"就写集合）。
- **覆盖代码点**：`seckill.lua:27-30` 早于库存闸门之前。

#### C3 时间已过 + 有库存 + 新用户 → "秒杀已结束" —— P0

- **前置**：`end` 已过去、`stock` > 0、当前用户没买过。
- **步骤**：同 A5。
- **预期结果**：`{"success":false,"errorMsg":"秒杀已结束"}`。
- **覆盖代码点**：`seckill.lua:31-34`。

### 2.5 一人一单三重保障（D 组）

三重保障的层次与各自的触发条件：

| 层次 | 位置 | 触发条件 | 观察方式 |
| --- | --- | --- | --- |
| 第一重 | `seckill:order` 集合（Lua `SISMEMBER`） | 正常重复请求 | 接口返回 `不能重复下单` |
| 第二重 | `createVoucherOrder` 的 `count >= 1` 预检 | Redis 集合丢了但 DB 已有订单 | **INFO** `用户{}对券{}已有订单，跳过重复建单`，接口无感知 |
| 第三重 | DB 唯一索引 `uk_user_voucher` + `DuplicateKeyException` | 集合、count 都绕过（并发竞态） | **INFO** `用户{}对券{}重复下单，已忽略` + 正常 ACK，不重试 |

#### D1 第一重：Redis 集合拦截 —— P0

- **前置 / 步骤 / 预期**：同 A3。
- **覆盖代码点**：`seckill.lua:44-47`。

#### D2 第二重：绕过 Redis 集合后由 count 预检拦下 —— P0

- **前置**：`{userId}` 在 `tb_voucher_order` 里已有 `{voucherId}` 的订单行。
- **步骤**：
  1. `redis-cli DEL seckill:order:{voucherId}` —— **故意破坏第一重**。
  2. `redis-cli SET seckill:stock:{voucherId} 1 KEEPTTL` —— 保证 Lua 能过库存关（**注意：这一条是为了让消息进入 stream，从而必然触发落库路径**）。
  3. `POST /voucher-order/seckill/{voucherId}`（同一 `{userId}`）。
  4. 等 3 秒，观察日志与 DB。
- **预期结果**：
  - 接口：`{"success":true,"data":<orderId>}` —— **接口会"假成功"**！这是**预期行为**：Redis 侧无感知，资格在 Lua 就发出去了。
  - Redis：库存被预扣（1 → 0）；`seckill:order` 重新出现并含该 userId。
  - 应用日志（关键）：**INFO** `用户{userId}对券{voucherId}已有订单，跳过重复建单`。**不能是 ERROR**，也不能出现旧文案 `当前用户不是第一单`。
  - DB：`tb_voucher_order` 里该 (user,voucher) 仍只有 **1** 行（预检命中后 `return`，不 insert、不扣 DB 库存）。
  - DB：`tb_seckill_voucher.stock` **未变**（没多扣）。
  - 消息被 **ACK**：`redis-cli XPENDING stream.orders g1 c1` 回到 `0`。
  - 附带说明：此时 **Redis 比 DB 少 1**（Redis 预扣了但没落库），属于"少卖不超卖"的已知取舍（第 6 章）。
- **覆盖代码点**：`VoucherOrderServiceImpl.createVoucherOrder` 的 `long count = this.count(...)` + `if (count >= 1) { log.info("用户{}对券{}已有订单，跳过重复建单", ...); return; }`。

#### D3 第三重：绕过 Redis + count 后由唯一索引拦下 —— P0

- **前置**：`{userId}` 在 DB 里已有 `{voucherId}` 的订单行；准备好可以**先于消费线程**制造冲突的手段。
- **步骤**（推荐做法：事务里插一条重复订单让后续 insert 必然撞索引）：
  1. `redis-cli DEL seckill:order:{voucherId}`。
  2. 把 `tb_seckill_voucher.stock` 与 `seckill:stock` 都调到 1。
  3. `POST /voucher-order/seckill/{voucherId}`（同一 `{userId}`）→ 拿到 `orderId`，Redis 预扣成功，消息进 stream。
  4. **在消费线程落库之前**，直接 SQL 插入另一条同 (user_id, voucher_id) 但不同 id 的订单：
     ```sql
     INSERT INTO tb_voucher_order (id, user_id, voucher_id, pay_type, status)
     VALUES (1234567890123456789, {userId}, {voucherId}, 1, 1);
     ```
     因为 `id` 是 `IdType.INPUT`（非自增），可以指定任意值；唯一索引只约束 `(user_id, voucher_id)`。
  5. 等 3~5 秒，观察日志、DB、Redis。
- **预期结果**：
  - 应用日志（关键）：**INFO** `用户{userId}对券{voucherId}重复下单，已忽略` —— 这是 `DuplicateKeyException` 在**事务方法之外**被捕获的分支。级别必须是 INFO，且**不出现** ERROR `处理订单异常`。
  - 消息被**正常 ACK**（不重试）：`redis-cli XPENDING stream.orders g1 c1` 回到 `0`；`redis-cli XINFO GROUPS stream.orders` 的 `pending` 回落。
  - DB：`tb_voucher_order` 里该 (user,voucher) 仍是 **1** 行（步骤 4 插的那一条；消费端的 insert 被索引拒绝）。
  - `tb_seckill_voucher.stock`：会因为事务回滚而**保持步骤 2 的值**（`UPDATE ... stock-1` 与失败的 `INSERT` 在同一 `@Transactional` 里，一起回滚）。**必须实测确认**：若观察到 stock 被多扣 1，则说明 `DuplicateKeyException` 把事务标记成 rollback-only 之后仍有部分提交 —— 这是严重缺陷，要立即记录。
- **说明 / [必须人工确认]**：步骤 4 与消费线程之间存在竞态窗口（消费线程 `block(1s)` 读一条、事务很快）。如果消费线程先跑完，用例退化为 D2。**判定标准**：日志里必须能看到 `重复下单，已忽略` 才算真正覆盖第三重；只看到 `已有订单，跳过重复建单` 就是没覆盖到，需重做（可先在步骤 3 之前对消费线程做一次短暂停顿，比如把 `stream.orders` 的 group 读到 pending 后再插入）。
- **覆盖代码点**：`VoucherOrderServiceImpl.handleVoucherOrder` 的 `catch (DuplicateKeyException e) { log.info("用户{}对券{}重复下单，已忽略", ...); }`；`tb_voucher_order` 的 `uk_user_voucher`。

#### D4 唯一索引冲突后不重试、不卡线程 —— P0

- **前置**：执行完 D3。
- **步骤**：
  1. D3 之后立刻 `redis-cli XPENDING stream.orders g1 c1`（连续观察 10 秒，每 1 秒一次）。
  2. `redis-cli XLEN stream.orders`。
  3. 紧接着灌一条正常消息并等落库（构造方式见 H2）。
- **预期结果**：
  - `XPENDING` 的第一行（pending 总数）在 10 秒内稳定为 **0**（不会看到数字反复涨到 1、2、3）。
  - `XINFO GROUPS stream.orders` 的 `pending` 为 `0`。
  - 后续正常消息能落库 —— 证明冲突消息没有把线程拖进 `handlePendingList` 的重试循环。
- **覆盖代码点**：`handleVoucherOrder` 里 catch 在 try 内、不抛异常 → 外层 `acknowledge` 正常执行。

#### D5 取消/退款后仍不能复购同一券 —— P1（已知取舍）

- **前置**：`{userId}` 已成功购买 `{voucherId}` 并已落库。
- **步骤**：
  1. 模拟退款/取消：
     ```sql
     UPDATE tb_voucher_order SET status = 6, refund_time = NOW()
     WHERE user_id = {userId} AND voucher_id = {voucherId};
     -- status: 1未支付 2已支付 3已核销 4已取消 5退款中 6已退款
     ```
     注意**不要删行** —— 唯一索引是"行存在即拒绝"，删了行就绕过了。
  2. 清 Redis 集合以便走到 DB：`redis-cli DEL seckill:order:{voucherId}`。
  3. 再抢一次。
- **预期结果**：
  - 走 D2 路径：接口"假成功"，日志 INFO `已有订单，跳过重复建单`，DB 仍是 1 行、状态仍是退款后状态。
  - **这是预期行为不是 bug**：加了 `uk_user_voucher` 后，"退款后不能买同一张券"是设计取舍（要支持复购必须把唯一索引改成"部分唯一索引"或引入状态维度，属于产品决策）。
- **覆盖代码点**：`uk_user_voucher` 的语义；`createVoucherOrder` 的 count 预检**不带 status 条件**（`count` 统计所有状态）。

### 2.6 时间闸门边界（E 组）

**通用构造法**：时间闸门只读 `seckill:meta:{id}` 的两个 field，且仅在 `seckill:stock` **存在**时才判。因此把 `begin`/`end` 手工改成任意值即可构造任意边界，无需真的等待。

```bash
# 未来/过去毫秒戳（先算好再填）
NOW=$(redis-cli TIME | head -1)                      # 秒
# Windows 下更省事：直接用 PowerShell 生成毫秒戳（见 1.5.1），再 HSET
redis-cli HSET seckill:meta:{voucherId} begin 4102444800000 end 4102444800000
# ↑ 4102444800000 = 2100-01-01 00:00:00 UTC（远未来）
redis-cli HSET seckill:meta:{voucherId} begin 1000000000000 end 1000000000000
# ↑ 1000000000000 = 2001-09-09（远过去）
redis-cli HGETALL seckill:meta:{voucherId}
```

| 编号 | 构造 | 操作 | 预期 | 覆盖代码点 |
| --- | --- | --- | --- | --- |
| **E1** begin 之前 | `HSET meta begin <now+60s的毫秒戳>`，`end <now+3600s>`，`stock=5` | 抢一次 | `{"success":false,"errorMsg":"秒杀尚未开始"}`；库存与集合均不变 | `seckill.lua:27` `now < beginTime` |
| **E2** begin 之后 | `HSET meta begin <now-60s>`，`end <now+3600s>`，`stock=5` | 抢一次 | `{"success":true,"data":<orderId>}`；库存 5→4；集合含 userId | `seckill.lua` 越过第一个 `if` |
| **E3** end 之前 | `HSET meta begin <now-60s>`，`end <now+60s>`，`stock=5` | 抢一次 | `{"success":true,"data":<orderId>}` | `seckill.lua:31` `now > endTime` 为假 |
| **E4** end 之后 | `HSET meta begin <now-3600s>`，`end <now-1s>`，`stock=5` | 抢一次 | `{"success":false,"errorMsg":"秒杀已结束"}` | `seckill.lua:31` 为真 → 4 |
| **E5** meta 缺失 | `DEL seckill:meta:{voucherId}`，保留 `stock=5` | 抢一次 | `{"success":true,"data":<orderId>}` —— **时间闸门完全失效**（`HGET` 返回 false → `tonumber(false)` 为 nil → 两个 `if` 都不进）。**这是已知的一致性缺口**：meta 的 TTL 比 stock 长 1 天，正常情况下 meta 不会先消失；但人为误删 `/ 清理脚本只删 meta / Redis 被清空后单独重建 stock` 都会打开闸门。测试结论记为"放行 + 风险记录"，并在第 6 章备案 | `seckill.lua` 的 `if stock then` 块与 `tonumber(HGET)` 为 nil 的行为 |

> **[必须人工确认]** E1~E4 的"边界相等"情形（`now == beginTime` / `now == endTime`）不可稳定构造：`now` 由 Java 侧 `System.currentTimeMillis()` 传入，精度毫秒。`beginTime` 用 `now < beginTime`（严格小于才拦），`endTime` 用 `now > endTime`（严格大于才拦），所以**恰好相等时两个闸门都不拦、直接放行**。验证方式：把 `begin` 与 `end` 都设成"当前毫秒 + 2000"，在 2 秒附近连点，观察"放行"——由于执行延迟，实际很难正好落在相等点，**只能标记为代码审查结论**（`<` 与 `>` 的方向由代码决定，已在静态审查中确认）。

### 2.7 异步落库（F 组）

#### F1 接口返回 orderId 后多久能查到 —— P0

- **前置**：`{voucherId}` 正常预热、库存充足、当前用户没买过、消费线程在跑。
- **步骤**：
  1. 记录调用时刻 `T0`。
  2. `POST /voucher-order/seckill/{voucherId}`，拿到 `orderId`。
  3. 立即 `SELECT * FROM tb_voucher_order WHERE id = {orderId};`，之后每 200ms 重试一次，直到查到或超过 5 秒；记录 `T1`。
- **预期结果**：
  - 接口**不等待落库**：`Result.ok(orderId)` 在 Redis 脚本返回后立即返回（毫秒级）。
  - `T1 - T0` 典型 **≤ 1.2 秒**（消费线程 `block(1s)` 读一条 + 事务），**必须 ≤ 3 秒**才判通过；偶发 2 秒可接受（正好错过一次 block 窗口）。
  - 若 > 5 秒仍查不到：检查 `XLEN stream.orders` 与 `XPENDING`（消息是否已进 stream）、日志是否有 `处理订单异常`。
- **覆盖代码点**：`seckillVoucher` 的 `return Result.ok(orderId)`（不查 DB）；`VoucherOrderHandler.run` 的 `block(Duration.ofSeconds(1))` + `count(1)`。

#### F2 `XPENDING` 回到 0、`XACK` 生效 —— P0

- **前置**：F1 执行完（订单已落库）。
- **步骤**：
  1. `redis-cli XPENDING stream.orders g1 c1`
  2. `redis-cli XPENDING stream.orders g1`
  3. `redis-cli XINFO GROUPS stream.orders`
- **预期结果**：
  - `XPENDING stream.orders g1 c1` 第一行（总数）为 **0**（或直接返回空列表）。
  - `XINFO GROUPS` 里 `g1` 的 `pending` = `0`，`last-delivered-id` 已推进到最新条目 id。
  - `XLEN stream.orders` **不会归零**（XACK 不移除条目，只移出 PEL）—— 这是常见误判点，如实记录。
- **覆盖代码点**：`handleVoucherOrder` 之后的 `stringRedisTemplate.opsForStream().acknowledge(queueName, SECKILL_ORDER_GROUP, record.getId())`。

#### F3 消息 field 完整性与订单行一致 —— P1

- **前置**：F1 执行完。
- **步骤**：
  1. `redis-cli XREVRANGE stream.orders + - COUNT 1` 看最后一条消息的 field。
  2. 与 `SELECT * FROM tb_voucher_order WHERE id = {orderId};` 对照。
- **预期结果**：
  - 消息字段恰好为 `userId` / `voucherId` / `id` 三个（Lua 里 `XADD stream.orders * userId voucherId id` 的写法是 `field value field value ...`，**顺序是 userId, userId值, voucherId, voucherId值, id, id值**）。
  - `userId` = 当前登录用户 id；`voucherId` = 路径参数；`id` = 接口返回的 `orderId`。
  - 订单行的 `user_id`/`voucher_id`/`id` 与之一致。
  - `pay_type` 与 `status` 走 DB 默认值（`1` / `1`）：Lua 只发三个 field，`BeanUtil.fillBeanWithMap` 填不到的字段为 null，DB 默认值兜底。
- **覆盖代码点**：`seckill.lua:57` 的 `XADD`；`VoucherOrderServiceImpl.toVoucherOrder`（`BeanUtil.fillBeanWithMap(messageMap, new VoucherOrder(), true)`）。

#### F4 订单号与 stream id 一致、ID 计数递增 —— P1

- **前置**：同 F1。
- **步骤**：
  1. 记录抢购前 `redis-cli GET ID_PREFIX_SECKILL_VOUCHER_ORDER:$(date +%Y:%m:%d)`（Windows 下手写当天日期，格式 `yyyy:MM:dd`）。
  2. 连抢 3 次（用 3 个不同用户），记录 3 个 `orderId`。
  3. 再看计数。
- **预期结果**：
  - 计数增加 **3**（每次 `seckillVoucher` 都先调 `redisIdWorker.nextId("_SECKILL_VOUCHER_ORDER")`，**无论最终抢购成功与否**——这是预期行为，ID 是预分配的）。
  - 3 个 `orderId` 严格递增、`orderId >> 32` 相同（同一天同一秒内）、低位部分连续。
  - stream 里三条消息的 `id` field 与三个 `orderId` 一一对应。
- **覆盖代码点**：`RedisIDWorker.nextId`（key 为 `"ID_PREFIX" + keyPrefix + ":" + date`，注意代码里确实是字面量 `ID_PREFIX` 而不是变量名拼接）；`seckillVoucher` 第 354 行先取号。

### 2.8 消费组与重启（G 组）—— **全部需要人工操作，不能自动化**

#### G1 重启应用（group 已存在）→ 无 NOGROUP + "跳过创建" —— P0

- **前置**：应用已运行过至少一次（`stream.orders` 与 `g1` 都存在）。
- **步骤**：
  1. `redis-cli XINFO GROUPS stream.orders` 确认 `g1` 存在。
  2. 停掉应用（IDEA Stop；日志里可能出现 `Connection closed` / `Pool not open` / `读取pendingList异常` —— 见第 6 章，属正常噪音）。
  3. 重新启动应用。
  4. 在启动日志里搜 `秒杀订单消费组`。
  5. 启动完成后立刻抢一单，确认能落库。
- **预期结果**：
  - 日志出现 **INFO** `秒杀订单消费组已存在，跳过创建: ...`（`BUSYGROUP Consumer Group name already exists` 被吞掉，**不是** ERROR）。
  - **不出现** `NOGROUP No such consumer group 'g1' for key name 'stream.orders'`。
  - 抢单能正常落库（`XPENDING` 回到 0）。
- **覆盖代码点**：`@PostConstruct init()` → `createGroupIfAbsent()` 的 `catch (Exception e) { log.info("秒杀订单消费组已存在，跳过创建: {}", e.getMessage()); }`。

#### G2 清空 Redis 后首次启动 → 自建消费组 —— P0

- **前置**：可以清空 Redis 的测试环境（⚠️ 会连带清掉登录 token、缓存，需重新登录）。
- **步骤**：
  1. 停应用。
  2. `redis-cli FLUSHDB`（或至少 `redis-cli DEL stream.orders`）。
  3. 启动应用。
  4. 观察日志与 `XINFO GROUPS`。
- **预期结果**：
  - 日志出现 **INFO** `创建秒杀订单消费组 stream.orders-g1`（注意实际格式是 `{}-{}` → `stream.orders-g1`）。
  - `redis-cli TYPE stream.orders` = `stream`（`XGROUP CREATE` 在 key 不存在时会自动创建空 stream）。
  - `redis-cli XINFO GROUPS stream.orders` 能看到 `g1`，`consumers` 里有 `c1`（消费者在第一次 `XREADGROUP` 时注册）。
  - 此时 `last-delivered-id` 是 `0-0`（因为 `ReadOffset.from("$")` 在空 stream 上等价于从头）；抢一单能落库。
- **覆盖代码点**：`createGroupIfAbsent()` 的 try 分支；`ReadOffset.from("$")`。

#### G3 重启后 PEL 里的消息被重放并落库（不丢消息）—— P0

- **前置**：构造"消息已投递但未 ACK"的状态。
- **步骤**：
  1. **停掉应用**（这一步是关键：停掉消费线程）。
  2. 用 `XADD` 手工灌一条**完全合法**的消息（三个 field 齐全、`id` 用一个未被占用的值）：
     ```bash
     redis-cli XADD stream.orders '*' userId {userId} voucherId {voucherId} id 1234567890123456001
     ```
   ```sql
   -- 同时为该券留出 DB 库存
   SELECT stock FROM tb_seckill_voucher WHERE voucher_id = {voucherId};
   ```
  3. **启动应用**，观察：
     - 启动后**不要**期望它被 `XREADGROUP ... >` 读到（那条消息还没进 PEL）；
     - 关键验证点在下一轮消费异常时 `handlePendingList` 是否会把它读出来 —— 或者更直接地：用一个**已经处于 PEL 状态**的消息来做。
  4. **更可靠的构造法（推荐）**：让应用在运行中读到一条会抛异常的消息，然后立刻 kill 应用（不给它重试到 4 次的机会）：
     a. 应用运行中 `redis-cli XADD stream.orders '*' userId abc voucherId {voucherId} id 1`（毒消息，`userId=abc` 转 Long 失败）。
     b. 等 1~2 秒（让它被投递 1~2 次），确认 `redis-cli XPENDING stream.orders g1 c1` 有 1 条 pending。
     c. **立刻停应用**（在它重试到第 4 次被丢弃之前）。
     d. 重启应用。
  5. 重启后再灌一条**正常**消息，观察两条消息的处理结果。
- **预期结果**：
  - 重启后的**第一轮** `XREADGROUP ... >` 读不到那条 pending 消息（`>` 只给新消息），因此它会**留在 PEL 里**；只有当消费线程遇到一次异常并进入 `handlePendingList()` 时，才会用 `ReadOffset.from("0")` 把它读出来继续处理。
  - 这意味着：**"重启后 PEL 自动重放"并不是必然的**——它依赖"之后又发生了一次消费异常"。**如实记录这一行为**：(a) 消息不会因重启而丢（仍在 PEL，`XPENDING` 可见）；(b) 但重放**不是主动的**，属于已知设计（`handlePendingList` 只在异常路径被调用）。改进建议见第 4 章 R4。
  - 被重放时：`userId=abc` 的毒消息会继续累加投递次数直至超过 3 被丢弃；正常消息会落库并 ACK。
- **覆盖代码点**：`VoucherOrderHandler` 的 `ReadOffset.lastConsumed()`（= `>`，只读新消息）；`handlePendingList` 的 `ReadOffset.from("0")`（读 PEL）。
- **[必须人工确认]** 本用例的核心结论（"重启不主动重放 PEL"）必须由人工读代码 + 实测双确认后写入测试报告，不能仅凭本文档断言。

### 2.9 PEL 与毒消息（H 组）

毒消息构造法（**推荐用缺字段而不是类型错误**，与文档要求一致）：

```bash
# 只带 id / voucherId，不带 userId —— BeanUtil.fillBeanWithMap 后 userId 为 null，
# createVoucherOrder 里 count 查询的 eq(userId, null) 会走成 "user_id = null"，
# 更稳的用法是照基线测试那样用不可转 Long 的值：
redis-cli XADD stream.orders '*' voucherId {voucherId} id 1
```

> 基线测试 `SeckillFixVerifyTests` 用的是 `userId=abc`（`BeanUtil` 8 转 Long 直接抛 `NumberFormatException`），能**确定性地**落到异常分支。两种构造都记录，`userId` 缺失那条要实测确认真会抛异常（见 H1 的"验证前提"）。

#### H1 毒消息 3 次重试、约 1 秒一轮、第 4 次丢弃并 ACK —— P0

- **前置**：应用运行中，消费线程空闲，`{voucherId}` 预热且库存 > 0，`XPENDING` 为 0。
- **步骤**：
  1. 灌毒消息（用基线方式，可确定性触发异常）：
     ```bash
     redis-cli XADD stream.orders '*' userId abc voucherId {voucherId} id 1
     ```
  2. 记下返回的 `{recordId}`（形如 `1739500000000-0`）。
  3. 每 200ms 执行一次 `redis-cli XPENDING stream.orders g1 c1`，记录投递次数随时间的变化，直到该消息**消失**（被 ACK）。至少观察 10 秒。
  4. 同时观察日志：`处理pending消息异常，等待下次重试: {recordId}`（ERROR）与 `订单消息重试{n}次仍失败，已丢弃: {recordId}`（ERROR）。
  5. 观察完后 `redis-cli XPENDING stream.orders g1 c1` 与 `XINFO GROUPS stream.orders`。
- **预期结果**：
  - 投递次数序列形如 `1 → 2 → 3 → 4 → 消失`，**每一轮间隔约 1 秒**（`SECKILL_ORDER_RETRY_SLEEP_MS = 1000L`）。整体从灌入到被丢弃 **≈ 3 秒**（1 秒 `block` 读出 + 3 次 `sleep(1000)` 的节奏）。
  - 丢弃时的日志（ERROR）精确为：`订单消息重试4次仍失败，已丢弃: {recordId}`（`{}` 第一个是 `deliveryCount`，第二个是 `record.getId()`）。**注意 `deliveryCount > 3` 即 4 才丢**，所以文案里的数字是 **4**（`SECKILL_ORDER_MAX_RETRY = 3L`）。
  - 消息**从 PEL 消失**（被 `acknowledge` 丢弃）；`XPENDING` 总数回到 `0`。
  - 消息**仍在 stream 里**（`XLEN` 不变、`XRANGE` 还能查到）——ACK 只移出 PEL。
- **说明 / [必须人工确认]**：如果用"只有 id/voucherId 不带 userId"的构造，**必须先实测确认它真的抛异常**（`BeanUtil.fillBeanWithMap` 对缺失 key 的行为、以及 `count(... .eq(userId, null))` 生成的 SQL 是否报错），把实测结果写进报告。若发现缺失 `userId` **不抛异常**（而是把 null 存进去 → 撞 `user_id` 的 `NOT NULL` 约束 → 仍然抛异常，结论相同），则两种构造等效；若竟然"静默成功存了一条 userId 为 null 的行"，则这是一个**新的缺陷**，必须单独记录。
- **覆盖代码点**：`handlePendingList` 的 `getDeliveryCount(record.getId())` + `if (deliveryCount > SECKILL_ORDER_MAX_RETRY)` + `log.error("订单消息重试{}次仍失败，已丢弃: {}", deliveryCount, record.getId())` + `acknowledge`；`SECKILL_ORDER_MAX_RETRY = 3L`；`SECKILL_ORDER_RETRY_SLEEP_MS = 1000L`。

#### H2 毒消息不阻塞消费线程 —— P0（= 基线用例 1 的核心断言）

- **前置**：H1 执行完（毒消息已被丢弃）。
- **步骤**：
  1. 灌一条**完全合法**的消息（`userId` 用一个没买过的真实用户 id）：
     ```bash
     redis-cli XADD stream.orders '*' userId {userId2} voucherId {voucherId} id 1234567890123456002
     ```
  2. 等 3 秒后查：`SELECT * FROM tb_voucher_order WHERE id = 1234567890123456002;`
  3. 再走一次接口购买，确认链路整体可用。
- **预期结果**：
  - 合法消息在 **≤3 秒**内落库（`tb_voucher_order` 出现该行，`stock` 减 1）。
  - 之后再走一次 `POST /voucher-order/seckill/{voucherId}` 也能正常返回 `success:true` 并落库。
  - 若查不到 → 说明毒消息把消费线程卡死（**旧版行为**），是 P0 级回归失败。
  - 对照：旧版 `handlePendingList` 是 `while(true)` 无限重试 + `Thread.sleep(20)`，一条毒消息会让**所有后续订单永远不落库**；基线测试注释里记录过现场"重试1800次仍失败"。
- **覆盖代码点**：`handlePendingList` 的超限分支里 `continue`（回到 `while(true)` 顶部重新读 PEL，最终读到空 → `break` → 返回外层 `while(true)` 继续正常消费）。

#### H3 毒消息丢弃耗时区间 —— P1

- **前置**：同 H1。
- **步骤**：记录从 `XADD` 到日志出现 `已丢弃` 的时间 `D`。
- **预期结果**：
  - `D` ∈ `[2.5s, 6s]`（1 秒 block 读出 + 3×1 秒退避 + 一次 `XPENDING` 查询开销）。
  - **不能**是 `[0.1s, 0.5s]` 区间（那说明退避被改回了 `Thread.sleep(20)`，`MAX_RETRY` 语义会失效——注释里明确写了这一点）。
  - **不能** > 10 秒（那说明 `block(1s)` 或退避被放大）。
- **覆盖代码点**：`SECKILL_ORDER_RETRY_SLEEP_MS` 的取值与注释里的理由（`ReadOffset.from("0")` 每次都立刻返回 pending，`block` 不生效，所以退避是唯一节流阀）。

### 2.10 展示层（I 组）

#### I1 DB 与 Redis 库存不一致时返回 Redis 值 —— P0（= 基线用例 3 场景 A）

- **前置**：有一张 `status=1`、`type=1` 的秒杀券 `{voucherId}`，所属 `{shopId}`；DB 库存记为 `D`。
- **步骤**：
  1. `redis-cli SET seckill:stock:{voucherId} {D+37} KEEPTTL`（故意造不一致；基线用的是 `+37`）。
  2. 调展示接口（**不需要 token**，`/shop/**` 在放行名单，但 `/voucher/list/**` 不在——**实测确认**：`MvcConfig` 的 `excludePathPatterns` 只有 `/user/code`、`/user/login`、`/blog/hot`、`/blog/search`、`/blog/{id}`、`/shop/**`、`/shop-type/**`，因此 **`GET /voucher/list/{shopId}` 需要 token**）：
     ```
     GET {{baseUrl}}/voucher/list/{shopId}
     Header: authorization: {{token}}
     ```
  3. 在返回的数组里找到 `id == {voucherId}` 的那一项，看 `stock`。
- **预期结果**：
  - 接口：`{"success":true,"data":[{...,"id":{voucherId},"type":1,"stock":{D+37},...}], "total":null}`。
  - `stock` = **`D+37`**（Redis 值），**不是** `D`（DB 值）。
  - DB 未被修改：`SELECT stock FROM tb_seckill_voucher WHERE voucher_id={voucherId};` 仍是 `D`。
- **覆盖代码点**：`VoucherServiceImpl.queryVoucherOfShop` 的 `stringRedisTemplate.opsForValue().get(RedisConstants.SECKILL_STOCK_KEY + voucher.getId())` + `voucher.setStock(Integer.valueOf(stock))`。

#### I2 删除 stock key 后返回 0 —— P0（= 基线用例 3 场景 B）

- **前置**：同 I1。
- **步骤**：
  1. `redis-cli DEL seckill:stock:{voucherId}`。
  2. `GET /voucher/list/{shopId}`（带 token），找该券。
  3. 恢复：`redis-cli SET seckill:stock:{voucherId} {D} EXAT <endTime秒戳>`。
- **预期结果**：
  - 该券的 `stock` = **`0`**（不是 `D`、不是 `null`）。
  - 券本身**仍然出现在列表里**（因为 SQL 是 `LEFT JOIN` + 只按 `v.status = 1` 过滤，不按库存过滤）。
  - 语义：key 不存在有两种可能（建券时就没预热 / 活动结束被 TTL 回收），Redis 无法区分，统一按**售罄**展示 —— 已知取舍。
- **覆盖代码点**：`queryVoucherOfShop` 的 `voucher.setStock(0)` 分支（注释里写了这两个原因）。

#### I3 普通券（type=0）不受覆写影响 —— P0

- **前置**：有一张 `type=0` 的普通券（种子数据里 `tb_voucher` 有一条 `id=1`、`type=0`、`shop_id=1`）；或者新建一张：
  ```
  POST {{baseUrl}}/voucher
  Header: authorization: {{token}}
  {"shopId":1,"title":"普通券-测试","subTitle":"t","rules":"t","payValue":100,"actualValue":200,"type":0,"status":1}
  ```
- **步骤**：
  1. 记下这张普通券的 id `{normalVoucherId}`。
  2. `redis-cli SET seckill:stock:{normalVoucherId} 777`（**故意**给普通券造一个同前缀的 key）。
  3. `GET /voucher/list/{shopId}`，找 `{normalVoucherId}`。
- **预期结果**：
  - 该券 `type` = `0`，`stock` 字段为 **`null`**（因 `spring.jackson.default-property-inclusion: non_null`，JSON 里**根本没有 `stock` 字段**）。
  - **不会**被写成 `777`，也**不会**被写成 `0` —— `if (voucher.getType() == null || voucher.getType() != 1) { continue; }` 直接跳过。
  - 副作用确认：`redis-cli GET seckill:stock:{normalVoucherId}` 仍是 `"777"`（接口没有删/改它）。
- **覆盖代码点**：`queryVoucherOfShop` 的 `if (voucher.getType() == null || voucher.getType() != 1) continue;`。

### 2.11 幂等与并发正确性（J 组）

#### J1 同一用户并发 20 次 → 只有 1 条订单 —— P0（**不可自动化**）

- **前置**：`{voucherId}` 预热、库存 ≥ 20、该用户未买过。
- **步骤（ApiPost 批量 / 多线程）**：
  1. ApiPost 里把 `POST /voucher-order/seckill/{voucherId}` 存为一个用例，Header 固定用**同一个** `{{token}}`。
  2. 用「批量测试 / 自动化测试」把该用例并发度设为 20、循环 1 次，同时在**同一瞬间**发起。
  3. 收集 20 个响应体。
  4. 等 5 秒（让所有消息落库），执行：
     ```sql
     SELECT COUNT(*) FROM tb_voucher_order WHERE user_id = {userId} AND voucher_id = {voucherId};
     SELECT stock FROM tb_seckill_voucher WHERE voucher_id = {voucherId};
     ```
     ```bash
     redis-cli SCARD seckill:order:{voucherId}
     redis-cli GET  seckill:stock:{voucherId}
     redis-cli XPENDING stream.orders g1 c1
     ```
- **预期结果**：
  - 20 个响应中**恰好 1 个** `{"success":true,"data":<orderId>}`，其余 19 个是 `{"success":false,"errorMsg":"不能重复下单"}`（若库存先被打光则可能出现 `库存不足` —— 见下面的说明）。
  - DB：`COUNT(*)` = **1**；`tb_seckill_voucher.stock` **只减了 1**。
  - Redis：`SCARD seckill:order:{voucherId}` 中该用户只算 1 个成员；`seckill:stock` 只减 1。
  - `XPENDING` 回到 `0`；日志里**没有** ERROR。
  - **说明**：Lua 的 `SISMEMBER` + `SADD` 在同一脚本里原子执行（Redis 单线程执行脚本），因此并发 20 个请求在 Redis 侧严格串行，**必然只有 1 个成功**。这一条正是"Redis 层天然幂等"的证据，也是**压测才能覆盖**的部分。
- **覆盖代码点**：`seckill.lua` 步骤 3 的原子性（整个脚本 `EVALSHA` 原子执行）；`createVoucherOrder` 的 `count` 预检兜底；`uk_user_voucher` 最终兜底。
- **不可自动化说明**：真并发依赖 20 个同时在飞的 HTTP 请求。"循环调用 20 次"只能验证串行幂等（第 2 次起返回 `不能重复下单`），**不能**验证并发正确性。必须用第 3 章的压测工具或 ApiPost 的并发批量能力。

#### J2 不同用户并发抢最后 1 件库存 → 恰好 1 人成功 —— P0（**不可自动化**）

- **前置**：`{voucherId}` 预热，`stock` 被设为 **1**（DB 与 Redis 都设为 1）；准备 20 个不同用户的 token。
- **步骤**：
  1. `redis-cli SET seckill:stock:{voucherId} 1 KEEPTTL`；`UPDATE tb_seckill_voucher SET stock = 1 WHERE voucher_id = {voucherId};`；`redis-cli DEL seckill:order:{voucherId}`。
  2. 20 个并发请求，每个用**不同**的 `authorization`。
  3. 等 5 秒后执行校验 SQL/命令（见下）。
- **预期结果**：
  - **恰好 1 个**响应 `{"success":true,"data":<orderId>}`；其余 19 个都是 `{"success":false,"errorMsg":"库存不足"}`（**不能出现 500**，**不能出现"不能重复下单"** —— 不同用户不该撞一人一单）。
  - `SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = {voucherId};` = **1**。
  - `SELECT stock FROM tb_seckill_voucher WHERE voucher_id = {voucherId};` = **0**，**绝不能为负**。
  - `redis-cli GET seckill:stock:{voucherId}` = **`"0"`**（不能是 `-1`）。
  - `redis-cli SCARD seckill:order:{voucherId}` = **1**。
  - `redis-cli XPENDING stream.orders g1 c1` = `0`。
  - 全局超卖判定（见 3.4 的标准 SQL）通过。
- **覆盖代码点**：`seckill.lua` 步骤 2+4 的原子性（`GET` 判库存与 `INCRBY -1` 在同一个脚本里，不可能出现"两个请求都看到 1"）；`createVoucherOrder` 的 `UPDATE ... WHERE stock > 0` 二次闸门（`LambdaUpdateWrapper.gt(SeckillVoucher::getStock, 0)`）。

#### J3 未带 token 抢购 → HTTP 401 而不是 500 —— P0

- **前置**：无。
- **步骤**：
  1. ApiPost 里**删掉** `authorization` 头（或设为空）。
  2. `POST /voucher-order/seckill/{voucherId}`。
  3. 再用一个**伪造的** token（如 `authorization: fake-token-123`）重复一次。
- **预期结果**：
  - 两种情况都返回 HTTP **401**，响应体为空（不是 `Result` 结构）。
  - **不能是** 500：`seckillVoucher` 第一行就是 `UserHolder.getUser().getId()`，如果拦截器失效会让它抛 NPE → 500。401 说明 `LoginInterceptor` 正常工作。
  - Redis / DB 无任何变化。
- **覆盖代码点**：`LoginInterceptor.preHandle` 的 `response.setStatus(401); return false;`；`MvcConfig` 里 `/voucher-order/**` **没有**被放行。

### 2.12 缓存与 TTL（K 组）

#### K1 三类 key 的 TTL 落在期望区间 —— P1

- **前置**：`{voucherId}` 正常建券（库存 100、`endTime = E`），且已经至少成功抢过一单（这样 `seckill:order` 才存在）。
- **步骤**：
  1. 记录 `E`（`select UNIX_TIMESTAMP(end_time)*1000 from tb_seckill_voucher where voucher_id={voucherId};`）。
  2. `redis-cli TTL seckill:stock:{voucherId}` / `TTL seckill:order:{voucherId}` / `TTL seckill:meta:{voucherId}`。
  3. 与 `(E - now)/1000` 比对。
- **预期结果**：
  - `TTL(stock)` ∈ `[ (E-now)/1000 - 5 , (E-now)/1000 + 1 ]`。
  - `TTL(order)` 与 `TTL(stock)` **相差不超过 2 秒**（都对齐 `endTime`：stock 用 `Duration.ofMillis(ttl)` 相对设置，order 用 `EXPIREAT floor(end/1000)` 绝对设置，**秒截断会让 order 略早 ≤1 秒**）。
  - `TTL(meta)` = `TTL(stock) + 86400 ± 5`。
  - `TYPE` 分别严格为 `string` / `set` / `hash`。
- **覆盖代码点**：`setIfAbsent(stockKey, ..., Duration.ofMillis(ttl))`；`expireAt(metaKey, end+1d)`；`seckill.lua` 的 `EXPIREAT orderKey math.floor(endTime/1000)`。

#### K2 stock TTL 到期后 key 自动回收、抢购返回"库存不足" —— P1（需人工）

- **前置**：能构造极短 TTL 的券（正常建券要求 `endTime` 在未来，最短可以设成 1~2 分钟后）。
- **步骤**：
  1. 建一张券：`endTime` = 当前时间 +2 分钟，`stock = 5`。
  2. 立刻抢一次 → 应当成功。
  3. 等 `endTime` 过去后再 `redis-cli GET/TTL seckill:stock:{voucherId}`。
  4. 再抢一次。
  5. 看展示层 `GET /voucher/list/{shopId}`。
- **预期结果**：
  - `endTime` 过后，`seckill:stock:{voucherId}` **自动消失**（`GET` 返回 `(nil)`、`EXISTS` = 0）；`seckill:meta:{voucherId}` **仍然存在**（多留 1 天）；`seckill:order:{voucherId}` 也应消失（`EXPIREAT` 到同一时刻）。
  - 再抢：`{"success":false,"errorMsg":"库存不足"}`（**不是**"秒杀已结束" —— 因为 `stock` 没了，Lua 在 `if stock then` 就跳过了时间判断，直接撞库存闸门）。这是**预期行为**，也是"库存 key 既当库存又当活动有效性标志"的设计后果，如实记录。
  - 展示层：该券 `stock` = **`0`**（key 不存在 → 按售罄展示）。
- **覆盖代码点**：`preheatSeckillVoucher` 的 `Duration.ofMillis(ttl)`；`seckill.lua` 的 `if stock then` 守卫；`queryVoucherOfShop` 的 `setStock(0)` 分支。
- **[必须人工确认]** 需要真实等待 2 分钟以上，`TTL` 与过期是 Redis 自身语义，无法靠断言加速；只能人工执行并记录实际时间。

---

## 3. 性能与压力测试

### 3.1 三选一：工具对比与选型

| 工具 | 适合场景 | 关键能力 | 参数化多用户 token | 结论 |
| --- | --- | --- | --- | --- |
| **JMeter 5.5** | 需要线程组编排、CSV 参数化、聚合报告、断言、结果落盘 | `CSV Data Set Config`、`Aggregate Report`、`Response Assertion` | CSV 每行一个 token，`Sharing mode = All threads` | **推荐**（本方案主用） |
| wrk / wrk2 | 单 URL 极限 QPS、低开销压 Redis/Lua 层 | 高并发、Lua 脚本可自定义请求与统计 | 用 wrk 的 Lua 脚本从数组里取 token | 适合"纯 Lua 预检吞吐"场景的补充 |
| ApiPost 批量/自动化 | 少量并发（≤50）、快速验证 | 可视化、直接看响应体 | 每个用户建一个用例或改 Header | 只做功能级并发（J1/J2），不做容量压测 |

**JMeter 环境准备**

```bat
:: 需要 JDK 8+；启动 GUI（只用于编排，压测用 CLI 模式）
set JMETER_HOME=D:\tools\apache-jmeter-5.5
%JMETER_HOME%\bin\jmeter.bat
:: 命令行压测（推荐，GUI 自身开销大）
%JMETER_HOME%\bin\jmeter.bat -n -t seckill.jmx -l result.jtl -e -o report -Jthreads=200 -Jrampup=10 -Jloops=50
```

**JMeter 调优基线（避免压测机先成为瓶颈）**

| 项 | 建议值 | 原因 |
| --- | --- | --- |
| `jmeter.bat` 的 `HEAP` | `-Xms2g -Xmx2g` | 默认 1g 在 200 线程 + 结果收集时会 GC 抖动 |
| 结果收集 | **只存统计**，不存响应体（`jmeter.save.saveservice.response_data=false`） | 存 body 会把压测机磁盘打满 |
| 监听器 | CLI 模式**不要**挂 `View Results Tree` | 它会把每个响应都缓存在内存 |
| 断言 | 只在需要时加 `Response Assertion`（匹配 `success` 字段） | 断言本身消耗 CPU |
| HTTP 客户端 | 勾选 `Use Keep-Alive`，`Implementation: HttpClient4` | 复用连接，避免 TIME_WAIT 打满 |

### 3.2 场景一：纯 Lua 预检吞吐（抢空库存后的请求）

**目的**：测量 Redis + Lua 这一层的吞吐上限，把 DB 与异步落库完全排除在关键路径之外。

- **线程组**：`Threads = 500`，`Ramp-up = 10s`，`Loop Count = 100`（共 50000 请求），`Same user on each iteration` 勾选。
- **前置构造**：`redis-cli SET seckill:stock:{voucherId} 0 KEEPTTL` —— 库存为 0，所有请求都在 Lua 第 2 步直接 `return 1`，**不写 stream、不落库、不碰 DB**。
- **请求**：`POST /voucher-order/seckill/{voucherId}`，Header `authorization: <一个固定 token>`。
- **断言**：响应含 `"errorMsg":"库存不足"`。
- **关注指标**：`Throughput`（QPS）、`Average`、`P99`、`Error %`。
- **预期**：这是全链路的**性能上限**（只有一次 `EVALSHA` + 序列化）。
- **判定标准**：`Error % = 0`；QPS 应显著高于场景二；P99 主要由压测机和 Redis 单线程决定。
- **Redis 侧同步观察**（另开窗口）：
  ```bash
  redis-cli INFO commandstats | findstr evalsha
  redis-cli --latency-history -i 1
  redis-cli INFO stats | findstr instantaneous_ops_per_sec
  ```

### 3.3 场景二：抢真实库存（100 库存 / 5000 并发）

**目的**：测量**真实业务链路**——Lua 预扣 + `XADD` + 异步落库 + DB 扣减与插入。

- **前置构造**：
  ```sql
  UPDATE tb_seckill_voucher SET stock = 100 WHERE voucher_id = {voucherId};
  DELETE FROM tb_voucher_order WHERE voucher_id = {voucherId};
  ```
  ```bash
  redis-cli SET seckill:stock:{voucherId} 100 KEEPTTL
  redis-cli DEL seckill:order:{voucherId}
  redis-cli XLEN stream.orders            # 记录基线
  ```
- **线程组**：`Threads = 5000`，`Ramp-up = 20s`，`Loop Count = 1`，`Same user on each iteration` **不勾**（每次迭代取 CSV 的下一行 → 每个请求一个不同用户，这才是真正的"5000 并发抢库存"；若 CSV 只有 20 个用户，则 5000 个请求会重复用这 20 个用户，`不能重复下单` 会大量出现，**必须按 3.3.1 造足够用户**）。
- **请求**：同场景一。
- **响应断言**：
  - `success:true` 的响应数必须 **恰好 ≤ 100**（有 100 库存）。
  - `success:false` 的错误只能是 `库存不足` / `不能重复下单`，**不能出现 500 或空响应**。
- **关注指标**：QPS、P95/P99、`Error %`（含业务失败的话要分开统计"技术错误率"与"业务拒绝率"，二者语义完全不同）。
- **判定标准（硬性）**：
  1. **技术错误率（5xx / 连接失败 / 超时）必须 = 0%**。
  2. `success:true` 的数量 ≤ 100，且 **= DB 订单数 = Redis 扣减量**。
  3. 无超卖（见 3.4）。
  4. P99 < 200ms（内网单机、无落库阻塞的合理目标；可按实际调整）。

#### 3.3.1 CSV 参数化多用户 token 的做法

**步骤 1：批量造用户并导出 token**

```sql
-- 取出测试用户（手机号连续，便于脚本循环）
SELECT id, phone FROM tb_user WHERE phone LIKE '139000000%' ORDER BY phone;
```

```bash
# 逐个用户走验证码登录（PowerShell 循环；把手机号换成实际值）
$phones = 1..20 | ForEach-Object { "139000000{0:D2}" -f $_ }
foreach ($p in $phones) {
    Invoke-RestMethod -Method Post "http://127.0.0.1:8088/user/code?phone=$p" | Out-Null
    $code = (redis-cli GET "login:code:$p").Trim()
    $resp = Invoke-RestMethod -Method Post "http://127.0.0.1:8088/user/login" `
        -ContentType "application/json" -Body (@{phone=$p; code=$code} | ConvertTo-Json)
    "$p,$($resp.data)" | Add-Content -Encoding UTF8 tokens.csv
}
```

**步骤 2：CSV 文件格式**（`tokens.csv`，**不带表头行**或按需勾 `Ignore first line`）

```
13900000001,4f3a2b1c9d8e7f6051423324150617283
13900000002,5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d
13900000003,...
```

**步骤 3：JMeter 里的 `CSV Data Set Config` 配置**

| 字段 | 值 |
| --- | --- |
| Filename | `D:\ideacode\hm-dianping\tokens.csv`（**绝对路径**，相对路径相对 JMeter 启动目录，极易踩坑） |
| File encoding | `UTF-8` |
| Variable Names | `phone,token` |
| Delimiter | `,` |
| Allow quoted data? | `False` |
| Recycle on EOF? | `True` |
| Stop thread on EOF? | `False` |
| **Sharing mode** | `All threads` |
| **Per Thread (user)?** | `False`（让不同线程拿到不同 token） |

**步骤 4：HTTP 请求里引用变量**

| 组件 | 配置 |
| --- | --- |
| `HTTP Request` → `Server Name` | `127.0.0.1` |
| `Port Number` | `8088` |
| `Method` | `POST` |
| `Path` | `/voucher-order/seckill/{voucherId}` |
| `HTTP Header Manager` | `authorization` = `${token}` |
| `Response Assertion` | `Response Field to Test = Text Response`；`Pattern Matching Rules = Contains`；Patterns = `"success":true`（仅用于单独统计成功数，推荐**不勾** `Assertion` 的失败即错误，避免业务拒绝被算成技术错误） |

**步骤 5：token 过期处理**

`login:token:{token}` 的 TTL 是 **30 分钟**，且每次带 token 的请求都会刷新（`RefreshTokenInterceptor`）。因此：

- 压测**必须在拿到 token 后 30 分钟内开始**；
- 压测期间只要请求持续，token 就一直活着（会被刷新）；
- 若中途大量请求变成 **401**，说明 token 失效或 CSV 读错列 —— 立刻停压测重新生成 CSV，**不要**把 401 算进 QPS 一起统计。

### 3.4 场景三：异步落库能力的积压测试

**目的**：找出"Redis 预扣"与"DB 落库"之间的生产能力差，量化积压与回落时间。

- **构造**：`stock = 100000`（故意给超大库存，让 Lua 侧几乎不拒绝请求）；`Threads = 100`，`Ramp-up = 10s`，`Loop Count = 500`（共 50000 请求，**每个请求一个不同用户**，否则会被"一人一单"挡掉）。
- **观察命令**（压测期间每 1 秒采样一次，可用一个后台窗口循环执行）：

```bash
redis-cli XLEN stream.orders              # 积压深度（stream 里的总条目数）
redis-cli XPENDING stream.orders g1 c1    # 未被 ACK 的消息数（真正的待落库量）
redis-cli XINFO GROUPS stream.orders      # lag / pending 字段
```

```sql
-- 落库进度（每秒采样）
SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = {voucherId};
SHOW PROCESSLIST;                          -- 是否有长时间运行的 INSERT/UPDATE
SHOW STATUS LIKE 'Threads_connected';
SHOW STATUS LIKE 'Threads_running';
SHOW STATUS LIKE 'Innodb_row_lock_waits';  -- 行锁等待（唯一索引冲突会体现为锁等待）
```

- **关注指标**：
  - `XLEN` 的**峰值**与**回落时间**（从停止发压到 `XPENDING` 回到 0 的耗时）；
  - `XPENDING` 峰值（= 积压未落库量，能直接换算成"最终一致性延迟"）；
  - 消费速率（订单数/秒）——单线程消费者 + `count(1)` + `block(1s)` 的吞吐上限；
  - Redis 内存增长（`INFO memory` → `used_memory_human`，stream 条目在 XACK 后**不会释放**，只有 `XDEL`/`XTRIM` 才会）。
- **判定标准**：
  - `XLEN` 峰值不应导致 Redis `maxmemory` 触发淘汰（若配了 `maxmemory-policy`，淘汰掉 `seckill:stock` 会直接导致超卖 → **必须确认 Redis 没有开启会淘汰 key 的策略，或用 `noeviction`**）。
  - 回落时间应可接受（例如 50000 单在 5 分钟内消费完 ≈ 167 单/秒）；若远超预期，说明单线程消费是瓶颈。
  - `XPENDING` 最终必须回到 0。
- **配套改进观察点（不在本次改动范围，仅记录）**：批量消费（`count(N)` + 批量落库）与 `XTRIM` 都没做 —— 见第 6 章。stream 条目**永久累积**，长期运行必须加 `XTRIM MINID` 或定期归档，否则 Redis 内存单调增长。

### 3.5 压测判定标准汇总（每轮压测后必查）

```sql
-- ① 是否超卖：订单数 vs 总库存/已放量
SELECT voucher_id, COUNT(*) AS sold FROM tb_voucher_order GROUP BY voucher_id;
SELECT voucher_id, stock  AS db_stock FROM tb_seckill_voucher WHERE voucher_id = {voucherId};
--   判定：db_stock >= 0（绝不能为负）；db_stock + sold <= 初始库存（不能超卖）
--   注意：Redis 预扣与 DB 落库是最终一致，压测刚结束时 db_stock + sold < 初始库存 是正常的（少卖），
--         但 db_stock + sold > 初始库存 就是超卖，属 P0 缺陷。

-- ② 库存绝不能为负（任何时刻）
SELECT voucher_id, stock FROM tb_seckill_voucher WHERE stock < 0;   -- 必须空结果

-- ③ 一人一单是否被破坏（压测期间用重复用户时会命中）
SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order
GROUP BY user_id, voucher_id HAVING c > 1;                          -- 必须空结果

-- ④ Redis 与 DB 的偏差是否收敛
--   Redis 剩余库存 + DB订单数 应趋近 初始库存 - 未被消费的消息数
```

```bash
redis-cli GET seckill:stock:{voucherId}          # 判定：>= 0，绝不能是负数
redis-cli SCARD seckill:order:{voucherId}        # 判定：= Redis 扣减掉的库存数
redis-cli XPENDING stream.orders g1 c1           # 判定：压测停止后必须回落到 0
redis-cli XLEN stream.orders                     # 判定：不再增长（条目不会自动删，长期需 XTRIM）
redis-cli INFO memory | findstr used_memory_human
redis-cli INFO stats  | findstr evicted_keys     # 判定：必须为 0（有淘汰就可能丢 key → 超卖）
redis-cli INFO commandstats | findstr -i "evalsha xadd incrby sadd"
```

| 指标 | 目标（内网单机，可按实机调整） | 判定 |
| --- | --- | --- |
| QPS（场景一，纯 Lua） | ≥ 5000 | 低于则先怀疑压测机或 Redis 配置 |
| QPS（场景二，真实抢券） | 按实机基线记录，不设硬指标 | 关注 P99 与错误率 |
| P99 延迟（场景二） | < 200ms | 超过先看 Redis `SLOWLOG` |
| 技术错误率（5xx/超时/连接失败） | **0%** | 任何非 0 都要定位 |
| 业务拒绝率 | 允许（库存不足/不能重复下单） | 必须与"技术错误"分开统计 |
| 超卖 | **必须 0** | 任一超卖即 P0 缺陷 |
| DB `stock` | **>= 0** | 出现负数即 P0 缺陷 |
| `evicted_keys` | **0** | 非 0 说明 Redis 在淘汰 key（会丢库存 key → 超卖风险） |
| Redis CPU | < 80% 单核 | 单线程模型，CPU 打满就是瓶颈 |
| MySQL 连接数 | < `max_connections` 的 70% | 连接池 `max-active=10`（Redis 侧），MySQL 侧看 HikariCP 默认 10 |

### 3.6 如何判断瓶颈在哪一层

按"响应时间从请求进入应用开始"逐层切分，用下面的信号定位。

| 层 | 采集命令 / 手段 | 瓶颈信号 | 对策方向 |
| --- | --- | --- | --- |
| **压测机** | JMeter CLI 的 `Active Threads`、压测机 `Get-Counter '\Processor(_Total)\% Processor Time'`；`netstat -an \| findstr 8088 \| measure` | 压测机 CPU 打满、端口大量 TIME_WAIT | 加压测机、开 Keep-Alive、减少监听器 |
| **Tomcat / 应用** | JMeter 的 `Latency` vs `Connect Time`；应用日志里的耗时 | `Connect Time` 正常但 `Latency` 高 → 应用侧 | 看线程栈 |
| **Redis（最可能的瓶颈）** | `redis-cli SLOWLOG GET 25`（慢查询，阈值 `slowlog-log-slower-than`，默认 10ms）；`redis-cli INFO commandstats`（各命令调用次数与耗时）；`redis-cli --latency-history -i 1`；`redis-cli INFO cpu` | `SLOWLOG` 里出现 `evalsha`；`commandstats` 里 `evalsha` 的 `usec_per_call` 高；Redis CPU 单核 100% | Redis 单线程是硬上限 → 拆 key 分片、减少脚本里的命令数（当前 1 次 GET + 2 次 HGET + 1 SISMEMBER + INCRBY + SADD + EXPIREAT + XADD ≈ 7 次调用） |
| **MySQL** | `SHOW PROCESSLIST;`（看 `State` 长时间停留的 `Sending data` / `update` / `Waiting for lock`）；`SHOW ENGINE INNODB STATUS\G`（看 `LATEST DETECTED DEADLOCK`、锁等待）；`SHOW STATUS LIKE 'Innodb_row_lock_time_avg'`；`SHOW STATUS LIKE 'Threads_running'` | 大量 `Waiting for lock`（唯一索引冲突导致的行锁等待）、`Threads_running` 持续 > CPU 核数 | 唯一索引冲突在并发下会走锁等待，属正常成本；批量落库/降低单条事务时长 |
| **消费线程（单线程）** | `redis-cli XLEN stream.orders` / `XPENDING` 持续增长不回落；`jstack <pid> > thread.txt` 后搜 `VoucherOrderHandler` / `pool-` 线程 | `XLEN` 单调上涨、回落慢 → 消费能力不足（单线程 + `count(1)` + 1s block） | 批量消费（`count(N)`）+ 批量落库；或按 userId 拆多个消费者 |
| **连接池** | `SHOW STATUS LIKE 'Threads_connected'`；应用日志里的连接超时 | 连接数打满、`Unable to get connection` | 调大 HikariCP / Lettuce pool（当前 `max-active=10`） |
| **JVM** | `jstack <pid> > thread.txt`；`jstat -gcutil <pid> 1000 10`；`jcmd <pid> GC.heap_info` | 线程栈里大量线程卡在 `SocketRead`（等 Redis/MySQL）；GC 频繁且 `FGCT` 高 | 加大堆、检查大对象（stream 结果集） |

**一步步定位的标准流程**

1. 先看 **JMeter 聚合报告的 `Error %` 与 `P99`** —— 错误率高先解决错误，不要先优化延迟。
2. 若 P99 高但 Redis CPU 低 → 查 `SLOWLOG`；若 `SLOWLOG` 干净 → 查 MySQL `SHOW PROCESSLIST`。
3. 若 Redis CPU 接近 100% → 瓶颈在 Redis（Lua 层），此时提高并发只会让延迟线性恶化。
4. 若 Redis/MySQL 都健康但 QPS 上不去 → 查**应用线程栈**（`jstack`），看是 Tomcat 线程池满（`max-threads` 默认 200）还是卡在连接池。
5. 若接口很快但订单迟迟不落库 → 这是**消费线程瓶颈**，用 `XLEN`/`XPENDING` 曲线判断，与接口 QPS 无关。

**采集模板（压测时另开一个窗口，每秒一行）**

```bash
# Windows PowerShell：每秒采样一组关键指标
while ($true) {
    $ts = Get-Date -Format 'HH:mm:ss'
    $xlen = redis-cli XLEN stream.orders
    $pend = (redis-cli XPENDING stream.orders g1 c1 | Select-Object -First 1)
    $stk  = redis-cli GET seckill:stock:{voucherId}
    $mem  = (redis-cli INFO memory | Select-String 'used_memory_human')
    "$ts xlen=$xlen pending=$pend stock=$stk $mem"
    Start-Sleep -Seconds 1
}
```

### 3.7 实测结果（2026-12-09，单机）

> 本节是**真实跑过一轮的数据**，用来校准 §3.2~§3.4 里的预期值。所有数字只在下面这套环境下成立，**不能当作容量承诺**；判定标准仍然是 §3.5 的两条硬指标 —— 超卖必须 0、DB 库存不得为负。

**环境**

| 项 | 值 |
| --- | --- |
| 机器 | 单机。压测机、应用、MySQL、Redis **全在同一台机器上**，互相争抢 CPU 与 IO |
| JDK | 21.0.6（`D:\java\Java\jdk-21`） |
| 应用 | Spring Boot 2.3.12.RELEASE，以 `java -cp target\classes;<依赖>` 直接启动，Tomcat 监听 8088 |
| MySQL / Redis | MySQL 8.0（3306，库 `hmdp`）/ Redis 6379 |
| 压测工具 | JMeter 5.6.3 非 GUI：`jmeter.bat -n -t plan.jmx -l result.jtl`，结果用 XML 格式并开启 `response_data`，便于按响应体分类 |
| 数据规模 | 承接压测时 `tb_voucher_order` 仅 1000+ 行，表极小，MySQL 侧几乎无压力 |
| 网络 | 127.0.0.1 回环，**零网络延迟**，所以 RT 偏乐观 |

压测账号准备：直接在 Redis 里种 token（`HSET login:token:{token} id {userId}` + `EXPIRE`），不逐个走验证码登录 —— `RefreshTokenInterceptor` 只要求这个 hash 存在且带 `id` 字段。本次预置 1000 个不同用户。

---

**场景一：防超卖（库存 200，1000 次请求，1000 个不同用户）**

线程配置：200 线程 × 5 循环，ramp-up 5 秒；`tokens.csv` 提供 1000 行互不相同的 token。

| 观测点 | 期望 | 实测 | 结论 |
| --- | --- | --- | --- |
| HTTP 层错误数 | 0 | **0** | ✅ |
| `success:true` 次数 | = 库存 = 200 | **200** | ✅ 与库存严格相等 |
| 返回「库存不足」 | 800 | **800** | ✅ 200 + 800 = 1000 |
| 其他返回码（2/3/4/null） | 0 | **0** | ✅ 没有误触发时间闸门与重复下单 |
| `tb_voucher_order` 该券行数 | 200 | **200** | ✅ **无超卖** |
| `COUNT(DISTINCT user_id)` | 200 | **200** | ✅ 一人一单 |
| `tb_seckill_voucher.stock` | 0 | **0** | ✅ 未出现负数 |
| Redis `seckill:stock:{id}` | 0 | **0** | ✅ Java 与 DB 两侧一致 |
| Redis `SCARD seckill:order:{id}` | 200 | **200** | ✅ 已购集合与订单数对齐 |

延迟：avg **11ms** / p50 **4ms** / p90 **24ms** / p99 **211ms** / max 211ms。这个场景里请求大多走「库存不足」快速分支，延迟偏低是预期内的。

---

**场景二：一人一单（30 用户 × 每人 4 路并发 = 120 请求）**

线程配置：120 线程 × 1 循环，ramp-up 2 秒；`tokens_dup.csv` 按 `t0001 t0001 t0001 t0001 t0002 ...` 排列，**故意让同一用户的 4 个请求真正并发**，用来打穿「4 个线程同时通过 `SISMEMBER`」的窗口，检验 DB 唯一索引这最后一道防线。

| 观测点 | 期望 | 实测 | 结论 |
| --- | --- | --- | --- |
| HTTP 层错误数 | 0 | **0** | ✅ |
| `success:true` 次数 | = 用户数 = 30 | **30** | ✅ 每个用户恰好 1 单 |
| 返回「不能重复下单」 | 90 | **90** | ✅ |
| 其他返回码 | 0 | **0** | ✅ |
| `tb_voucher_order` 行数 | 30 | **30** | ✅ |
| `COUNT(DISTINCT user_id)` | 30 | **30** | ✅ **无一行重复** |

> 补充：同一用户 4 路并发下，三层防护的命中情况是——Lua 的 `SISMEMBER` 挡掉绝大多数，剩下的窗口由应用层 `count` 预检和 `uk_user_voucher` 唯一索引兜底。本次 90 次重复全部被挡在 Lua 层，**唯一索引这层没有被触发**（日志里没有 `DuplicateKeyException`），说明约束存在但未被打到，属于"防线就位、未承压"。

---

**场景三：吞吐与异步落库（库存 100000，1000 请求，1000 个不同用户）**

全部请求走成功路径（Lua 预检 + `INCRBY` + `SADD` + `XADD` 全执行），用来观察端到端能力与消费线程能否跟上。

| 指标 | 实测 |
| --- | --- |
| 成功率 | **1000 / 1000（100%）** |
| 请求耗时窗口 | **1.58 秒** |
| 峰值吞吐 | **674.5 QPS**（JMeter 单秒统计） |
| 全程平均吞吐 | 约 630 QPS（含 2 秒 ramp-up，被拉低） |
| avg RT | **18.8ms** |
| p50 / p90 / p95 / p99 | **4ms / 59ms / 86ms / 125ms** |
| max | 134ms |
| `tb_voucher_order` 落库行数 | **1000** |
| `COUNT(DISTINCT user_id)` | **1000** |
| 应用日志中的 ERROR / 消息丢弃 | **0** |

**异步链路判定**：1000 条消息全部落库、无丢失、无重复、无「订单消息重试4次仍失败，已丢弃」。压测结束后 `XLEN stream.orders` 与 `XPENDING` 均回落，说明单线程消费组在当前量级下跟得上。

---

**一个真实的容量边界发现（瞬时建连）**

场景二第一次用 `ramp_time = 0`（200 线程瞬时齐发）时，**97 个请求报 `Connection refused`**，JMeter 侧是 `HttpHostConnectException: Connect to 127.0.0.1:8088 failed`，应用侧没有任何异常日志。

判断：不是代码问题，是**瞬时 200 个 TCP 连接把 Tomcat 的 accept 队列打满**（`accept-count` 默认 100，`max-connections` 默认 8192）。把 `ramp_time` 改成 2 秒后，同样的 120 个请求 0 错误。

结论：**接口本身扛得住这个并发，但瞬时新建连接数有硬上限**。压测如果要做"同一时刻齐发"，ramp-up 不要设 0，否则测出来的是 accept 队列而不是业务能力。

---

**这些数字怎么用（防止写进简历后被打穿）**

可以写、也经得起追问的是**验证性质**的结论：

- 库存 200 的券在 1000 次并发请求下，最终落库 200 单、200 个不同用户、库存归零，**无超卖**
- 30 个用户各 4 路并发，**每人仅成功 1 单，无重复下单**
- 1000 条消息投递后异步落库 **1000 单，无丢失、无丢弃**

不要写、也答不上来的是**吞吐承诺**（"支持 670 QPS"）。因为：单机同机自压、零网络延迟、表只有千行级、没有做长稳压测、没有单独观测 Redis CPU 与 MySQL 锁等待。面试官只要问一句"你压到瓶颈了吗、瓶颈在哪一层、数据库多大"就会穿帮。真要给容量数字，按 §3.6 的流程把 Redis CPU、`SLOWLOG`、`XPENDING` 曲线一并采出来再说。

---

**测后清理（与 §1.7 对应）**

```sql
-- 删掉本次压测产生的 4 张券及其订单（16/17/18/19 为本次实测的券 id，按实际值替换）
DELETE FROM tb_voucher_order WHERE voucher_id BETWEEN 16 AND 19;
DELETE FROM tb_seckill_voucher WHERE voucher_id BETWEEN 16 AND 19;
UPDATE shop SET sold = sold - (SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id BETWEEN 16 AND 19) WHERE id = 1;
DELETE FROM tb_voucher WHERE id BETWEEN 16 AND 19;
```

```bash
# Redis：清掉这 4 张券的库存/元信息/已购集合，以及压测用的 1000 个假 token
redis-cli EVAL "for _,id in ipairs({'16','17','18','19'}) do redis.call('DEL','seckill:stock:'..id,'seckill:meta:'..id,'seckill:order:'..id) end return 1" 0
# token 有 30 分钟 TTL，可以等它自然过期；要立刻清就用：
# redis-cli --scan --pattern 'login:token:t*' | xargs -r redis-cli DEL
```

---

## 4. 异常与容灾测试

每条用例格式：**注入方式 → 预期行为 → 是否可接受 → 改进建议**。全部为**人工执行**。

### R1 Redis 宕机（秒杀不可用，但不超卖）

| 项 | 内容 |
| --- | --- |
| 注入方式 | 压测/单测进行中，`redis-cli SHUTDOWN NOSAVE`（或停 Redis 服务），持续 30 秒后恢复；期间与之后各发若干秒杀请求 |
| 预期行为 | ① 抢购请求 **HTTP 500**，日志 `Lua脚本执行失败` + `RedisConnectionFailureException`（`seckillVoucher` 的 `catch (Exception e) { log.error("Lua脚本执行失败"); throw new RuntimeException(e); }`）；② 登录接口也 500（验证码/token 都依赖 Redis）；③ **DB 侧无任何写入 → 不超卖**；④ Redis 恢复后：`seckill:stock` 等 key 视持久化配置而定，若用的是无持久化实例，**库存 key 全部丢失** → 抢购返回 `库存不足`（少卖）；⑤ 消费线程会因 `XREADGROUP` 失败反复打 `处理订单异常`（ERROR）+ `读取pendingList异常`，**但不会退出 `while(true)`** |
| 是否可接受 | **可接受**（已知取舍："Redis 挂掉/未预热时该券秒杀不可用但不超卖"）。⚠️ 但需要确认一个前提：**Redis 必须配持久化（AOF/RDB）或接受重启后库存 key 丢失**。若库存 key 丢失后有运维把它"重新预热"回满，就会**超卖** |
| 改进建议 | ① 接口层对 Redis 异常做降级（返回友好的"服务繁忙"而不是 500）；② Redis 配 AOF（`appendonly yes`）+ 主从/哨兵；③ 增加"库存 key 缺失即视为活动不可用"的显式标记 key（避免误预热回满）；④ 加熔断（Resilience4j / Sentinel）避免雪崩 |

### R2 MySQL 宕机（Redis 仍接受、落库失败并重试到丢弃）

| 项 | 内容 |
| --- | --- |
| 注入方式 | 运行中停 MySQL（或 `net stop mysql`）；先灌 1 条合法消息 + 1 条毒消息，观察 30 秒；期间继续发秒杀请求；然后恢复 MySQL |
| 预期行为 | ① 秒杀**接口照常返回 `success:true` + orderId**（Lua 只依赖 Redis）→ **用户看到"抢购成功"但订单进不了 DB**；② 消费线程每条消息都会失败：`createVoucherOrder` 抛数据库异常 → 外层 `log.error("处理订单异常", e)` → 进 `handlePendingList`；③ 每条消息按 1 秒一轮重试，**第 4 次投递即被 XACK 丢弃**并打 `订单消息重试4次仍失败，已丢弃`；④ MySQL 恢复后：被丢弃的订单**永久丢失**（Redis 已扣库存），表现为**少卖 + Redis 与 DB 不一致**；⑤ 期间用户点了"抢购"但查不到订单 |
| 是否可接受 | **部分可接受，但风险高**：不超卖（DB 没写入），但**已在 Redis 扣库存并返回成功的用户会丢单**。3 次 / 约 3 秒的重试窗口对短时抖动够用，对分钟级故障完全不够 |
| 改进建议 | ① 提高 `SECKILL_ORDER_MAX_RETRY` 或引入"按失败原因分级"（DB 不可用 → 不丢弃，长退避等待；业务性异常 → 快速丢弃）；② 增加**对账自愈任务**（定期比对 `seckill:order` 集合/stream 与 DB 订单，补落库或回滚 Redis 库存）—— 当前未实现（第 6 章）；③ 消息落地前增加"死信 stream"（丢弃前 `XADD stream.orders.dlq`）以便人工补偿 |

### R3 消费线程崩溃（线程内异常 / 线程被杀）

| 项 | 内容 |
| --- | --- |
| 注入方式 | ① 用 `jstack` 找到 `pool-*-thread-1`（`VoucherOrderHandler` 所在线程），在 IDEA Debug 里 `Stop` 该线程；或用 Arthas `thread -n 1` / `tt` 观察；② 更简单的注入：临时把 `stream.orders` 的消费组删掉（`XGROUP DESTROY`）制造持续的 `NOGROUP` |
| 预期行为 | ① 若线程被**杀掉**（`Thread.stop`/被中断后退出）：`SECKILL_ORDER_EXECUTOR` 是 `Executors.newSingleThreadExecutor()`，任务 `submit` 后**没有重启机制**，线程死亡 = **消费永久停止**（`XLEN` 单调上涨、订单永不落库，接口仍一直"成功"）；② 若只是**抛异常**：外层 `catch (Exception e) { log.error("处理订单异常", e); handlePendingList(); }` 会兜住，**线程存活并继续**；③ `NOGROUP` 情形：每轮 `XREADGROUP` 失败 → `处理订单异常` + 进 `handlePendingList` → `读取pendingList异常`（ERROR）→ `break` → 回到外层循环，**无限刷错误日志但线程不退出** |
| 是否可接受 | **异常可接受（有兜底），线程真死不可接受**（当前没有监控会发现它） |
| 改进建议 | ① 用 `ScheduledExecutorService` 或带重试的循环（`try/catch(Throwable)` 包住 `while(true)` 的每一轮）保证线程永不退出；② 加 `@PreDestroy` 优雅停机 + 就绪探针；③ 加**积压告警**：`XLEN stream.orders` 或 `XPENDING` 超过阈值即报警（这是发现"消费停了"最直接的指标）；④ 消费进度上报到监控（Micrometer） |

### R4 应用重启（消息是否丢 / PEL 是否重放）

| 项 | 内容 |
| --- | --- |
| 注入方式 | ① 空闲重启（无 pending）：停应用 → 启应用 → 抢一单；② 带 pending 重启：灌一条毒消息，等它被投递 1~2 次，**立刻 kill 应用**（用任务管理器 / `taskkill /F /PID`），再启动；③ 启动过程中持续发压 |
| 预期行为 | ① 空闲重启：`createGroupIfAbsent` 打 INFO `秒杀订单消费组已存在，跳过创建: BUSYGROUP ...`，**无 NOGROUP**，功能正常（用例 G1）；② 带 pending 重启：消息**不会丢**（仍在 PEL，`XPENDING` 可见），但**重启后不会被主动重放** —— 消费线程只读 `>`（新消息），PEL 只在**下一次消费异常**时才被 `handlePendingList` 读取；因此那条 pending 会**一直挂在 PEL 里**，直到下一次异常发生；③ 应用**关闭瞬间**的日志噪音：`Connection closed` / `Pool not open` / `读取pendingList异常`（因为 `@PreDestroy` 停消费线程未加，Lettuce 连接池先被销毁，消费线程还在 `XREADGROUP`）——**属正常**，见第 6 章 |
| 是否可接受 | ① 可接受；② **不太可接受**："消息不丢但也不主动重放"，故障窗口后的 pending 会长期滞留（占用内存、且该订单永远不落库，直到下一次异常把它带出来）。对"重启即恢复"的预期不一致，建议明确记录为已知行为 |
| 改进建议 | ① 启动时（或用一个定时任务）先扫一遍 `XPENDING`：`XPENDING stream.orders g1 - + 100` 有内容就调用一次 `handlePendingList()` 做补偿；② 更好的是引入 **`XAUTOCLAIM`**（Redis 6.2+）认领超时 pending（当前没用）；③ 加 `@PreDestroy` 优雅停机：先停消费线程 → 再销毁连接池 |

### R5 库存不足与超时边界

| 项 | 内容 |
| --- | --- |
| 注入方式 | ① Redis 库存 1、同时 100 并发（用第 3 章场景改造）；② 用 `DEBUG SLEEP`（`redis-cli DEBUG SLEEP 5`）让 Redis 卡 5 秒，观察接口超时行为；③ 让 Lua 脚本执行超过 Lettuce `timeout`（默认 60s，可改 `spring.redis.timeout=100ms` 复现超时） |
| 预期行为 | ① 库存 1 + 100 并发：**恰好 1 成功**，其余 `库存不足`；DB `stock=0`、Redis `"0"`（J2）；② `DEBUG SLEEP`：请求全部阻塞，Redis 恢复后**正常放行** —— 注意 `DEBUG SLEEP` 会阻塞整个 Redis（单线程），**库存判断不会因此失效**（脚本没被执行就没扣减）；③ 客户端超时（`RedisCommandTimeoutException`）：请求 500，但**脚本可能已经在服务端执行成功**（扣了库存、发了消息）→ **用户看到失败但订单会落库**，属于"超时不确定性"，需要在业务上容忍（查询订单接口兜底，但项目没有该接口） |
| 是否可接受 | ① 可接受（核心正确性达标）；② 可接受；③ **不可完全避免，但要记录**：`spring.redis.timeout` 未显式配置，默认较大，超时场景少见；一旦发生，"提示失败但实际成功"是分布式系统的固有结果 |
| 改进建议 | ① 显式配置 Redis 超时（如 `spring.redis.timeout=500ms`）与 Lettuce 重试策略；② 加"查询我的订单"接口，让超时后的用户能自查（当前只能靠日志/DB 排查）；③ 对 `EVALSHA` 加幂等键（当前 orderId 是预生成且唯一，重复执行不会重复扣减，因为 `SISMEMBER`/库存闸门会拦住——**注意：同一次超时重试会再消耗一个 orderId，但不会重复扣库存**） |

### R6 网络抖动

| 项 | 内容 |
| --- | --- |
| 注入方式 | ① Windows 无 `tc`，用 Clumsy（`clumsy.exe`，可注入延迟/丢包/重放）对 `8088` 与 `6379` 的流量注入：延迟 500ms、丢包 10%、乱序；② 或在虚拟机里用 `iptables -A OUTPUT -p tcp --dport 6379 -m statistic --mode random --probability 0.1 -j DROP` |
| 预期行为 | ① 到 Redis 丢包/延迟：部分请求 `RedisCommandTimeoutException` → 500，部分正常；**已执行的脚本仍然生效**；② 到 MySQL 抖动：落库重试（最多 3 次），抖动超过 ~3 秒的消息会被丢弃（R2 的后果）；③ 乱序/重放不会破坏一人一单：`SISMEMBER` + 唯一索引双重保证 |
| 是否可接受 | 可接受（不超卖），但**会产生丢单**（与 R2 同源） |
| 改进建议 | ① Redis 与 MySQL 尽量同机房/低延迟；② 落库失败的重试策略与 R2 的建议一致（分级退避 + 死信 + 对账）；③ 关键接口加超时与重试的**幂等**保护（当前 orderId 唯一 + 唯一索引已基本满足） |

### R7 其他需要观察的异常面（补充）

| 场景 | 注入方式 | 预期行为 | 是否可接受 |
| --- | --- | --- | --- |
| 未预热 + Redis 被清空后抢购 | `redis-cli FLUSHDB` 后立即抢 | `库存不足`；DB 订单表无新增；**不超卖** | 可接受（少卖） |
| 手动删 `seckill:stock` 后展示层 | `DEL seckill:stock:{id}` | 展示层显示 0（售罄），但抢购返回 `库存不足` 而不是 500 | 可接受（I2/B3） |
| 手动删 `seckill:meta` | `DEL seckill:meta:{id}` | **时间闸门失效**，未开始/已结束的券都能抢（E5）→ 一致性缺口 | **需记录风险**：建议把 meta 与 stock 合并成一个 hash 或加"哨兵 field" |
| 手工把 `seckill:order` 清掉 | `DEL seckill:order:{id}` | 同一用户可以再抢；落库由 count 预检/唯一索引拦下（D2/D3）；**Redis 比 DB 多扣 1** | 可接受（少卖不超卖），但要在运维手册里禁止手工删该 key |
| 券被下架（`tb_voucher.status=2`） | `UPDATE tb_voucher SET status=2 WHERE id={id}` | 展示层列表里不出现（SQL 过滤 `status=1`）；但**抢购接口仍可成功**（Lua 不看 status，只看 Redis） | **需记录**：下架不能阻止已预热券被抢，建议下架时同步 `DEL seckill:stock:{id}` |

---

## 5. 回归测试清单（勾选式）

每次改动秒杀链路后按此执行。**P0 必跑**，P1 抽检（改动波及的模块必跑）。

### 5.1 P0 必跑清单

**环境与数据（每次开跑前）**

- [ ] MySQL 活着；`SELECT 1` 通过
- [ ] `SHOW INDEX FROM tb_voucher_order;` 能看到 `uk_user_voucher`
- [ ] `redis-cli ping` = `PONG`；`redis-cli XINFO GROUPS stream.orders` 能看到 `g1`
- [ ] 应用启动日志有 `Tomcat started on port(s): 8088`，且 `秒杀订单消费组` 相关 INFO 出现
- [ ] 已拿到 `{token}`（`GET /user/me` 返回 200）
- [ ] 已记录 `{voucherId}` / `{shopId}` / `{userId}` 实际值，并替换本文档占位符

**预热（`VoucherServiceImpl`）**

- [ ] **B1** 正常建券 → `GET seckill:stock:` = 入参库存，`HGETALL seckill:meta:` 有 `begin`/`end` 毫秒戳，`TTL(meta) - TTL(stock)` ≈ 86400
- [ ] **B2** `stock=0` 建券 → key 存在且为 `"0"`；抢购返回 `库存不足`
- [ ] **B3** 未预热券抢购 → `{"success":false,"errorMsg":"库存不足"}`，HTTP 200（**不是 500**）
- [ ] **B5** `endTime` 在过去 → 接口 `success:true`，`EXISTS seckill:stock:` = 0，日志 `已经结束，不再预热`
- [ ] **B7** `beginTime` 为空 → 日志 `缺少开始时间，本次不写时间闸门`，`EXISTS seckill:meta:` = 0，抢购**放行**
- [ ] **B8** 已扣减库存不被重复预热覆盖（`setIfAbsent` 幂等）

**Lua 返回码与判序（`seckill.lua` / `parseSeckillCode`）**

- [ ] **A1** 成功 → `{"success":true,"data":<orderId>}`；库存 -1；`SISMEMBER` = 1；stream 有新消息
- [ ] **A2** 库存 0 → `库存不足`；库存不变；集合不变；无新消息
- [ ] **A3** 已购 → `不能重复下单`（库存 > 0 的前提下）
- [ ] **A4** `begin` 未来 → `秒杀尚未开始`；库存不变；集合未创建
- [ ] **A5** `end` 过去 + 有库存 → `秒杀已结束`（**不是** `库存不足`）
- [ ] **C1** **库存 0 + 已购用户 → `库存不足`（不是 `不能重复下单`）** ← 判序回归重点
- [ ] **C2** 时间未到 + 有库存 → `秒杀尚未开始`
- [ ] **C3** 时间已过 + 有库存 + 新用户 → `秒杀已结束`

**一人一单三重保障**

- [ ] **D1** Redis 集合拦截 → `不能重复下单`
- [ ] **D2** `DEL seckill:order:` 后重抢 → 接口"假成功"，日志 **INFO** `已有订单，跳过重复建单`，DB 仍 1 行，DB 库存未多扣，`XPENDING` = 0
- [ ] **D3** 绕过 Redis + count → 日志 **INFO** `重复下单，已忽略`（**不是 ERROR**），订单仍 1 行，**正常 ACK 不重试**
- [ ] **D4** 冲突后 `XPENDING` 连续 10 秒为 0，后续正常消息仍落库

**时间闸门边界**

- [ ] **E1** `begin` 未来 → `秒杀尚未开始`
- [ ] **E2** `begin` 过去 → 放行
- [ ] **E3** `end` 未来 → 放行
- [ ] **E4** `end` 过去 → `秒杀已结束`
- [ ] **E5** `DEL seckill:meta:` 后 → 放行（**记录为一致性缺口**）

**异步落库**

- [ ] **F1** 接口返回后 ≤3 秒 DB 可查到订单
- [ ] **F2** `XPENDING stream.orders g1 c1` = 0；`XINFO GROUPS` 的 `pending` = 0
- [ ] **F4** 订单 id 与 stream 的 `id` field 一致；`ID_PREFIX_SECKILL_VOUCHER_ORDER:{date}` 计数递增

**消费组与重启（人工）**

- [ ] **G1** 重启应用 → 日志 `消费组已存在，跳过创建`，**无 NOGROUP**，抢单能落库
- [ ] **G2** `DEL stream.orders` 后启动 → 日志 `创建秒杀订单消费组 stream.orders-g1`，`XINFO GROUPS` 有 `g1`
- [ ] **G3** 带 pending 重启 → 消息不丢（`XPENDING` 可见）；确认"重启不主动重放"这一行为的实际表现并记录

**PEL 与毒消息**

- [ ] **H1** 毒消息投递次数 1→2→3→4 后消失，每轮间隔约 1 秒；日志 `订单消息重试4次仍失败，已丢弃`
- [ ] **H2** 毒消息之后正常消息仍能落库（**线程未被卡死**）

**展示层**

- [ ] **I1** DB/Redis 不一致 → 接口返回 Redis 值
- [ ] **I2** 删 stock key → 接口返回 0
- [ ] **I3** 普通券（type=0）不被覆写（JSON 里无 `stock` 字段）

**幂等、并发、鉴权**

- [ ] **J1** 同一用户并发 20 → 订单 1 条（**压测工具执行**）
- [ ] **J2** 100/5000 并发抢 1 库存 → 恰好 1 成功；DB `stock` = 0 不为负；Redis = `"0"`
- [ ] **J3** 无 token / 假 token → HTTP **401**

**收尾（每轮必做）**

- [ ] `SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order GROUP BY user_id, voucher_id HAVING c > 1;` **空结果**
- [ ] `SELECT voucher_id FROM tb_seckill_voucher WHERE stock < 0;` **空结果**
- [ ] `redis-cli XPENDING stream.orders g1 c1` = 0
- [ ] 测试订单已删、DB 与 Redis 库存已对齐到目标值、`seckill:order:` 测试券已清（见 1.7）
- [ ] 基线自动化测试通过：`mvn -q test -Dtest=SeckillFixVerifyTests`

### 5.2 P1 抽检清单

- [ ] **B4** stock 为负跳过预热（日志 `库存异常，跳过预热`）
- [ ] **B6** `endTime` 为空跳过预热（记录 sql_mode 下的实际表现）
- [ ] **B9** `meta` 的 `begin` 不被 `putIfAbsent` 覆盖；`end` 会被 `put` 覆盖（**非对称行为，如实记录**）
- [ ] **B10** 四项校验都不留半截预热
- [ ] **A6** `秒杀券不存在` 文案为兜底分支（代码审查确认其触发条件）
- [ ] **D5** 退款/取消后仍不能复购同一券（已知取舍）
- [ ] **F3** stream 消息恰为 `userId`/`voucherId`/`id` 三个 field，与订单行一致
- [ ] **H3** 毒消息丢弃耗时 ∈ `[2.5s, 6s]`（不能是 0.1~0.5s）
- [ ] **K1** 三类 key 的 TTL 落在推算区间内，`TTL(meta) - TTL(stock)` ≈ 86400
- [ ] **K2** `endTime` 过后 stock key 自动回收；再抢返回 `库存不足`；展示层显示 0
- [ ] 若改了 `seckill.lua` 里的 key 前缀 → **Java 侧 `RedisConstants` 必须同步**（否则预热与脚本各写各的，抢购必然 `库存不足`）
- [ ] 若调了 `SECKILL_ORDER_RETRY_SLEEP_MS` / `SECKILL_ORDER_MAX_RETRY` → 重跑 H1/H3 并更新耗时预期
- [ ] 若改了展示层覆写逻辑 → 重跑 I1/I2/I3

### 5.3 无法自动化、必须人工确认的项（汇总）

| 项 | 为什么不能自动化 |
| --- | --- |
| **真·并发（J1/J2）** | 需要同一瞬间在飞的多个 HTTP 请求；循环调用只能验证串行幂等。必须用 JMeter/ApiPost 并发 |
| **重启类（G1/G2/G3）** | 需要真正停止/启动 JVM 进程，无法在测试方法内完成 |
| **PEL 重放（G3）** | 依赖"重启后是否主动重放"这一行为，需人工 kill -9 制造 pending 并观察 |
| **TTL 到期（K2）** | 需要真实等待 2 分钟以上，Redis TTL 不可加速 |
| **`uk_user_voucher` 存在性** | 环境前置条件，必须人工执行 `SHOW INDEX` 确认；索引缺失时所有一人一单结论不成立 |
| **B4 / B6 / B10 / B8** | 依赖"负库存""空 endTime""重复预热"等非正常入参，正常接口不可达，需 SQL/调试介入 |
| **B6 的 sql_mode 依赖** | `0000-00-00` 能否写入取决于 MySQL 配置，必须实测记录 |
| **E 组的 `now == begin/end` 相等边界** | 毫秒级相等不可稳定构造，只能代码审查（`<` / `>` 方向） |
| **`秒杀券不存在`（A6）** | 正常路径不可达，属兜底分支，只能代码审查 |
| **容灾全部（R1~R7）** | 需要停服务、注入网络故障、杀线程，必须在可破坏的环境执行 |

---

## 6. 已知不测 / 不修的项（避免误判为 bug）

以下都是**有意识的取舍**，测试中发现对应现象时**不要提 bug**，但要在报告里记录"已复现，符合预期"。

| # | 项 | 现象 / 影响 | 为什么这样是"预期" | 若将来要修 |
| --- | --- | --- | --- | --- |
| 1 | **批量消费与批量落库未做** | 消费线程 `count(1)` 一次只读一条；压测时 `XLEN` 积压、回落慢（3.4 场景） | 单条处理最直观、最不容易出错；`MAX_RETRY` 的投递次数语义也最清晰 | 改成 `count(N)` + 批量事务；注意批次内部分失败时的 ACK 粒度 |
| 2 | **对账自愈任务未做** | MySQL 抖动导致的丢单（R2）、`DEL seckill:order` 造成的 Redis/DB 偏差（D2）**不会自动修复**，只能人工比对 | 对账是独立模块，属于后续迭代 | 定期比对 `stream.orders`/`seckill:order` 与 `tb_voucher_order`，补单或回滚 Redis |
| 3 | **`@PreDestroy` 停消费线程未加** | 应用退出时日志出现 `Connection closed` / `Pool not open` / `读取pendingList异常`（ERROR）等**噪音** | 进程即将退出，噪音不影响正确性；加优雅停机要处理中断与线程池关闭，改动面大 | 加 `@PreDestroy`：先 `shutdownNow()` 线程池 + `awaitTermination`，再让连接池销毁；并把退出期的异常日志降级 |
| 4 | **`SECKILL_ORDER_KEY` 在 Java 侧是未被引用的常量** | `RedisConstants.SECKILL_ORDER_KEY = "seckill:order:"` 在 Java 代码里**没有任何引用**（集合完全由 Lua 创建和读写），IDE 会报"未使用"警告 | 保留它是为了让三份 key 的定义集中在一处、便于对照；**不是死代码缺陷** | 要么在 Java 侧使用它（如展示"已抢人数"），要么在注释里明确"仅作文档用途" |
| 5 | **Lua 里三份 key 前缀硬编码** | `seckill.lua` 里写死了 `'seckill:stock:'` / `'seckill:order:'` / `'seckill:meta:'` | Lua 脚本无法（也不应该）读 Java 常量；用 `ARGV` 传前缀会增加每次调用的开销与出错面 | **改前缀必须两边同步改**：`RedisConstants` + `seckill.lua` + 运维文档。漏改一边的症状：预热写到 `seckill:stock:` 而 Lua 查 `seckill:stock:`（一致就没事）→ 一旦不一致，**抢购百分之百返回"库存不足"**（不是 500，容易误判成库存问题）。**建议把这条写进代码评审 checklist** |
| 6 | **唯一索引导致退款后不能复购** | 用户退款/取消后再买同一张券，接口"假成功"但订单不新增（D5） | `uk_user_voucher(user_id, voucher_id)` 只约束"行存在"，不看 `status`；这是"绝对防重"的最强保证，代价是牺牲复购 | 改成"部分唯一索引"（MySQL 不支持）或把 `voucher_id` 换成"`voucher_id + 购买序号`"，或对复购走另一条链路 |
| 7 | **Redis 挂掉时该券秒杀不可用但不超卖** | 抢购 500、登录也 500；DB 无写入（R1） | 宁可不卖，不可超卖 | 见 R1 的改进建议 |
| 8 | **Redis 预扣与 DB 落库之间是最终一致** | 异步失败时 **Redis 比 DB 多扣（少卖不超卖）**；展示层显示 Redis 值（比 DB 少） | 秒杀的核心目标是"不超卖 + 高吞吐"，少卖是可接受的代价 | 见第 1、2 条 |
| 9 | **`handlePendingList` 的 1 秒退避 → 毒消息约 3 秒才被丢弃** | 每条毒消息占用消费线程约 3 秒（H1/H3） | 1 秒是与主循环 `block(1s)` 对齐的节流阀；旧版 20ms 会让"重试次数"失去意义（现场见过"重试1800次仍失败"） | 若要更快丢弃，应改"按失败原因分级"而不是缩短退避 |
| 10 | **`XLEN stream.orders` 只增不减** | XACK 不进 PEL 但**不删条目**；长期运行 Redis 内存单调增长 | 保留消息便于排查；`XTRIM` 需要业务决定保留窗口 | 加 `XTRIM stream.orders MINID <保留期>` 或定期归档 |
| 11 | **`now == beginTime` / `now == endTime` 恰好相等时放行** | 边界相等不放行也不拒绝，直接通过 | `now < beginTime` 与 `now > endTime` 用的是严格不等号；相等属于"已开始/未结束" | 若要"边界含"语义，改成 `<=` / `>=` 并重跑 E 组 |
| 12 | **`tb_seckill_voucher.stock` 没有 `>= 0` 约束** | 可插入负库存（B4）；`int(8)` 不是 `UNSIGNED` | 应用层已通过 `UPDATE ... WHERE stock > 0` 保证不会扣成负数 | 加 `CHECK (stock >= 0)`（MySQL 8.0.16+ 才真正生效）或改 `INT UNSIGNED` |
| 13 | **`meta` 的 `end` 是 `put` 而不是 `putIfAbsent`** | 重复预热会覆盖 `end`，但 `begin` 不会（B9 的非对称） | 写 `end` 是为了补全时间窗口，注释里只对 `begin` 强调了幂等 | 若将来 `end` 也允许被改（延期活动），这个行为反而有用；否则统一成 `putIfAbsent` |
| 14 | **`秒杀券不存在` 文案在正常路径不可达** | 券 id 不存在时返回的是 `库存不足`（A6） | Lua 的库存闸门先于"券存在性"判断，`null` 只在脚本返回异常值时才出现 | 若要区分"券不存在"，需在 Lua 里先做存在性判断（多一次 `EXISTS` 调用） |

---

## 附录 A：命令速查表

```bash
# ---------- Redis：观察 ----------
redis-cli GET seckill:stock:{voucherId}
redis-cli TTL seckill:stock:{voucherId}
redis-cli EXISTS seckill:stock:{voucherId}
redis-cli HGETALL seckill:meta:{voucherId}
redis-cli TTL seckill:meta:{voucherId}
redis-cli SMEMBERS seckill:order:{voucherId}
redis-cli SCARD seckill:order:{voucherId}
redis-cli TTL seckill:order:{voucherId}
redis-cli XLEN stream.orders
redis-cli XRANGE stream.orders - + COUNT 10
redis-cli XREVRANGE stream.orders + - COUNT 1
redis-cli XINFO GROUPS stream.orders
redis-cli XINFO STREAM stream.orders
redis-cli XPENDING stream.orders g1
redis-cli XPENDING stream.orders g1 c1
redis-cli GET ID_PREFIX_SECKILL_VOUCHER_ORDER:{yyyy:MM:dd}

# ---------- Redis：构造 ----------
redis-cli SET seckill:stock:{voucherId} 0 KEEPTTL
redis-cli DEL seckill:order:{voucherId}
redis-cli DEL seckill:meta:{voucherId}
redis-cli HSET seckill:meta:{voucherId} begin 4102444800000 end 4102444800000     # 远未来
redis-cli HSET seckill:meta:{voucherId} begin 1000000000000 end 1000000000000     # 远过去
redis-cli XADD stream.orders '*' userId abc voucherId {voucherId} id 1            # 毒消息(确定性)
redis-cli XADD stream.orders '*' voucherId {voucherId} id 1                       # 毒消息(缺 userId，需实测确认)
redis-cli XADD stream.orders '*' userId {userId} voucherId {voucherId} id 1234567890123456002   # 正常消息
redis-cli XGROUP DESTROY stream.orders g1
redis-cli DEL stream.orders

# ---------- Redis：清理（测试后） ----------
redis-cli SET seckill:stock:{voucherId} 100 KEEPTTL
redis-cli DEL seckill:order:{voucherId}
redis-cli --scan --pattern "seckill:*" | ForEach-Object { redis-cli DEL $_ }

# ---------- Redis：诊断 ----------
redis-cli SLOWLOG GET 25
redis-cli SLOWLOG RESET
redis-cli INFO commandstats | findstr -i "evalsha xadd incrby sadd hget"
redis-cli INFO memory | findstr used_memory_human
redis-cli INFO stats  | findstr -i "instantaneous_ops_per_sec evicted_keys keyspace_hits"
redis-cli INFO cpu
redis-cli --latency-history -i 1
redis-cli DEBUG SLEEP 5      # ⚠️ 会阻塞整个 Redis，仅在专用测试环境使用
```

```sql
-- ---------- MySQL：观察 ----------
SELECT voucher_id, stock FROM tb_seckill_voucher WHERE voucher_id = {voucherId};
SELECT * FROM tb_voucher_order WHERE voucher_id = {voucherId} ORDER BY create_time DESC LIMIT 10;
SELECT COUNT(*) FROM tb_voucher_order WHERE user_id = {userId} AND voucher_id = {voucherId};
SELECT voucher_id, COUNT(*) sold FROM tb_voucher_order GROUP BY voucher_id;
SELECT user_id, voucher_id, COUNT(*) c FROM tb_voucher_order GROUP BY user_id, voucher_id HAVING c > 1;
SELECT voucher_id FROM tb_seckill_voucher WHERE stock < 0;
SELECT user_id, voucher_id FROM tb_voucher_order LIMIT 1;   -- 基线测试需要一条已有订单
SHOW INDEX FROM tb_voucher_order;
SHOW PROCESSLIST;
SHOW STATUS LIKE 'Threads_connected';
SHOW STATUS LIKE 'Threads_running';
SHOW ENGINE INNODB STATUS\G

-- ---------- MySQL：构造 ----------
UPDATE tb_seckill_voucher SET stock = 1 WHERE voucher_id = {voucherId};
UPDATE tb_seckill_voucher SET stock = 100 WHERE voucher_id = {voucherId};
UPDATE tb_voucher_order SET status = 6, refund_time = NOW() WHERE user_id = {userId} AND voucher_id = {voucherId};
INSERT INTO tb_voucher_order (id, user_id, voucher_id, pay_type, status) VALUES (1234567890123456789, {userId}, {voucherId}, 1, 1);
UPDATE tb_voucher SET status = 2 WHERE id = {voucherId};    -- 下架

-- ---------- MySQL：清理 ----------
DELETE FROM tb_voucher_order WHERE voucher_id = {voucherId};
DELETE FROM tb_voucher_order WHERE user_id IN (SELECT id FROM tb_user WHERE phone LIKE '139000000%');
DELETE FROM tb_seckill_voucher WHERE voucher_id = {voucherId};
DELETE FROM tb_voucher WHERE id = {voucherId};
```

```bash
# ---------- 接口（curl 等价写法；ApiPost 里按同样参数填） ----------
# 发验证码
curl -X POST "http://127.0.0.1:8088/user/code?phone=13612345678"
# 登录
curl -X POST "http://127.0.0.1:8088/user/login" -H "Content-Type: application/json" \
     -d "{\"phone\":\"13612345678\",\"code\":\"123456\"}"
# 当前用户（验证 token）
curl -X GET "http://127.0.0.1:8088/user/me" -H "authorization: {token}"
# 建秒杀券
curl -X POST "http://127.0.0.1:8088/voucher/seckill" -H "authorization: {token}" \
     -H "Content-Type: application/json" \
     -d "{\"shopId\":1,\"title\":\"秒杀测试券\",\"subTitle\":\"t\",\"rules\":\"t\",\"payValue\":100,\"actualValue\":200,\"type\":1,\"status\":1,\"stock\":100,\"beginTime\":\"2026-01-01T00:00:00\",\"endTime\":\"2026-12-31T23:59:59\"}"
# 抢购（唯一入口）
curl -X POST "http://127.0.0.1:8088/voucher-order/seckill/{voucherId}" -H "authorization: {token}"
# 券列表（展示层）
curl -X GET "http://127.0.0.1:8088/voucher/list/{shopId}" -H "authorization: {token}"
```

## 附录 B：响应体样例（用于精确比对）

```jsonc
// 抢购成功（A1）
{ "success": true, "data": 5656383400000000001 }

// 库存不足（A2 / B3 / C1 / K2）
{ "success": false, "errorMsg": "库存不足" }

// 不能重复下单（A3 / D1）
{ "success": false, "errorMsg": "不能重复下单" }

// 秒杀尚未开始（A4 / C2 / E1）
{ "success": false, "errorMsg": "秒杀尚未开始" }

// 秒杀已结束（A5 / C3 / E4）
{ "success": false, "errorMsg": "秒杀已结束" }

// 秒杀券不存在（A6，兜底分支，正常路径不可达）
{ "success": false, "errorMsg": "秒杀券不存在" }

// 券列表（I1/I2/I3）—— errorMsg 为 null 时字段不出现
{
  "success": true,
  "data": [
    { "id": 13, "shopId": 1, "title": "秒杀测试券", "subTitle": "t", "rules": "t",
      "payValue": 100, "actualValue": 200, "type": 1, "status": 1, "stock": 137,
      "beginTime": "2026-01-01T00:00:00", "endTime": "2026-12-31T23:59:59" },
    { "id": 1, "shopId": 1, "title": "50元代金券", "type": 0, "status": 1, "payValue": 4750, "actualValue": 5000 }
    // ↑ 普通券：没有 stock 字段（I3）
  ]
}
```

## 附录 C：日志文案速查（用于 logback 断言 / 人工核对）

| 级别 | 精确文案 | 出现位置 |
| --- | --- | --- |
| INFO | `创建秒杀订单消费组 {}-{}`（实际渲染 `stream.orders-g1`） | `createGroupIfAbsent` 成功分支 |
| INFO | `秒杀订单消费组已存在，跳过创建: {}` | `createGroupIfAbsent` 的 catch |
| INFO | `用户{}对券{}已有订单，跳过重复建单` | `createVoucherOrder` 的 count 预检命中 |
| INFO | `用户{}对券{}重复下单，已忽略` | `handleVoucherOrder` 捕获 `DuplicateKeyException` |
| ERROR | `处理订单异常` | `VoucherOrderHandler.run` 的 catch |
| ERROR | `处理pending消息异常，等待下次重试: {}` | `handlePendingList` 重试分支 |
| ERROR | `订单消息重试{}次仍失败，已丢弃: {}` | `handlePendingList` 超限分支（**丢弃时数字为 4**） |
| ERROR | `读取pendingList异常` | `handlePendingList` 读 PEL 失败（Redis 挂/停机时出现） |
| ERROR | `丢弃毒消息失败: {}` | ACK 失败 |
| ERROR | `查询pending消息投递次数异常: {}` | `getDeliveryCount` |
| ERROR | `Lua脚本执行失败` | `seckillVoucher` 的 catch（Redis 不可用） |
| WARN | `秒杀券缺少id，跳过预热` | `preheatSeckillVoucher` |
| WARN | `秒杀券{}库存异常，跳过预热` | 同上（`stock == null \|\| stock < 0`） |
| WARN | `秒杀券{}没有结束时间，无法确定预热key的TTL，跳过预热` | 同上（`endTime == null`） |
| WARN | `秒杀券{}已经结束，不再预热` | 同上（`ttl <= 0`） |
| WARN | `秒杀券{}缺少开始时间，本次不写时间闸门` | 同上（`beginTime == null`） |
| DEBUG | `发送验证码成功，验证码：{}` | `UserServiceImpl.sendCode`（1.4 抄验证码用） |
| INFO | `Tomcat started on port(s): 8088` | Spring Boot 启动日志 |
| — | `BUSYGROUP Consumer Group name already exists` | 被 catch 吞掉，只出现在 `跳过创建` 的 `{}` 里，**不应**单独以 ERROR 出现 |
| — | `NOGROUP No such consumer group 'g1' for key name 'stream.orders'` | **不应出现**（出现即 G1/G2 失败） |
| — | `Connection closed` / `Pool not open` / `读取pendingList异常` | 只应在**应用退出瞬间**出现，属正常噪音（第 6 章第 3 条） |

---

**文档版本**：v1.0 ｜ 依据代码：`seckill.lua`(59 行)、`VoucherOrderServiceImpl.java`(555 行)、`VoucherServiceImpl.java`(138 行)、`RedisConstants.java`、`RedisIDWorker.java`、`hmdp.sql`(1285 行)
**功能用例总数**：47 条（A 组 6 + B 组 10 + C 组 3 + D 组 5 + E 组 5 + F 组 4 + G 组 3 + H 组 3 + I 组 3 + J 组 3 + K 组 2）＋ 容灾用例 R1~R7
**诚实标注**：其中 **真·并发（J1/J2）、重启类（G1/G2/G3）、TTL 到期（K2）、非正常入参（B4/B6/B8/B10）、容灾全部（R1~R7）** 共 12 项**必须人工执行**；**`秒杀券不存在` 文案（A6）与 `now == begin/end` 相等边界**为代码审查项，正常路径不可构造。
