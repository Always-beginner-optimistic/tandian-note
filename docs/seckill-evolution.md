# hm-dianping 秒杀模块：版本演进、亮点与不足

> 这份文档按"我实际提交过/注释保留过的代码"整理，不是教科书流程。
> 每一版的判定标准只有一个：**它在"一人一单"和"不超卖"上还漏什么**。
> 文件里所有 `// 旧版：...` 的注释块就是这些历史版本，`VoucherOrderServiceImpl.java` 可以直接对照读。
>
> **2026-10 更新**：三批改造已全部落地并回归通过（V5 时间闸门/预热/消费组自建 → V6 唯一索引/删锁/幂等 → V7 PEL 上限/退避/展示层读 Redis），
> 本文档已按当前代码同步：第二节新增 V7、第五节把已修复项划掉、Q4 与 Q8 的答案已更新、所有行号已重新核对。
> 完整的测试用例与压测方法见 `SECKILL_TEST_PLAN.md`；项目全貌见 `PROJECT_OVERVIEW.md`；微服务改造方案见 `MICROSERVICE_MIGRATION.md`。

---

## 一、项目全貌（先知道有什么可讲）

技术栈：Spring Boot 2.3.12 + Java 8 + MySQL + Redis + Redisson 3.13.6 + MyBatis-Plus 3.5.5 + Hutool 5.7.17，端口 8088。

| 模块 | 机制 | 可讲的点 |
|---|---|---|
| 登录注册 | 验证码写 Redis（2 分钟）；token 存 Redis Hash（30 分钟）| 双层拦截器：`RefreshTokenInterceptor` 先按 token 恢复用户到 ThreadLocal 并续期，`LoginInterceptor` 再判登录态 |
| 商铺缓存 | 空对象缓存防穿透（2 分钟）；互斥锁重建 + 逻辑过期重建防击穿 | 同一问题两套方案，能讲取舍 |
| 探店笔记 | 点赞用 Redis ZSet（`blog:liked:`）；滚动分页 `ScrollResult` | ZSet 分数存时间戳，按 score 倒序分页，游标用 `lastId + offset` |
| 秒杀（主菜）| **Lua 原子预减 + Redis Stream 异步落库** | 见下面第二、三节 |
| 分布式 ID | `RedisIDWorker`：`timestamp << 32 \| 自增序列`，key 带日期防序列膨胀 | 与 UUID/雪花对比 |
| 关注/Feed | 用 Redis ZSet 做收件箱推送（代码在，未接前端）| — |

**唯一购买入口**（这一点很重要，面试会问"几个入口"）：

- `VoucherOrderController.java:25-28` → `POST /voucher-order/seckill/{id}` → `VoucherOrderServiceImpl.seckillVoucher()`
- 全仓库只有 `VoucherOrderServiceImpl.java:453` 一处 `this.save(voucherOrder)` 真正写 `tb_voucher_order`（另有 `:546` 那一处在注释块里，是 V1 旧版）
- 没有普通券下单接口，没有前端页面（`VoucherController.java:42` 的 `POST /voucher` 是**建券**接口，不是购买）
- ⇒ 所以给 `tb_voucher_order` 加 `(user_id, voucher_id)` 唯一索引是安全的

---

## 二、秒杀流程的七代演进

### 时间线总览

| 版本 | 核心机制 | 并发安全 | 主要漏洞 | 代码位置 |
|---|---|---|---|---|
| V1 | 纯数据库 + `synchronized` | 单 JVM 内 | 多实例超卖；无唯一约束 | `VoucherOrderServiceImpl.java`:336-424`` 注释块 |
| V2 | Redis 分布式锁（`SimpleRedisLock` / Redisson） | 跨实例 | 解锁有竞态；抢锁失败静默丢单 | `SimpleRedisLock.java`；`:359-374` 注释块 |
| V3 | Lua 原子预减 + `BlockingQueue` 异步落库 | Redis 内原子 | 队列在内存，重启即丢 | 只在笔记里，代码未留 |
| V4 | Lua + **Redis Stream** 消费组 | Redis 内原子 + 消息持久化 | 消费组要手工建；时间窗口没判 | `VoucherOrderServiceImpl.java`:129-168``（活代码骨架）|
| V5 | V4 + 时间闸门/预热/自建消费组 | 同上 + 时间正确 | 重复消息无幂等兜底 | `seckill.lua` + `VoucherServiceImpl.preheatSeckillVoucher()` |
| V6 | V5 + 唯一索引 + catch 幂等 + 删锁 | 并发正确 + 幂等 | PEL 里的消息没人管、日志级别、展示层读 DB | `:297-307`、`hmdp.sql:1278` |
| V7（现在）| V6 + **PEL 投递次数上限 + 1 秒退避 + 展示层读 Redis** | 并发正确 + 幂等 + 失败可收敛 | 见第五节"仍然存在的不足" | `:213-267`、`VoucherServiceImpl.java:42-66` |

---

### V1：`synchronized(userId.toString().intern())` + 乐观锁扣减

```java
// 注释保留在 VoucherOrderServiceImpl.java`:336-424`
synchronized (userId.toString().intern()) {
    IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
    return proxy.createVoucherOrder(userId, voucherId);
}
// createVoucherOrder 里：
//   count(user_id, voucher_id) >= 1 → 已购买
//   UPDATE tb_seckill_voucher SET stock = stock - 1 WHERE voucher_id = ? AND stock > 0
//   save(voucherOrder)
```

**优点**（要能说出来，别只说"这版不行"）：
- 零中间件依赖，小并发下完全正确，是理解"为什么会超卖"的起点
- `synchronized` 加在**事务外层**、且用 `intern()` 让相同 userId 的字符串是同一把锁对象——这两点是对的
- `AopContext.currentProxy()` 解决"同类内部调用事务失效"这个真实问题（需要 `@EnableAspectJAutoProxy(exposeProxy = true)`）
- SQL 用 `AND stock > 0` 条件更新做乐观锁，不是 `SET stock = stock - 1` 裸减，这一点也是对的

**不足**：
1. **`synchronized` 只在单个 JVM 内有效**。订单服务一旦多实例部署，两台机器同时进入 `count` 查询、都读到 0，就会双写——这是最核心的死穴。
2. 锁按 `userId` 分段，**并发度被"同一用户"限制住了，但不同用户本来就不冲突**，锁的收益远小于开销。
3. 一人一单没有**数据库层兜底**（`tb_voucher_order` 当时只有 `PRIMARY KEY(id)`），靠应用层自觉。
4. 事务里"先查 count 再 INSERT"，在 REPEATABLE READ 下两个并发事务的快照读都看不到对方，count 双 0 是必然事件。

### V2：Redis 分布式锁（`SimpleRedisLock` → Redisson）

**优点**：把互斥从 JVM 扩大到**跨实例**，解决了 V1 的第 1 条死穴；Redisson 还带来可重入、看门狗自动续期、Lua 原子解锁。

**不足（这版代码本身就有两个真 bug，讲出来很加分）**：

1. **`SimpleRedisLock.unlock()` 的临界区非原子**（`SimpleRedisLock.java:54-63`）：
   ```java
   String redisThreadFlag = stringRedisTemplate.opsForValue().get(KEY_PREFIX + name);
   if (currentThreadFlag != null || currentThreadFlag.equals(redisThreadFlag)) {
       stringRedisTemplate.delete(KEY_PREFIX + name);
   }
   ```
   - 判断里写的是 `||` 而不是 `&&`，`currentThreadFlag` 永远非 null ⇒ **这个判断永远成立，判断本身形同虚设**
   - 即便改成 `equals` 比较，"先 GET 再 DEL"两步之间存在窗口：GET 之后锁刚好超时被别人拿到，DEL 就把**别人的锁**删了
   - 正确做法只有一条：`if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end`，在 Lua 里原子完成
2. **抢锁失败 = 静默丢单**（`VoucherOrderServiceImpl.java:311-327` 注释块）：
   ```java
   boolean isLock = lock.tryLock();
   if (!isLock) {
       log.error("一人只能下一单");
       return;              // ← 消息既不 ACK 也不重试，就这么消失了
   }
   ```
   这个 `handleVoucherOrder` 是**异步消费线程**里跑的。`return` 之后上层直接 `acknowledge`，消息被确认掉、订单永远不会落库，用户看接口返回成功却查不到订单。
   ⇒ 抢锁失败必须是"可重试的失败"（抛异常让它进 PEL 重投，或按 `tryLock(waitTime, leaseTime, unit)` 等待），绝不能是"静默 return"。
3. **工具选错了**：一人一单是**唯一性约束**问题，天生属于数据库唯一索引；用分布式锁把它改成**串行化**问题，是花更大力气解决一个本来一行 DDL 就能解决的问题，还额外引入了"锁超时 / 续期 / 锁丢失 / 重试语义"四类新故障。

### V3：Lua 原子预减 + 内存 `BlockingQueue` 异步落库

**思路**：把"库存够不够 + 有没有重复下单"的判断整个写进 Lua，在 Redis 里**原子**完成；判断通过才生成订单 ID、发消息，交给后台线程慢慢写数据库。

**优点**：
- 彻底消灭超卖：`stock` 的读和写在同一次 Lua 执行里，不存在并发窗口
- 响应时间从"一次数据库事务"降到"一次 Redis 往返"，秒杀最关心的就是这个
- 无效请求在 Redis 层就被打回，**根本不会进入后面的下单链路**

**不足**：
- `BlockingQueue` 在 JVM 堆里，服务重启/Pod 漂移/Rolling Update ⇒ **队列里的订单一律丢失**（而且前端已经返回"抢购成功"）
- 内存队列没法横向扩展：多实例各有一份队列，消息没法在实例间分配
- 队列容量有上限，满了以后 `put` 阻塞或丢弃，需要自己处理背压
- ⇒ 结论：队列必须外置

### V4：Lua + **Redis Stream** 消费组

```java
// VoucherOrderServiceImpl.java`:129-168`（活代码骨架）
XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 1000 STREAMS stream.orders >
    List<MapRecord<String, Object, Object>> messageList = stringRedisTemplate.opsForStream().read(
        Consumer.from("g1", "c1"),
        StreamReadOptions.empty().count(1).block(Duration.ofSeconds(1)),
        StreamOffset.create(queueName, ReadOffset.lastConsumed()));
handleVoucherOrder(voucherOrder);
SACK stream.orders g1 <id>
    stringRedisTemplate.opsForStream().acknowledge(queueName, "g1", record.getId());
```

**优点**：
- 消息**持久化在 Redis**，服务重启不丢，解决了 V3 的死穴
- 消费组天然支持"多消费者分摊 + 每条消息只投一次"，可以水平扩容
- `XACK` + `XPENDING` + `XCLAIM` 构成完整的"至少一次"投递语义，是能讲清楚的可靠消息模型

**不足**：
1. **消费组不会随 stream 自动创建**。`XREADGROUP` 对不存在的组直接报 `NOGROUP`；而 `createGroup` 又要求 stream 已经存在。所以换一台干净的 Redis 启动，消费线程会一直报错，**前端返回"抢购成功"、订单永不落库**。原版是手工敲命令建的组 ⇒ 这就是 V5 要补的第一个洞。
2. **Lua 只判"库存 + 重复"，不判时间窗口**（见 V5）。
3. 重复消息没有幂等兜底：消息重投时第二次 INSERT 没有约束拦，会产生重复订单。
4. `handlePendingList()` 是 `while (true)`，一条毒消息永久卡住消费线程（见第五节，未修）。

### V5：补齐"时间闸门 + 库存预热 + 消费组自建"

**V5-1 时间闸门下沉到 Lua**（`seckill.lua:19-47`）

```lua
local stock = redis.call('GET', stockKey);
if stock then
    beginTime = tonumber(redis.call('HGET', metaKey, 'begin'));
    endTime   = tonumber(redis.call('HGET', metaKey, 'end'));
    if beginTime and now < beginTime then return 3; end   -- 未开始
    if endTime   and now > endTime   then return 4; end   -- 已结束
end
if (not stock) or (tonumber(stock) <= 0) then return 1; end   -- 库存不足
if (redis.call('SISMEMBER', orderKey, userId) == 1) then return 2; end  -- 重复
redis.call('INCRBY', stockKey, -1);
if redis.call('SADD', orderKey, userId) == 1 then
    if endTime then redis.call('EXPIREAT', orderKey, math.floor(endTime / 1000)); end
end
redis.call('XADD', 'stream.orders', '*', 'userId', userId, 'voucherId', voucherId, 'id', orderId);
return 0;
```

**判序为什么是"时间 → 库存 → 一人一单"**：秒杀场景里绝大多数请求是"抢不到"（库存为 0），把命中最广的判定放前面；另外 `not stock` 必须写在 `tonumber(stock)` 之前，否则 key 不存在时 Lua 抛 `attempt to compare nil with number`，被 Java 吞成 500——这个坑我实际踩过。

**为什么非要做时间闸门**：前端用 `begin_time/end_time` 决定是否展示按钮，但那是**渲染时刻的快照**，不是**请求时刻的校验**。Postman/curl 直接打接口就能提前抢；券 id 还是自增的，可以遍历。后端必须有独立于前端的判定。

**V5-2 库存与时间窗口预热**（`VoucherServiceImpl.preheatSeckillVoucher()`）

- `seckill:stock:{id}`：`setIfAbsent(stock, ttl = endTime - now)`。**必须 `setIfAbsent` 而不是 `set`**——预热若被重复触发，`set` 会把已经扣减过的库存重置回满，直接超卖。
- `seckill:meta:{id}`：Hash 存 `begin`/`end`（13 位毫秒戳），用 `putIfAbsent(metaKey, "begin", ...)` 当哨兵保证幂等。
- 所有校验前置：`voucherId == null` / `stock == null || stock < 0` / `endTime == null` / `ttl <= 0` 都直接 return，**避免"半截预热"**（库存还没写、meta 已经写了）。

这里有一个很值得讲的现象：ttl <= 0 的券如果还去 `expireAt(metaKey, endTime.plusDays(1))`，传的是一个**过去的绝对时间点**，Redis 的语义是"这个 key 已经过期了"，于是**写进去立刻被删**，`HGETALL` 查出来是空。看起来像"根本没写"，实际是"写了又删"。

**V5-3 消费组自建**（`VoucherOrderServiceImpl.java:105-124`）

```java
@PostConstruct
private void init() {
    createGroupIfAbsent();   // 消费组不会随stream自动创建，否则XREADGROUP一直报NOGROUP
    SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
}

private void createGroupIfAbsent() {
    try {
        stringRedisTemplate.opsForStream().createGroup(queueName, ReadOffset.from("$"), "g1");
    } catch (Exception e) {
        // 组已存在时Redis返回BUSYGROUP，属于正常情况
        log.info("秒杀订单消费组已存在，跳过创建: {}", e.getMessage());
    }
}
```

注意 `ReadOffset.from("$")`（只消费**建组之后**的新消息）和 `lastConsumed()`（`>`，只取从未投递过的消息）的配合；如果用 `ReadOffset.from("0")` 建组，启动时会重放整个历史 stream。

### V6：唯一索引兜底幂等 + 删掉那把锁

**改动清单**：

| 改动 | 文件·行 | 收益 |
|---|---|---|
| `tb_voucher_order` 加 `UNIQUE INDEX uk_user_voucher(user_id, voucher_id)` | `db/hmdp.sql:1278` | 数据库层物理保证一人一单，多实例/多线程都不可能双写 |
| `handleVoucherOrder` 删 Redisson 锁，改 catch `DuplicateKeyException` 当幂等命中 | `VoucherOrderServiceImpl.java:297-307` | 消除"抢锁失败静默丢单"；重复消息不再重投 |
| 删死字段 `private IVoucherOrderService proxy` | `:340-343` 注释保留 | 从旧签名迁过来的残留，异步链路用的是注入的代理 bean |
| 删 `seckillVoucher` 上无效的 `@Transactional` | 第一批已删 | 该方法只执行 Lua + 查 DB 配置，没有事务语义，留着是误导 |

```java
private void handleVoucherOrder(VoucherOrder voucherOrder) {
    try {
        voucherOrderService.createVoucherOrder(voucherOrder);
    } catch (DuplicateKeyException e) {
        // 撞唯一索引 = 重复消息或Redis数据丢失后的重复请求 → 当作幂等命中正常ACK，不再重试
        log.info("用户{}对券{}重复下单，已忽略", voucherOrder.getUserId(), voucherOrder.getVoucherId());
    }
}
```

**现在有几层保证一人一单**（面试必答）：

| 层 | 位置 | 作用范围 |
|---|---|---|
| ① Redis 已购集合 `SISMEMBER` | `seckill.lua:44` | 拦掉 99.9% 的重复请求，且与库存扣减原子 |
| ② DB 存在性快查 `count` | `:303-310` | 应用层快速失败，省掉一次注定失败的 INSERT |
| ③ DB 唯一索引 | `hmdp.sql:1278` | 并发/重投的物理兜底 |
| ④ 异常幂等化 | `:180-184` | ③ 触发时把它降级成"正常完成"，ACK 掉消息 |

**③④ 的正确写法（最容易答错的地方）**：
- `DuplicateKeyException` 必须在外层 `handleVoucherOrder` 捕获，**不能放进 `@Transactional` 的 `createVoucherOrder` 里吞掉**。Spring 在 `save()` 抛异常那一刻已经把事务标记成 rollback-only，内层吞掉异常让方法"正常返回"，提交时就会抛 `UnexpectedRollbackException`，用户拿到 500。
- catch 顺序上 `DuplicateKeyException` 必须排在 `Exception` 之前，否则会被 `Exception` 先接住 → 走进 `handlePendingList` 无限重试。
- 副作用要主动交代：加了唯一索引之后，**订单取消/退款后同一用户不能再买同一张券**（DB 层永久限制）。这是"用灵活性换幂等性"的取舍。

### V7（当前）：PEL 失败收敛 + 展示层读 Redis

V6 之后还剩三个"不影响正确性、但一问就露"的问题，第三批一次改完。

**V7-1 PEL 毒消息的投递次数上限**（`VoucherOrderServiceImpl.java:213-267`）

```java
while (true) {
    // 读 pending：catch 里 break，避免读不出消息时死循环
    // 取 messageList.get(0) → getDeliveryCount(record.getId())
    if (deliveryCount > SECKILL_ORDER_MAX_RETRY) {          // > 3，即第 4 次投递
        log.error("订单消息重试{}次仍失败，已丢弃: {}", deliveryCount, record.getId());
        /* XACK 丢弃 */
        continue;
    }
    // toVoucherOrder → handleVoucherOrder → XACK
    // catch: log.error + Thread.sleep(SECKILL_ORDER_RETRY_SLEEP_MS)
}
```

- 旧版是 `while (true)` + 无上限重试，**一条永远失败的消息会把消费线程永久卡住**，后面所有订单全部积压。
- `getDeliveryCount` 用 `pending(queueName, Consumer.from("g1","c1"), Range.unbounded(), 100L)` 扫出来，匹配 `RecordId` 后读 `getTotalDeliveryCount()`；读异常时 `return 0L`（宁可不丢弃，也不误丢）。
- 边界是 `deliveryCount > SECKILL_ORDER_MAX_RETRY`（3），所以日志里出现的是"重试**4**次仍失败"——**这是正确行为，不是 off-by-one**。

**V7-2 失败分支的退避必须给足**（同文件 `:103` 定义、`:258` 使用）

```java
private static final long SECKILL_ORDER_RETRY_SLEEP_MS = 1000L;   // 旧值 Thread.sleep(20)
```

这一段值得完整讲，因为它是**实测出来的问题，不是抄来的**：

- `handlePendingList` 里重放 PEL 用的是 `ReadOffset.from("0")`，它会**立刻**把 PEL 里的消息重新读出来，`block(1s)` 对这个读法**不生效**、`messageList` 永远非空 ⇒ `while(true)` 转得飞快。
- 失败分支的 sleep 因此成了**唯一的节流阀**。20ms ⇒ 每秒 50 次重试，`SECKILL_ORDER_MAX_RETRY = 3` 的上限在几十毫秒内就被烧完，**"重试次数"这个指标完全失去意义**。现场抓到过 `ERROR 订单消息重试1800次仍失败，已丢弃: 1779857192191-0`（那条 record id 的时间戳前缀来自更早的测试，是遗留在 PEL 里的陈旧消息，一直没被 ACK 才累计到 1800）。
- 改成 1 秒后，同一批毒消息的三次失败时间戳是 `17:31:08.968 → 09.996 → 11.003`，**严格 1 秒一轮、共 3 轮**，行为可预测。
- 注意主消费线程 `VoucherOrderHandler.run()`（`ReadOffset.lastConsumed()` + `block(1s)`，阻塞生效）**没有这个问题**，只有 pending 重放路径有。

**V7-3 展示层库存改读 Redis**（`VoucherServiceImpl.java:42-66`）

`queryVoucherOfShop` 查完 DB 后，对 `type == 1` 的券逐张用 `seckill:stock:{id}` **覆写** `stock` 字段；key 不存在时统一 `setStock(0)`（按售罄展示，因为无法区分"从未预热"和"TTL 已回收"）。代价是列表里 N 张秒杀券就是 N 次 `GET`，券多时该换 Pipeline / MGET。

效果（基线的自动化测试 `[改动3]` 已断言）：DB 是 99、Redis 手写成 136 ⇒ 接口返回 **136**；把 key 删掉 ⇒ 接口返回 **0**，而不是 DB 里的 99。

### V7 之后仍然存在（诚实交代）

- **PEL 里的消息不会在重启时自动重放**：`handlePendingList()` 只由主消费线程的 `catch` 触发，进程崩溃重启后未 ACK 的消息不丢、但会滞留在 PEL 中，要等下一次消费异常才被顺带捞出来。彻底解决要在 `@PostConstruct` 里主动扫 pending，或用 `XAUTOCLAIM` 认领超时消息。
- **Lua 里三份 key 前缀仍是硬编码**，与 `RedisConstants` 重复，改前缀必须两边同步。彻底解法是把前缀由 Java 侧通过 `KEYS[]` 传进去。
- **Redisson 依赖与 `RedisConfig` 里的 `RedissonClient` Bean 保留未删**：活代码已完全不用它（grep 确认只剩 Bean 定义、`SimpleRedisLock` 类定义、以及 `VoucherOrderServiceImpl` 里注释掉的旧代码三处），删除属于纯瘦身。

---

## 三、项目亮点（按"面试能撑 3 分钟"排序）

1. **把三段判断做进一次 Lua 原子操作**：时间窗口 + 库存 + 一人一单。这是秒杀的核心，也是区别于"TCC/消息队列"的轻量方案。要能讲清"为什么不能分三次 Redis 调用"——三次调用之间就是并发窗口。
2. **异步削峰 + 消息可靠性**：Redis Stream 消费组、`XACK`、`XPENDING`、消费组自建、`ReadOffset` 语义。比 `BlockingQueue` 高一个层次，能讲清"至少一次投递"。
3. **能讲出"多层防御"的分工**：Redis 挡绝大多数、count 快速失败、唯一索引物理兜底、异常幂等化。而不是"我加了个唯一索引"。
4. **数据一致性意识**：预热用 `setIfAbsent`（防重置回满）、stock TTL 取 `endTime - now`（活动结束自动回收）、orderKey 的 `EXPIREAT` 只能在 Lua 里设（因为集合是 Lua 创建的）。
5. **有真实的"踩坑—定位—修复"故事**：`not stock` 放在 `tonumber` 前避免 nil 比较 500、`expireAt` 传过去时刻等于立刻删除、`DuplicateKeyException` 的捕获位置与事务回滚标记。这些细节能证明代码是自己写的。
6. **缓存三兄弟**（贯穿/击穿/穿透）：空对象防穿透、互斥锁 + 逻辑过期两套防击穿方案并存，能讲取舍。
7. **认证链路**：双层拦截器 + ThreadLocal + token 续期，是工程细节的加分项。

---

## 四、高频追问与答法

**Q1 为什么不能用分布式锁实现一人一单？**
一人一单是**唯一性约束**问题，不是**互斥**问题。唯一索引一行 DDL 就能物理保证，而且不引入锁超时、续期、锁丢失、重试语义这四类新故障。锁还会把"同一个用户"串行化，收益小于开销。

**Q2 count 校验和唯一索引不是重复了吗？**
职责不同：count 是应用层**快速失败**，让绝大多数重复请求在进 INSERT 前就返回；唯一索引是**并发兜底**，因为 REPEATABLE READ 下两个事务的快照读可能都读到 0。

**Q3 `DuplicateKeyException` 为什么在最外层捕获？**
`@Transactional` 方法内一旦抛出异常，事务已被标记 rollback-only；内层吞掉异常后方法正常返回，提交时抛 `UnexpectedRollbackException`，用户看到 500。

**Q4 Redis 库存和 DB 库存怎么保证一致？**
正常每单两边各减 1；不一致只出现在"预扣 vs 最终账"（Redis 先扣、DB 后扣），靠预热 + TTL 收敛。所以 stock 的 TTL 取 `endTime - now` 而不是永不过期。

（**已更新**：V7 之后前端展示读的是 Redis，不再是 DB。`VoucherServiceImpl.queryVoucherOfShop` 查完 DB 后用 `seckill:stock:{id}` 覆写 `stock`；`VoucherMapper.xml:8` 那个 `LEFT JOIN tb_seckill_voucher` 取出来的值会被这次覆写覆盖掉。要注意的是**库存不足时不会回补**——Redis 预扣成功但落库失败（毒消息被丢弃）时，Redis 比 DB 少卖 1 个，这是"少卖不超卖"的取舍。）

**Q5 为什么 Lua 判序是"时间 → 库存 → 重复"？**
秒杀绝大多数请求是抢不到，库存判定命中率最高，放前面。而且 `not stock` 必须在 `tonumber(stock)` 之前，否则 key 不存在时 Lua 抛 nil 比较异常，被 Java 吞成 500。

**Q6 为什么要预热带 TTL，不能永不过期？**
活动结束后 key 自动回收，不用额外清理任务；TTL 取 `endTime - now` 让"活动结束"和"key 消失"对齐。用 `setIfAbsent` 是因为预热可能重复触发，`set` 会把扣减过的库存重置回满导致超卖。

**Q7 消费组为什么要在启动时创建？**
`XREADGROUP` 对不存在的组报 `NOGROUP`，而 `createGroup` 要求 stream 已存在（或指定 `MKSTREAM`）。手工建组意味着换环境就崩，前端返回成功但订单不落库。

**Q8 `handlePendingList` 会死循环吗？**
原来会，**现在已修**。旧版是 `while (true)` + 失败分支只 `Thread.sleep(20)`，而 `ReadOffset.from("0")` 重放 PEL 时 `block(1s)` 不生效、消息立即被重读，所以每秒会疯狂重试 50 次；一条永远失败的消息（缺 `user_id` 的毒消息）能把消费线程永久卡住。现在用 `XPENDING` 读到 `getTotalDeliveryCount()`，超过 `SECKILL_ORDER_MAX_RETRY = 3`（即第 4 次投递）就 `XACK` 丢弃 + error 日志 `订单消息重试{}次仍失败，已丢弃: {}`，并把失败分支的 sleep 改成 `SECKILL_ORDER_RETRY_SLEEP_MS = 1000L`。实测三次重试时间戳是 `08.968 → 09.996 → 11.003`，严格 1 秒一轮。

**要主动补充的诚实说明**：`handlePendingList()` 只在主消费线程 `catch` 到异常时被调用，所以**进程崩溃重启并不会自动重放 PEL**——消息不丢，但会滞留在 PEL 里，直到下一次消费异常才被顺带捞出来。彻底解决要在启动时主动扫 pending 或用 `XAUTOCLAIM` 认领。

**Q9 为什么不用 RabbitMQ/Kafka？**
项目定位是单体 + Redis 已有，Stream 提供了持久化、消费组、ACK，够用且少一个中间件。要加 MQ 的话，收益是更强的堆积能力和死信队列，成本是运维复杂度和本地开发门槛。

**Q10 Unique 索引的副作用是什么？**
订单取消/退款后同一用户不能再买同一张券。要支持复购就得把唯一索引改成 `(user_id, voucher_id, status)` 之类的部分唯一索引，或者退回"查最新状态"的逻辑。

---

## 五、仍然存在的不足（诚实清单）

| 编号 | 问题 | 位置 | 影响 | 建议 |
|---|---|---|---|---|
| 1 | ~~`handlePendingList()` 是 `while (true)` 无限重试~~ **已在 V7 修复** | `VoucherOrderServiceImpl.java:213-267` | — | 已加投递次数上限 + ACK 丢弃 |
| 2 | ~~`log.error("当前用户不是第一单")` 用错级别~~ **已在 V7 修复** | `:441`（`log.info("用户{}对券{}已有订单，跳过重复建单")`）| — | 已降为 info |
| 3 | ~~前端库存读 DB 不读 Redis~~ **已在 V7 修复** | `VoucherServiceImpl.java:42-66` | — | 展示层已用 `seckill:stock:{id}` 覆写 |
| 4 | Lua 里三份 key 前缀硬编码，与 `RedisConstants` 重复 | `seckill.lua:13-17` | 改前缀要两边同步，容易漏 | 由 Java 侧传 key 进来（`KEYS[]`）|
| 5 | `SECKILL_ORDER_KEY` 是死常量（Java 侧无引用）| `RedisConstants.java:26` | 轻微冗余 | 保留即可，定义处已注明由 `seckill.lua` 使用 |
| 6 | `SimpleRedisLock.unlock()` 判断写错 + 非原子 | `SimpleRedisLock.java:54-63`（实际判断在 `:58`，就是 `\|\|` 那行，**至今未修**）| 可能误删别人的锁 | 该类已不被秒杀链路使用；若要复用必须改成 Lua 原子解锁 |
| 7 | Redisson 依赖/`RedisConfig` 仍保留 | `pom.xml`、`RedisConfig.java:22` | 活代码已完全不用（只剩 Bean 定义、`SimpleRedisLock` 类定义、注释掉的旧代码三处）| 确认不再使用后可整体删除 |
| 8 | ~~`PROJECT_OVERVIEW.md` 描述的是 V1 架构~~ **已重写** | `PROJECT_OVERVIEW.md` | — | 已按 V2/V7 真实链路重写第 5.4、8.4 节，并补第 11 章面试问答 |
| 9 | `RedisIDWorker` 的 `"ID_PREFIX"` 是字面量拼接 | `RedisIDWorker.java:36` | 常量名被当字符串写死，key 变成 `ID_PREFIX_SECKILL_VOUCHER_ORDER:日期` | 改成 `"icr:"` 或抽常量 |
| 10 | 秒杀券 `beginTime == null` 时跳过时间闸门写入 | `VoucherServiceImpl.java:120` | 该券没有开始时间限制，可能被提前抢 | 建券接口层校验必填 |

---

## 六、验证清单（怎么证明上面说的都成立）

```bash
# 1. 唯一索引存在
SHOW INDEX FROM tb_voucher_order;          # 应看到 uk_user_voucher，Non_unique=0
```

```bash
# 2. 预热正确（建券后）
GET  seckill:stock:13                      # "10"
TTL  seckill:stock:13                      # 正数，等于 endTime - now
HGETALL seckill:meta:13                    # begin / end，13 位毫秒戳
```

```bash
# 3. 全链路判定
# 首次抢购      → success
# 再抢一次      → "不能重复下单"        （Lua 返回 2）
# 抢空          → "库存不足"            （Lua 返回 1）
# HSET meta end 为过去   → "秒杀已结束"      （Lua 返回 4）
# HSET meta begin 为未来 → "秒杀尚未开始"    （Lua 返回 3）
# 过期券未预热（EXISTS=0）→ "库存不足" 而不是 500
```

```bash
# 4. 消费组自建（重启服务后）
XINFO GROUPS stream.orders                 # 应有 g1，日志无 NOGROUP
```

```bash
# 5. 唯一索引兜底路径（实测通过）
# 只剩"Redis 已购集合被清掉 / 消息重投"这一条路能走到唯一索引：
redis-cli SREM seckill:order:{voucherId} {userId}      # 只让 Redis 放行这一个用户
redis-cli INCR seckill:stock:{voucherId}               # 补回一个库存，避免被判"库存不足"
# 该用户再抢 → 接口 success，日志 INFO「用户{userId}对券{voucherId}重复下单，已忽略」，
#              tb_voucher_order 仍只有一条，tb_seckill_voucher.stock 没有多减
# ⚠️ 注意：看到那行 INFO 的前提是 count 预检（:437-443）没拦住。
#            count 是应用层乐观预检、排在 INSERT 之前，能拦住就轮不到唯一索引，
#            所以日常测试里这行日志本来就不该出现。
```

```sql
-- 6. 收尾：手动改过 Redis 库存后必须同步 DB
UPDATE tb_seckill_voucher SET stock = <值> WHERE voucher_id = {voucherId};
-- 对应 redis-cli SET seckill:stock:{voucherId} <值>
-- ⚠️ 顺带提醒：redis-cli SET 会把预热时设好的 TTL 清掉，
--    要保留得用 SET ... KEEPTTL（Redis 6.0+），或手工补 EXPIREAT <endTime 秒级戳>。
```

```bash
# 7. 更完整的验证清单
# 见 SECKILL_TEST_PLAN.md：47 条功能用例 + JMeter 压测 + 容灾 R1~R7 + 回归勾选清单。
```

---

## 七、如果要继续迭代（按性价比排序）

1. ~~**修 `handlePendingList` 死循环**（不足 #1）~~ **✅ 已在 V7 完成**（投递次数上限 + 1 秒退避）。
2. ~~**日志级别修正**（不足 #2）~~ **✅ 已在 V7 完成**（降为 `log.info`）。
3. ~~**展示层读 Redis 库存**（不足 #3）~~ **✅ 已在 V7 完成**（`queryVoucherOfShop` 覆写 `stock`）。
4. **压测**：`wrk`/`JMeter` 打 `POST /voucher-order/seckill/{id}`，对比 V1（纯 DB）与当前版的 QPS/平均耗时。**有数字的简历比没有数字的强很多**，这是目前性价比最高的一件事。完整的压测场景、CSV 多用户 token、判超卖 SQL、分层瓶颈排查方法见 `SECKILL_TEST_PLAN.md` 第 3 章。
5. **对账任务**：定时比对 `seckill:stock:{id}` 与 `tb_seckill_voucher.stock`，不一致时以 DB 为准修正 Redis，并打印告警。（毒消息被丢弃时 Redis 会比 DB 少卖 1 个，这是目前唯一会累积的偏差来源。）
6. **秒杀券下单资格预校验接口**：前端进详情页先查"我能不能抢"，减少无效请求（属于体验优化，不是正确性）。
7. **PEL 启动自愈**：在 `@PostConstruct` 里主动扫 pending，或用 `XAUTOCLAIM` 认领超时消息，补上"重启不重放"的窗口（见 V7 之后仍然存在）。
8. **把三份 key 前缀下沉到 `KEYS[]`**：消灭 `seckill.lua` 与 `RedisConstants` 的重复定义，属于低风险重构，但要重跑一轮回归。
9. **删掉 Redisson 依赖与 `RedisConfig` 的 Bean**：活代码已无引用，纯瘦身。
