package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisIDWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
// 旧版"一人一单"用Redisson分布式锁实现，已由数据库唯一索引uk_user_voucher替代，此类不再使用
//import com.hmdp.utils.SimpleRedisLock;
//import org.redisson.api.RLock;
//import org.redisson.api.RedissonClient;
//import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.data.domain.Range;
import javax.annotation.PostConstruct;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Autowired
    private ISeckillVoucherService seckillVoucherService;

    @Autowired
    private RedisIDWorker redisIdWorker;

    @Autowired
    private IVoucherOrderService voucherOrderService;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    // 旧版：一人一单用Redisson分布式锁
    /*
    @Autowired
    private RedissonClient redissonClient;
    */

    /**
     * 线程池
     */
    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    /**
     * 队列名
     */
    private static final String queueName = "stream.orders";

    /**
     * 消费组名
     */
    private static final String SECKILL_ORDER_GROUP = "g1";

    /**
     * 消费者名
     */
    private static final String SECKILL_ORDER_CONSUMER = "c1";

    /**
     * pending消息最大重试次数，超过则ACK丢弃，避免一条毒消息永久卡死消费线程
     */
    private static final long SECKILL_ORDER_MAX_RETRY = 3L;

    /**
     * 重放pending消息失败后的休眠时间（毫秒）
     * <p>
     * 为什么是1秒：重放pending用的读法是 ReadOffset.from("0")，它每次都会立刻把pending里的消息再读出来，
     * block(1s) 根本不生效、messageList永远非空，所以失败分支的休眠就是唯一的重试节流阀。
     * 旧版这里只睡20毫秒，等于以每秒50次的频率疯狂重试同一条消息，
     * 上限3次在几十毫秒内就被烧完，重试次数这个指标也失去意义（现场见过"重试1800次仍失败"）。
     * 改成1秒，与主消费线程block(1s)的节奏一致，MAX_RETRY的语义才回到"真的重试了几轮"。
     */
    private static final long SECKILL_ORDER_RETRY_SLEEP_MS = 1000L;

    @PostConstruct
    private void init() {
        // Redis Stream的消费组不会随stream自动创建，必须提前建好，否则XREADGROUP会一直报NOGROUP
        createGroupIfAbsent();
        // 执行线程任务
        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
    }

    /**
     * 幂等创建消费组：消费组不会随stream自动创建，提前建好，避免XREADGROUP一直报NOGROUP
     */
    private void createGroupIfAbsent() {
        try {
            stringRedisTemplate.opsForStream().createGroup(queueName, ReadOffset.from("$"), SECKILL_ORDER_GROUP);
            log.info("创建秒杀订单消费组 {}-{}", queueName, SECKILL_ORDER_GROUP);
        } catch (Exception e) {
            // 消费组已存在时Redis返回BUSYGROUP，属于正常情况
            log.info("秒杀订单消费组已存在，跳过创建: {}", e.getMessage());
        }
    }

    /**
     * 线程任务: 不断从消息队列中获取订单
     */
    private class VoucherOrderHandler implements Runnable {
        @Override
        public void run() {
            while (true) {
                try {
                    // 1、从消息队列中获取订单信息 XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 1000 STREAMS streams.order >
                    List<MapRecord<String, Object, Object>> messageList = stringRedisTemplate.opsForStream().read(
                            Consumer.from(SECKILL_ORDER_GROUP, SECKILL_ORDER_CONSUMER),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(1)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );
                    // 2、判断消息获取是否成功
                    if (messageList == null || messageList.isEmpty()) {
                        // 2.1 消息获取失败，说明没有消息，进入下一次循环获取消息
                        continue;
                    }
                    // 3、消息获取成功，可以下单
                    // 将消息转成VoucherOrder对象
                    MapRecord<String, Object, Object> record = messageList.get(0);
                    VoucherOrder voucherOrder = toVoucherOrder(record);
                    handleVoucherOrder(voucherOrder);
                    // 4、ACK确认 SACK stream.orders g1 id
                    stringRedisTemplate.opsForStream().acknowledge(queueName, SECKILL_ORDER_GROUP, record.getId());
                } catch (Exception e) {
                    log.error("处理订单异常", e);
                    // 处理异常消息
                    handlePendingList();
                }
            }
        }
    }

    /**
     * 把stream中的一条消息转成订单对象
     */
    private VoucherOrder toVoucherOrder(MapRecord<String, Object, Object> record) {
        Map<Object, Object> messageMap = record.getValue();
        return BeanUtil.fillBeanWithMap(messageMap, new VoucherOrder(), true);
    }

    // 旧版：pendingList没有重试次数上限，一条永远处理不好的消息会把消费线程永久卡在 while(true) 里
    /*
    private void handlePendingList() {
        while (true) {
            try {
                // 1、从pendingList中获取订单信息 XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 1000 STREAMS streams.order 0
                List<MapRecord<String, Object, Object>> messageList = stringRedisTemplate.opsForStream().read(
                        Consumer.from("g1", "c1"),
                        StreamReadOptions.empty().count(1).block(Duration.ofSeconds(1)),
                        StreamOffset.create(queueName, ReadOffset.from("0"))
                );
                // 2、判断pendingList中是否有效性
                if (messageList == null || messageList.isEmpty()) {
                    // 2.1 pendingList中没有消息，直接结束循环
                    break;
                }
                // 3、pendingList中有消息
                // 将消息转成VoucherOrder对象
                MapRecord<String, Object, Object> record = messageList.get(0);
                Map<Object, Object> messageMap = record.getValue();
                VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(messageMap, new VoucherOrder(), true);
                handleVoucherOrder(voucherOrder);
                // 4、ACK确认 SACK stream.orders g1 id
                stringRedisTemplate.opsForStream().acknowledge(queueName, "g1", record.getId());
            } catch (Exception e) {
                log.error("处理订单异常", e);
                // 这里不用调自己，直接就进入下一次循环，再从pendingList中取，这里只需要休眠一下，防止获取消息太频繁
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ex) {
                    log.error("线程休眠异常", ex);
                }
            }
        }
    }
    */

    /**
     * 处理未确认消息（pendingList）
     * <p>
     * 新版：用XPENDING把消息的投递次数读出来，超过 SECKILL_ORDER_MAX_RETRY 次就ACK丢弃并打错误日志。
     * 旧版是 while(true) 无限重试，只要有一条永远处理不好的消息，消费线程就被永久卡在这个循环里，
     * 后面所有正常订单都再也落不了库（表现为前端一直"抢购成功"，订单却不进数据库）。
     */
    private void handlePendingList() {
        while (true) {
            List<MapRecord<String, Object, Object>> messageList;
            try {
                // 1、从pendingList中获取订单信息 XREADGROUP GROUP g1 c1 COUNT 1 BLOCK 1000 STREAMS streams.order 0
                messageList = stringRedisTemplate.opsForStream().read(
                        Consumer.from(SECKILL_ORDER_GROUP, SECKILL_ORDER_CONSUMER),
                        StreamReadOptions.empty().count(1).block(Duration.ofSeconds(1)),
                        StreamOffset.create(queueName, ReadOffset.from("0"))
                );
            } catch (Exception e) {
                log.error("读取pendingList异常", e);
                // 1.1 读不到pendingList（例如Redis不可用），直接结束循环，交给外层消费线程下一轮重试
                break;
            }
            // 2、判断pendingList中是否有效性
            if (messageList == null || messageList.isEmpty()) {
                // 2.1 pendingList中没有消息，直接结束循环
                break;
            }
            // 3、pendingList中有消息，先查它已经被投递过几次
            MapRecord<String, Object, Object> record = messageList.get(0);
            long deliveryCount = getDeliveryCount(record.getId());
            if (deliveryCount > SECKILL_ORDER_MAX_RETRY) {
                // 4、超过最大重试次数：判定为毒消息，ACK丢弃并打错误日志，
                //    否则它会一直被XREADGROUP读回来，把消费线程锁死在这个循环里
                log.error("订单消息重试{}次仍失败，已丢弃: {}", deliveryCount, record.getId());
                try {
                    stringRedisTemplate.opsForStream().acknowledge(queueName, SECKILL_ORDER_GROUP, record.getId());
                } catch (Exception e) {
                    log.error("丢弃毒消息失败: {}", record.getId(), e);
                }
                // 4.1 继续处理pendingList里剩下的消息
                continue;
            }
            // 5、没超过上限，正常重试
            try {
                VoucherOrder voucherOrder = toVoucherOrder(record);
                handleVoucherOrder(voucherOrder);
                // 5.1 ACK确认 SACK stream.orders g1 id
                stringRedisTemplate.opsForStream().acknowledge(queueName, SECKILL_ORDER_GROUP, record.getId());
            } catch (Exception e) {
                log.error("处理pending消息异常，等待下次重试: {}", record.getId(), e);
                // 5.2 休眠一下，防止获取消息太频繁（旧值：Thread.sleep(20)）
                try {
                    Thread.sleep(SECKILL_ORDER_RETRY_SLEEP_MS);
                } catch (InterruptedException ex) {
                    // 5.3 恢复中断标记并结束循环，让消费线程能被正常关闭
                    Thread.currentThread().interrupt();
                    log.error("线程休眠异常", ex);
                    break;
                }
            }
        }
    }

    /**
     * 查询一条pending消息已经被投递过几次
     */
    private long getDeliveryCount(RecordId recordId) {
        try {
            PendingMessages pendingMessages = stringRedisTemplate.opsForStream().pending(
                    queueName,
                    Consumer.from(SECKILL_ORDER_GROUP, SECKILL_ORDER_CONSUMER),
                    Range.unbounded(),
                    100L
            );
            for (PendingMessage pendingMessage : pendingMessages) {
                if (recordId.equals(pendingMessage.getId())) {
                    return pendingMessage.getTotalDeliveryCount();
                }
            }
        } catch (Exception e) {
            log.error("查询pending消息投递次数异常: {}", recordId, e);
        }
        return 0L;
    }

    /**
     * 创建订单
     * <p>
     * 新版：不用锁。Redis的已购集合 + 数据库唯一索引 uk_user_voucher 已经保证了一人一单，
     * 重复消息由 DuplicateKeyException 兜底。
     */
    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        try {
            // 创建订单（使用代理对象调用，是为了确保事务生效）
            voucherOrderService.createVoucherOrder(voucherOrder);
        } catch (DuplicateKeyException e) {
            // 撞上唯一索引 uk_user_voucher(user_id, voucher_id)：
            // Redis里的已购集合已经拦掉了绝大多数重复请求，能走到这里说明是重复消息，
            // 或Redis数据丢失后的重复请求 → 当作幂等命中正常ACK，不再重试
            log.info("用户{}对券{}重复下单，已忽略", voucherOrder.getUserId(), voucherOrder.getVoucherId());
        }
    }

    // 旧版：每个用户一把Redisson锁，串行化建单
    /*
    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        boolean isLock = lock.tryLock();
        if (!isLock) {
            // 索取锁失败，重试或者直接抛异常（这个业务是一人一单，所以直接返回失败信息）
            log.error("一人只能下一单");
            return;
        }
        try {
            // 创建订单（使用代理对象调用，是为了确保事务生效）
            voucherOrderService.createVoucherOrder(voucherOrder);
        } finally {
            lock.unlock();
        }
    }
    */

    /**
     * 加载 判断秒杀券库存是否充足 并且 判断用户是否已下单 的Lua脚本
     */
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    // 旧版：把代理对象的引用提升成成员变量
    /*
    private IVoucherOrderService proxy;
    */

    /**
     * 抢购秒杀券
     *
     * @param voucherId
     * @return
     */
    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("_SECKILL_VOUCHER_ORDER");

        // 1、执行Lua脚本：时间窗口 + 库存 + 一人一单，三段判断在Redis里原子完成
        Result result;
        try {
            Long code = stringRedisTemplate.execute(
                    SECKILL_SCRIPT,
                    Collections.emptyList(),
                    voucherId.toString(),
                    userId.toString(),
                    String.valueOf(orderId),
                    String.valueOf(System.currentTimeMillis())
            );
            result = parseSeckillCode(code);
        } catch (Exception e) {
            log.error("Lua脚本执行失败");
            throw new RuntimeException(e);
        }
        if (result != null) {
            return result;
        }

        // 2、下单资格已拿到，订单消息也已经进了队列，直接返回订单号
        return Result.ok(orderId);
    }

    // 旧版：seckillVoucher 结尾取代理对象并存进成员变量
    /*
    // 索取锁成功，创建代理对象，使用代理对象调用第三方事务方法， 防止事务失效
    IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
    this.proxy = proxy;
    */

    /**
     * 把Lua脚本的返回码翻译成对前端的响应
     *
     * @return 返回null表示抢购成功，可以继续下单流程
     */
    private Result parseSeckillCode(Long code) {
        if (code == null) {
            return Result.fail("秒杀券不存在");
        }
        switch (code.intValue()) {
            case 0:
                // 下单成功
                return null;
            case 2:
                return Result.fail("不能重复下单");
            case 3:
                return Result.fail("秒杀尚未开始");
            case 4:
                return Result.fail("秒杀已结束");
            default:
                // 1：库存不足，也包括库存key不存在（未预热或活动已过期）
                return Result.fail("库存不足");
        }
    }

    /**
     * 创建订单
     *
     * @param voucherOrder
     * @return
     */
    @Transactional
    @Override
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // 1、判断当前用户是否是第一单
        // 旧版：用error级别打印
        /*
        long count = this.count(new LambdaQueryWrapper<VoucherOrder>()
                .eq(VoucherOrder::getUserId, userId)
                .eq(VoucherOrder::getVoucherId, voucherId));
        if (count >= 1) {
            // 当前用户不是第一单
            log.error("当前用户不是第一单");
            return;
        }
        */
        // 新版：这里只是幂等预检命中，属于正常分支（Redis已购集合丢失、消息重投都会走到这里），
        // 旧版用error级别会污染日志、掩盖真实故障，所以降为info
        long count = this.count(new LambdaQueryWrapper<VoucherOrder>()
                .eq(VoucherOrder::getUserId, userId)
                .eq(VoucherOrder::getVoucherId, voucherId));
        if (count >= 1) {
            log.info("用户{}对券{}已有订单，跳过重复建单", userId, voucherId);
            return;
        }
        // 2、用户是第一单，可以下单，秒杀券库存数量减一
        boolean flag = seckillVoucherService.update(new LambdaUpdateWrapper<SeckillVoucher>()
                .eq(SeckillVoucher::getVoucherId, voucherId)
                .gt(SeckillVoucher::getStock, 0)
                .setSql("stock = stock -1"));
        if (!flag) {
            throw new RuntimeException("秒杀券扣减失败");
        }
        // 3、将订单保存到数据库
        flag = this.save(voucherOrder);
        if (!flag) {
            throw new RuntimeException("创建秒杀券订单失败");
        }
    }
    //基于分布式锁和阻塞队列实现的秒杀功能
    /**
     * 抢购秒杀券
     *
     * @param voucherId
     * @return
     */
    /*
    @Override
    public Result seckillVoucher(Long voucherId) {
        // 1、查询秒杀券
        SeckillVoucher voucher = seckillVoucherService.getById(voucherId);
        // 2、判断秒杀券是否合法
        if (voucher.getBeginTime().isAfter(LocalDateTime.now())) {
            // 秒杀券的开始时间在当前时间之后
            return Result.fail("秒杀尚未开始");
        }
        if (voucher.getEndTime().isBefore(LocalDateTime.now())) {
            // 秒杀券的结束时间在当前时间之前
            return Result.fail("秒杀已结束");
        }
        if (voucher.getStock() < 1) {
            return Result.fail("秒杀券已抢空");
        }
        // 3、创建订单
        Long userId = UserHolder.getUser().getId();
        // 1.同步锁
        *//*synchronized (userId.toString().intern()) {
            创建代理对象，使用代理对象调用第三方事务方法， 防止事务失效
            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
            return proxy.createVoucherOrder(userId, voucherId);
            return voucherOrderService.createVoucherOrder(userId, voucherId);
        }*//*

        // 2.redis锁
        //SimpleRedisLock lock = new SimpleRedisLock(stringRedisTemplate, "order:" + userId);

        // 3.redisson锁
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        boolean isLock = lock.tryLock();
        if (!isLock) {
            // 索取锁失败，重试或者直接抛异常（这个业务是一人一单，所以直接返回失败信息）
            return Result.fail("一人只能下一单");
        }
        try {
            // 索取锁成功，创建代理对象，使用代理对象调用第三方事务方法， 防止事务失效
            return voucherOrderService.createVoucherOrder(userId, voucherId);
        } finally {
            lock.unlock();
        }


    }

    *//**
     * 创建订单
     *
     * @param userId
     * @param voucherId
     * @return
     *//*
    @Transactional
    public Result createVoucherOrder(Long userId, Long voucherId) {
//        synchronized (userId.toString().intern()) {
        // 1、判断当前用户是否是第一单
        int count = query().eq("user_id", userId)
                .eq("voucher_id", voucherId).count();

        if (count >= 1) {
            // 当前用户不是第一单
            return Result.fail("用户已购买");
        }
        // 2、用户是第一单，可以下单，秒杀券库存数量减一
        boolean flag = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)
                .gt("stock", 0)
                .update();
        if (!flag) {
            throw new RuntimeException("秒杀券扣减失败");
        }
        // 3、创建对应的订单，并保存到数据库
        VoucherOrder voucherOrder = new VoucherOrder();
        // 生成订单id
        long orderId = redisIdWorker.nextId("SECKILL_VOUCHER_ORDER");
        voucherOrder.setId(orderId);
        voucherOrder.setUserId(UserHolder.getUser().getId());
        voucherOrder.setVoucherId(voucherId);
        flag = this.save(voucherOrder);
        if (!flag) {
            throw new RuntimeException("创建秒杀券订单失败");
        }
        // 4、返回订单id
        return Result.ok(orderId);
//        }
    }*/

}
