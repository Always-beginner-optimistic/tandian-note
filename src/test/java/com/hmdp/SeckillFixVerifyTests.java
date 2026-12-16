package com.hmdp;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.hmdp.entity.Voucher;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.IVoucherService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisIDWorker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.PendingMessages;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 第三批改动（handlePendingList重试上限 / count日志级别 / 展示层读Redis库存）的验证测试。
 * <p>
 * 运行前提：本机 MySQL(hmpd库) 和 Redis 都要活着，跟启动应用要求一样。
 * 运行方式：IDEA 里直接右键 Run，或者 mvn -q test -Dtest=SeckillFixVerifyTests
 * <p>
 * 每个测试都会把改动的数据还原，不留脏数据。
 */
@SpringBootTest
class SeckillFixVerifyTests {

    private static final String STREAM_KEY = "stream.orders";
    private static final String GROUP = "g1";
    private static final String CONSUMER = "c1";

    @Autowired
    private IVoucherService voucherService;

    @Autowired
    private IVoucherOrderService voucherOrderService;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private RedisIDWorker redisIdWorker;

    @Autowired
    private DataSource dataSource;

    /**
     * 测试要观察消费线程打的日志，每条用例开始前清空收集器
     */
    @BeforeEach
    void setUp() {
        attachLogAppender();
    }

    @AfterEach
    void tearDown() {
        detachLogAppender();
    }

    // ==================== 改动 3：展示层读Redis库存 ====================

    /**
     * 待还原的Redis库存：key = Redis库存key，value = [原值, 原TTL秒数]
     */
    private final Map<String, String[]> stockToRestore = new HashMap<>();

    @Test
    @DisplayName("改动3：queryVoucherOfShop 的库存来自Redis，而不是数据库")
    void test1_displayReadsRedisStock() throws Exception {
        Long shopId = firstSeckillShopId();
        Long voucherId = firstSeckillVoucherId(shopId);
        String stockKey = RedisConstants.SECKILL_STOCK_KEY + voucherId;
        String dbStock = queryDbStock(voucherId);
        System.out.printf("[改动3] shopId=%d voucherId=%d, DB库存=%s, Redis库存=%s%n",
                shopId, voucherId, dbStock, stringRedisTemplate.opsForValue().get(stockKey));
        assertNotNull(dbStock, "券" + voucherId + "在 tb_seckill_voucher 里没有记录，换个券再测");

        try {
            // 场景A：把Redis库存改成一个和DB不一样的值，接口应该返回Redis的值
            // 用hash写是为了在tearDown里精确还原成原来那个key（set会覆盖掉TTL）
            int fakeStock = Integer.parseInt(dbStock) + 37;
            saveStockOnWrite(stockKey, String.valueOf(fakeStock));
            List<Voucher> vouchers = queryVouchers(shopId);
            Voucher voucher = findVoucher(vouchers, voucherId);
            assertNotNull(voucher, "接口没有返回券" + voucherId);
            System.out.printf("[改动3] 场景A：Redis写成%s，接口返回%s%n", fakeStock, voucher.getStock());
            if (voucher.getStock() == null || voucher.getStock() != fakeStock) {
                fail("展示层没读Redis：接口返回 " + voucher.getStock() + "，期望 " + fakeStock
                        + "（DB里是 " + dbStock + "，说明它读的还是DB）");
            }

            // 场景B：删掉库存key（模拟活动已结束、key被TTL回收），接口应该返回0而不是DB里的旧库存
            stringRedisTemplate.delete(stockKey);
            voucher = findVoucher(queryVouchers(shopId), voucherId);
            assertNotNull(voucher, "接口没有返回券" + voucherId);
            System.out.printf("[改动3] 场景B：删除库存key后接口返回%s%n", voucher.getStock());
            if (voucher.getStock() == null || voucher.getStock() != 0) {
                fail("库存key不存在时应该按售罄返回0，实际返回 " + voucher.getStock());
            }
            System.out.println("[改动3] ✅ 通过：展示层库存来自Redis");
        } finally {
            restoreAllStocks();
        }
    }

    // ==================== 改动 2：count 命中降到 info ====================

    @Test
    @DisplayName("改动2：幂等预检命中打INFO，不再打ERROR")
    void test2_countLogLevelIsInfo() throws Exception {
        Long[] pair = anyExistingOrderPair();
        Long userId = pair[0];
        Long voucherId = pair[1];
        System.out.printf("[改动2] 用库里已有的订单来测：userId=%d voucherId=%d%n", userId, voucherId);

        long before = countOrders(userId, voucherId);
        long stockBefore = Long.parseLong(queryDbStock(voucherId));

        com.hmdp.entity.VoucherOrder order = new com.hmdp.entity.VoucherOrder()
                .setId(redisIdWorker.nextId("test"))
                .setUserId(userId)
                .setVoucherId(voucherId);
        voucherOrderService.createVoucherOrder(order);

        List<ILoggingEvent> events = LOG_APPENDER.list;
        assertTrue(events.stream().noneMatch(e -> e.getFormattedMessage().contains("当前用户不是第一单")),
                "还在打旧版ERROR日志：当前用户不是第一单");
        ILoggingEvent infoEvent = events.stream()
                .filter(e -> e.getFormattedMessage().contains("跳过重复建单"))
                .findFirst()
                .orElse(null);
        assertNotNull(infoEvent, "没看到新版的INFO日志（期望包含『跳过重复建单』），实际日志：" + formattedMessages());
        assertTrue(infoEvent.getLevel() == Level.INFO,
                "日志级别不对，实际是 " + infoEvent.getLevel() + "，期望 INFO");

        // 顺带证明幂等预检确实生效：订单没多、DB库存没多扣
        assertTrue(countOrders(userId, voucherId) == before, "订单条数变了，说明预检没用上");
        assertTrue(Long.parseLong(queryDbStock(voucherId)) == stockBefore, "DB库存被多扣了");
        System.out.println("[改动2] ✅ 通过：命中幂等预检时打的是 INFO（" + infoEvent.getFormattedMessage() + "）");
    }

    // ==================== 改动 1：handlePendingList 不会被毒消息卡死 ====================

    @Test
    @DisplayName("改动1：毒消息重试超限后被丢弃，消费线程仍能继续处理新订单")
    void test3_pendingListNotStuckByPoisonMessage() throws Exception {
        // 这个用例真要建单，所以券必须“在Redis里已经预热且有库存”，否则Lua第一关就返回库存不足
        Long voucherId = firstPreheatedSeckillVoucherId();
        String stockKey = RedisConstants.SECKILL_STOCK_KEY + voucherId;
        String stockQty = stringRedisTemplate.opsForValue().get(stockKey);
        if (stockQty == null || Integer.parseInt(stockQty) <= 0) {
            fail("券" + voucherId + "的Redis库存是" + stockQty + "，先把库存补上再跑这个测试");
        }
        long testOrderId = -1L;

        try {
            // 1、灌一条毒消息：userId是字符串"abc"，转Long会失败，必然一直处理不好
            Map<String, String> poison = new HashMap<>();
            poison.put("userId", "abc");
            poison.put("voucherId", String.valueOf(voucherId));
            poison.put("id", "1");
            // 注意：这里必须声明成 RecordId，不能声明成 MapRecord——新版 add() 返回的就是 RecordId
            RecordId poisonRecordId =
                    stringRedisTemplate.opsForStream().add(StreamRecords.mapBacked(poison).withStreamKey(STREAM_KEY));
            assertNotNull(poisonRecordId, "毒消息没写进stream");
            System.out.println("[改动1] 已灌入毒消息 id=" + poisonRecordId.getValue() + "，等消费线程重试");

            // 2、等消费线程去处理它，等到它至少重试过一次
            long retrySeen = 0L;
            long retryDeadline = System.currentTimeMillis() + 10_000L;
            while (System.currentTimeMillis() < retryDeadline) {
                retrySeen = deliveryCountOf(poisonRecordId);
                if (retrySeen > 0L) {
                    break;
                }
                Thread.sleep(300L);
            }
            if (retrySeen > 0L) {
                System.out.println("[改动1] 毒消息投递次数已达到 " + retrySeen);
            } else {
                System.out.println("[改动1] 没观察到投递次数>0，可能已经被丢弃了，继续往下走");
            }

            // 3、再等它从pendingList里消失：旧版会无限重试，这条消息永远不会消失
            if (retrySeen > 0L) {
                boolean discarded = false;
                long discardDeadline = System.currentTimeMillis() + 25_000L;
                while (System.currentTimeMillis() < discardDeadline) {
                    if (deliveryCountOf(poisonRecordId) < 0L
                            || LOG_APPENDER.list.stream().anyMatch(e -> e.getFormattedMessage().contains("已丢弃"))) {
                        discarded = true;
                        break;
                    }
                    Thread.sleep(300L);
                }
                if (!discarded) {
                    fail("等了25秒毒消息还留在pendingList里，投递次数=" + deliveryCountOf(poisonRecordId)
                            + "，说明它还在被无限重试。日志：" + formattedMessages());
                }
                System.out.println("[改动1] 毒消息已被丢弃并ACK，投递次数查询结果=" + deliveryCountOf(poisonRecordId));
            }

            // 4、关键一步：再灌一条正常消息，如果消费线程被卡死了，这条永远不会落库
            long orderId = redisIdWorker.nextId("test");
            testOrderId = orderId;
            long testUserId = 999_999_999L;
            Map<String, String> normal = new HashMap<>();
            normal.put("userId", String.valueOf(testUserId));
            normal.put("voucherId", String.valueOf(voucherId));
            normal.put("id", String.valueOf(orderId));
            normal.put("payType", "1");
            normal.put("status", "1");
            stringRedisTemplate.opsForStream().add(StreamRecords.mapBacked(normal).withStreamKey(STREAM_KEY));
            System.out.println("[改动1] 已灌入正常消息 orderId=" + orderId + "，等它落库");

            long orderDeadline = System.currentTimeMillis() + 20_000L;
            while (System.currentTimeMillis() < orderDeadline && !orderExists(orderId)) {
                Thread.sleep(300L);
            }
            assertTrue(orderExists(orderId),
                    "正常消息没有落库，说明消费线程被毒消息卡死了（这正是旧版的表现）。日志：" + formattedMessages());
            System.out.println("[改动1] ✅ 通过：毒消息被丢弃后，新消息仍然能正常落库");
        } finally {
            // 还原：删掉测试订单、把DB库存加回去、清掉测试过程中改过的Redis库存
            if (testOrderId > 0L) {
                voucherOrderService.removeById(testOrderId);
                // 建单时DB库存减了1，这里加回去
                restoreDbStock(voucherId);
            }
            restoreAllStocks();
        }
    }

    /**
     * 把建单时扣掉的1个DB库存补回去
     */
    private void restoreDbStock(Long voucherId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "UPDATE tb_seckill_voucher SET stock = stock + 1 WHERE voucher_id = ?")) {
            statement.setLong(1, voucherId);
            statement.executeUpdate();
        }
    }

    // ==================== 以下是工具方法 ====================

    private static ListAppender<ILoggingEvent> LOG_APPENDER;

    private void attachLogAppender() {
        Logger logger = (Logger) LoggerFactory.getLogger("com.hmdp.service.impl.VoucherOrderServiceImpl");
        LOG_APPENDER = new ListAppender<>();
        LOG_APPENDER.start();
        logger.addAppender(LOG_APPENDER);
    }

    private void detachLogAppender() {
        Logger logger = (Logger) LoggerFactory.getLogger("com.hmdp.service.impl.VoucherOrderServiceImpl");
        logger.detachAppender(LOG_APPENDER);
        if (LOG_APPENDER != null) {
            LOG_APPENDER.stop();
        }
    }

    private String formattedMessages() {
        StringBuilder sb = new StringBuilder();
        for (ILoggingEvent event : LOG_APPENDER.list) {
            sb.append(event.getLevel()).append(" ").append(event.getFormattedMessage()).append(" | ");
        }
        return sb.toString();
    }

    /**
     * 记下Redis库存key的原值和原TTL，用于测试结束后精确还原（不能只还原值，否则会把TTL弄丢）
     */
    private void saveStockOnWrite(String stockKey, String value) {
        if (!stockToRestore.containsKey(stockKey)) {
            String originValue = stringRedisTemplate.opsForValue().get(stockKey);
            Long originTtl = stringRedisTemplate.getExpire(stockKey, TimeUnit.SECONDS);
            stockToRestore.put(stockKey, new String[]{originValue, originTtl == null ? "-1" : originTtl.toString()});
        }
        // 直接set会清掉TTL，这里没有别的办法，还原时再按记录把TTL补回去
        stringRedisTemplate.opsForValue().set(stockKey, value);
    }

    private void restoreAllStocks() {
        for (Map.Entry<String, String[]> entry : stockToRestore.entrySet()) {
            String key = entry.getKey();
            String originValue = entry.getValue()[0];
            long originTtl = Long.parseLong(entry.getValue()[1]);
            if (originValue == null) {
                stringRedisTemplate.delete(key);
                continue;
            }
            if (originTtl > 0L) {
                stringRedisTemplate.opsForValue().set(key, originValue, originTtl, TimeUnit.SECONDS);
            } else {
                stringRedisTemplate.opsForValue().set(key, originValue);
            }
        }
        stockToRestore.clear();
    }

    private List<Voucher> queryVouchers(Long shopId) {
        com.hmdp.dto.Result result = voucherService.queryVoucherOfShop(shopId);
        assertTrue(Boolean.TRUE.equals(result.getSuccess()), "查询优惠券列表失败：" + result.getErrorMsg());
        @SuppressWarnings("unchecked")
        List<Voucher> vouchers = (List<Voucher>) result.getData();
        assertNotNull(vouchers, "接口没有返回数据");
        return vouchers;
    }

    private Voucher findVoucher(List<Voucher> vouchers, Long voucherId) {
        for (Voucher voucher : vouchers) {
            if (voucherId.equals(voucher.getId())) {
                return voucher;
            }
        }
        return null;
    }

    private Long firstSeckillShopId() throws Exception {
        String sql = "SELECT v.shop_id FROM tb_voucher v JOIN tb_seckill_voucher sv ON v.id = sv.voucher_id "
                + "WHERE v.status = 1 AND sv.stock > 0 ORDER BY sv.end_time DESC LIMIT 1";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rs = statement.executeQuery()) {
            if (!rs.next()) {
                fail("库里没有任何上架且有库存的秒杀券，先建一张再跑测试");
            }
            return rs.getLong(1);
        }
    }

    private Long firstSeckillVoucherId(Long shopId) throws Exception {
        String sql = "SELECT v.id FROM tb_voucher v JOIN tb_seckill_voucher sv ON v.id = sv.voucher_id "
                + "WHERE v.shop_id = ? AND v.status = 1 AND sv.stock > 0 ORDER BY sv.end_time DESC LIMIT 1";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, shopId);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    fail("shop " + shopId + " 下没有还有库存的秒杀券");
                }
                return rs.getLong(1);
            }
        }
    }

    /**
     * 找一张“已经预热且Redis里还有库存”的秒杀券。
     * <p>
     * 为什么不能只看DB：券可能已经过期（TTL到了Redis key自己消失），也可能压根没走过addSeckillVoucher的预热。
     * 这种券调秒杀接口只会返回“库存不足”，跑不了健壮性测试。
     * <p>
     * 先在DB里按end_time倒序取若干候选，再看谁在Redis里有大于0的库存，第一个命中的就是要用的券。
     */
    private Long firstPreheatedSeckillVoucherId() throws Exception {
        String sql = "SELECT v.id FROM tb_voucher v JOIN tb_seckill_voucher sv ON v.id = sv.voucher_id "
                + "WHERE v.status = 1 AND sv.end_time > NOW() AND sv.stock > 0 "
                + "ORDER BY sv.end_time DESC LIMIT 20";
        java.util.List<Long> candidates = new java.util.ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                candidates.add(rs.getLong(1));
            }
        }
        for (Long candidate : candidates) {
            String stock = stringRedisTemplate.opsForValue().get(RedisConstants.SECKILL_STOCK_KEY + candidate);
            if (stock != null && Integer.parseInt(stock) > 0) {
                System.out.println("[选券] 使用券" + candidate + "，Redis库存=" + stock);
                return candidate;
            }
        }
        fail("DB里没有“已预热且在有效期内”的秒杀券。请在库里建一张正常秒杀券，并确认它的"
                + "结束时间在未来、且 tb_seckill_voucher.stock > 0（走 addSeckillVoucher 会自动预热）；"
                + "或者手动执行 SET " + RedisConstants.SECKILL_STOCK_KEY + "<券id> <正数库存> 和 HSET "
                + RedisConstants.SECKILL_META_KEY + "<券id> begin <开始毫秒戳> end <结束毫秒戳> 之后再跑。"
                + "本次DB候选券id=" + candidates);
        return null;
    }

    private String queryDbStock(Long voucherId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?")) {
            statement.setLong(1, voucherId);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private Long[] anyExistingOrderPair() throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT user_id, voucher_id FROM tb_voucher_order LIMIT 1");
             ResultSet rs = statement.executeQuery()) {
            if (!rs.next()) {
                fail("tb_voucher_order 里一条订单都没有，先在页面上买一单再跑这个测试");
            }
            return new Long[]{rs.getLong(1), rs.getLong(2)};
        }
    }

    private long countOrders(Long userId, Long voucherId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT COUNT(*) FROM tb_voucher_order WHERE user_id = ? AND voucher_id = ?")) {
            statement.setLong(1, userId);
            statement.setLong(2, voucherId);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private boolean orderExists(long orderId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT COUNT(*) FROM tb_voucher_order WHERE id = ?")) {
            statement.setLong(1, orderId);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getLong(1) > 0;
            }
        }
    }

    /**
     * 查某条消息在pendingList里被投递过几次，返回 -1 表示它已经不在pendingList里（已被ACK或丢弃）
     * <p>
     * 这里走的是和主代码 getDeliveryCount(RecordId) 同一条路，免得再踩一次 API 版本的坑。
     */
    private long deliveryCountOf(RecordId recordId) {
        PendingMessages pendingMessages = stringRedisTemplate.opsForStream().pending(
                STREAM_KEY, Consumer.from(GROUP, CONSUMER));
        for (PendingMessage pendingMessage : pendingMessages) {
            if (recordId.equals(pendingMessage.getId())) {
                return pendingMessage.getTotalDeliveryCount();
            }
        }
        return -1L;
    }
}
