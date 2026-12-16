package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.Voucher;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherService;
import com.hmdp.utils.RedisConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.List;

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
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 查询优惠券信息
        List<Voucher> vouchers = getBaseMapper().queryVoucherOfShop(shopId);
        // 秒杀券的库存已经在Redis里预减：展示层以Redis为准，DB的stock退化成对账依据。
        // 注意这里是每张秒杀券一次GET（N次GET），券列表通常只有几张，可以接受；
        // 如果以后列表很长，应该换成Pipeline或MGET一次性取回。
        for (Voucher voucher : vouchers) {
            // 只处理秒杀券（type=1）；普通券没有tb_seckill_voucher记录，它的stock本来就是null，不要动
            if (voucher.getType() == null || voucher.getType() != 1) {
                continue;
            }
            String stock = stringRedisTemplate.opsForValue().get(RedisConstants.SECKILL_STOCK_KEY + voucher.getId());
            if (stock != null) {
                // 以Redis的实时库存覆盖DB里的旧库存
                voucher.setStock(Integer.valueOf(stock));
                continue;
            }
            // 库存key不存在有两种可能，Redis无法区分，这里统一按售罄展示：
            //   ① 券创建时就已经结束（没有预热）
            //   ② 活动已结束，库存key被TTL回收
            voucher.setStock(0);
        }
        // 返回结果
        return Result.ok(vouchers);
    }

    @Override
    @Transactional
    public void addSeckillVoucher(Voucher voucher) {
        // 保存优惠券
        save(voucher);
        // 保存秒杀信息
        SeckillVoucher seckillVoucher = new SeckillVoucher();
        seckillVoucher.setVoucherId(voucher.getId());
        seckillVoucher.setStock(voucher.getStock());
        seckillVoucher.setBeginTime(voucher.getBeginTime());
        seckillVoucher.setEndTime(voucher.getEndTime());
        seckillVoucherService.save(seckillVoucher);
        // 把库存和时间窗口预热到Redis：秒杀请求只读Redis，DB里的库存字段退化成对账依据
        preheatSeckillVoucher(seckillVoucher);
    }

    /**
     * 预热秒杀券：写入库存key、时间窗口metaKey
     * <p>
     * 库存必须用 setIfAbsent 写：预热可能被重复触发（接口重试、将来的定时任务），
     * 用 set 会把已经扣减过的库存重置回满，直接造成超卖。
     * <p>
     * 库存key的TTL取到秒杀结束时刻，活动结束key自动回收，不需要额外的清理任务。
     */
    private void preheatSeckillVoucher(SeckillVoucher seckillVoucher) {
        Long voucherId = seckillVoucher.getVoucherId();
        Integer stock = seckillVoucher.getStock();
        LocalDateTime beginTime = seckillVoucher.getBeginTime();
        LocalDateTime endTime = seckillVoucher.getEndTime();
        String stockKey = RedisConstants.SECKILL_STOCK_KEY + voucherId;

        // 0、公共校验前置：任何一项不合法都不该碰Redis，避免留下半截预热数据
        if (voucherId == null) {
            log.warn("秒杀券缺少id，跳过预热");
            return;
        }
        if (stock == null || stock < 0) {
            log.warn("秒杀券{}库存异常，跳过预热", voucherId);
            return;
        }
        if (endTime == null) {
            log.warn("秒杀券{}没有结束时间，无法确定预热key的TTL，跳过预热", voucherId);
            return;
        }
        long ttl = endTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli() - System.currentTimeMillis();
        if (ttl <= 0) {
            // 已经结束的券不预热；也避免 SET ... EX 传非正数导致Redis报错
            log.warn("秒杀券{}已经结束，不再预热", voucherId);
            return;
        }

        // 1、时间窗口：幂等写meta，begin写入成功才补end和过期时间
        if (beginTime != null) {
            String metaKey = RedisConstants.SECKILL_META_KEY + voucherId;
            if (Boolean.TRUE.equals(stringRedisTemplate.opsForHash().putIfAbsent(metaKey, "begin", epochMillis(beginTime)))) {
                stringRedisTemplate.opsForHash().put(metaKey, "end", epochMillis(endTime));
                // meta只用来区分“未开始/已结束”，比库存key多留一天，避免边界上读不到
                stringRedisTemplate.expireAt(metaKey, Date.from(endTime.plusDays(1).atZone(ZoneId.systemDefault()).toInstant()));
            }
        } else {
            log.warn("秒杀券{}缺少开始时间，本次不写时间闸门", voucherId);
        }

        // 2、库存：setIfAbsent幂等写入，自带TTL；库存为0也要写，这样Lua返回的是“库存不足”而不是把这张券当成不存在的活动
        stringRedisTemplate.opsForValue().setIfAbsent(stockKey, stock.toString(), Duration.ofMillis(ttl));
    }

    private String epochMillis(LocalDateTime time) {
        return String.valueOf(time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli());
    }
}
