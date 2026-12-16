package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface IVoucherOrderService extends IService<VoucherOrder> {
    /**
     * 秒杀优惠券
     * @param voucherId 优惠券id
     * @return 订单id
     */
    Result seckillVoucher(Long voucherId);
    /**
     * 创建订单
     * @param userId 用户id
     * @param voucherId 优惠券id
     * @return 订单id
     */
    //Result createVoucherOrder(Long userId, Long voucherId);

    /**
     * 创建订单
     * @return 订单id
     */
    void createVoucherOrder(VoucherOrder voucherOrder);
}
