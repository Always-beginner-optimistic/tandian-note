package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface IShopService extends IService<Shop> {
    /**
     * 根据id查询商铺信息
     *
     * @param id 商铺id
     * @return 商铺详情数据
     */
    Result queryById(Long id);
    /**
     * 更新商铺信息
     *
     * @param shop 商铺数据
     * @return 商铺id
     */
    Result update(Shop shop);

    /**
     * 将商铺数据保存到缓存中（带逻辑过期时间）
     *
     * @param id 商铺id
     * @param expireSeconds 逻辑过期时间（秒）
     */
    void saveShopToCache(Long id, Long expireSeconds);
}
