package com.hmdp;

import com.hmdp.service.IShopService;
import com.hmdp.utils.RedisData;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import javax.annotation.Resource;
@SpringBootTest
public class saveRedisDate {
    @Resource
    private IShopService shopService;
    @Test
    public void saveShop(){
        shopService.saveShopToCache(1L, 60L);
    }
}
