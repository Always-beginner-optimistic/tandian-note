package com.hmdp.config;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.impl.LaissezFaireSubTypeValidator;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;

import java.time.Duration;

@Configuration
public class CacheConfig {

    @Bean
    public RedisCacheManager cacheManager(RedisConnectionFactory redisConnectionFactory) {
        // 创建并配置 ObjectMapper，用于 JSON 序列化/反序列化
        ObjectMapper objectMapper = new ObjectMapper();
        // 设置所有属性的可见性为 ANY，确保私有字段也能被序列化
        objectMapper.setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.ANY);
        // 启用默认类型信息，用于多态类型的序列化和反序列化
        // LaissezFaireSubTypeValidator 允许所有子类型的序列化和反序列化
        // NON_FINAL 表示对非 final 类启用类型信息存储
        objectMapper.activateDefaultTyping(LaissezFaireSubTypeValidator.instance, ObjectMapper.DefaultTyping.NON_FINAL);
        // 注册 JavaTimeModule，支持 Java 8 时间类型（LocalDateTime、LocalDate 等）的序列化/反序列化
        objectMapper.registerModule(new JavaTimeModule());

        // 使用配置好的 ObjectMapper 创建 JSON 序列化器
        GenericJackson2JsonRedisSerializer jsonSerializer = new GenericJackson2JsonRedisSerializer(objectMapper);

        // 配置 Redis 缓存的默认行为
        RedisCacheConfiguration config = RedisCacheConfiguration.defaultCacheConfig()
                // 设置缓存过期时间为 30 分钟
                .entryTtl(Duration.ofMinutes(30))
                // 设置 key 的序列化方式为 StringRedisSerializer（使用字符串作为 key）
                .serializeKeysWith(RedisSerializationContext.SerializationPair
                        .fromSerializer(new StringRedisSerializer()))
                // 设置 value 的序列化方式为 JSON（使用上面配置的 jsonSerializer）
                .serializeValuesWith(RedisSerializationContext.SerializationPair
                        .fromSerializer(jsonSerializer))
                // 禁止缓存 null 值，防止缓存穿透
                .disableCachingNullValues();

        // 构建并返回 RedisCacheManager
        return RedisCacheManager.builder(redisConnectionFactory)
                // 使用上述配置作为默认配置
                .cacheDefaults(config)
                .build();

    }
}
