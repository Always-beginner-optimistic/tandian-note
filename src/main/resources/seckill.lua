--- Description 判断时间窗口 && 判断库存是否充足 && 判断用户是否已下单
-- @global ARGV redis.call
-- 优惠券id
local voucherId = ARGV[1];
-- 用户id
local userId = ARGV[2];
-- 订单id
local orderId = ARGV[3];
-- 当前时间戳（毫秒，由Java侧传入，避免Lua调用TIME带来的不确定性）
local now = tonumber(ARGV[4]);

-- 库存的key
local stockKey = 'seckill:stock:' .. voucherId;
-- 已下单用户集合的key
local orderKey = 'seckill:order:' .. voucherId;
-- 秒杀券元信息（开始、结束时间）的key
local metaKey = 'seckill:meta:' .. voucherId;

-- 1、读取活动状态：stock是字符串或false，beginTime/endTime是数字或nil
-- stock存在说明活动还在有效期内（过期后key被TTL回收），此时才需要判时间窗口
local stock = redis.call('GET', stockKey);
local beginTime = false;
local endTime = false;
if stock then
	beginTime = tonumber(redis.call('HGET', metaKey, 'begin'));
	endTime = tonumber(redis.call('HGET', metaKey, 'end'));
	if beginTime and now < beginTime then
		-- 秒杀尚未开始，返回3
		return 3;
	end
	if endTime and now > endTime then
		-- 秒杀已结束，返回4
		return 4;
	end
end

-- 2、库存闸门：key不存在（没预热或已过期）或库存不足，统一返回1
if (not stock) or (tonumber(stock) <= 0) then
	-- 库存不足，返回1
	return 1;
end

-- 3、一人一单：判断用户是否已经下过单 SISMEMBER orderKey userId
if (redis.call('SISMEMBER', orderKey, userId) == 1) then
	-- 用户已下单，返回2
	return 2;
end

-- 4、扣库存、记录已下单、发送消息到队列当中
redis.call('INCRBY', stockKey, -1);
if redis.call('SADD', orderKey, userId) == 1 then
	-- 集合是Lua创建的，过期时间也只能在这里设：活动结束后集合没有存在意义，不收会永久占用内存
	if endTime then
		redis.call('EXPIREAT', orderKey, math.floor(endTime / 1000));
	end
end
redis.call('XADD', 'stream.orders', '*', 'userId', userId, 'voucherId', voucherId, 'id', orderId);
-- 返回0，标识下单成功
return 0;
