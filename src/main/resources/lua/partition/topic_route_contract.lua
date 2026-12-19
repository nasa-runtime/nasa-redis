for i = 1, #ARGV, 2 do
    local current = redis.call('hget', KEYS[1], ARGV[i])
    if current and current ~= ARGV[i + 1] then
        return {0, i, current}
    end
end
for i = 1, #ARGV, 2 do
    if redis.call('hexists', KEYS[1], ARGV[i]) == 0 then
        redis.call('hset', KEYS[1], ARGV[i], ARGV[i + 1])
    end
end
return {1}
