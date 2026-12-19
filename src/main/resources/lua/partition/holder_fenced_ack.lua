if redis.call('hexists', KEYS[1], ARGV[1]) == 0 then
    return {-1}
end
local result = {1}
for i = 4, #ARGV do
    local id = ARGV[i]
    local acked = redis.call('xack', KEYS[2], ARGV[2], id)
    if acked == 1 then
        if ARGV[3] == '1' then
            redis.call('xdel', KEYS[2], id)
        end
        result[#result + 1] = 1
    else
        result[#result + 1] = 0
    end
end
return result
