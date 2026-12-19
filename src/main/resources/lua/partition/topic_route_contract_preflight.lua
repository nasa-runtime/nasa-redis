for i = 1, #ARGV, 2 do
    local current = redis.call('hget', KEYS[1], ARGV[i])
    if current and current ~= ARGV[i + 1] then
        return {0, i, current}
    end
end
return {1}
