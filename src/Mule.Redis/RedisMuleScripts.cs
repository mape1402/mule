namespace Mule.Redis;

internal static class RedisMuleScripts
{
    public const string AddActions = """
local prefix = ARGV[1]
local count = tonumber(ARGV[2])
local width = 28
local added = 0
local duplicates = 0

for index = 0, count - 1 do
    local offset = 3 + index * width
    local id = ARGV[offset]
    local actionKey = prefix .. ':action:' .. id
    local dedupeField = ARGV[offset + 10]
    local canAdd = redis.call('EXISTS', actionKey) == 0

    if canAdd and dedupeField ~= '' then
        local existing = redis.call('HGET', KEYS[1], dedupeField)
        if existing then
            canAdd = false
            duplicates = duplicates + 1
        else
            redis.call('HSET', KEYS[1], dedupeField, id)
        end
    end

    if canAdd then
        local status = tonumber(ARGV[offset + 11])
        local created = tonumber(ARGV[offset + 16])
        local locked = tonumber(ARGV[offset + 17]) or created
        local completed = tonumber(ARGV[offset + 20]) or created
        local cancelled = tonumber(ARGV[offset + 21]) or created
        local terminal = tonumber(ARGV[offset + 22]) or created
        local due = tonumber(ARGV[offset + 23])
        local lane = ARGV[offset + 3]
        local laneDue = ARGV[offset + 4]
        local actionType = ARGV[offset + 2]

        redis.call('HSET', actionKey,
            'id', id,
            'ct', ARGV[offset + 1],
            'key', actionType,
            'lane', lane,
            'laneDue', laneDue,
            'payload', ARGV[offset + 5],
            'payloadType', ARGV[offset + 6],
            'tenant', ARGV[offset + 24],
            'resource', ARGV[offset + 25],
            'payloadVersion', ARGV[offset + 26],
            'deadline', ARGV[offset + 27],
            'metadata', ARGV[offset + 7],
            'correlation', ARGV[offset + 8],
            'dedupe', ARGV[offset + 9],
            'dedupeField', dedupeField,
            'status', status,
            'pendingReason', ARGV[offset + 12],
            'deferralReason', ARGV[offset + 13],
            'attempts', ARGV[offset + 14],
            'error', ARGV[offset + 15],
            'created', ARGV[offset + 16],
            'locked', ARGV[offset + 17],
            'started', ARGV[offset + 18],
            'next', ARGV[offset + 19],
            'completed', ARGV[offset + 20],
            'cancelled', ARGV[offset + 21],
            'terminal', ARGV[offset + 22])

        redis.call('SADD', KEYS[3], lane)
        if status == 0 or status == 1 then
            redis.call('ZADD', KEYS[2], due, id)
            redis.call('ZADD', laneDue, due, id)
            redis.call('HINCRBY', KEYS[9], lane, 1)
            redis.call('HINCRBY', KEYS[10], actionType, 1)
        end

        local score = created
        if status == 1 then score = locked end
        if status == 2 then score = completed end
        if status == 3 then score = terminal end
        if status == 4 then score = cancelled end
        redis.call('ZADD', KEYS[4 + status], score, id)
        if status >= 2 and status <= 4 then
            local laneStatus = string.gsub(laneDue, ':due$', ':status:' .. status)
            redis.call('ZADD', laneStatus, terminal, id)
        end
        added = added + 1
    end
end

return { added, duplicates }
""";

    public const string ClaimPending = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]) * 4)
local claimed = {}
local count = 0
local now = tonumber(ARGV[1])
local lockTimeout = tonumber(ARGV[3])

for _, id in ipairs(ids) do
    if count >= tonumber(ARGV[2]) then break end
    local actionKey = ARGV[4] .. ':action:' .. id
    if redis.call('EXISTS', actionKey) == 0 then
        redis.call('ZREM', KEYS[1], id)
        redis.call('ZREM', KEYS[2], id)
    else
        local status = tonumber(redis.call('HGET', actionKey, 'status'))
        local locked = tonumber(redis.call('HGET', actionKey, 'locked'))
        local nextAttempt = tonumber(redis.call('HGET', actionKey, 'next'))
        local canClaim = status == 0 and (not nextAttempt or nextAttempt <= now)
        if status == 1 and locked and locked + lockTimeout <= now then canClaim = true end

        if canClaim then
            local started = redis.call('HGET', actionKey, 'started')
            local created = tonumber(redis.call('HGET', actionKey, 'created'))
            local token = ARGV[5 + count]
            redis.call('HSET', actionKey,
                'status', 1,
                'locked', now,
                'started', (started and started ~= '') and started or now,
                'pendingReason', 0,
                'deferralReason', '',
                'ct', token)
            if not started or started == '' then
                redis.call('HINCRBYFLOAT', KEYS[5], 'enqueueExecutionSum', now - created)
                redis.call('HINCRBY', KEYS[5], 'enqueueExecutionCount', 1)
            end
            redis.call('ZREM', KEYS[3], id)
            redis.call('ZADD', KEYS[4], now, id)
            redis.call('ZADD', KEYS[1], now + lockTimeout, id)
            redis.call('ZADD', KEYS[2], now + lockTimeout, id)
            table.insert(claimed, id)
            count = count + 1
        end
    end
end

return claimed
""";

    public const string LockAction = """
local actionKey = KEYS[1]
if redis.call('EXISTS', actionKey) == 0 then return 0 end
local status = tonumber(redis.call('HGET', actionKey, 'status'))
local locked = tonumber(redis.call('HGET', actionKey, 'locked'))
local nextAttempt = tonumber(redis.call('HGET', actionKey, 'next'))
local now = tonumber(ARGV[1])
local timeout = tonumber(ARGV[2])
local canLock = status == 0 and (not nextAttempt or nextAttempt <= now)
if status == 1 and locked and locked + timeout <= now then canLock = true end
if not canLock then return 0 end

local id = redis.call('HGET', actionKey, 'id')
local laneDue = redis.call('HGET', actionKey, 'laneDue')
local started = redis.call('HGET', actionKey, 'started')
local created = tonumber(redis.call('HGET', actionKey, 'created'))
redis.call('HSET', actionKey,
    'status', 1,
    'locked', now,
    'started', (started and started ~= '') and started or now,
    'pendingReason', 0,
    'deferralReason', '',
    'ct', ARGV[3])
if not started or started == '' then
    redis.call('HINCRBYFLOAT', KEYS[6], 'enqueueExecutionSum', now - created)
    redis.call('HINCRBY', KEYS[6], 'enqueueExecutionCount', 1)
end
redis.call('ZREM', KEYS[4], id)
redis.call('ZADD', KEYS[5], now, id)
redis.call('ZADD', KEYS[2], now + timeout, id)
redis.call('ZADD', laneDue, now + timeout, id)
return 1
""";

    public const string MarkCompleted = """
local count = tonumber(ARGV[1])
local changed = 0
for index = 0, count - 1 do
    local id = ARGV[2 + index * 3]
    local completed = tonumber(ARGV[3 + index * 3])
    local token = ARGV[4 + index * 3]
    local actionKey = ARGV[2 + count * 3] .. ':action:' .. id
    if redis.call('EXISTS', actionKey) == 1 then
        local status = tonumber(redis.call('HGET', actionKey, 'status'))
        if status == 0 or status == 1 then
            local lane = redis.call('HGET', actionKey, 'lane')
            local laneDue = redis.call('HGET', actionKey, 'laneDue')
            local actionType = redis.call('HGET', actionKey, 'key')
            local created = tonumber(redis.call('HGET', actionKey, 'created'))
            local started = tonumber(redis.call('HGET', actionKey, 'started'))
            redis.call('HSET', actionKey,
                'status', 2, 'completed', completed, 'terminal', completed,
                'locked', '', 'next', '', 'pendingReason', 0, 'deferralReason', '',
                'error', '', 'ct', token)
            redis.call('ZREM', KEYS[1], id)
            redis.call('ZREM', laneDue, id)
            redis.call('ZREM', KEYS[2], id)
            redis.call('ZREM', KEYS[3], id)
            redis.call('ZADD', KEYS[4], completed, id)
            redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:2'), completed, id)
            redis.call('HINCRBY', KEYS[5], lane, -1)
            redis.call('HINCRBY', KEYS[6], actionType, -1)
            if started then
                redis.call('HINCRBYFLOAT', KEYS[7], 'executionSum', completed - started)
                redis.call('HINCRBY', KEYS[7], 'executionCount', 1)
            end
            redis.call('HINCRBYFLOAT', KEYS[7], 'terminalSum', completed - created)
            redis.call('HINCRBY', KEYS[7], 'terminalCount', 1)
            changed = changed + 1
        end
    end
end
return changed
""";

    public const string MarkFailed = """
local actionKey = KEYS[1]
if redis.call('EXISTS', actionKey) == 0 then return 0 end
local status = tonumber(redis.call('HGET', actionKey, 'status'))
if status ~= 0 and status ~= 1 then return 0 end
local id = redis.call('HGET', actionKey, 'id')
local lane = redis.call('HGET', actionKey, 'lane')
local laneDue = redis.call('HGET', actionKey, 'laneDue')
local actionType = redis.call('HGET', actionKey, 'key')
local created = tonumber(redis.call('HGET', actionKey, 'created'))
local attempts = tonumber(redis.call('HGET', actionKey, 'attempts') or '0') + 1
local now = tonumber(ARGV[1])
local nextAttempt = tonumber(ARGV[3])
redis.call('HINCRBY', KEYS[8], actionType, 1)

redis.call('ZREM', KEYS[4], id)
redis.call('ZREM', KEYS[5], id)
if nextAttempt then
    redis.call('HSET', actionKey,
        'status', 0, 'attempts', attempts, 'error', ARGV[2],
        'locked', '', 'next', nextAttempt, 'pendingReason', 1,
        'deferralReason', '', 'terminal', '', 'ct', ARGV[4])
    redis.call('ZADD', KEYS[4], created, id)
    redis.call('ZADD', KEYS[2], nextAttempt, id)
    redis.call('ZADD', laneDue, nextAttempt, id)
else
    redis.call('HSET', actionKey,
        'status', 3, 'attempts', attempts, 'error', ARGV[2],
        'locked', '', 'next', '', 'pendingReason', 0,
        'deferralReason', '', 'terminal', now, 'ct', ARGV[4])
    redis.call('ZREM', KEYS[2], id)
    redis.call('ZREM', laneDue, id)
    redis.call('ZADD', KEYS[6], created, id)
    redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:3'), now, id)
    redis.call('HINCRBY', KEYS[3], lane, -1)
    redis.call('HINCRBY', KEYS[7], actionType, -1)
    redis.call('HINCRBY', KEYS[9], actionType, 1)
    redis.call('HINCRBYFLOAT', KEYS[10], 'terminalSum', now - created)
    redis.call('HINCRBY', KEYS[10], 'terminalCount', 1)
end
return 1
""";

    public const string CompleteClaim = """
local actionKey = KEYS[1]
if redis.call('EXISTS', actionKey) == 0 then return 0 end
if tonumber(redis.call('HGET', actionKey, 'status')) ~= 1 then return -1 end
if redis.call('HGET', actionKey, 'ct') ~= ARGV[1] then return -1 end

local id = redis.call('HGET', actionKey, 'id')
local lane = redis.call('HGET', actionKey, 'lane')
local laneDue = redis.call('HGET', actionKey, 'laneDue')
local actionType = redis.call('HGET', actionKey, 'key')
local created = tonumber(redis.call('HGET', actionKey, 'created'))
local started = tonumber(redis.call('HGET', actionKey, 'started'))
local completed = tonumber(ARGV[2])
redis.call('HSET', actionKey,
    'status', 2, 'completed', completed, 'terminal', completed,
    'locked', '', 'next', '', 'pendingReason', 0, 'deferralReason', '',
    'error', '', 'ct', ARGV[3])
redis.call('ZREM', KEYS[2], id)
redis.call('ZREM', laneDue, id)
redis.call('ZREM', KEYS[3], id)
redis.call('ZREM', KEYS[4], id)
redis.call('ZADD', KEYS[5], completed, id)
redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:2'), completed, id)
redis.call('HINCRBY', KEYS[6], lane, -1)
redis.call('HINCRBY', KEYS[7], actionType, -1)
if started then
    redis.call('HINCRBYFLOAT', KEYS[8], 'executionSum', completed - started)
    redis.call('HINCRBY', KEYS[8], 'executionCount', 1)
end
redis.call('HINCRBYFLOAT', KEYS[8], 'terminalSum', completed - created)
redis.call('HINCRBY', KEYS[8], 'terminalCount', 1)
return 1
""";

    public const string FailClaim = """
local actionKey = KEYS[1]
if redis.call('EXISTS', actionKey) == 0 then return 0 end
if tonumber(redis.call('HGET', actionKey, 'status')) ~= 1 then return -1 end
if redis.call('HGET', actionKey, 'ct') ~= ARGV[1] then return -1 end

local id = redis.call('HGET', actionKey, 'id')
local lane = redis.call('HGET', actionKey, 'lane')
local laneDue = redis.call('HGET', actionKey, 'laneDue')
local actionType = redis.call('HGET', actionKey, 'key')
local created = tonumber(redis.call('HGET', actionKey, 'created'))
local attempts = tonumber(redis.call('HGET', actionKey, 'attempts') or '0') + 1
local now = tonumber(ARGV[2])
local nextAttempt = tonumber(ARGV[4])
redis.call('HINCRBY', KEYS[8], actionType, 1)
redis.call('ZREM', KEYS[3], id)
redis.call('ZREM', KEYS[4], id)
if nextAttempt then
    redis.call('HSET', actionKey,
        'status', 0, 'attempts', attempts, 'error', ARGV[3],
        'locked', '', 'next', nextAttempt, 'pendingReason', 1,
        'deferralReason', '', 'terminal', '', 'ct', ARGV[5])
    redis.call('ZADD', KEYS[3], created, id)
    redis.call('ZADD', KEYS[2], nextAttempt, id)
    redis.call('ZADD', laneDue, nextAttempt, id)
else
    redis.call('HSET', actionKey,
        'status', 3, 'attempts', attempts, 'error', ARGV[3],
        'locked', '', 'next', '', 'pendingReason', 0,
        'deferralReason', '', 'terminal', now, 'ct', ARGV[5])
    redis.call('ZREM', KEYS[2], id)
    redis.call('ZREM', laneDue, id)
    redis.call('ZADD', KEYS[5], created, id)
    redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:3'), now, id)
    redis.call('HINCRBY', KEYS[6], lane, -1)
    redis.call('HINCRBY', KEYS[7], actionType, -1)
    redis.call('HINCRBY', KEYS[9], actionType, 1)
    redis.call('HINCRBYFLOAT', KEYS[10], 'terminalSum', now - created)
    redis.call('HINCRBY', KEYS[10], 'terminalCount', 1)
end
return 1
""";

    public const string DeferClaim = """
local actionKey = KEYS[1]
if redis.call('EXISTS', actionKey) == 0 then return 0 end
if tonumber(redis.call('HGET', actionKey, 'status')) ~= 1 then return -1 end
if redis.call('HGET', actionKey, 'ct') ~= ARGV[1] then return -1 end

local id = redis.call('HGET', actionKey, 'id')
local laneDue = redis.call('HGET', actionKey, 'laneDue')
local created = tonumber(redis.call('HGET', actionKey, 'created'))
local notBefore = tonumber(ARGV[2])
redis.call('HSET', actionKey,
    'status', 0, 'locked', '', 'next', notBefore,
    'pendingReason', 2, 'deferralReason', ARGV[3],
    'terminal', '', 'ct', ARGV[4])
redis.call('ZREM', KEYS[4], id)
redis.call('ZADD', KEYS[3], created, id)
redis.call('ZADD', KEYS[2], notBefore, id)
redis.call('ZADD', laneDue, notBefore, id)
return 1
""";

    public const string CancelAction = """
local actionKey = KEYS[1]
if redis.call('EXISTS', actionKey) == 0 then return { 0, '' } end
local status = tonumber(redis.call('HGET', actionKey, 'status'))
if status == 4 then return { 2, redis.call('HGET', actionKey, 'cancelled') or '' } end
local allowLocked = ARGV[2] == '1'
if status ~= 0 and not (allowLocked and status == 1) then return { 3, '' } end

local id = redis.call('HGET', actionKey, 'id')
local lane = redis.call('HGET', actionKey, 'lane')
local laneDue = redis.call('HGET', actionKey, 'laneDue')
local actionType = redis.call('HGET', actionKey, 'key')
local created = tonumber(redis.call('HGET', actionKey, 'created'))
local now = tonumber(ARGV[1])
redis.call('HSET', actionKey,
    'status', 4, 'cancelled', now, 'terminal', now,
    'locked', '', 'next', '', 'pendingReason', 0, 'deferralReason', '', 'ct', ARGV[3])
redis.call('ZREM', KEYS[2], id)
redis.call('ZREM', laneDue, id)
redis.call('ZREM', KEYS[3], id)
redis.call('ZREM', KEYS[4], id)
redis.call('ZADD', KEYS[5], now, id)
redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:4'), now, id)
redis.call('HINCRBY', KEYS[6], lane, -1)
redis.call('HINCRBY', KEYS[7], actionType, -1)
redis.call('HINCRBYFLOAT', KEYS[8], 'terminalSum', now - created)
redis.call('HINCRBY', KEYS[8], 'terminalCount', 1)
return { 1, tostring(now) }
""";

    public const string CancelReplay = """
local requestId = redis.call('HGET', KEYS[1], ARGV[1])
if not requestId then return { 0, '' } end
local replayKey = ARGV[2] .. ':replay:' .. requestId
if redis.call('EXISTS', replayKey) == 0 then return { 0, '' } end
local status = tonumber(redis.call('HGET', replayKey, 'status'))
if status == 2 then return { 2, redis.call('HGET', replayKey, 'cancelled') or '' } end
local locked = redis.call('HGET', replayKey, 'locked')
if status ~= 0 or (locked and locked ~= '') then return { 3, '' } end
redis.call('HSET', replayKey,
    'status', 2, 'cancelled', ARGV[3], 'next', '', 'ct', ARGV[4])
redis.call('ZREM', KEYS[2], requestId)
local source = redis.call('HGET', replayKey, 'source')
local active = redis.call('HINCRBY', KEYS[3], source, -1)
if active <= 0 then
    redis.call('HDEL', KEYS[3], source)
    local sourceKey = ARGV[2] .. ':action:' .. source
    if redis.call('EXISTS', sourceKey) == 1 and tonumber(redis.call('HGET', sourceKey, 'status')) == 3 then
        local laneDue = redis.call('HGET', sourceKey, 'laneDue')
        local terminal = tonumber(redis.call('HGET', sourceKey, 'terminal'))
        if laneDue and terminal then redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:3'), terminal, source) end
    end
end
return { 1, ARGV[3] }
""";

    public const string CleanCompleted = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
local deleted = 0

local function decrementHash(key, field, amount)
    if not field or field == '' or amount == 0 then return end
    local value = redis.call('HINCRBY', key, field, -amount)
    if value <= 0 then redis.call('HDEL', key, field) end
end

local function decrementMetric(field, amount)
    if amount == 0 then return end
    local value = redis.call('HINCRBYFLOAT', KEYS[4], field, -amount)
    if tonumber(value) <= 0 then redis.call('HDEL', KEYS[4], field) end
end

for _, id in ipairs(ids) do
    local actionKey = ARGV[3] .. ':action:' .. id
    if redis.call('EXISTS', actionKey) == 1 then
        local dedupeField = redis.call('HGET', actionKey, 'dedupeField')
        local actionType = redis.call('HGET', actionKey, 'key')
        local attempts = tonumber(redis.call('HGET', actionKey, 'attempts') or '0')
        local created = tonumber(redis.call('HGET', actionKey, 'created'))
        local started = tonumber(redis.call('HGET', actionKey, 'started'))
        local completed = tonumber(redis.call('HGET', actionKey, 'completed'))
        local terminal = tonumber(redis.call('HGET', actionKey, 'terminal'))
        if dedupeField and dedupeField ~= '' then redis.call('HDEL', KEYS[2], dedupeField) end
        decrementHash(KEYS[3], actionType, attempts)
        if created and started then
            decrementMetric('enqueueExecutionSum', started - created)
            decrementMetric('enqueueExecutionCount', 1)
        end
        if started and completed then
            decrementMetric('executionSum', completed - started)
            decrementMetric('executionCount', 1)
        end
        if created and terminal then
            decrementMetric('terminalSum', terminal - created)
            decrementMetric('terminalCount', 1)
        end
        redis.call('DEL', actionKey)
    end
    redis.call('ZREM', KEYS[1], id)
    deleted = deleted + 1
end

return deleted
""";

    public const string CleanTerminal = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
local deleted = 0
local status = tonumber(ARGV[4])

local function decrementHash(key, field, amount)
    if not field or field == '' or amount == 0 then return end
    local value = redis.call('HINCRBY', key, field, -amount)
    if value <= 0 then redis.call('HDEL', key, field) end
end

local function decrementMetric(field, amount)
    if amount == 0 then return end
    local value = redis.call('HINCRBYFLOAT', KEYS[6], field, -amount)
    if tonumber(value) <= 0 then redis.call('HDEL', KEYS[6], field) end
end

for _, id in ipairs(ids) do
    local actionKey = ARGV[3] .. ':action:' .. id
    if status == 3 and redis.call('HEXISTS', KEYS[3], id) == 1 then
        redis.call('ZREM', KEYS[1], id)
    elseif redis.call('EXISTS', actionKey) == 1 and tonumber(redis.call('HGET', actionKey, 'status')) == status then
        local dedupeField = redis.call('HGET', actionKey, 'dedupeField')
        local actionType = redis.call('HGET', actionKey, 'key')
        local attempts = tonumber(redis.call('HGET', actionKey, 'attempts') or '0')
        local created = tonumber(redis.call('HGET', actionKey, 'created'))
        local started = tonumber(redis.call('HGET', actionKey, 'started'))
        local completed = tonumber(redis.call('HGET', actionKey, 'completed'))
        local terminal = tonumber(redis.call('HGET', actionKey, 'terminal'))
        if dedupeField and dedupeField ~= '' then redis.call('HDEL', KEYS[4], dedupeField) end
        decrementHash(KEYS[5], actionType, attempts)
        if created and started then
            decrementMetric('enqueueExecutionSum', started - created)
            decrementMetric('enqueueExecutionCount', 1)
        end
        if started and completed then
            decrementMetric('executionSum', completed - started)
            decrementMetric('executionCount', 1)
        end
        if created and terminal then
            decrementMetric('terminalSum', terminal - created)
            decrementMetric('terminalCount', 1)
        end
        redis.call('DEL', actionKey)
        redis.call('ZREM', KEYS[2], id)
        deleted = deleted + 1
    end
    redis.call('ZREM', KEYS[1], id)
end

return deleted
""";

    public const string BackfillActiveReplays = """
local field = 'active-replays-v1'
local state = redis.call('HGET', KEYS[1], field)
if state == 'done' then return 0 end
if not state then
    redis.call('DEL', KEYS[4])
    redis.call('ZUNIONSTORE', KEYS[2], 1, KEYS[3])
    redis.call('HSET', KEYS[1], field, 'running')
end

local entries = redis.call('ZPOPMIN', KEYS[2], tonumber(ARGV[2]))
for index = 1, #entries, 2 do
    local replayKey = ARGV[1] .. ':replay:' .. entries[index]
    if redis.call('EXISTS', replayKey) == 1 and tonumber(redis.call('HGET', replayKey, 'status')) == 0 then
        local source = redis.call('HGET', replayKey, 'source')
        redis.call('HINCRBY', KEYS[4], source, 1)
        local sourceKey = ARGV[1] .. ':action:' .. source
        local laneDue = redis.call('HGET', sourceKey, 'laneDue')
        if laneDue then redis.call('ZREM', string.gsub(laneDue, ':due$', ':status:3'), source) end
    end
end
if redis.call('ZCARD', KEYS[2]) == 0 then
    redis.call('HSET', KEYS[1], field, 'done')
    redis.call('DEL', KEYS[2])
end
return #entries / 2
""";

    public const string BackfillCleanupIndexes = """
local status = tonumber(ARGV[2])
local field = 'terminal-status-' .. status .. '-v1'
local state = redis.call('HGET', KEYS[1], field)
if state == 'done' then return 0 end
if not state then
    redis.call('ZUNIONSTORE', KEYS[2], 1, KEYS[3])
    redis.call('HSET', KEYS[1], field, 'running')
end

local entries = redis.call('ZPOPMIN', KEYS[2], tonumber(ARGV[3]))
for index = 1, #entries, 2 do
    local id = entries[index]
    local actionKey = ARGV[1] .. ':action:' .. id
    if redis.call('EXISTS', actionKey) == 1 and tonumber(redis.call('HGET', actionKey, 'status')) == status then
        local laneDue = redis.call('HGET', actionKey, 'laneDue')
        local terminal = tonumber(redis.call('HGET', actionKey, 'terminal'))
        if not terminal and status == 2 then terminal = tonumber(redis.call('HGET', actionKey, 'completed')) end
        if not terminal and status == 4 then terminal = tonumber(redis.call('HGET', actionKey, 'cancelled')) end
        local active = status == 3 and redis.call('HEXISTS', KEYS[4], id) == 1
        if laneDue and terminal and not active then
            redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:' .. status), terminal, id)
        end
    end
end
if redis.call('ZCARD', KEYS[2]) == 0 then
    redis.call('HSET', KEYS[1], field, 'done')
    redis.call('DEL', KEYS[2])
end
return #entries / 2
""";

    public const string ScheduleReplay = """
local requestKey = ARGV[1] .. ':replay:' .. ARGV[2]
if redis.call('EXISTS', requestKey) == 1 then
    local matches = redis.call('HGET', requestKey, 'source') == ARGV[4]
        and (redis.call('HGET', requestKey, 'requestedBy') or '') == ARGV[8]
        and (redis.call('HGET', requestKey, 'reason') or '') == ARGV[9]
        and (redis.call('HGET', requestKey, 'metadata') or '') == ARGV[10]
        and redis.call('HGET', requestKey, 'branch') == ARGV[7]
    if ARGV[12] == '1' then
        matches = matches and redis.call('HGET', requestKey, 'schedule') == ARGV[11]
    end
    return { matches and 1 or 4, ARGV[2] }
end

local sourceKey = ARGV[1] .. ':action:' .. ARGV[4]
if redis.call('EXISTS', sourceKey) == 0 then return { 2, '' } end
if tonumber(redis.call('HGET', sourceKey, 'status')) ~= 3 then return { 3, '' } end

local existingBranch = redis.call('HGET', KEYS[3], ARGV[13])
if existingBranch then return { 5, existingBranch } end

local parentRequest = redis.call('HGET', KEYS[2], ARGV[4])
local root = ARGV[4]
local sequence = 1
if parentRequest then
    local parentKey = ARGV[1] .. ':replay:' .. parentRequest
    if redis.call('EXISTS', parentKey) == 1 then
        root = redis.call('HGET', parentKey, 'root') or root
        sequence = tonumber(redis.call('HGET', parentKey, 'sequence') or '0') + 1
    end
end

redis.call('HSET', requestKey,
    'id', ARGV[2], 'ct', ARGV[3], 'source', ARGV[4],
    'root', root, 'action', ARGV[5], 'sequence', sequence,
    'branch', ARGV[7], 'key', redis.call('HGET', sourceKey, 'key'),
    'lane', redis.call('HGET', sourceKey, 'lane'),
    'correlation', redis.call('HGET', sourceKey, 'correlation') or '',
    'originalDedupe', redis.call('HGET', sourceKey, 'dedupe') or '',
    'status', 0, 'requestedBy', ARGV[8], 'reason', ARGV[9],
    'metadata', ARGV[10], 'requested', ARGV[6], 'schedule', ARGV[11],
    'attempts', 0, 'next', '', 'error', '', 'locked', '',
    'lockToken', '', 'materialized', '', 'cancelled', '')
redis.call('HSET', KEYS[2], ARGV[5], ARGV[2])
redis.call('HSET', KEYS[3], ARGV[13], ARGV[2])
redis.call('ZADD', KEYS[1], ARGV[11], ARGV[2])
redis.call('HINCRBY', KEYS[4], ARGV[4], 1)
local sourceLaneDue = redis.call('HGET', sourceKey, 'laneDue')
if sourceLaneDue then redis.call('ZREM', string.gsub(sourceLaneDue, ':due$', ':status:3'), ARGV[4]) end
return { 0, ARGV[2] }
""";

    public const string ClaimReplays = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]) * 4)
local claimed = {}
local count = 0
local now = tonumber(ARGV[1])
local timeout = tonumber(ARGV[3])

for _, id in ipairs(ids) do
    if count >= tonumber(ARGV[2]) then break end
    local replayKey = ARGV[4] .. ':replay:' .. id
    if redis.call('EXISTS', replayKey) == 0 then
        redis.call('ZREM', KEYS[1], id)
    else
        local status = tonumber(redis.call('HGET', replayKey, 'status'))
        local schedule = tonumber(redis.call('HGET', replayKey, 'schedule'))
        local nextAttempt = tonumber(redis.call('HGET', replayKey, 'next'))
        local locked = tonumber(redis.call('HGET', replayKey, 'locked'))
        local source = redis.call('HGET', replayKey, 'source')
        local due = status == 0 and schedule <= now
            and (not nextAttempt or nextAttempt <= now)
            and (not locked or locked + timeout <= now)
            and redis.call('EXISTS', ARGV[4] .. ':action:' .. source) == 1
        if due then
            local token = ARGV[5 + count * 2]
            local concurrency = ARGV[6 + count * 2]
            redis.call('HSET', replayKey,
                'locked', now, 'lockToken', token, 'ct', concurrency)
            redis.call('HINCRBY', replayKey, 'attempts', 1)
            redis.call('ZADD', KEYS[1], now + timeout, id)
            table.insert(claimed, id)
            count = count + 1
        end
    end
end
return claimed
""";

    public const string MaterializeReplay = """
if redis.call('EXISTS', KEYS[1]) == 0 then return 2 end
local status = tonumber(redis.call('HGET', KEYS[1], 'status'))
if status == 1 and redis.call('EXISTS', KEYS[2]) == 1 then return 1 end
if status ~= 0 or redis.call('HGET', KEYS[1], 'lockToken') ~= ARGV[1] then return 2 end
if redis.call('HGET', KEYS[1], 'action') ~= ARGV[2] then return 2 end

local outcome = 1
if redis.call('EXISTS', KEYS[2]) == 0 then
    local sourceKey = ARGV[15] .. ':action:' .. redis.call('HGET', KEYS[1], 'source')
    local dedupeField = ARGV[12]
    if dedupeField ~= '' then redis.call('HSET', KEYS[3], dedupeField, ARGV[2]) end
    redis.call('HSET', KEYS[2],
        'id', ARGV[2], 'ct', ARGV[3], 'key', ARGV[4],
        'lane', ARGV[5], 'laneDue', ARGV[6], 'payload', ARGV[7],
        'payloadType', ARGV[8],
        'tenant', redis.call('HGET', sourceKey, 'tenant') or '',
        'resource', redis.call('HGET', sourceKey, 'resource') or '',
        'payloadVersion', redis.call('HGET', sourceKey, 'payloadVersion') or '1',
        'deadline', redis.call('HGET', sourceKey, 'deadline') or '',
        'metadata', ARGV[9],
        'correlation', ARGV[10], 'dedupe', ARGV[11],
        'dedupeField', dedupeField, 'status', 0, 'attempts', 0,
        'error', '', 'created', ARGV[13], 'locked', '', 'started', '',
        'next', '', 'completed', '', 'cancelled', '', 'terminal', '')
    redis.call('SADD', KEYS[5], ARGV[5])
    redis.call('ZADD', KEYS[4], ARGV[13], ARGV[2])
    redis.call('ZADD', ARGV[6], ARGV[13], ARGV[2])
    redis.call('ZADD', KEYS[6], ARGV[13], ARGV[2])
    redis.call('HINCRBY', KEYS[7], ARGV[5], 1)
    redis.call('HINCRBY', KEYS[8], ARGV[4], 1)
    outcome = 0
end

redis.call('HSET', KEYS[1],
    'status', 1, 'materialized', ARGV[13], 'locked', '',
    'lockToken', '', 'next', '', 'error', '', 'ct', ARGV[14])
redis.call('ZREM', KEYS[9], redis.call('HGET', KEYS[1], 'id'))
local source = redis.call('HGET', KEYS[1], 'source')
local active = redis.call('HINCRBY', KEYS[10], source, -1)
if active <= 0 then
    redis.call('HDEL', KEYS[10], source)
    local sourceKey = ARGV[15] .. ':action:' .. source
    if redis.call('EXISTS', sourceKey) == 1 and tonumber(redis.call('HGET', sourceKey, 'status')) == 3 then
        local laneDue = redis.call('HGET', sourceKey, 'laneDue')
        local terminal = tonumber(redis.call('HGET', sourceKey, 'terminal'))
        if laneDue and terminal then redis.call('ZADD', string.gsub(laneDue, ':due$', ':status:3'), terminal, source) end
    end
end
return outcome
""";

    public const string ReleaseReplay = """
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
if tonumber(redis.call('HGET', KEYS[1], 'status')) ~= 0 then return 0 end
if redis.call('HGET', KEYS[1], 'lockToken') ~= ARGV[1] then return 0 end
local id = redis.call('HGET', KEYS[1], 'id')
redis.call('HSET', KEYS[1],
    'locked', '', 'lockToken', '', 'error', ARGV[2],
    'next', ARGV[3], 'ct', ARGV[4])
redis.call('ZADD', KEYS[2], ARGV[3], id)
return 1
""";
}
