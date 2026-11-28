namespace Mule.FastLane.Redis;

using System.Text.Json;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

internal sealed class RedisFastLaneBuffer
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private const string MarkCompletedScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then
    return 0
end
local envelope = cjson.decode(payload)
envelope.status = tonumber(ARGV[1])
envelope.completedOnUtc = ARGV[2]
envelope.terminalOnUtc = ARGV[2]
envelope.lockedOnUtc = cjson.null
envelope.nextAttemptOnUtc = cjson.null
envelope.pendingReason = 0
envelope.deferralReasonCode = cjson.null
envelope.lastError = cjson.null
envelope.concurrencyToken = ARGV[5]
envelope.intentDirty = true
envelope.terminalDirty = true
redis.call('SET', KEYS[1], cjson.encode(envelope))
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[4])
redis.call('DEL', KEYS[4])
return 1
""";

    private const string TakeIntentFlushScript = """
local ids = redis.call('ZRANGE', KEYS[1], 0, tonumber(ARGV[1]) * 4 - 1)
local claimed = {}
local count = 0
for _, id in ipairs(ids) do
    if count >= tonumber(ARGV[1]) then
        break
    end

    local payload = redis.call('GET', KEYS[2] .. id)
    if not payload then
        redis.call('ZREM', KEYS[1], id)
    else
        local envelope = cjson.decode(payload)
        local flushExpired = envelope.intentFlushing == true
            and (envelope.intentFlushClaimedOnUtc == nil
                or envelope.intentFlushClaimedOnUtc == cjson.null
                or envelope.intentFlushClaimedOnUtc <= ARGV[3])
        if envelope.intentDirty == true and (envelope.intentFlushing ~= true or flushExpired) then
            envelope.intentFlushing = true
            envelope.intentFlushClaimedOnUtc = ARGV[2]
            envelope.intentFlushToken = ARGV[4]
            local updated = cjson.encode(envelope)
            redis.call('SET', KEYS[2] .. id, updated)
            table.insert(claimed, updated)
            count = count + 1
        elseif envelope.intentDirty ~= true then
            redis.call('ZREM', KEYS[1], id)
        end
    end
end
return claimed
""";

    private const string ClaimPendingScript = """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]) * 4)
local claimed = {}
local count = 0
for _, id in ipairs(ids) do
    if count >= tonumber(ARGV[2]) then
        break
    end

    local leaseAcquired = redis.call('SET', KEYS[4] .. id, ARGV[3], 'NX', 'PX', ARGV[4])
    if leaseAcquired then
        local payload = redis.call('GET', KEYS[3] .. id)
        if payload then
            local envelope = cjson.decode(payload)
            if envelope.status == tonumber(ARGV[5]) then
                envelope.status = tonumber(ARGV[6])
                envelope.lockedOnUtc = ARGV[7]
                if envelope.startedOnUtc == nil or envelope.startedOnUtc == cjson.null then
                    envelope.startedOnUtc = ARGV[7]
                end
                envelope.concurrencyToken = ARGV[8]
                envelope.pendingReason = 0
                envelope.deferralReasonCode = cjson.null
                envelope.intentDirty = true
                local updated = cjson.encode(envelope)
                redis.call('SET', KEYS[3] .. id, updated)
                redis.call('ZREM', KEYS[1], id)
                redis.call('ZADD', KEYS[2], ARGV[1], id)
                table.insert(claimed, updated)
                count = count + 1
            else
                redis.call('DEL', KEYS[4] .. id)
            end
        else
            redis.call('DEL', KEYS[4] .. id)
            redis.call('ZREM', KEYS[1], id)
        end
    end
end
return claimed
""";

    private const string MarkFailedScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then
    return 0
end
local envelope = cjson.decode(payload)
local retry = ARGV[5] == '1'
envelope.attempts = (envelope.attempts or 0) + 1
envelope.status = tonumber(ARGV[1])
envelope.lastError = ARGV[2]
envelope.lockedOnUtc = cjson.null
envelope.concurrencyToken = ARGV[8]
if retry then
    envelope.nextAttemptOnUtc = ARGV[6]
    envelope.pendingReason = 1
    envelope.deferralReasonCode = cjson.null
    envelope.terminalOnUtc = cjson.null
    envelope.intentDirty = true
    envelope.terminalDirty = false
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
    redis.call('ZADD', KEYS[4], ARGV[7], ARGV[4])
else
    envelope.nextAttemptOnUtc = cjson.null
    envelope.pendingReason = 0
    envelope.deferralReasonCode = cjson.null
    envelope.terminalOnUtc = ARGV[6]
    envelope.intentDirty = true
    envelope.terminalDirty = true
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
    redis.call('ZADD', KEYS[3], ARGV[3], ARGV[4])
end
redis.call('SET', KEYS[1], cjson.encode(envelope))
redis.call('DEL', KEYS[5])
return 1
""";

    private const string CompleteClaimScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then return 0 end
local envelope = cjson.decode(payload)
if envelope.status ~= tonumber(ARGV[1]) or envelope.concurrencyToken ~= ARGV[2] then return -1 end
envelope.status = tonumber(ARGV[3])
envelope.completedOnUtc = ARGV[4]
envelope.terminalOnUtc = ARGV[4]
envelope.lockedOnUtc = cjson.null
envelope.nextAttemptOnUtc = cjson.null
envelope.pendingReason = 0
envelope.deferralReasonCode = cjson.null
envelope.lastError = cjson.null
envelope.concurrencyToken = ARGV[7]
envelope.intentDirty = true
envelope.terminalDirty = true
redis.call('SET', KEYS[1], cjson.encode(envelope))
redis.call('ZADD', KEYS[2], ARGV[5], ARGV[6])
redis.call('ZADD', KEYS[3], ARGV[5], ARGV[6])
redis.call('DEL', KEYS[4])
return 1
""";

    private const string FailClaimScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then return 0 end
local envelope = cjson.decode(payload)
if envelope.status ~= tonumber(ARGV[1]) or envelope.concurrencyToken ~= ARGV[2] then return -1 end
local retry = ARGV[7] == '1'
envelope.attempts = (envelope.attempts or 0) + 1
envelope.status = tonumber(ARGV[3])
envelope.lastError = ARGV[4]
envelope.lockedOnUtc = cjson.null
envelope.concurrencyToken = ARGV[10]
if retry then
    envelope.nextAttemptOnUtc = ARGV[8]
    envelope.pendingReason = 1
    envelope.deferralReasonCode = cjson.null
    envelope.terminalOnUtc = cjson.null
    envelope.intentDirty = true
    envelope.terminalDirty = false
    redis.call('ZADD', KEYS[2], ARGV[5], ARGV[6])
    redis.call('ZADD', KEYS[4], ARGV[9], ARGV[6])
else
    envelope.nextAttemptOnUtc = cjson.null
    envelope.pendingReason = 0
    envelope.deferralReasonCode = cjson.null
    envelope.terminalOnUtc = ARGV[8]
    envelope.intentDirty = true
    envelope.terminalDirty = true
    redis.call('ZADD', KEYS[3], ARGV[5], ARGV[6])
end
redis.call('SET', KEYS[1], cjson.encode(envelope))
redis.call('ZADD', KEYS[2], ARGV[5], ARGV[6])
redis.call('DEL', KEYS[5])
return 1
""";

    private const string DeferClaimScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then return 0 end
local envelope = cjson.decode(payload)
if envelope.status ~= tonumber(ARGV[1]) or envelope.concurrencyToken ~= ARGV[2] then return -1 end
envelope.status = tonumber(ARGV[3])
envelope.lockedOnUtc = cjson.null
envelope.nextAttemptOnUtc = ARGV[4]
envelope.pendingReason = 2
envelope.deferralReasonCode = ARGV[5]
envelope.terminalOnUtc = cjson.null
envelope.concurrencyToken = ARGV[8]
envelope.intentDirty = true
envelope.terminalDirty = false
redis.call('SET', KEYS[1], cjson.encode(envelope))
redis.call('ZADD', KEYS[2], ARGV[6], ARGV[7])
redis.call('ZADD', KEYS[3], ARGV[9], ARGV[7])
redis.call('DEL', KEYS[4])
return 1
""";

    private const string CancelScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then
    return { 0, '' }
end
local envelope = cjson.decode(payload)
if envelope.status == tonumber(ARGV[2]) then
    return { 2, envelope.cancelledOnUtc or '' }
end
if envelope.status ~= tonumber(ARGV[1]) or redis.call('EXISTS', KEYS[4]) == 1 then
    return { 3, '' }
end
envelope.status = tonumber(ARGV[2])
envelope.cancelledOnUtc = ARGV[3]
envelope.terminalOnUtc = ARGV[3]
envelope.lockedOnUtc = cjson.null
envelope.nextAttemptOnUtc = cjson.null
envelope.pendingReason = 0
envelope.deferralReasonCode = cjson.null
envelope.concurrencyToken = ARGV[6]
envelope.intentDirty = true
envelope.terminalDirty = true
envelope.terminalFlushed = false
redis.call('SET', KEYS[1], cjson.encode(envelope))
redis.call('ZREM', KEYS[5] .. envelope.lane, ARGV[5])
redis.call('ZADD', KEYS[2], ARGV[4], ARGV[5])
redis.call('ZADD', KEYS[3], ARGV[4], ARGV[5])
return { 1, ARGV[3] }
""";

    private const string LockActionScript = """
local leaseAcquired = redis.call('SET', KEYS[4], ARGV[2], 'NX', 'PX', ARGV[3])
if not leaseAcquired then
    return ''
end

local payload = redis.call('GET', KEYS[1])
if not payload then
    redis.call('DEL', KEYS[4])
    redis.call('ZREM', KEYS[2], ARGV[1])
    return ''
end

local envelope = cjson.decode(payload)
local canLock = envelope.status == tonumber(ARGV[7])
    and (envelope.nextAttemptOnUtc == nil
        or envelope.nextAttemptOnUtc == cjson.null
        or envelope.nextAttemptOnUtc <= ARGV[4])
if envelope.status == tonumber(ARGV[8])
    and envelope.lockedOnUtc ~= nil
    and envelope.lockedOnUtc ~= cjson.null
    and envelope.lockedOnUtc <= ARGV[5] then
    canLock = true
end

if not canLock then
    redis.call('DEL', KEYS[4])
    return ''
end

envelope.status = tonumber(ARGV[8])
envelope.lockedOnUtc = ARGV[4]
if envelope.startedOnUtc == nil or envelope.startedOnUtc == cjson.null then
    envelope.startedOnUtc = ARGV[4]
end
envelope.concurrencyToken = ARGV[9]
envelope.pendingReason = 0
envelope.deferralReasonCode = cjson.null
envelope.intentDirty = true
local updated = cjson.encode(envelope)
redis.call('SET', KEYS[1], updated)
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZADD', KEYS[3], ARGV[6], ARGV[1])
return updated
""";

    private const string CompleteIntentFlushScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then
    redis.call('ZREM', KEYS[2], ARGV[1])
    return 0
end

local envelope = cjson.decode(payload)
local expected = ARGV[2]
local persisted = envelope.persistedConcurrencyToken
if expected == '' then
    if persisted ~= nil and persisted ~= cjson.null and persisted ~= '' then return -1 end
elseif persisted == nil or persisted == cjson.null or persisted ~= expected then
    return -1
end
if envelope.intentFlushToken == nil or envelope.intentFlushToken == cjson.null or envelope.intentFlushToken ~= ARGV[6] then
    envelope.intentPersisted = true
    envelope.persistedConcurrencyToken = ARGV[3]
    redis.call('SET', KEYS[1], cjson.encode(envelope))
    return -2
end
envelope.intentPersisted = true
envelope.intentFlushing = false
envelope.intentFlushClaimedOnUtc = cjson.null
envelope.intentFlushToken = cjson.null
envelope.persistedConcurrencyToken = ARGV[3]
if envelope.concurrencyToken == ARGV[3] then
    envelope.intentDirty = false
    if envelope.status == 2 or envelope.status == 3 or envelope.status == 4 then
        envelope.terminalDirty = false
        envelope.terminalFlushed = true
        redis.call('ZREM', KEYS[3], ARGV[1])
    end
end

if envelope.intentDirty == true then
    redis.call('ZADD', KEYS[2], ARGV[4], ARGV[1])
else
    redis.call('ZREM', KEYS[2], ARGV[1])
end

local canRemove = envelope.intentPersisted == true
    and envelope.intentDirty ~= true
    and envelope.terminalFlushed == true
    and envelope.terminalDirty ~= true
if canRemove then
    redis.call('DEL', KEYS[1])
    if envelope.deduplicationKey ~= nil and envelope.deduplicationKey ~= cjson.null and envelope.deduplicationKey ~= '' then
        redis.call('DEL', ARGV[5] .. envelope.key .. ':' .. envelope.deduplicationKey)
    end
    return 2
end

redis.call('SET', KEYS[1], cjson.encode(envelope))
return 1
""";

    private const string CancelIntentFlushScript = """
local payload = redis.call('GET', KEYS[1])
if not payload then
    redis.call('ZREM', KEYS[2], ARGV[1])
    return 0
end

local envelope = cjson.decode(payload)
if envelope.intentFlushToken == nil or envelope.intentFlushToken == cjson.null or envelope.intentFlushToken ~= ARGV[3] then
    return -1
end
envelope.intentFlushing = false
envelope.intentFlushClaimedOnUtc = cjson.null
envelope.intentFlushToken = cjson.null
redis.call('SET', KEYS[1], cjson.encode(envelope))
if envelope.intentDirty == true then
    redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
else
    redis.call('ZREM', KEYS[2], ARGV[1])
end
return 1
""";

    private readonly RedisFastLaneConnection _connection;
    private readonly FastLaneRedisOptions _options;

    public RedisFastLaneBuffer(RedisFastLaneConnection connection, IOptions<FastLaneRedisOptions> options)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    public async Task<bool> TryAddAsync(DurableAction action)
    {
        if (action == null)
            throw new ArgumentNullException(nameof(action));

        return (await TryAddRangeAsync([action])).Count == 1;
    }

    public async Task<IReadOnlyCollection<Ulid>> TryAddRangeAsync(IReadOnlyCollection<DurableAction> actions)
    {
        if (actions == null)
            throw new ArgumentNullException(nameof(actions));

        if (actions.Count == 0)
            return Array.Empty<Ulid>();

        var database = await _connection.GetDatabaseAsync();
        var dedupeTasks = new List<(DurableAction Action, Task<bool> Task)>();
        var deduplicationRetention = GetDeduplicationRetention();
        var batch = database.CreateBatch();

        foreach (var action in actions)
        {
            if (action == null)
                throw new ArgumentException("Action collection cannot contain null values.", nameof(actions));

            if (string.IsNullOrWhiteSpace(action.DeduplicationKey))
                continue;

            var dedupeKey = DeduplicationKey(action.Key, action.DeduplicationKey);
            dedupeTasks.Add((
                action,
                batch.StringSetAsync(
                    dedupeKey,
                    action.Id.ToString(),
                    deduplicationRetention,
                    When.NotExists)));
        }

        batch.Execute();
        await Task.WhenAll(dedupeTasks.Select(x => x.Task));

        var dedupeResults = dedupeTasks.ToDictionary(x => x.Action.Id, x => x.Task.Result);
        var accepted = actions
            .Where(action => string.IsNullOrWhiteSpace(action.DeduplicationKey) ||
                             dedupeResults.GetValueOrDefault(action.Id))
            .ToArray();

        if (accepted.Length == 0)
            return Array.Empty<Ulid>();

        batch = database.CreateBatch();
        var writeTasks = new List<Task>(accepted.Length * 4);
        foreach (var action in accepted)
        {
            var envelope = RedisActionEnvelope.FromAction(action);
            writeTasks.Add(batch.StringSetAsync(GetActionKey(envelope.Id), JsonSerializer.Serialize(envelope, JsonOptions)));
            writeTasks.Add(batch.SetAddAsync(LanesKey, NormalizeLane(envelope.Lane)));
            writeTasks.Add(batch.SortedSetAddAsync(IntentFlushKey, action.Id.ToString(), Score(action.CreatedOnUtc)));
            writeTasks.Add(batch.SortedSetAddAsync(PendingKey(NormalizeLane(action.Lane)), action.Id.ToString(), Score(action.NextAttemptOnUtc ?? DateTimeOffset.UtcNow)));
        }

        batch.Execute();
        await Task.WhenAll(writeTasks);
        return accepted.Select(x => x.Id).ToArray();
    }

    public async Task<Ulid?> FindByDeduplicationKeyAsync(ActionKey key, string deduplicationKey)
    {
        if (string.IsNullOrWhiteSpace(deduplicationKey))
            return null;

        var database = await _connection.GetDatabaseAsync();
        var value = await database.StringGetAsync(DeduplicationKey(key, deduplicationKey));
        return Ulid.TryParse((string)value, out var id) ? id : null;
    }

    public async Task<DurableAction> LockAsync(Ulid id, TimeSpan lockTimeout, DateTimeOffset now)
    {
        var token = Guid.NewGuid().ToString("N");
        var database = await _connection.GetDatabaseAsync();
        var lane = MuleSettings.DefaultLane;
        var value = await database.StringGetAsync(GetActionKey(id));
        if (value.HasValue)
        {
            var current = DeserializeEnvelope((string)value, id);
            lane = NormalizeLane(current.Lane);
        }

        var result = (RedisValue)await database.ScriptEvaluateAsync(
            LockActionScript,
            [GetActionKey(id), PendingKey(lane), IntentFlushKey, GetLeaseKey(id)],
            [
                id.ToString(),
                token,
                Math.Max(1, (long)GetLeaseDuration().TotalMilliseconds),
                FormatDate(now),
                FormatDate(now.Subtract(lockTimeout)),
                Score(now),
                (int)DurableActionStatus.Pending,
                (int)DurableActionStatus.Locked,
                Ulid.NewUlid().ToString()
            ]);
        if (!result.HasValue || result.IsNullOrEmpty)
            return null;

        return DeserializeEnvelope((string)result, id).ToAction();
    }

    public async Task<IReadOnlyCollection<DurableAction>> ClaimPendingAsync(
        string lane,
        int batchSize,
        TimeSpan lockTimeout,
        DateTimeOffset now)
    {
        lane = NormalizeLane(lane);
        var database = await _connection.GetDatabaseAsync();
        var token = Guid.NewGuid().ToString("N");
        var result = await database.ScriptEvaluateAsync(
            ClaimPendingScript,
            [
                PendingKey(lane),
                IntentFlushKey,
                $"{_connection.Prefix}:fastlane:action:",
                $"{_connection.Prefix}:fastlane:lease:"
            ],
            [
                Score(now),
                Math.Max(1, batchSize),
                token,
                Math.Max(1, (long)GetLeaseDuration().TotalMilliseconds),
                (int)DurableActionStatus.Pending,
                (int)DurableActionStatus.Locked,
                FormatDate(now),
                Ulid.NewUlid().ToString()
            ]);
        var values = (RedisResult[])result;

        return values
            .Select(value => JsonSerializer.Deserialize<RedisActionEnvelope>((string)(RedisValue)value, JsonOptions))
            .Where(envelope => envelope != null)
            .Select(envelope => envelope.ToAction())
            .ToArray();
    }

    public async Task<DateTimeOffset?> GetNextPendingOnUtcAsync()
    {
        var database = await _connection.GetDatabaseAsync();
        var lanes = await database.SetMembersAsync(LanesKey);
        DateTimeOffset? next = null;

        foreach (var lane in lanes)
        {
            var values = await database.SortedSetRangeByRankWithScoresAsync(
                PendingKey((string)lane),
                0,
                0,
                Order.Ascending);
            var score = values.FirstOrDefault().Score;
            if (score <= 0)
                continue;

            var due = FromScore(score);
            if (!next.HasValue || due < next.Value)
                next = due;
        }

        return next;
    }

    public async Task<IReadOnlyCollection<string>> ReadPendingLanesAsync(DateTimeOffset now)
    {
        var database = await _connection.GetDatabaseAsync();
        var lanes = await database.SetMembersAsync(LanesKey);
        if (lanes.Length == 0)
            return Array.Empty<string>();

        var reads = lanes
            .Select(lane => database.SortedSetRangeByScoreAsync(
                PendingKey((string)lane),
                double.NegativeInfinity,
                Score(now),
                Exclude.None,
                Order.Ascending,
                0,
                1))
            .ToArray();
        await Task.WhenAll(reads);

        return lanes
            .Where((_, index) => reads[index].Result.Length > 0)
            .Select(x => NormalizeLane((string)x))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();
    }

    public async Task<IReadOnlyCollection<DurableAction>> ReadPendingCandidatesAsync(
        string lane,
        int offset,
        int batchSize,
        DateTimeOffset now)
    {
        var database = await _connection.GetDatabaseAsync();
        var ids = await database.SortedSetRangeByScoreAsync(
            PendingKey(NormalizeLane(lane)),
            double.NegativeInfinity,
            Score(now),
            Exclude.None,
            Order.Ascending,
            Math.Max(0, offset),
            Math.Max(1, batchSize));
        if (ids.Length == 0)
            return Array.Empty<DurableAction>();

        var values = await Task.WhenAll(ids.Select(id => database.StringGetAsync(GetActionKey(Ulid.Parse((string)id)))));
        return values
            .Where(value => value.HasValue)
            .Select(value => JsonSerializer.Deserialize<RedisActionEnvelope>((string)value, JsonOptions))
            .Where(envelope => envelope != null)
            .Select(envelope => envelope.ToAction())
            .ToArray();
    }

    public async Task<DurableAction> FindActionAsync(Ulid id)
        => (await GetEnvelopeAsync(id))?.ToAction();

    public async Task<MuleActionTransitionOutcome> CompleteClaimAsync(
        Ulid id,
        Ulid expectedConcurrencyToken,
        DateTimeOffset completedOnUtc)
    {
        var database = await _connection.GetDatabaseAsync();
        var result = (int)await database.ScriptEvaluateAsync(
            CompleteClaimScript,
            [GetActionKey(id), IntentFlushKey, TerminalFlushKey, GetLeaseKey(id)],
            [
                (int)DurableActionStatus.Locked,
                expectedConcurrencyToken.ToString(),
                (int)DurableActionStatus.Completed,
                FormatDate(completedOnUtc),
                Score(completedOnUtc),
                id.ToString(),
                Ulid.NewUlid().ToString()
            ]);
        return TransitionOutcome(result);
    }

    public async Task<MuleActionTransitionOutcome> FailClaimAsync(
        Ulid id,
        Ulid expectedConcurrencyToken,
        string error,
        DateTimeOffset now,
        DateTimeOffset? nextAttemptOnUtc)
    {
        var envelope = await GetEnvelopeAsync(id);
        if (envelope == null)
            return MuleActionTransitionOutcome.NotFound;

        var database = await _connection.GetDatabaseAsync();
        var retry = nextAttemptOnUtc != null;
        var result = (int)await database.ScriptEvaluateAsync(
            FailClaimScript,
            [
                GetActionKey(id),
                IntentFlushKey,
                TerminalFlushKey,
                PendingKey(NormalizeLane(envelope.Lane)),
                GetLeaseKey(id)
            ],
            [
                (int)DurableActionStatus.Locked,
                expectedConcurrencyToken.ToString(),
                (int)(retry ? DurableActionStatus.Pending : DurableActionStatus.Failed),
                error ?? string.Empty,
                Score(now),
                id.ToString(),
                retry ? "1" : "0",
                FormatDate(nextAttemptOnUtc ?? now),
                retry ? Score(nextAttemptOnUtc.Value) : 0,
                Ulid.NewUlid().ToString()
            ]);
        return TransitionOutcome(result);
    }

    public async Task<MuleActionTransitionOutcome> DeferClaimAsync(
        Ulid id,
        Ulid expectedConcurrencyToken,
        DateTimeOffset notBeforeUtc,
        DeferralReason reason)
    {
        var envelope = await GetEnvelopeAsync(id);
        if (envelope == null)
            return MuleActionTransitionOutcome.NotFound;

        var database = await _connection.GetDatabaseAsync();
        var result = (int)await database.ScriptEvaluateAsync(
            DeferClaimScript,
            [
                GetActionKey(id),
                IntentFlushKey,
                PendingKey(NormalizeLane(envelope.Lane)),
                GetLeaseKey(id)
            ],
            [
                (int)DurableActionStatus.Locked,
                expectedConcurrencyToken.ToString(),
                (int)DurableActionStatus.Pending,
                FormatDate(notBeforeUtc),
                reason.Value,
                Score(notBeforeUtc),
                id.ToString(),
                Ulid.NewUlid().ToString(),
                Score(notBeforeUtc)
            ]);
        return TransitionOutcome(result);
    }

    public async Task<bool> MarkCompletedAsync(Ulid id, DateTimeOffset completedOnUtc)
    {
        var database = await _connection.GetDatabaseAsync();
        var result = await database.ScriptEvaluateAsync(
            MarkCompletedScript,
            [
                GetActionKey(id),
                IntentFlushKey,
                TerminalFlushKey,
                GetLeaseKey(id)
            ],
            [
                (int)DurableActionStatus.Completed,
                FormatDate(completedOnUtc),
                Score(completedOnUtc),
                id.ToString(),
                Ulid.NewUlid().ToString()
            ]);
        return (int)result == 1;
    }

    public async Task<bool> MarkFailedAsync(Ulid id, string error, DateTimeOffset now, DateTimeOffset? nextAttemptOnUtc)
    {
        var envelope = await GetEnvelopeAsync(id);
        if (envelope == null)
            return false;

        var database = await _connection.GetDatabaseAsync();
        var status = nextAttemptOnUtc == null ? DurableActionStatus.Failed : DurableActionStatus.Pending;
        var result = await database.ScriptEvaluateAsync(
            MarkFailedScript,
            [
                GetActionKey(id),
                IntentFlushKey,
                TerminalFlushKey,
                PendingKey(NormalizeLane(envelope.Lane)),
                GetLeaseKey(id)
            ],
            [
                (int)status,
                error ?? string.Empty,
                Score(now),
                id.ToString(),
                nextAttemptOnUtc == null ? "0" : "1",
                FormatDate(nextAttemptOnUtc ?? now),
                nextAttemptOnUtc == null ? 0 : Score(nextAttemptOnUtc.Value),
                Ulid.NewUlid().ToString()
            ]);
        return (int)result == 1;
    }

    public async Task<MuleCancellationResult> CancelAsync(Ulid id, DateTimeOffset cancelledOnUtc)
    {
        var database = await _connection.GetDatabaseAsync();
        var result = await database.ScriptEvaluateAsync(
            CancelScript,
            [
                GetActionKey(id),
                IntentFlushKey,
                TerminalFlushKey,
                GetLeaseKey(id),
                $"{_connection.Prefix}:fastlane:pending:"
            ],
            [
                (int)DurableActionStatus.Pending,
                (int)DurableActionStatus.Cancelled,
                FormatDate(cancelledOnUtc),
                Score(cancelledOnUtc),
                id.ToString(),
                Ulid.NewUlid().ToString()
            ]);
        var values = (RedisResult[])result;
        var outcome = (int)values[0] switch
        {
            1 => MuleCancellationOutcome.Cancelled,
            2 => MuleCancellationOutcome.AlreadyCancelled,
            3 => MuleCancellationOutcome.TooLate,
            _ => MuleCancellationOutcome.NotFound
        };
        var serializedDate = (string)(RedisValue)values[1];
        var effectiveDate = DateTimeOffset.TryParse(serializedDate, out var parsedDate)
            ? parsedDate
            : (DateTimeOffset?)null;

        return new MuleCancellationResult(id, outcome, effectiveDate);
    }

    public async Task<IReadOnlyCollection<MuleActionStateProjection>> TakeIntentFlushBatchAsync(int batchSize)
    {
        var database = await _connection.GetDatabaseAsync();
        var projectionToken = Ulid.NewUlid();
        var now = DateTimeOffset.UtcNow;
        var result = await database.ScriptEvaluateAsync(
            TakeIntentFlushScript,
            [IntentFlushKey, $"{_connection.Prefix}:fastlane:action:"],
            [
                Math.Max(1, batchSize),
                FormatDate(now),
                FormatDate(now.Subtract(GetFlushClaimTimeout())),
                projectionToken.ToString()
            ]);
        var values = (RedisResult[])result;

        return values
            .Select(value => JsonSerializer.Deserialize<RedisActionEnvelope>((string)(RedisValue)value, JsonOptions))
            .Where(envelope => envelope != null)
            .Select(envelope => new MuleActionStateProjection(
                envelope.ToAction(),
                envelope.PersistedConcurrencyToken,
                envelope.IntentFlushToken ?? projectionToken))
            .ToArray();
    }

    public async Task CompleteIntentFlushAsync(IReadOnlyCollection<MuleActionStateProjection> projections)
    {
        if (projections.Count == 0)
            return;

        var database = await _connection.GetDatabaseAsync();
        var results = await Task.WhenAll(projections.Select(projection => database.ScriptEvaluateAsync(
            CompleteIntentFlushScript,
            [GetActionKey(projection.Action.Id), IntentFlushKey, TerminalFlushKey],
            [
                projection.Action.Id.ToString(),
                projection.ExpectedConcurrencyToken?.ToString() ?? string.Empty,
                projection.Action.ConcurrencyToken.ToString(),
                Score(DateTimeOffset.UtcNow),
                DeduplicationKeyPrefix,
                projection.ProjectionToken.ToString()
            ])));

        if (results.Any(result => (int)result == -1))
            throw new InvalidOperationException("FastLane durable projection acknowledgement was rejected.");
    }

    public async Task CancelIntentFlushAsync(IReadOnlyCollection<MuleActionStateProjection> projections)
    {
        if (projections.Count == 0)
            return;

        var database = await _connection.GetDatabaseAsync();
        await Task.WhenAll(projections.Select(projection => database.ScriptEvaluateAsync(
            CancelIntentFlushScript,
            [GetActionKey(projection.Action.Id), IntentFlushKey],
            [
                projection.Action.Id.ToString(),
                Score(DateTimeOffset.UtcNow),
                projection.ProjectionToken.ToString()
            ])));
    }

    private async Task<RedisActionEnvelope> GetEnvelopeAsync(Ulid id)
    {
        var database = await _connection.GetDatabaseAsync();
        var value = await database.StringGetAsync(GetActionKey(id));
        return value.HasValue
            ? JsonSerializer.Deserialize<RedisActionEnvelope>((string)value, JsonOptions)
            : null;
    }

    private string GetActionKey(Ulid id) => $"{_connection.Prefix}:fastlane:action:{id}";

    private string GetLeaseKey(Ulid id) => $"{_connection.Prefix}:fastlane:lease:{id}";

    private string DeduplicationKey(ActionKey key, string deduplicationKey)
        => $"{_connection.Prefix}:fastlane:dedupe:{key.Value}:{deduplicationKey}";

    private string DeduplicationKeyPrefix => $"{_connection.Prefix}:fastlane:dedupe:";

    private string PendingKey(string lane) => $"{_connection.Prefix}:fastlane:pending:{NormalizeLane(lane)}";

    private string IntentFlushKey => $"{_connection.Prefix}:fastlane:intent-flush";

    private string TerminalFlushKey => $"{_connection.Prefix}:fastlane:terminal-flush";

    private string LanesKey => $"{_connection.Prefix}:fastlane:lanes";

    private TimeSpan GetLeaseDuration()
        => _options.LeaseDuration <= TimeSpan.Zero ? TimeSpan.FromMinutes(2) : _options.LeaseDuration;

    private TimeSpan GetFlushClaimTimeout()
        => _options.FlushClaimTimeout <= TimeSpan.Zero ? TimeSpan.FromMinutes(1) : _options.FlushClaimTimeout;

    private TimeSpan GetDeduplicationRetention()
        => _options.DeduplicationRetention <= TimeSpan.Zero ? TimeSpan.FromDays(7) : _options.DeduplicationRetention;

    private static double Score(DateTimeOffset value)
        => value.ToUnixTimeMilliseconds();

    private static DateTimeOffset FromScore(double score)
        => DateTimeOffset.FromUnixTimeMilliseconds((long)score);

    private static RedisActionEnvelope DeserializeEnvelope(string payload, Ulid id)
        => JsonSerializer.Deserialize<RedisActionEnvelope>(payload, JsonOptions)
            ?? throw new InvalidOperationException($"Fast Lane action '{id}' contains an invalid envelope.");

    private static string FormatDate(DateTimeOffset value)
        => value.ToUniversalTime().ToString("O");

    private static string NormalizeLane(string lane)
        => string.IsNullOrWhiteSpace(lane) ? MuleSettings.DefaultLane : lane;

    private static MuleActionTransitionOutcome TransitionOutcome(int result)
        => result switch
        {
            > 0 => MuleActionTransitionOutcome.Applied,
            < 0 => MuleActionTransitionOutcome.LeaseLost,
            _ => MuleActionTransitionOutcome.NotFound
        };
}
