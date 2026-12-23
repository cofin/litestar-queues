"""Redis queue backend.

Stores queued task records in a Redis-protocol key-value server. The
implementation lives directly on ``RedisQueueBackend``; the Valkey
backend inherits from this class and only swaps the client factory and
``_backend_name`` ClassVar.
"""

import asyncio
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, cast
from uuid import UUID

from litestar_queues.backends._notification_wait import PendingNativeRead
from litestar_queues.backends.base import (
    EXTERNAL_DISPATCH_RESERVATION_PREFIX,
    STALE_HEARTBEAT_ERROR,
    VALID_TASK_STATUSES,
    BaseQueueBackend,
    DispatchRepairCandidates,
    attempts_consumed,
    interruption_count,
    is_external_dispatch_reservation,
    normalize_task_list_query,
    record_matches_filters,
    retry_schedule,
    stale_requeue_error,
    stale_requeue_priority,
)
from litestar_queues.backends.redis._codec import await_if_needed as _await_if_needed
from litestar_queues.backends.redis._codec import decode as _decode
from litestar_queues.backends.redis._codec import decode_flat_mapping as _decode_flat_mapping
from litestar_queues.backends.redis._codec import decode_json as _decode_json
from litestar_queues.backends.redis._codec import decode_mapping as _decode_mapping
from litestar_queues.backends.redis._codec import encode_json as _encode_json
from litestar_queues.backends.redis._codec import eval_script as _eval_script
from litestar_queues.backends.redis._codec import eval_script_pipeline as _eval_script_pipeline
from litestar_queues.backends.redis._codec import eval_script_raw as _eval_script_raw
from litestar_queues.backends.redis._codec import execute_pipeline as _execute_pipeline
from litestar_queues.backends.redis._codec import load_script as _load_script
from litestar_queues.backends.redis._codec import serialize_datetime as _serialize_datetime
from litestar_queues.backends.redis.config import RedisBackendConfig as _RedisBackendConfig
from litestar_queues.backends.redis.event_log import RedisQueueEventLog, hashed_index_value
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import (
    HeartbeatTouchResult,
    QueueBackendCapabilities,
    QueuedTaskRecord,
    QueueStatistics,
    StaleTaskRecoveryResult,
    TaskListPage,
    TaskReservation,
    TaskStatus,
)
from litestar_queues.models import _ensure_utc_datetime as _as_utc

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence
    from typing import Literal

    from litestar_queues.backends._protocol import ClientLike, PubSubLike
    from litestar_queues.config import QueueConfig
    from litestar_queues.events import EventHistoryConfig
    from litestar_queues.models import HeartbeatTouch, TaskRequest

__all__ = ("RedisQueueBackend",)

_DUE_STATUSES = {"pending", "scheduled"}
_TERMINAL_STATUSES = {"cancelled", "completed", "expired", "failed"}
_MAINTENANCE_INDEX_VERSION = "3"
_CLAIMED_OUTCOME = 1
_EXPIRED_OUTCOME = 2
_LIST_HMGET_FIELDS = ["id", "task_name", "key", "created_score", "created_at"]
_LIST_HMGET_BATCH_SIZE = 500
_TASK_AVAILABLE_PAYLOAD = _encode_json({"event": "task_available"})
_PRIORITY_STRIDE = 1e13
_MIN_DATETIME = datetime(1, 1, 1, tzinfo=UTC)
_ENQUEUE_KEYED_MAX_ATTEMPTS = 3
_CANCEL_MAX_ATTEMPTS = 3
_KEYED_OUTCOME_RECORD_INDEX = 2

_REPAIR_INDEX_LUA = """
local function remove_dispatch_repair(hkey, task_id)
    local index_key = redis.call('HGET', hkey, 'repair_index_key')
    if index_key and index_key ~= '' then
        redis.call('ZREM', index_key, task_id)
    end
end

local function sync_dispatch_repair(hkey, task_id, registry, previous_key)
    local index_key = redis.call('HGET', hkey, 'repair_index_key')
    if previous_key and previous_key ~= '' and previous_key ~= index_key then
        redis.call('ZREM', previous_key, task_id)
    end
    if not index_key or index_key == '' then return end
    local status = redis.call('HGET', hkey, 'status')
    local expires = tonumber(redis.call('HGET', hkey, 'expires_score')) or 0
    local created = redis.call('HGET', hkey, 'created_score') or '0'
    if (status == 'pending' or status == 'scheduled') and (expires <= 0 or expires > tonumber(created)) then
        local score = redis.call('HGET', hkey, 'dispatch_checked_score')
        if not score or score == '' then score = created end
        redis.call('ZADD', index_key, score, task_id)
        redis.call('SADD', registry, index_key)
    else
        redis.call('ZREM', index_key, task_id)
    end
end
"""

_TERMINAL_HELPERS_LUA = (
    _REPAIR_INDEX_LUA
    + """
local function delete_terminal_entry(prefix, task_id)
    local hkey = prefix .. ':task:' .. task_id
    local meta_key = prefix .. ':terminal_meta'
    local status = redis.call('HGET', hkey, 'status')
    local dedup_key = redis.call('HGET', hkey, 'key')
    local queue_index_key = redis.call('HGET', hkey, 'queue_index_key')
    local is_terminal = (status == 'completed' or status == 'failed' or status == 'cancelled' or status == 'expired')
    if not is_terminal then
        if status ~= false and status ~= nil then
            return 0
        end
        local meta_raw = redis.call('HGET', meta_key, task_id)
        if meta_raw and meta_raw ~= '' then
            local ok, meta = pcall(cjson.decode, meta_raw)
            if ok and type(meta) == 'table' then
                status = meta.status
                queue_index_key = meta.queue_index_key
                dedup_key = meta.key
                is_terminal = true
            end
        end
        if not is_terminal then
            local score = redis.call('ZSCORE', prefix .. ':maintenance:terminal', task_id)
            if not score then
                for _, term_status in ipairs({'completed', 'failed', 'cancelled', 'expired'}) do
                    if redis.call('SISMEMBER', prefix .. ':status:' .. term_status, task_id) == 1 then
                        status = term_status
                        is_terminal = true
                        break
                    end
                end
                if not is_terminal then
                    return 0
                end
            end
        end
    end
    remove_dispatch_repair(hkey, task_id)
    redis.call('DEL', hkey)
    redis.call('HDEL', meta_key, task_id)
    redis.call('SREM', prefix .. ':tasks', task_id)
    redis.call('ZREM', prefix .. ':ready', task_id)
    redis.call('ZREM', prefix .. ':scheduled', task_id)
    if status and status ~= '' then
        redis.call('SREM', prefix .. ':status:' .. status, task_id)
    else
        redis.call('SREM', prefix .. ':status:completed', task_id)
        redis.call('SREM', prefix .. ':status:failed', task_id)
        redis.call('SREM', prefix .. ':status:cancelled', task_id)
        redis.call('SREM', prefix .. ':status:expired', task_id)
    end
    redis.call('ZREM', prefix .. ':maintenance:running', task_id)
    redis.call('ZREM', prefix .. ':maintenance:external', task_id)
    redis.call('ZREM', prefix .. ':maintenance:terminal', task_id)
    redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
    if queue_index_key and queue_index_key ~= '' then
        redis.call('SREM', queue_index_key, task_id)
    end
    if dedup_key and dedup_key ~= '' then
        if redis.call('HGET', prefix .. ':keys', dedup_key) == task_id then
            redis.call('HDEL', prefix .. ':keys', dedup_key)
        end
    end
    return 1
end

local function record_terminal_meta(prefix, hkey, task_id, status, completed_score, ttl_ms)
    redis.call('ZADD', prefix .. ':maintenance:terminal', completed_score, task_id)
    local ttl = tonumber(ttl_ms) or 0
    if ttl > 0 then
        local meta_key = prefix .. ':terminal_meta'
        local meta = {
            status = status,
            queue_index_key = redis.call('HGET', hkey, 'queue_index_key') or '',
            key = redis.call('HGET', hkey, 'key') or '',
        }
        redis.call('HSET', meta_key, task_id, cjson.encode(meta))
        redis.call('PEXPIRE', hkey, ttl)
        local cutoff = (tonumber(completed_score) or 0) - ttl
        local expired_ids = redis.call(
            'ZRANGEBYSCORE', prefix .. ':maintenance:terminal', '-inf', cutoff, 'LIMIT', 0, 16
        )
        for _, expired_id in ipairs(expired_ids) do
            if expired_id ~= task_id then
                delete_terminal_entry(prefix, expired_id)
            end
        end
    end
end

local function clear_terminal_meta(prefix, hkey, task_id)
    redis.call('PERSIST', hkey)
    redis.call('HDEL', prefix .. ':terminal_meta', task_id)
    redis.call('ZREM', prefix .. ':maintenance:terminal', task_id)
end
"""
)

_DISPATCH_REPAIR_CANDIDATES_SCRIPT = """
local prefix = ARGV[1]
local backend = ARGV[2]
local limit = tonumber(ARGV[3])
local now_score = ARGV[4]
local now_iso = ARGV[5]
local ids = redis.call('ZRANGE', KEYS[1], 0, limit - 1)
local records = {}
for _, id in ipairs(ids) do
    local hkey = prefix .. ':task:' .. id
    local status = redis.call('HGET', hkey, 'status')
    local expires = tonumber(redis.call('HGET', hkey, 'expires_score')) or 0
    if redis.call('HGET', hkey, 'execution_backend') == backend
            and (status == 'pending' or status == 'scheduled')
            and (expires <= 0 or expires > tonumber(now_score)) then
        local checked_score = redis.call('HGET', hkey, 'dispatch_checked_score')
        if not checked_score or checked_score == '' or tonumber(checked_score) < tonumber(now_score) then
            checked_score = now_score
            redis.call('HSET', hkey, 'dispatch_checked_at', now_iso, 'dispatch_checked_score', checked_score)
        end
        redis.call('ZADD', KEYS[1], checked_score, id)
        records[#records + 1] = redis.call('HGETALL', hkey)
    else
        redis.call('ZREM', KEYS[1], id)
    end
end
return {#ids, records}
"""

_RESERVE_SCHEDULED_EXECUTION_REF_SCRIPT = """
local hkey = KEYS[1]
local status = redis.call('HGET', hkey, 'status')
if status ~= 'pending' and status ~= 'scheduled' then return {} end
if redis.call('HGET', hkey, 'execution_backend') ~= ARGV[2] then return {} end
if redis.call('HGET', hkey, 'retry_count') ~= ARGV[4] then return {} end
local reference = redis.call('HGET', hkey, 'execution_ref') or ''
if reference ~= ARGV[5] then return {} end
local expires = tonumber(redis.call('HGET', hkey, 'expires_score')) or 0
if expires > 0 and expires <= tonumber(ARGV[6]) then return {} end
redis.call('HSET', hkey, 'execution_ref', ARGV[3])
if ARGV[3] ~= '' then
    redis.call('ZADD', KEYS[2], redis.call('HGET', hkey, 'created_score') or '0', ARGV[1])
else
    redis.call('ZREM', KEYS[2], ARGV[1])
end
return redis.call('HGETALL', hkey)
"""

_TOUCH_HEARTBEAT_SCRIPT = """
local function skip_ws(s, i, n)
    while i <= n do
        local b = string.byte(s, i)
        if b == 32 or b == 9 or b == 10 or b == 13 then
            i = i + 1
        else
            break
        end
    end
    return i
end

local function read_string(s, i, n)
    if i > n or string.byte(s, i) ~= 34 then return nil, i end
    local j = i + 1
    while j <= n do
        local b = string.byte(s, j)
        if b == 92 then
            j = j + 2
        elseif b == 34 then
            return string.sub(s, i, j), j + 1
        else
            j = j + 1
        end
    end
    return nil, i
end

local function read_value(s, i, n)
    if i > n then return nil, i end
    local b = string.byte(s, i)
    if b == 34 then
        return read_string(s, i, n)
    elseif b == 123 or b == 91 then
        local depth = 1
        local j = i + 1
        while j <= n and depth > 0 do
            local c = string.byte(s, j)
            if c == 34 then
                local raw_str, next_j = read_string(s, j, n)
                if not raw_str then return nil, i end
                j = next_j
            else
                if c == 123 or c == 91 then
                    depth = depth + 1
                elseif c == 125 or c == 93 then
                    depth = depth - 1
                end
                j = j + 1
            end
        end
        if depth ~= 0 then return nil, i end
        return string.sub(s, i, j - 1), j
    end
    local j = i
    while j <= n do
        local c = string.byte(s, j)
        if c == 44 or c == 125 or c == 32 or c == 9 or c == 10 or c == 13 then
            break
        end
        j = j + 1
    end
    if j == i then return nil, i end
    return string.sub(s, i, j - 1), j
end

local function parse_object_entries(s)
    if not s or s == '' then return {} end
    local n = #s
    local i = skip_ws(s, 1, n)
    if i > n or string.byte(s, i) ~= 123 then return nil end
    local decoded_ok, decoded = pcall(cjson.decode, s)
    if not decoded_ok or type(decoded) ~= 'table' then return nil end
    i = skip_ws(s, i + 1, n)
    local entries = {}
    if i <= n and string.byte(s, i) == 125 then
        return entries
    end
    while i <= n do
        local raw_key, next_i = read_string(s, i, n)
        if not raw_key then return nil end
        local ok, key = pcall(cjson.decode, raw_key)
        if not ok or type(key) ~= 'string' then return nil end
        i = skip_ws(s, next_i, n)
        if i > n or string.byte(s, i) ~= 58 then return nil end
        i = skip_ws(s, i + 1, n)
        local raw_val, after_val = read_value(s, i, n)
        if not raw_val then return nil end
        entries[key] = {raw_key, raw_val}
        i = skip_ws(s, after_val, n)
        local b = string.byte(s, i)
        if b == 44 then
            i = skip_ws(s, i + 1, n)
        elseif b == 125 then
            return entries
        else
            return nil
        end
    end
    return nil
end

local status = redis.call('HGET', KEYS[1], 'status')
if status ~= 'running' then
    return 0
end

local expected_retry_count = ARGV[1]
if expected_retry_count ~= '' then
    local retry_count = redis.call('HGET', KEYS[1], 'retry_count')
    if retry_count ~= expected_retry_count then
        return 0
    end
end

local heartbeat_at = ARGV[2]
local metadata_patch_json = ARGV[3]
local heartbeat_score = ARGV[4]
local prefix = ARGV[5]
local task_id = ARGV[6]
if metadata_patch_json ~= '' then
    local metadata_json = redis.call('HGET', KEYS[1], 'metadata')
    local entries = parse_object_entries(metadata_json) or {}
    local patch_entries = parse_object_entries(metadata_patch_json)
    if patch_entries then
        for key, pair in pairs(patch_entries) do
            entries[key] = pair
        end
    end
    local keys = {}
    for key in pairs(entries) do
        keys[#keys + 1] = key
    end
    table.sort(keys)
    local parts = {}
    for _, key in ipairs(keys) do
        local pair = entries[key]
        parts[#parts + 1] = pair[1] .. ':' .. pair[2]
    end
    redis.call('HSET', KEYS[1], 'heartbeat_at', heartbeat_at, 'heartbeat_score', heartbeat_score,
        'metadata', '{' .. table.concat(parts, ',') .. '}')
else
    redis.call('HSET', KEYS[1], 'heartbeat_at', heartbeat_at, 'heartbeat_score', heartbeat_score)
end
redis.call('ZADD', prefix .. ':maintenance:running', heartbeat_score, task_id)

return 1
"""

_CLAIM_SCRIPT = (
    _TERMINAL_HELPERS_LUA
    + """
local ready = KEYS[1]
local scheduled = KEYS[2]
local prefix = ARGV[1]
local now_ms = tonumber(ARGV[2])
local now_iso = ARGV[3]
local limit = tonumber(ARGV[4])
local eb_filter = ARGV[5]
local window = tonumber(ARGV[6])

local reservation_prefix = ARGV[7]
local terminal_ttl_ms = tonumber(ARGV[8]) or 0
local completion_channel = ARGV[9]
local ncaps = tonumber(ARGV[10])
local caps = {}
local idx = 11
for _ = 1, ncaps do
    caps[ARGV[idx]] = tonumber(ARGV[idx + 1])
    idx = idx + 2
end
local queue_filter = {}
local has_queue_filter = false
for i = idx, #ARGV do
    queue_filter[ARGV[i]] = true
    has_queue_filter = true
end

local expired = {}
local due_limit = math.max(window * 8, 512)
local res_prefix_len = string.len(reservation_prefix)
local due_start = 0
local due_processed = 0
while due_processed < due_limit do
    local due = redis.call('ZRANGEBYSCORE', scheduled, '-inf', now_ms, 'LIMIT', due_start, due_limit)
    if #due == 0 then break end
    local scanned = #due
    local removed = 0
    for _, id in ipairs(due) do
        if due_processed >= due_limit then break end
        local hkey = prefix .. ':task:' .. id
        local fields = redis.call('HMGET', hkey, 'status', 'execution_backend', 'queue', 'execution_ref',
            'expires_score', 'ready_score')
        local status = fields[1]
        local eb = fields[2]
        local q = fields[3]
        local execution_ref = fields[4]
        local eb_ok = (eb_filter == '' or eb == eb_filter)
        local q_ok = (not has_queue_filter or queue_filter[q] == true)
        local reservation_active = execution_ref and string.sub(execution_ref, 1, res_prefix_len) == reservation_prefix
        local unreserved = not reservation_active
        if (status == 'scheduled' or status == 'pending') and eb_ok and q_ok and unreserved then
            local expires_score = tonumber(fields[5]) or 0
            if expires_score > 0 and expires_score <= now_ms then
                if not execution_ref or execution_ref == '' then
                    redis.call('HSET', hkey, 'status', 'expired', 'completed_at', now_iso,
                        'completed_score', now_ms, 'heartbeat_at', '', 'heartbeat_score', '0')
                    redis.call('SREM', prefix .. ':status:' .. status, id)
                    redis.call('SADD', prefix .. ':status:expired', id)
                    redis.call('ZREM', ready, id)
                    redis.call('ZREM', prefix .. ':maintenance:running', id)
                    redis.call('ZREM', prefix .. ':maintenance:external', id)
                    remove_dispatch_repair(hkey, id)
                    redis.call('ZREM', prefix .. ':maintenance:expiry', id)
                    record_terminal_meta(prefix, hkey, id, 'expired', now_ms, terminal_ttl_ms)
                    if completion_channel ~= '' then
                        redis.call('PUBLISH', completion_channel, id)
                    end
                    expired[#expired + 1] = id
                    redis.call('ZREM', scheduled, id)
                    removed = removed + 1
                    due_processed = due_processed + 1
                end
            else
                local ready_score = fields[6]
                if ready_score then
                    redis.call('ZADD', ready, ready_score, id)
                end
                if status == 'scheduled' then
                    redis.call('SREM', prefix .. ':status:scheduled', id)
                    redis.call('SADD', prefix .. ':status:pending', id)
                    redis.call('HSET', hkey, 'status', 'pending')
                end
                redis.call('ZREM', scheduled, id)
                removed = removed + 1
                due_processed = due_processed + 1
            end
        elseif status ~= 'scheduled' and status ~= 'pending' then
            redis.call('ZREM', scheduled, id)
            removed = removed + 1
        end
    end
    if scanned < due_limit then break end
    due_start = due_start + scanned - removed
end

local claimed = {}
local start = 0
while #claimed < limit do
    local candidates = redis.call('ZRANGE', ready, start, start + window - 1)
    if #candidates == 0 then break end
    local scanned = #candidates
    local removed = 0
    for _, id in ipairs(candidates) do
        if #claimed >= limit then break end
        local hkey = prefix .. ':task:' .. id
        local fields = redis.call('HMGET', hkey, 'status', 'execution_backend', 'queue', 'execution_ref',
            'expires_score')
        local status = fields[1]
        if status ~= 'pending' then
            redis.call('ZREM', ready, id)
            removed = removed + 1
        else
            local eb = fields[2]
            local q = fields[3]
            local execution_ref = fields[4]
            local eb_ok = (eb_filter == '' or eb == eb_filter)
            local q_ok = (not has_queue_filter or queue_filter[q] == true)
            local reservation_active = execution_ref
                and string.sub(execution_ref, 1, res_prefix_len) == reservation_prefix
            local unreserved = not reservation_active
            if eb_ok and q_ok and unreserved then
                local expires_score = tonumber(fields[5]) or 0
                if expires_score > 0 and expires_score <= now_ms then
                    if not execution_ref or execution_ref == '' then
                        redis.call('HSET', hkey, 'status', 'expired', 'completed_at', now_iso,
                            'completed_score', now_ms, 'heartbeat_at', '', 'heartbeat_score', '0')
                        redis.call('SREM', prefix .. ':status:pending', id)
                        redis.call('SADD', prefix .. ':status:expired', id)
                        redis.call('ZREM', ready, id)
                        removed = removed + 1
                        redis.call('ZREM', scheduled, id)
                        redis.call('ZREM', prefix .. ':maintenance:running', id)
                        redis.call('ZREM', prefix .. ':maintenance:external', id)
                        remove_dispatch_repair(hkey, id)
                        redis.call('ZREM', prefix .. ':maintenance:expiry', id)
                        record_terminal_meta(prefix, hkey, id, 'expired', now_ms, terminal_ttl_ms)
                        if completion_channel ~= '' then
                            redis.call('PUBLISH', completion_channel, id)
                        end
                        expired[#expired + 1] = id
                    end
                else
                    local cap = caps[q]
                    if cap == nil or cap > 0 then
                        redis.call('HSET', hkey, 'status', 'running', 'started_at', now_iso, 'heartbeat_at', now_iso,
                            'started_score', now_ms, 'heartbeat_score', now_ms)
                        redis.call('SREM', prefix .. ':status:pending', id)
                        redis.call('SADD', prefix .. ':status:running', id)
                        redis.call('ZREM', ready, id)
                        removed = removed + 1
                        redis.call('ZADD', prefix .. ':maintenance:running', now_ms, id)
                        clear_terminal_meta(prefix, hkey, id)
                        redis.call('ZREM', prefix .. ':maintenance:expiry', id)
                        if execution_ref and execution_ref ~= '' then
                            redis.call('ZADD', prefix .. ':maintenance:external', now_ms, id)
                        else
                            redis.call('ZREM', prefix .. ':maintenance:external', id)
                        end
                        remove_dispatch_repair(hkey, id)
                        claimed[#claimed + 1] = id
                        if cap ~= nil then caps[q] = cap - 1 end
                    end
                end
            end
        end
    end
    start = start + scanned - removed
end
local outcome = {}
for _, id in ipairs(claimed) do
    outcome[#outcome + 1] = 'claimed:' .. id
end
for _, id in ipairs(expired) do
    outcome[#outcome + 1] = 'expired:' .. id
end
return outcome
"""
)

_CLAIM_TASK_SCRIPT = (
    _TERMINAL_HELPERS_LUA
    + """
local hkey = KEYS[1]
local ready = KEYS[2]
local scheduled = KEYS[3]
local prefix = ARGV[1]
local task_id = ARGV[2]
local now_ms = tonumber(ARGV[3])
local now_iso = ARGV[4]
local reservation_prefix = ARGV[5]
local expected_retry = ARGV[6]
local expected_ref = ARGV[7]
local terminal_ttl_ms = tonumber(ARGV[8]) or 0
local completion_channel = ARGV[9]

local fields = redis.call('HMGET', hkey, 'status', 'execution_ref', 'retry_count', 'expires_score')
local status = fields[1]
if status ~= 'pending' and status ~= 'scheduled' then
    return {0}
end
local execution_ref = fields[2]
if expected_retry ~= '' and fields[3] ~= expected_retry then return {0} end
if expected_ref ~= '' and execution_ref ~= expected_ref then return {0} end
if execution_ref and string.sub(execution_ref, 1, string.len(reservation_prefix)) == reservation_prefix then
    return {0}
end
local scheduled_score = redis.call('ZSCORE', scheduled, task_id)
if scheduled_score and tonumber(scheduled_score) > now_ms then
    return {0}
end
local expires_score = tonumber(fields[4]) or 0
if (not execution_ref or execution_ref == '') and expires_score > 0 and expires_score <= now_ms then
    remove_dispatch_repair(hkey, task_id)
    redis.call('HSET', hkey, 'status', 'expired', 'completed_at', now_iso,
        'completed_score', now_ms, 'heartbeat_at', '', 'heartbeat_score', '0')
    redis.call('SREM', prefix .. ':status:' .. status, task_id)
    redis.call('SADD', prefix .. ':status:expired', task_id)
    redis.call('ZREM', ready, task_id)
    redis.call('ZREM', scheduled, task_id)
    redis.call('ZREM', prefix .. ':maintenance:running', task_id)
    redis.call('ZREM', prefix .. ':maintenance:external', task_id)
    redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
    record_terminal_meta(prefix, hkey, task_id, 'expired', now_ms, terminal_ttl_ms)
    if completion_channel ~= '' then
        redis.call('PUBLISH', completion_channel, task_id)
    end
    return {2, redis.call('HGETALL', hkey)}
end

remove_dispatch_repair(hkey, task_id)
redis.call('HSET', hkey, 'status', 'running', 'started_at', now_iso, 'heartbeat_at', now_iso,
    'started_score', now_ms, 'heartbeat_score', now_ms)
redis.call('SREM', prefix .. ':status:' .. status, task_id)
redis.call('SADD', prefix .. ':status:running', task_id)
redis.call('ZREM', ready, task_id)
redis.call('ZREM', scheduled, task_id)
redis.call('ZADD', prefix .. ':maintenance:running', now_ms, task_id)
clear_terminal_meta(prefix, hkey, task_id)
redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
if execution_ref and execution_ref ~= '' then
    redis.call('ZADD', prefix .. ':maintenance:external', now_ms, task_id)
else
    redis.call('ZREM', prefix .. ':maintenance:external', task_id)
end
return {1, redis.call('HGETALL', hkey)}
"""
)

_CLEAR_EXECUTION_REF_SCRIPT = """
local status = redis.call('HGET', KEYS[1], 'status')
if status ~= 'pending' and status ~= 'scheduled' then return {0} end
if redis.call('HGET', KEYS[1], 'retry_count') ~= ARGV[1] then return {0} end
if redis.call('HGET', KEYS[1], 'execution_ref') ~= ARGV[2] then return {0} end
redis.call('HSET', KEYS[1], 'execution_ref', '')
redis.call('ZREM', KEYS[3], ARGV[3])
local expires = tonumber(redis.call('HGET', KEYS[1], 'expires_score')) or 0
if expires > 0 then
    redis.call('ZADD', KEYS[2], expires, ARGV[3])
end
return {1}
"""

_REPLACE_EXECUTION_REF_SCRIPT = """
local status = redis.call('HGET', KEYS[1], 'status')
if status ~= 'pending' and status ~= 'scheduled' then return {0} end
if redis.call('HGET', KEYS[1], 'retry_count') ~= ARGV[1] then return {0} end
if redis.call('HGET', KEYS[1], 'execution_ref') ~= ARGV[2] then return {0} end
redis.call('HSET', KEYS[1], 'execution_ref', ARGV[3])
return {1}
"""

_COMPLETE_SCRIPT = (
    _TERMINAL_HELPERS_LUA
    + """
local hkey = KEYS[1]
local prefix = ARGV[1]
local task_id = ARGV[2]
local expected = ARGV[3]
local completed_at = ARGV[4]
local result_json = ARGV[5]
local channel = ARGV[6]
local completed_score = ARGV[7]
local terminal_ttl_ms = tonumber(ARGV[8]) or 0
local expected_ref = ARGV[9] or ''

local status = redis.call('HGET', hkey, 'status')
if status ~= 'running' then
    return {0}
end
if expected ~= '' then
    local retry_count = redis.call('HGET', hkey, 'retry_count')
    if retry_count ~= expected then
        return {0}
    end
end
if expected_ref ~= '' then
    local cur_ref = redis.call('HGET', hkey, 'execution_ref') or ''
    if cur_ref ~= expected_ref then
        return {0}
    end
end
remove_dispatch_repair(hkey, task_id)
redis.call('HSET', hkey, 'status', 'completed', 'completed_at', completed_at,
    'completed_score', completed_score, 'heartbeat_at', '', 'heartbeat_score', '0',
    'result', result_json, 'error', '')
redis.call('SREM', prefix .. ':status:running', task_id)
redis.call('SADD', prefix .. ':status:completed', task_id)
redis.call('ZREM', prefix .. ':maintenance:running', task_id)
redis.call('ZREM', prefix .. ':maintenance:external', task_id)
record_terminal_meta(prefix, hkey, task_id, 'completed', completed_score, terminal_ttl_ms)
if channel ~= '' then
    redis.call('PUBLISH', channel, task_id)
end
return {1, redis.call('HGETALL', hkey)}
"""
)

_FAIL_SCRIPT = (
    _TERMINAL_HELPERS_LUA
    + """
local hkey = KEYS[1]
local ready = KEYS[2]
local prefix = ARGV[1]
local task_id = ARGV[2]
local expected = ARGV[3]
local error = ARGV[4]
local retry = ARGV[5]
local completed_at = ARGV[6]
local channel = ARGV[7]
local completed_score = ARGV[8]
local retry_at = ARGV[9]
local retry_score = ARGV[10]
local queued_at = ARGV[11]
local queued_ms = tonumber(ARGV[12]) or 0
local terminal_ttl_ms = tonumber(ARGV[13]) or 0
local expected_ref = ARGV[14] or ''
local expected_status = ARGV[15] or 'running'
local clear_ref = ARGV[16] or '0'

local fields = redis.call('HMGET', hkey, 'status', 'retry_count', 'max_retries', 'metadata', 'priority',
    'execution_ref', 'created_score', 'expires_score')
local status = fields[1]
if expected_status == 'unclaimed' then
    if status ~= 'pending' and status ~= 'scheduled' then
        return {0, ''}
    end
elseif status ~= 'running' then
    return {0, ''}
end
local retry_count = tonumber(fields[2]) or 0
if expected ~= '' and tostring(retry_count) ~= expected then
    return {0, ''}
end
local execution_ref = fields[6] or ''
if expected_ref ~= '' and execution_ref ~= expected_ref then
    return {0, ''}
end
redis.call('HSET', hkey, 'error', error)
local max_retries = tonumber(fields[3]) or 0
local interruptions = 0
local metadata_json = fields[4]
if metadata_json and metadata_json ~= '' then
    local decoded_ok, decoded = pcall(cjson.decode, metadata_json)
    if decoded_ok and type(decoded) == 'table' and type(decoded.interruptions) == 'number' then
        local raw_interruptions = decoded.interruptions
        if raw_interruptions >= 0 and raw_interruptions < math.huge then
            interruptions = math.floor(raw_interruptions)
        end
    end
end
if retry == '1' and math.max(0, retry_count - interruptions) < max_retries then
    local new_retry_count = retry_count + 1
    local retry_score_num = tonumber(retry_score) or 0
    local now_ms = tonumber(completed_score) or 0
    local retry_status = 'pending'
    if retry_at ~= '' and retry_score_num > queued_ms then retry_status = 'scheduled' end
    local priority = tonumber(fields[5]) or 0
    local ready_score = string.format('%.17g', (-priority) * 1e13 + queued_ms)
    redis.call('HSET', hkey, 'status', retry_status, 'retry_count', new_retry_count,
        'queued_at', queued_at, 'ready_score', ready_score, 'scheduled_at', retry_at,
        'started_at', '', 'started_score', '0', 'heartbeat_at', '', 'heartbeat_score', '0')
    if clear_ref == '1' then
        redis.call('HSET', hkey, 'execution_ref', '')
        execution_ref = ''
    end
    redis.call('SREM', prefix .. ':status:' .. status, task_id)
    redis.call('SADD', prefix .. ':status:' .. retry_status, task_id)
    redis.call('ZREM', prefix .. ':maintenance:running', task_id)
    clear_terminal_meta(prefix, hkey, task_id)
    local expires_score = tonumber(fields[8]) or 0
    if execution_ref and execution_ref ~= '' then
        local created_score = fields[7] or '0'
        redis.call('ZADD', prefix .. ':maintenance:external', created_score, task_id)
        redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
    else
        redis.call('ZREM', prefix .. ':maintenance:external', task_id)
        if expires_score > 0 then
            redis.call('ZADD', prefix .. ':maintenance:expiry', expires_score, task_id)
        else
            redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
        end
    end
    if retry_status == 'scheduled' or (retry_at ~= '' and retry_score_num > now_ms) then
        redis.call('ZREM', ready, task_id)
        redis.call('ZADD', KEYS[3], retry_score, task_id)
    else
        redis.call('ZREM', KEYS[3], task_id)
        redis.call('ZADD', ready, ready_score, task_id)
    end
    sync_dispatch_repair(hkey, task_id, prefix .. ':maintenance:dispatch-repair:keys')
    return {1, retry_status, redis.call('HGETALL', hkey)}
end
remove_dispatch_repair(hkey, task_id)
redis.call('HSET', hkey, 'status', 'failed', 'completed_at', completed_at,
    'completed_score', completed_score, 'heartbeat_at', '', 'heartbeat_score', '0')
redis.call('SREM', prefix .. ':status:' .. status, task_id)
redis.call('SADD', prefix .. ':status:failed', task_id)
redis.call('ZREM', ready, task_id)
redis.call('ZREM', KEYS[3], task_id)
redis.call('ZREM', prefix .. ':maintenance:running', task_id)
redis.call('ZREM', prefix .. ':maintenance:external', task_id)
redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
record_terminal_meta(prefix, hkey, task_id, 'failed', completed_score, terminal_ttl_ms)
if channel ~= '' then
    redis.call('PUBLISH', channel, task_id)
end
return {1, 'failed', redis.call('HGETALL', hkey)}
"""
)

_ENQUEUE_SCRIPT = (
    _REPAIR_INDEX_LUA
    + """
local ready = KEYS[1]
local scheduled = KEYS[2]
local prefix = ARGV[1]
local task_id = ARGV[2]
local status = ARGV[3]
local due = ARGV[4]
local score = ARGV[5]
local channel = ARGV[6]
local notify_payload = ARGV[7]
local publish = ARGV[8]
local expires_score = tonumber(ARGV[9]) or 0
local hkey = prefix .. ':task:' .. task_id
redis.call('HSET', hkey, unpack(ARGV, 10))
redis.call('SADD', prefix .. ':tasks', task_id)
redis.call('SADD', prefix .. ':status:' .. status, task_id)
redis.call('SADD', KEYS[3], task_id)
if expires_score > 0 then
    redis.call('ZADD', prefix .. ':maintenance:expiry', expires_score, task_id)
end
sync_dispatch_repair(hkey, task_id, prefix .. ':maintenance:dispatch-repair:keys')
if due == '1' then
    redis.call('ZADD', ready, score, task_id)
    if publish == '1' then
        redis.call('PUBLISH', channel, notify_payload)
    end
else
    redis.call('ZADD', scheduled, score, task_id)
end
return {1}
"""
)

_ENQUEUE_KEYED_SCRIPT = (
    _REPAIR_INDEX_LUA
    + """
local ready = KEYS[1]
local scheduled = KEYS[2]
local prefix = ARGV[1]
local task_id = ARGV[2]
local status = ARGV[3]
local due = ARGV[4]
local score = ARGV[5]
local channel = ARGV[6]
local notify_payload = ARGV[7]
local publish = ARGV[8]
local dedup_key = ARGV[9]
local expires_score = tonumber(ARGV[10]) or 0
local keys_hash = prefix .. ':keys'
local existing_id = redis.call('HGET', keys_hash, dedup_key)
if existing_id then
    local existing_hkey = prefix .. ':task:' .. existing_id
    local existing_status = redis.call('HGET', existing_hkey, 'status')
    if existing_status == 'pending' or existing_status == 'scheduled' or existing_status == 'running' then
        return {0, existing_id, redis.call('HGETALL', existing_hkey)}
    end
end
redis.call('HSET', keys_hash, dedup_key, task_id)
local hkey = prefix .. ':task:' .. task_id
redis.call('HSET', hkey, unpack(ARGV, 11))
redis.call('SADD', prefix .. ':tasks', task_id)
redis.call('SADD', prefix .. ':status:' .. status, task_id)
redis.call('SADD', KEYS[3], task_id)
if expires_score > 0 then
    redis.call('ZADD', prefix .. ':maintenance:expiry', expires_score, task_id)
end
sync_dispatch_repair(hkey, task_id, prefix .. ':maintenance:dispatch-repair:keys')
if due == '1' then
    redis.call('ZADD', ready, score, task_id)
    if publish == '1' then
        redis.call('PUBLISH', channel, notify_payload)
    end
else
    redis.call('ZADD', scheduled, score, task_id)
end
return {1, task_id}
"""
)

_TRANSITION_SCRIPT = (
    _TERMINAL_HELPERS_LUA
    + """
local hkey = KEYS[1]
local ready = KEYS[2]
local scheduled = KEYS[3]
local prefix = ARGV[1]
local task_id = ARGV[2]
local expected_status = ARGV[3]
local expected_retry = ARGV[4]
local new_status = ARGV[5]
local zset_action = ARGV[6]
local score = ARGV[7]
local channel = ARGV[8]
local payload = ARGV[9]
local expected_worker = ARGV[10]
local terminal_ttl_ms = tonumber(ARGV[11]) or 0
local max_heartbeat_score = ARGV[12]
local require_empty_ref = ARGV[13]
local expected_ref = ARGV[14] or ''

local status = redis.call('HGET', hkey, 'status')
if not status then
    return {0}
end
if expected_status ~= '' and status ~= expected_status then
    return {0}
end
if expected_retry ~= '' then
    local retry_count = redis.call('HGET', hkey, 'retry_count')
    if retry_count ~= expected_retry then
        return {0}
    end
end
if expected_worker ~= '' then
    local worker_id = redis.call('HGET', hkey, 'worker_id')
    if worker_id ~= expected_worker then
        return {0}
    end
end
if max_heartbeat_score ~= '' then
    local hb_at = redis.call('HGET', hkey, 'heartbeat_at')
    if hb_at and hb_at ~= '' then
        local hb_score = tonumber(redis.call('HGET', hkey, 'heartbeat_score')) or 0
        if hb_score >= tonumber(max_heartbeat_score) then
            return {0}
        end
    end
end
if require_empty_ref == '1' then
    local cur_ref = redis.call('HGET', hkey, 'execution_ref')
    if cur_ref and cur_ref ~= '' then
        return {0}
    end
end
if expected_ref ~= '' then
    local cur_ref = redis.call('HGET', hkey, 'execution_ref') or ''
    if cur_ref ~= expected_ref then
        return {0}
    end
end
local previous_repair_key = redis.call('HGET', hkey, 'repair_index_key')
if new_status ~= '' then
    redis.call('SREM', prefix .. ':status:' .. status, task_id)
    redis.call('SADD', prefix .. ':status:' .. new_status, task_id)
    redis.call('HSET', hkey, 'status', new_status)
end
if #ARGV >= 15 then
    redis.call('HSET', hkey, unpack(ARGV, 15))
end
if zset_action == 'ready' then
    redis.call('ZADD', ready, score, task_id)
    redis.call('ZREM', scheduled, task_id)
elseif zset_action == 'scheduled' then
    redis.call('ZADD', scheduled, score, task_id)
    redis.call('ZREM', ready, task_id)
elseif zset_action == 'remove' then
    redis.call('ZREM', ready, task_id)
    redis.call('ZREM', scheduled, task_id)
end
if channel ~= '' then
    redis.call('PUBLISH', channel, payload)
end
local final_status = new_status ~= '' and new_status or status
if final_status == 'running' then
    local heartbeat_score = redis.call('HGET', hkey, 'heartbeat_score')
        or redis.call('HGET', hkey, 'started_score') or '0'
    redis.call('ZADD', prefix .. ':maintenance:running', heartbeat_score, task_id)
else
    redis.call('ZREM', prefix .. ':maintenance:running', task_id)
end
local was_terminal = (status == 'completed' or status == 'failed' or status == 'cancelled' or status == 'expired')
local is_terminal = (final_status == 'completed' or final_status == 'failed' or final_status == 'cancelled'
    or final_status == 'expired')
if is_terminal then
    if not was_terminal then
        local completed_score = redis.call('HGET', hkey, 'completed_score') or '0'
        record_terminal_meta(prefix, hkey, task_id, final_status, completed_score, terminal_ttl_ms)
    end
elseif was_terminal then
    clear_terminal_meta(prefix, hkey, task_id)
end
local execution_ref = redis.call('HGET', hkey, 'execution_ref')
if final_status == 'pending' or final_status == 'scheduled' then
    local expires_score = tonumber(redis.call('HGET', hkey, 'expires_score')) or 0
    if expires_score > 0 and (not execution_ref or execution_ref == '') then
        redis.call('ZADD', prefix .. ':maintenance:expiry', expires_score, task_id)
    else
        redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
    end
else
    redis.call('ZREM', prefix .. ':maintenance:expiry', task_id)
end
if execution_ref and execution_ref ~= ''
        and (final_status == 'pending' or final_status == 'scheduled' or final_status == 'running') then
    local external_score
    if final_status == 'running' then
        external_score = redis.call('HGET', hkey, 'started_score') or redis.call('HGET', hkey, 'created_score') or '0'
    else
        external_score = redis.call('HGET', hkey, 'created_score') or '0'
    end
    redis.call('ZADD', prefix .. ':maintenance:external', external_score, task_id)
else
    redis.call('ZREM', prefix .. ':maintenance:external', task_id)
end
sync_dispatch_repair(hkey, task_id, prefix .. ':maintenance:dispatch-repair:keys', previous_repair_key)
return {1}
"""
)

_DELETE_TERMINAL_SCRIPT = (
    _TERMINAL_HELPERS_LUA
    + """
return {delete_terminal_entry(ARGV[1], ARGV[2])}
"""
)

_PRUNE_EXPIRED_TERMINAL_SCRIPT = (
    _TERMINAL_HELPERS_LUA
    + """
local prefix = ARGV[1]
local cutoff = tonumber(ARGV[2]) or 0
local limit = tonumber(ARGV[3]) or 64
local candidates = redis.call(
    'ZRANGEBYSCORE', prefix .. ':maintenance:terminal', '-inf', '+inf', 'WITHSCORES', 'LIMIT', 0, limit
)
local pruned = 0
for idx = 1, #candidates, 2 do
    local expired_id = candidates[idx]
    local score = tonumber(candidates[idx + 1]) or 0
    local hkey = prefix .. ':task:' .. expired_id
    if score <= cutoff or redis.call('EXISTS', hkey) == 0 then
        pruned = pruned + delete_terminal_entry(prefix, expired_id)
    else
        break
    end
end
return {pruned}
"""
)

_QUEUE_STATISTICS_SCRIPT = """
local counts = {}
for index = 2, #KEYS do
    counts[index - 1] = redis.call('SINTERCARD', 2, KEYS[1], KEYS[index])
end
return counts
"""

_RESERVE_IDENTITY_SCRIPT = """
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if existing then
    return existing
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return false
"""

_RESET_IDENTITY_SCRIPT = """
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if not existing then
    return {0}
end
if ARGV[2] ~= '' then
    local ok, owner = pcall(cjson.decode, existing)
    if not ok or tostring(owner.task_id) ~= ARGV[2] then
        return {0}
    end
end
return {redis.call('HDEL', KEYS[1], ARGV[1])}
"""

_RESERVE_EXTERNAL_DISPATCH_SCRIPT = (
    _REPAIR_INDEX_LUA
    + """
local hkey = KEYS[1]
local status = redis.call('HGET', hkey, 'status')
if status ~= 'pending' and status ~= 'scheduled' then
    return {0}
end
local now = tonumber(ARGV[2])
local scheduled = redis.call('ZSCORE', KEYS[6], ARGV[1])
local expires = tonumber(redis.call('HGET', hkey, 'expires_score')) or 0
local execution_ref = redis.call('HGET', hkey, 'execution_ref')
if ARGV[6] ~= '' and redis.call('HGET', hkey, 'retry_count') ~= ARGV[6] then
    return {0}
end
if (scheduled and tonumber(scheduled) > now) or (expires > 0 and expires <= now)
        or (execution_ref and execution_ref ~= '') then
    return {0}
end
local previous_repair_key = redis.call('HGET', hkey, 'repair_index_key')
redis.call(
    'HSET',
    hkey,
    'repair_index_key', KEYS[4],
    'execution_backend', ARGV[3],
    'execution_profile', ARGV[4],
    'execution_ref', ARGV[5]
)
redis.call('ZREM', KEYS[2], ARGV[1])
local created = tonumber(redis.call('HGET', hkey, 'created_score')) or 0
redis.call('ZADD', KEYS[3], created, ARGV[1])
sync_dispatch_repair(hkey, ARGV[1], KEYS[5], previous_repair_key)
return {1}
"""
)

_RELEASE_EXTERNAL_DISPATCH_SCRIPT = (
    _REPAIR_INDEX_LUA
    + """
local hkey = KEYS[1]
if redis.call('HGET', hkey, 'execution_ref') ~= ARGV[2] then
    return {0}
end
local previous_repair_key = redis.call('HGET', hkey, 'repair_index_key')
redis.call(
    'HSET',
    hkey,
    'repair_index_key', KEYS[4],
    'execution_backend', ARGV[3],
    'execution_profile', ARGV[4],
    'execution_ref', ''
)
redis.call('ZREM', KEYS[3], ARGV[1])
local status = redis.call('HGET', hkey, 'status')
local expires = tonumber(redis.call('HGET', hkey, 'expires_score')) or 0
if (status == 'pending' or status == 'scheduled') and expires > 0 then
    redis.call('ZADD', KEYS[2], expires, ARGV[1])
end
sync_dispatch_repair(hkey, ARGV[1], KEYS[5], previous_repair_key)
return {1}
"""
)

_FINALIZE_EXTERNAL_DISPATCH_SCRIPT = (
    _REPAIR_INDEX_LUA
    + """
local hkey = KEYS[1]
if redis.call('HGET', hkey, 'execution_ref') ~= ARGV[1] then
    return {0}
end
local status = redis.call('HGET', hkey, 'status')
if status ~= 'pending' and status ~= 'scheduled' then
    return {0}
end
local previous_repair_key = redis.call('HGET', hkey, 'repair_index_key')
redis.call(
    'HSET',
    hkey,
    'repair_index_key', KEYS[2],
    'execution_backend', ARGV[2],
    'execution_profile', ARGV[3],
    'execution_ref', ARGV[4]
)
sync_dispatch_repair(hkey, ARGV[5], KEYS[3], previous_repair_key)
return {1}
"""
)

_ACQUIRE_MAINTENANCE_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if not current or current == ARGV[1] then
    redis.call('SET', KEYS[1], ARGV[1], 'PX', tonumber(ARGV[2]))
    return {1}
end
return {0}
"""

_RELEASE_MAINTENANCE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return {redis.call('DEL', KEYS[1])}
end
return {0}
"""

_CHECK_MAINTENANCE_INDEX_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if current then
    return {current}
end
if redis.call('SCARD', KEYS[2]) == 0 then
    redis.call('SET', KEYS[1], ARGV[1])
    return {ARGV[1]}
end
return {''}
"""

_PRUNE_STALE_EXPIRY_SCRIPT = """
local hkey = KEYS[1]
if redis.call('EXISTS', hkey) == 0 then
    return {redis.call('ZREM', KEYS[2], ARGV[1])}
end
local fields = redis.call('HMGET', hkey, 'status', 'expires_score', 'execution_ref')
local status = fields[1]
local expires_score = tonumber(fields[2]) or 0
local execution_ref = fields[3]
if (status ~= 'pending' and status ~= 'scheduled')
        or expires_score <= 0
        or (execution_ref and execution_ref ~= '') then
    return {redis.call('ZREM', KEYS[2], ARGV[1])}
end
return {0}
"""

_REBUILD_TASK_SCRIPT = """
if redis.call('EXISTS', KEYS[1]) == 0 then
    return {0}
end
local prefix = ARGV[1]
local task_id = ARGV[2]
local terminal_meta = ARGV[3]
local now_ms = tonumber(ARGV[4]) or 0
redis.call('HSET', KEYS[1], unpack(ARGV, 5))
local fields = redis.call(
    'HMGET',
    KEYS[1],
    'status',
    'repair_index_key',
    'dispatch_checked_score',
    'created_score',
    'started_at',
    'started_score',
    'completed_at',
    'completed_score',
    'heartbeat_score',
    'expires_score',
    'execution_ref'
)
local status = fields[1] or ''
local repair_key = fields[2] or ''
local dispatch_score = fields[3]
local created_score = tonumber(fields[4]) or 0
local started_at = fields[5] or ''
local started_score = tonumber(fields[6]) or 0
local completed_at = fields[7] or ''
local completed_score = tonumber(fields[8]) or 0
local heartbeat_score = tonumber(fields[9]) or 0
local expires_score = tonumber(fields[10]) or 0
local execution_ref = fields[11] or ''
if (status == 'pending' or status == 'scheduled') and (expires_score <= 0 or expires_score > now_ms) then
    if repair_key ~= '' then
        local rscore = (dispatch_score and dispatch_score ~= '') and tonumber(dispatch_score) or created_score
        redis.call('ZADD', repair_key, rscore, task_id)
        redis.call('SADD', prefix .. ':maintenance:dispatch-repair:keys', repair_key)
    end
end
if status == 'running' then
    redis.call('ZADD', prefix .. ':maintenance:running', heartbeat_score, task_id)
end
if (status == 'pending' or status == 'scheduled') and expires_score > 0 and execution_ref == '' then
    redis.call('ZADD', prefix .. ':maintenance:expiry', expires_score, task_id)
end
if execution_ref ~= '' and (status == 'pending' or status == 'scheduled' or status == 'running') then
    local ext_score = (status == 'running' and started_at ~= '') and started_score or created_score
    redis.call('ZADD', prefix .. ':maintenance:external', ext_score, task_id)
end
if (status == 'completed' or status == 'failed' or status == 'cancelled' or status == 'expired')
        and completed_at ~= '' then
    redis.call('ZADD', prefix .. ':maintenance:terminal', completed_score, task_id)
    if terminal_meta ~= '' then
        redis.call('HSET', prefix .. ':terminal_meta', task_id, terminal_meta)
    end
end
return {1}
"""


class RedisQueueBackend(BaseQueueBackend):
    """Queue backend that stores records in a Redis-protocol key-value server.

    Ready work lives in one global ``{prefix}:ready`` sorted set scored
    priority-major / created_at-minor, so the claim pops the globally-correct
    next task with one ordered ``ZRANGE`` instead of a Python-side sort over an
    ``HGETALL`` of every due candidate. A separate ``{prefix}:scheduled`` sorted
    set scored by ``scheduled_at`` preserves exact delayed-promotion due-gating:
    the claim script promotes now-due scheduled ids into ``ready`` before
    scanning, so future-scheduled tasks are never claimable early. Keeping one
    global ``ready`` set rather than per-queue sets makes the claim a single
    ``EVALSHA`` with no queue enumeration; the queue and execution_backend
    filters skip non-matching top entries inside the script.

    Ready scores are IEEE-754 doubles, exact for integers up to 2^53. With
    stride ``1e13`` and ``created_ms`` near ``1.7e12`` the priority band
    ``(-priority) * 1e13`` stays exact for ``abs(priority) <= 450``, far beyond
    realistic priorities; ties break on ``created_ms`` ascending at millisecond
    resolution.

    All Lua scripts build their keys from a ``key_prefix`` ARG via string
    concatenation, which is single-node/replica only. Redis Cluster is out of
    scope: multi-key scripts on a cluster require same-slot hash-tagged keys and
    no hash-tag support is added.
    """

    _backend_name: "ClassVar[str]" = "redis"

    __slots__ = (
        "_client",
        "_completion_lock",
        "_completion_pubsub",
        "_completion_reader_task",
        "_completion_waiters",
        "_control_channel",
        "_control_pending_read",
        "_control_pubsub",
        "_event_log",
        "_key_prefix",
        "_notifications",
        "_owns_client",
        "_pending_read",
        "_pubsub",
        "_terminal_ttl_ms",
        "_url",
        "_wakeup_channel",
    )

    def __init__(
        self, config: "QueueConfig | None" = None, *, backend_config: "_RedisBackendConfig | None" = None
    ) -> "None":
        super().__init__(config=config)
        backend_config = backend_config or _RedisBackendConfig()
        self._client: "ClientLike | None" = cast("ClientLike | None", backend_config.client)
        self._owns_client = self._client is None
        self._url = backend_config.url
        key_prefix = (
            backend_config.key_prefix
            if backend_config.key_prefix is not None
            else config.names.root
            if config is not None
            else "litestar_queues"
        )
        self._key_prefix = key_prefix.rstrip(":")
        self._notifications = backend_config.worker_wakeups
        self._wakeup_channel = (
            backend_config.wakeup_channel
            if backend_config.wakeup_channel is not None
            else config.names.channel("worker_wakeups")
            if config is not None
            else "litestar_queues:worker_wakeups"
        )
        self._control_channel = (
            config.names.channel("worker_control") if config is not None else "litestar_queues:worker_control"
        )
        self._terminal_ttl_ms = (
            max(1, int(backend_config.terminal_ttl * 1000)) if backend_config.terminal_ttl is not None else 0
        )
        self._pubsub: "PubSubLike | None" = None
        self._pending_read = PendingNativeRead()
        self._control_pubsub: "PubSubLike | None" = None
        self._control_pending_read = PendingNativeRead()
        self._completion_lock = asyncio.Lock()
        self._completion_pubsub: "PubSubLike | None" = None
        self._completion_reader_task: "asyncio.Task[None] | None" = None
        self._completion_waiters: "dict[str, set[asyncio.Future[bool]]]" = {}
        self._event_log: "RedisQueueEventLog | None" = None

    @property
    def capabilities(self) -> "QueueBackendCapabilities":
        """Backend behavior capabilities."""
        return QueueBackendCapabilities(
            supports_worker_wakeups=self._notifications,
            wakeup_backend=f"{self._backend_name}-pubsub" if self._notifications else None,
            wakeups_durable=False,
            supports_completion_events=self._notifications,
            supports_maintenance=True,
        )

    async def open(self) -> "bool":
        """Open Redis-protocol client resources.

        Returns:
            True when the client is ready.
        """
        created = self._client is None
        if created:
            client = self._create_client(self._url)
            self._client = client
            self._owns_client = True
        else:
            client = cast("ClientLike", self._client)
        try:
            await self._require_maintenance_indexes()
        except BaseException:
            if created:
                self._client = None
                with suppress(Exception):
                    await _await_if_needed(client.aclose())
            raise
        return True

    async def close(self) -> "None":
        """Drain history and attempt every owned resource cleanup."""
        error: BaseException | None = None

        async def close_resource(close: "Callable[[], Any]") -> "None":
            nonlocal error
            try:
                await _await_if_needed(close())
            except BaseException as exc:
                if error is None:
                    error = exc
                else:
                    secondary = exc
                    if isinstance(error, Exception) and not isinstance(exc, Exception):
                        secondary, error = error, exc
                    with suppress(Exception):
                        self._logger.warning(
                            "Redis resource cleanup failed.",
                            exc_info=(type(secondary), secondary, secondary.__traceback__),
                        )

        event_log, self._event_log = self._event_log, None
        if event_log is not None:
            await close_resource(event_log.aclose)
        await close_resource(self._pending_read.aclose)
        await close_resource(self._control_pending_read.aclose)
        await close_resource(self._close_completion_subscriber)
        pubsub, self._pubsub = self._pubsub, None
        if pubsub is not None:
            await close_resource(lambda: _close_pubsub(pubsub, self._wakeup_channel))
        control_pubsub, self._control_pubsub = self._control_pubsub, None
        if control_pubsub is not None:
            await close_resource(lambda: _close_pubsub(control_pubsub, self._control_channel))
        if self._owns_client and self._client is not None:
            client, self._client = self._client, None
            await close_resource(client.aclose)
        if error is not None:
            raise error

    def get_event_log(self, config: "EventHistoryConfig") -> "RedisQueueEventLog":
        """Return the Redis-backed queue event history log."""
        if self._event_log is None:
            self._event_log = RedisQueueEventLog(backend=self, config=config)
        return self._event_log

    async def enqueue(
        self,
        task_name: "str",
        *,
        args: "tuple[Any, ...]" = (),
        kwargs: "dict[str, Any] | None" = None,
        queue: "str" = "default",
        priority: "int" = 0,
        max_retries: "int" = 0,
        scheduled_at: "datetime | None" = None,
        expires_at: "datetime | None" = None,
        key: "str | None" = None,
        execution_backend: "str" = "local",
        execution_profile: "str | None" = None,
        metadata: "dict[str, Any] | None" = None,
        id: "UUID | None" = None,  # noqa: A002
    ) -> "QueuedTaskRecord":
        """Persist a queued task.

        Returns:
            The created or deduplicated queued task record.
        """
        record = self._create_record(
            task_name,
            args=args,
            kwargs=kwargs,
            queue=queue,
            priority=priority,
            max_retries=max_retries,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            key=key,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            metadata=metadata,
        )
        if id is not None:
            record.id = id
        if key is not None:
            return await self._enqueue_keyed(record, key, publish=True)
        await self._save_new_record(record, publish=True)
        if self._notifications and record.status == "pending" and record.is_due:
            self._record_wakeup_emitted()
        return record

    async def enqueue_many(self, requests: "Sequence[TaskRequest]") -> "list[QueuedTaskRecord]":
        """Persist a batch of Redis-backed tasks and coalesce worker wakeups.

        Returns:
            Queue task records in the same order as ``requests``.
        """
        if not requests:
            return []

        records: "list[QueuedTaskRecord]" = []
        calls: "list[tuple[str, Sequence[str], Sequence[str]]]" = []
        for request in requests:
            record = self._create_record(
                request.task_name,
                args=request.args,
                kwargs=request.kwargs,
                queue=request.queue,
                priority=request.priority,
                max_retries=request.max_retries,
                scheduled_at=request.scheduled_at,
                expires_at=request.expires_at,
                key=request.key,
                execution_backend=request.execution_backend,
                execution_profile=request.execution_profile,
                metadata=request.metadata,
            )
            records.append(record)
            keys = [self._ready_key, self._scheduled_key, self._queue_index_key(record.queue)]
            args = self._enqueue_args(record, publish=False)
            if request.key is not None:
                calls.append((_ENQUEUE_KEYED_SCRIPT, keys, [*args[:8], request.key, *args[8:]]))
            else:
                calls.append((_ENQUEUE_SCRIPT, keys, args))

        client = await self._get_client()
        outcomes = await _eval_script_pipeline(client, calls)
        results: "list[QueuedTaskRecord]" = []
        for request, record, outcome in zip(requests, records, outcomes, strict=True):
            if request.key is None or (outcome and int(outcome[0]) == 1):
                results.append(record)
                continue
            existing = self._decode_keyed_outcome(outcome)
            if existing is None:
                existing = await self._enqueue_keyed(record, request.key, publish=False)
            results.append(existing)
        await self.notify_new_tasks(results)
        self._record_enqueue_batch(len(requests))
        return results

    async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        """Return a queued task by ID."""
        client = await self._get_client()
        mapping = _decode_mapping(await client.hgetall(self._task_key(task_id)))
        if not mapping:
            return None
        return self._record_from_mapping(mapping)

    async def get_tasks(self, task_ids: "Sequence[UUID]") -> "list[QueuedTaskRecord]":
        """Return existing records for the supplied identifiers in input order."""
        if not task_ids:
            return []
        return await self._records_from_ids(task_ids)

    async def get_task_by_key(self, key: "str") -> "QueuedTaskRecord | None":
        """Return a queued task by deduplication key."""
        task_id = await self._client_hget(self._keys_key, key)
        if task_id is None:
            return None
        return await self.get_task(UUID(str(_decode(task_id))))

    async def list_tasks(
        self,
        *,
        status: "TaskStatus | Sequence[TaskStatus] | None" = None,
        queue: "str | None" = None,
        task_name: "str | None" = None,
        key: "str | None" = None,
        limit: "int" = 50,
        offset: "int" = 0,
    ) -> "TaskListPage":
        """Return a paginated slice of live task records matching optional filters.

        Candidate IDs are resolved from existing Redis secondary index sets and
        checked via batched ``HMGET`` before sorting descending by
        ``(created_score, id)`` and hydrating only the requested page slice,
        ensuring ``terminal_ttl``-expired hashes never inflate ``total`` or
        produce short pages.

        Returns:
            Paginated task list page ordered newest first.
        """
        statuses, resolved_limit, resolved_offset = normalize_task_list_query(status=status, limit=limit, offset=offset)
        if statuses == ():
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=0)
        client = await self._get_client()
        candidate_ids = await self._list_candidate_ids(client, statuses=statuses, queue=queue)
        if not candidate_ids:
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=0)
        matched = await self._load_listing_candidates(client, candidate_ids, task_name=task_name, key=key)
        total = len(matched)
        if total == 0 or resolved_offset >= total:
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=total)
        matched.sort(reverse=True)
        page_ids = [task_id for _, task_id in matched[resolved_offset : resolved_offset + resolved_limit]]
        items = await self._records_from_ids(page_ids)
        return TaskListPage(items=items, limit=resolved_limit, offset=resolved_offset, total=total)

    async def list_pending(
        self, *, limit: "int" = 1, queue: "str | None" = None, execution_backend: "str | None" = None
    ) -> "list[QueuedTaskRecord]":
        """Return due pending or scheduled tasks ordered for execution."""
        if limit <= 0:
            return []
        client = await self._get_client()
        now_ms = _utc_now().timestamp() * 1000.0
        batch_size = max(limit * 4, 64)
        due_records: "list[QueuedTaskRecord]" = []

        def is_eligible(record: "QueuedTaskRecord") -> "bool":
            return (
                record.status in _DUE_STATUSES
                and record.is_due
                and not record.is_expired
                and not is_external_dispatch_reservation(record.execution_ref)
                and (queue is None or record.queue == queue)
                and (execution_backend is None or record.execution_backend == execution_backend)
            )

        offset = 0
        while True:
            scheduled_ids = await client.zrangebyscore(
                self._scheduled_key, "-inf", now_ms, start=offset, num=batch_size
            )
            if not scheduled_ids:
                break
            due_records.extend(record for record in await self._records_from_ids(scheduled_ids) if is_eligible(record))
            if len(scheduled_ids) < batch_size:
                break
            offset += len(scheduled_ids)

        seen_ids = {record.id for record in due_records}
        ready_matched = 0
        offset = 0
        while ready_matched < limit:
            ready_ids = await client.zrange(self._ready_key, offset, offset + batch_size - 1)
            if not ready_ids:
                break
            for record in await self._records_from_ids(ready_ids):
                if record.id in seen_ids or not is_eligible(record):
                    continue
                seen_ids.add(record.id)
                due_records.append(record)
                ready_matched += 1
            if len(ready_ids) < batch_size:
                break
            offset += len(ready_ids)

        due_records.sort(key=lambda record: (-record.priority, record.queued_at, record.created_at, record.id.int))
        return due_records[:limit]

    async def claim_next(
        self, *, queues: "tuple[str, ...]" = (), execution_backend: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Claim the next due task across the requested queues in one script call.

        Returns:
            The claimed task record, if one was available.
        """
        claimed = await self.claim_many(limit=1, queues=queues, execution_backend=execution_backend)
        return claimed[0] if claimed else None

    async def claim_task(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Atomically claim a due pending or scheduled task for execution."""
        claimed, _ = await self.claim_task_with_expired(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )
        return claimed

    async def claim_task_with_expired(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        """Atomically claim a pending task via a single fenced script.

        Returns:
            The claimed record and the expired record, at most one of which is set.
        """
        client = await self._get_client()
        now = _utc_now()
        outcome = await _eval_script(
            client,
            _CLAIM_TASK_SCRIPT,
            [self._task_key(task_id), self._ready_key, self._scheduled_key],
            [
                self._key_prefix,
                str(task_id),
                repr(_scheduled_score(now)),
                _serialize_datetime(now),
                EXTERNAL_DISPATCH_RESERVATION_PREFIX,
                "" if expected_retry_count is None else str(expected_retry_count),
                expected_execution_ref or "",
                str(self._terminal_ttl_ms),
                self._completion_channel if self._notifications else "",
            ],
        )
        if not outcome:
            return None, None
        result = int(outcome[0])
        if result == _CLAIMED_OUTCOME:
            return self._record_from_mapping(_decode_flat_mapping(outcome[1])), None
        if result == _EXPIRED_OUTCOME:
            return None, self._record_from_mapping(_decode_flat_mapping(outcome[1]))
        return None, None

    async def claim_many(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "list[QueuedTaskRecord]":
        """Claim up to ``limit`` due tasks in a single fenced ``EVALSHA``.

        Returns:
            Claimed task records in claim order.
        """
        claimed, _ = await self.claim_many_with_expired(
            limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
        )
        return claimed

    async def claim_many_with_expired(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "tuple[list[QueuedTaskRecord], list[QueuedTaskRecord]]":
        """Claim records and report expirations owned by the same Lua script."""
        if limit <= 0:
            return [], []
        client = await self._get_client()
        now = _utc_now()
        window = max(limit * 2, limit + 10)
        caps = sorted((queue_limits or {}).items())
        args = [
            self._key_prefix,
            repr(now.timestamp() * 1000.0),
            _serialize_datetime(now),
            str(limit),
            execution_backend or "",
            str(window),
            EXTERNAL_DISPATCH_RESERVATION_PREFIX,
            str(self._terminal_ttl_ms),
            self._completion_channel if self._notifications else "",
            str(len(caps)),
            *(value for queue, cap in caps for value in (queue, str(cap))),
            *queues,
        ]
        outcome = await _eval_script(client, _CLAIM_SCRIPT, [self._ready_key, self._scheduled_key], args)
        claimed_ids: "list[str]" = []
        expired_ids: "list[str]" = []
        for value in outcome or ():
            kind, _, task_id = _decode(value).partition(":")
            if kind == "claimed":
                claimed_ids.append(task_id)
            elif kind == "expired":
                expired_ids.append(task_id)
        claimed = await self._records_from_ids(claimed_ids) if claimed_ids else []
        expired = await self._records_from_ids(expired_ids) if expired_ids else []
        return claimed, expired

    async def complete_task(
        self,
        task_id: "UUID",
        *,
        result: "Any" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Mark a task as completed via a single fenced script.

        Returns:
            The completed record, if it exists.
        """
        client = await self._get_client()
        now = _utc_now()
        outcome = await _eval_script(
            client,
            _COMPLETE_SCRIPT,
            [self._task_key(task_id)],
            [
                self._key_prefix,
                str(task_id),
                "" if expected_retry_count is None else str(expected_retry_count),
                _serialize_datetime(now),
                _encode_json(result),
                self._completion_channel if self._notifications else "",
                repr(_scheduled_score(now)),
                str(self._terminal_ttl_ms),
                "" if expected_execution_ref is None else expected_execution_ref,
            ],
        )
        if not outcome or int(outcome[0]) != 1:
            return None
        return self._record_from_mapping(_decode_flat_mapping(outcome[1]))

    async def fail_task(
        self,
        task_id: "UUID",
        error: "str",
        *,
        retry: "bool" = True,
        expected_retry_count: "int | None" = None,
        retry_at: "datetime | None" = None,
        queued_at: "datetime | None" = None,
        expected_execution_ref: "str | None" = None,
        expected_status: 'Literal["running", "unclaimed"]' = "running",
        clear_execution_ref: "bool" = False,
    ) -> "QueuedTaskRecord | None":
        """Mark a task as failed or retry it via a single fenced script.

        Returns:
            The updated record, if it exists.
        """
        client = await self._get_client()
        now = _utc_now()
        queue_time = queued_at or now
        outcome = await _eval_script(
            client,
            _FAIL_SCRIPT,
            [self._task_key(task_id), self._ready_key, self._scheduled_key],
            [
                self._key_prefix,
                str(task_id),
                "" if expected_retry_count is None else str(expected_retry_count),
                error,
                "1" if retry else "0",
                _serialize_datetime(now),
                self._completion_channel if self._notifications else "",
                repr(_scheduled_score(now)),
                _serialize_datetime(retry_at),
                repr(_scheduled_score(retry_at)),
                _serialize_datetime(queue_time),
                repr(_scheduled_score(queue_time)),
                str(self._terminal_ttl_ms),
                "" if expected_execution_ref is None else expected_execution_ref,
                expected_status,
                "1" if clear_execution_ref else "0",
            ],
        )
        if not outcome or int(outcome[0]) != 1:
            return None
        record = self._record_from_mapping(_decode_flat_mapping(outcome[2]))
        if _decode(outcome[1]) in _DUE_STATUSES:
            await self.notify_new_task(record)
        return record

    async def assign_worker(
        self, task_id: "UUID", *, worker_id: "str", expected_retry_count: "int"
    ) -> "QueuedTaskRecord | None":
        """Persist running-record ownership through the fenced transition script.

        Returns:
            The owned record, or ``None`` when the fence was lost.
        """
        committed = await self._commit_transition(
            task_id,
            expected_status="running",
            expected_retry_count=expected_retry_count,
            patch={"worker_id": worker_id},
        )
        return await self.get_task(task_id) if committed else None

    async def interrupt_task(
        self, task_id: "UUID", *, expected_retry_count: "int", worker_id: "str", queued_at: "datetime"
    ) -> "QueuedTaskRecord | None":
        """Return an owned running attempt to pending through the fenced transition script.

        Returns:
            The requeued record, or ``None`` when the fence was lost.
        """
        record = await self.get_task(task_id)
        if (
            record is None
            or record.status != "running"
            or record.retry_count != expected_retry_count
            or record.worker_id != worker_id
        ):
            return None
        record.status = "pending"
        record.queued_at = queued_at
        record.scheduled_at = None
        record.started_at = None
        record.heartbeat_at = None
        record.completed_at = None
        record.execution_ref = None
        record.worker_id = None
        record.metadata["interruptions"] = interruption_count(record) + 1
        record.retry_count += 1
        zset_action, score = self._index_action(record)
        publish_channel = self._wakeup_channel if (self._notifications and zset_action == "ready") else ""
        committed = await self._commit_transition(
            task_id,
            expected_status="running",
            expected_retry_count=expected_retry_count,
            expected_worker_id=worker_id,
            new_status="pending",
            patch={
                "queued_at": _serialize_datetime(queued_at),
                "scheduled_at": "",
                "started_at": "",
                "started_score": "0",
                "heartbeat_at": "",
                "heartbeat_score": "0",
                "completed_at": "",
                "completed_score": "0",
                "execution_ref": "",
                "worker_id": "",
                "retry_count": str(record.retry_count),
                "metadata": _encode_json(record.metadata),
                "ready_score": repr(_ready_score(record)),
            },
            zset_action=zset_action,
            score=score,
            publish_channel=publish_channel,
            publish_payload=_TASK_AVAILABLE_PAYLOAD,
        )
        if committed and publish_channel:
            self._record_wakeup_emitted()
        return await self.get_task(task_id) if committed else None

    async def cancel_task(
        self,
        task_id: "UUID",
        *,
        include_running: "bool" = False,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "bool":
        """Cancel a task via a single fenced script, retrying across allowed state changes.

        Returns:
            True when the task was cancelled.
        """
        cancellable_statuses = (*_DUE_STATUSES, "running") if include_running else _DUE_STATUSES
        for _ in range(_CANCEL_MAX_ATTEMPTS):
            record = await self.get_task(task_id)
            if record is None or record.status not in cancellable_statuses:
                return False
            if expected_execution_ref is not None and record.execution_ref != expected_execution_ref:
                return False
            if await self._commit_cancel(
                record, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
            ):
                return True
            if expected_retry_count is not None and record.retry_count != expected_retry_count:
                return False
        return False

    async def cancel_tasks(
        self,
        *,
        task_name: "str | None" = None,
        queue: "str | None" = None,
        kwargs: "Mapping[str, Any] | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
        include_running: "bool" = False,
    ) -> "int":
        """Cancel tasks matching a domain predicate.

        Returns:
            Number of records cancelled.
        """
        statuses = tuple(sorted((*_DUE_STATUSES, "running") if include_running else _DUE_STATUSES))
        client = await self._get_client()
        candidate_ids = await self._list_candidate_ids(
            client, statuses=cast("tuple[TaskStatus, ...]", statuses), queue=queue
        )
        cancelled = 0
        for record in await self._records_from_ids(candidate_ids):
            if record.status not in statuses:
                continue
            if not record_matches_filters(record, task_name=task_name, queue=queue, kwargs=kwargs, metadata=metadata):
                continue
            if await self._commit_cancel(record, expected_retry_count=None):
                cancelled += 1
        return cancelled

    async def _commit_cancel(
        self,
        record: "QueuedTaskRecord",
        expected_retry_count: "int | None" = None,
        *,
        expected_execution_ref: "str | None" = None,
    ) -> "bool":
        now = _utc_now()
        return await self._commit_transition(
            record.id,
            expected_status=record.status,
            new_status="cancelled",
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
            patch={
                "completed_at": _serialize_datetime(now),
                "completed_score": repr(_scheduled_score(now)),
                "heartbeat_at": "",
                "heartbeat_score": "0",
            },
            zset_action="remove",
            publish_channel=self._completion_channel if self._notifications else "",
            publish_payload=str(record.id),
        )

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        """Update heartbeat timestamps for running tasks.

        Returns:
            The task IDs confirmed touched or missed by the backend.
        """
        result = HeartbeatTouchResult()
        if not touches:
            return result
        client = await self._get_client()
        now = _utc_now()
        heartbeat_at = _serialize_datetime(now)
        heartbeat_score = repr(_scheduled_score(now))
        calls = [
            (
                _TOUCH_HEARTBEAT_SCRIPT,
                [self._task_key(touch.task_id)],
                [
                    "" if touch.expected_retry_count is None else str(touch.expected_retry_count),
                    heartbeat_at,
                    _encode_json(touch.metadata_patch) if touch.metadata_patch else "",
                    heartbeat_score,
                    self._key_prefix,
                    str(touch.task_id),
                ],
            )
            for touch in touches
        ]
        outcomes = await _eval_script_pipeline(client, calls)
        for touch, outcome in zip(touches, outcomes, strict=True):
            if int(outcome) == 1:
                result.touched_task_ids.add(touch.task_id)
            else:
                result.missed_task_ids.add(touch.task_id)
        return result

    async def null_heartbeats(self, task_ids: "list[UUID]", *, expected_retry_count: "int | None" = None) -> "None":
        """Clear heartbeat timestamps for task IDs in one pipelined batch."""
        if not task_ids:
            return
        client = await self._get_client()
        calls = [
            (
                _TRANSITION_SCRIPT,
                [self._task_key(task_id), self._ready_key, self._scheduled_key],
                self._transition_args(
                    task_id,
                    expected_status="",
                    expected_retry_count=expected_retry_count,
                    patch={"heartbeat_at": "", "heartbeat_score": "0"},
                ),
            )
            for task_id in task_ids
        ]
        await _eval_script_pipeline(client, calls)

    async def requeue_stale_running(
        self, *, stale_after: "timedelta", limit: "int | None" = None
    ) -> "StaleTaskRecoveryResult":
        """Requeue running tasks with stale heartbeats.

        Candidates are ordered oldest-heartbeat-first (then by id) and capped at
        ``limit`` before any mutation so one maintenance batch is bounded.

        Returns:
            Summary of recovered records.
        """
        cutoff = _utc_now() - stale_after
        result = StaleTaskRecoveryResult()
        if limit is not None and limit <= 0:
            return result
        client = await self._get_client()
        if limit is None:
            records = await self._list_records_by_statuses(("running",))
        else:
            await self._require_maintenance_indexes()
            task_ids = await client.zrangebyscore(
                self._maintenance_running_key, "-inf", f"({_scheduled_score(cutoff)}", start=0, num=limit
            )
            records = await self._records_from_ids(task_ids)
            live_ids = {str(record.id) for record in records}
            orphan_ids = [str(_decode(task_id)) for task_id in task_ids if str(_decode(task_id)) not in live_ids]
            if orphan_ids:
                await client.zrem(self._maintenance_running_key, *orphan_ids)
        candidates = [
            record
            for record in records
            if record.status == "running" and (record.heartbeat_at is None or record.heartbeat_at < cutoff)
        ]
        candidates.sort(key=_stale_sort_key)
        if limit is not None:
            candidates = candidates[:limit]
        for record in candidates:
            requeue_on_stale = record.metadata.get("requeue_on_stale", True) is not False
            if requeue_on_stale and attempts_consumed(record) < record.max_retries:
                if await self._commit_stale_requeue(record, cutoff=cutoff):
                    result.requeued += 1
                    result.requeued_task_ids.append(record.id)
                else:
                    result.skipped += 1
            elif await self._commit_stale_failure(record, cutoff=cutoff):
                result.failed += 1
                result.failed_task_ids.append(record.id)
                if not requeue_on_stale:
                    result.handler_needed += 1
                    result.handler_needed_task_ids.append(record.id)
            else:
                result.skipped += 1
        return result

    async def _commit_stale_requeue(self, record: "QueuedTaskRecord", *, cutoff: "datetime") -> "bool":
        expected_retry = record.retry_count
        queued_at, retry_at = retry_schedule(record)
        record.status = "scheduled" if retry_at is not None else "pending"
        record.queued_at = queued_at
        record.scheduled_at = retry_at
        record.priority = stale_requeue_priority(record.priority, self._stale_requeue_priority_policy())
        record.started_at = None
        record.heartbeat_at = None
        record.execution_ref = None
        record.error = stale_requeue_error(record.error)
        record.retry_count += 1
        zset_action, score = self._index_action(record)
        publish_channel = self._wakeup_channel if (self._notifications and zset_action == "ready") else ""
        committed = await self._commit_transition(
            record.id,
            expected_status="running",
            expected_retry_count=expected_retry,
            new_status=record.status,
            patch={
                "priority": str(record.priority),
                "started_at": "",
                "started_score": "0",
                "heartbeat_at": "",
                "heartbeat_score": "0",
                "execution_ref": "",
                "error": record.error or "",
                "retry_count": str(record.retry_count),
                "queued_at": _serialize_datetime(queued_at),
                "scheduled_at": _serialize_datetime(retry_at),
                "ready_score": repr(_ready_score(record)),
            },
            zset_action=zset_action,
            score=score,
            publish_channel=publish_channel,
            publish_payload=_TASK_AVAILABLE_PAYLOAD,
            max_heartbeat_score=cutoff,
        )
        if committed and publish_channel:
            self._record_wakeup_emitted()
        return committed

    async def _commit_stale_failure(self, record: "QueuedTaskRecord", *, cutoff: "datetime") -> "bool":
        now = _utc_now()
        record.status = "failed"
        record.completed_at = now
        record.heartbeat_at = None
        record.error = STALE_HEARTBEAT_ERROR
        return await self._commit_transition(
            record.id,
            expected_status="running",
            expected_retry_count=record.retry_count,
            new_status="failed",
            patch={
                "completed_at": _serialize_datetime(now),
                "completed_score": repr(_scheduled_score(now)),
                "heartbeat_at": "",
                "heartbeat_score": "0",
                "error": STALE_HEARTBEAT_ERROR,
            },
            zset_action="remove",
            publish_channel=self._completion_channel if self._notifications else "",
            publish_payload=str(record.id),
            max_heartbeat_score=cutoff,
        )

    async def set_execution_ref(
        self, task_id: "UUID", execution_backend: "str", execution_ref: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Persist an external execution reference for a running task via a fenced script.

        Returns:
            The updated record, if it exists.
        """
        record = await self.get_task(task_id)
        if record is None:
            return None
        committed = await self._commit_transition(
            task_id,
            expected_status="",
            patch={
                "execution_backend": execution_backend,
                "execution_profile": execution_profile or "",
                "execution_ref": execution_ref or "",
            },
        )
        if not committed:
            return None
        record.execution_backend = execution_backend
        record.execution_profile = execution_profile
        record.execution_ref = execution_ref
        return record

    async def reserve_external_dispatch(
        self,
        task_id: "UUID",
        execution_backend: "str",
        reservation_ref: "str",
        *,
        execution_profile: "str | None" = None,
        expected_retry_count: "int | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Atomically reserve a due pending or scheduled task for external dispatch."""
        client = await self._get_client()
        outcome = await _eval_script(
            client,
            _RESERVE_EXTERNAL_DISPATCH_SCRIPT,
            [
                self._task_key(task_id),
                self._maintenance_expiry_key,
                self._maintenance_external_key,
                self._dispatch_repair_key(execution_backend),
                self._dispatch_repair_registry_key,
                self._scheduled_key,
            ],
            [
                str(task_id),
                repr(_scheduled_score(_utc_now())),
                execution_backend,
                execution_profile or "",
                reservation_ref,
                "" if expected_retry_count is None else str(expected_retry_count),
            ],
        )
        if not outcome or int(outcome[0]) != 1:
            return None
        return await self.get_task(task_id)

    async def clear_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Clear a fenced ``execution_ref`` on a pending or scheduled task."""
        client = await self._get_client()
        outcome = await _eval_script(
            client,
            _CLEAR_EXECUTION_REF_SCRIPT,
            [self._task_key(task_id), self._maintenance_expiry_key, self._maintenance_external_key],
            [str(expected_retry_count), expected_execution_ref, str(task_id)],
        )
        if not outcome or int(outcome[0]) != 1:
            return None
        record = await self.get_task(task_id)
        if record is not None:
            await self.notify_new_task(record)
        return record

    async def replace_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str", execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Replace a fenced ``execution_ref`` on a pending or scheduled task."""
        client = await self._get_client()
        outcome = await _eval_script(
            client,
            _REPLACE_EXECUTION_REF_SCRIPT,
            [self._task_key(task_id)],
            [str(expected_retry_count), expected_execution_ref, execution_ref],
        )
        if not outcome or int(outcome[0]) != 1:
            return None
        return await self.get_task(task_id)

    async def release_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        *,
        execution_profile: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Release a provisional external-dispatch reservation back to the queue."""
        client = await self._get_client()
        outcome = await _eval_script(
            client,
            _RELEASE_EXTERNAL_DISPATCH_SCRIPT,
            [
                self._task_key(task_id),
                self._maintenance_expiry_key,
                self._maintenance_external_key,
                self._dispatch_repair_key(execution_backend),
                self._dispatch_repair_registry_key,
            ],
            [str(task_id), reservation_ref, execution_backend, execution_profile or ""],
        )
        if not outcome or int(outcome[0]) != 1:
            return None
        record = await self.get_task(task_id)
        if record is not None:
            await self.notify_new_task(record)
        return record

    async def finalize_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        execution_ref: "str",
        *,
        execution_profile: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Commit the concrete provider ``execution_ref`` for a dispatch reservation."""
        client = await self._get_client()
        outcome = await _eval_script(
            client,
            _FINALIZE_EXTERNAL_DISPATCH_SCRIPT,
            [self._task_key(task_id), self._dispatch_repair_key(execution_backend), self._dispatch_repair_registry_key],
            [reservation_ref, execution_backend, execution_profile or "", execution_ref, str(task_id)],
        )
        if not outcome or int(outcome[0]) != 1:
            return None
        return await self.get_task(task_id)

    async def set_execution_backend(
        self, task_id: "UUID", execution_backend: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Persist an execution backend/profile change for a queued task via a fenced script.

        Returns:
            The updated record, if it exists.
        """
        record = await self.get_task(task_id)
        if record is None:
            return None
        record.execution_backend = execution_backend
        record.execution_profile = execution_profile
        record.execution_ref = None
        due = record.status in _DUE_STATUSES and record.is_due
        publish_channel = self._wakeup_channel if (self._notifications and due) else ""
        committed = await self._commit_transition(
            task_id,
            expected_status="",
            patch={
                "execution_backend": execution_backend,
                "execution_profile": execution_profile or "",
                "execution_ref": "",
            },
            publish_channel=publish_channel,
            publish_payload=_TASK_AVAILABLE_PAYLOAD,
        )
        if not committed:
            return None
        if publish_channel:
            self._record_wakeup_emitted()
        return record

    async def list_dispatch_repair_candidates(
        self, execution_backend: "str", *, limit: "int"
    ) -> "DispatchRepairCandidates":
        """Atomically mark and return one bounded backend-specific repair page."""
        if limit < 0:
            msg = "Dispatch repair limit must be non-negative."
            raise QueueConfigurationError(msg)
        if limit == 0:
            return DispatchRepairCandidates()
        client = await self._get_client()
        await self._require_maintenance_indexes()
        now = _utc_now()
        outcome = await _eval_script(
            client,
            _DISPATCH_REPAIR_CANDIDATES_SCRIPT,
            [self._dispatch_repair_key(execution_backend)],
            [self._key_prefix, execution_backend, str(limit), repr(_scheduled_score(now)), _serialize_datetime(now)],
        )
        examined = int(outcome[0])
        records = tuple(self._record_from_mapping(_decode_flat_mapping(values)) for values in outcome[1])
        return DispatchRepairCandidates(records=records, examined=examined, limit_reached=examined == limit)

    async def reserve_scheduled_execution_ref(
        self,
        task_id: "UUID",
        execution_backend: "str",
        execution_ref: "str",
        *,
        expected_retry_count: "int",
        expected_execution_ref: "str | None",
    ) -> "QueuedTaskRecord | None":
        """Compare the pending attempt and nullable reference in one server operation."""
        outcome = await _eval_script(
            await self._get_client(),
            _RESERVE_SCHEDULED_EXECUTION_REF_SCRIPT,
            [self._task_key(task_id), self._maintenance_external_key],
            [
                str(task_id),
                execution_backend,
                execution_ref,
                str(expected_retry_count),
                expected_execution_ref or "",
                repr(_scheduled_score(_utc_now())),
            ],
        )
        return self._record_from_mapping(_decode_flat_mapping(outcome)) if outcome else None

    async def list_running_external(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Return externally dispatched tasks with references to reconcile."""
        if limit is not None and limit <= 0:
            return []
        if limit is None:
            candidate_records = await self._list_records_by_statuses(("pending", "scheduled", "running"))
        else:
            await self._require_maintenance_indexes()
            client = await self._get_client()
            task_ids = await client.zrange(self._maintenance_external_key, 0, limit - 1)
            candidate_records = await self._records_from_ids(task_ids)
            live_ids = {str(record.id) for record in candidate_records}
            orphan_ids = [str(_decode(task_id)) for task_id in task_ids if str(_decode(task_id)) not in live_ids]
            if orphan_ids:
                await client.zrem(self._maintenance_external_key, *orphan_ids)
        records = [
            record
            for record in candidate_records
            if record.status in {"pending", "scheduled", "running"} and record.execution_ref is not None
        ]
        records.sort(key=lambda record: (record.started_at or record.created_at, str(record.id)))
        return records[:limit] if limit is not None else records

    async def get_statistics(self, *, queue: "str | None" = None) -> "QueueStatistics":
        """Return queue status counts."""
        if self._terminal_ttl_ms > 0:
            await self._prune_expired_terminal()
        client = await self._get_client()
        statistics = QueueStatistics()
        statuses = sorted(VALID_TASK_STATUSES)
        status_keys = [self._status_key(status) for status in statuses]
        if queue is None:
            pipeline = client.pipeline(transaction=False)
            for key in status_keys:
                pipeline.scard(key)
            counts: "Sequence[Any]" = [int(value) for value in await _execute_pipeline(pipeline)]
        else:
            counts = await _eval_script(
                client, _QUEUE_STATISTICS_SCRIPT, [self._queue_index_key(queue), *status_keys], []
            )
        for status, count in zip(statuses, counts, strict=True):
            setattr(statistics, status, int(count))
        return statistics

    async def expire_overdue(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Transition overdue pending and scheduled records to ``expired``."""
        if limit is not None and limit <= 0:
            return []
        await self._require_maintenance_indexes()
        client = await self._get_client()
        now = _utc_now()
        task_ids = await client.zrangebyscore(
            self._maintenance_expiry_key,
            "-inf",
            _scheduled_score(now),
            start=0 if limit is not None else None,
            num=limit,
        )
        records = await self._records_from_ids(task_ids)
        live_ids = {str(record.id) for record in records}
        stale_ids = [str(_decode(task_id)) for task_id in task_ids if str(_decode(task_id)) not in live_ids]
        expired: "list[QueuedTaskRecord]" = []
        for record in records:
            if record.status not in _DUE_STATUSES or not record.is_expired or record.execution_ref is not None:
                stale_ids.append(str(record.id))
                continue
            if await self._expire_record(record, now=now):
                record.status = "expired"
                record.completed_at = now
                record.heartbeat_at = None
                expired.append(record)
        if stale_ids:
            await _eval_script_pipeline(
                client,
                [
                    (
                        _PRUNE_STALE_EXPIRY_SCRIPT,
                        [f"{self._key_prefix}:task:{task_id}", self._maintenance_expiry_key],
                        [task_id],
                    )
                    for task_id in stale_ids
                ],
            )
        return expired

    async def list_completed_by_task(
        self, task_name: "str", *, since: "datetime | None" = None, limit: "int" = 10
    ) -> "list[QueuedTaskRecord]":
        """Return recent completed records for a task name."""
        records = [
            record
            for record in await self._list_records_by_statuses(("completed",))
            if record.task_name == task_name
            and record.status == "completed"
            and record.completed_at is not None
            and (since is None or record.completed_at >= since)
        ]
        records.sort(key=lambda record: record.completed_at or record.created_at, reverse=True)
        return records[:limit]

    async def cleanup_terminal(self, before: "datetime", *, limit: "int | None" = None) -> "int":
        """Delete terminal records completed before a cutoff.

        Candidates are ordered oldest-completion-first (then by id) and capped at
        ``limit`` before any deletion so one maintenance batch is bounded. Orphaned
        index entries whose task hash has already expired via Redis TTL are also
        swept.

        Returns:
            Number of deleted records.
        """
        client = await self._get_client()
        if limit is not None and limit <= 0:
            return 0
        if limit is None:
            records = await self._list_records_by_statuses(tuple(sorted(_TERMINAL_STATUSES)))
            zset_ids = [
                str(_decode(member))
                for member in await client.zrangebyscore(
                    self._maintenance_terminal_key, "-inf", f"({_scheduled_score(before)}"
                )
            ]
        else:
            await self._require_maintenance_indexes()
            zset_ids = [
                str(_decode(member))
                for member in await client.zrangebyscore(
                    self._maintenance_terminal_key, "-inf", f"({_scheduled_score(before)}", start=0, num=limit
                )
            ]
            records = await self._records_from_ids(zset_ids)
        live_by_id = {str(record.id): record for record in records}
        candidates = [
            record
            for record in records
            if record.status in _TERMINAL_STATUSES and record.completed_at is not None and record.completed_at < before
        ]
        candidates.sort(key=lambda record: (cast("datetime", record.completed_at), str(record.id)))
        orphan_ids = [task_id for task_id in zset_ids if task_id not in live_by_id]
        target_ids = [*orphan_ids, *(str(record.id) for record in candidates)]
        if limit is not None:
            target_ids = target_ids[:limit]
        if not target_ids:
            return 0
        outcomes = await _eval_script_pipeline(
            client,
            [
                (_DELETE_TERMINAL_SCRIPT, [self._task_key(UUID(task_id))], [self._key_prefix, task_id])
                for task_id in target_ids
            ],
        )
        return sum(1 for outcome in outcomes if outcome and int(outcome[0]) == 1)

    async def rebuild_maintenance_indexes(self) -> "int":
        """Rebuild ordered maintenance indexes for a populated pre-index namespace.

        This is an intentionally unbounded, one-time upgrade operation. Stop all
        queue writers using this Redis/Valkey namespace before calling it. Interrupted calls are safe
        to retry because the version marker is written only after every task has
        been reindexed.

        Returns:
            Number of queue records indexed.
        """
        created = self._client is None
        if created:
            client = self._create_client(self._url)
            self._client = client
            self._owns_client = True
        else:
            client = cast("ClientLike", self._client)
        try:
            await client.delete(self._maintenance_index_version_key)
            repair_keys = [str(_decode(key)) for key in await client.smembers(self._dispatch_repair_registry_key)]
            records = await self._list_records_by_statuses(tuple(sorted(VALID_TASK_STATUSES)))
            sha = await _load_script(client, _REBUILD_TASK_SCRIPT)
            pipeline = client.pipeline(transaction=False)
            pipeline.delete(
                self._dispatch_repair_registry_key,
                *repair_keys,
                self._maintenance_running_key,
                self._maintenance_external_key,
                self._maintenance_terminal_key,
                self._maintenance_expiry_key,
                self._terminal_meta_key,
            )
            now_ms = repr(_scheduled_score(_utc_now()))
            for record in records:
                task_id = str(record.id)
                terminal_meta = (
                    _encode_json({
                        "status": record.status,
                        "queue_index_key": self._queue_index_key(record.queue),
                        "key": record.key or "",
                    })
                    if self._terminal_ttl_ms > 0
                    and record.status in _TERMINAL_STATUSES
                    and record.completed_at is not None
                    else ""
                )
                timestamp_scores = [
                    "repair_index_key",
                    self._dispatch_repair_key(record.execution_backend),
                    "dispatch_checked_at",
                    _serialize_datetime(record.dispatch_checked_at),
                    "dispatch_checked_score",
                    repr(_scheduled_score(record.dispatch_checked_at))
                    if record.dispatch_checked_at is not None
                    else "",
                    "created_score",
                    repr(_scheduled_score(record.created_at)),
                    "started_score",
                    repr(_scheduled_score(record.started_at)),
                    "completed_score",
                    repr(_scheduled_score(record.completed_at)),
                    "heartbeat_score",
                    repr(_scheduled_score(record.heartbeat_at)),
                    "expires_score",
                    repr(_scheduled_score(record.expires_at)),
                ]
                pipeline.evalsha(
                    sha,
                    1,
                    self._task_key(record.id),
                    self._key_prefix,
                    task_id,
                    terminal_meta,
                    now_ms,
                    *timestamp_scores,
                )
            outcomes = await _execute_pipeline(pipeline)
            await _await_if_needed(client.set(self._maintenance_index_version_key, _MAINTENANCE_INDEX_VERSION))
            return sum(1 for outcome in outcomes[1:] if outcome and int(outcome[0]) == 1)
        except BaseException:
            if created:
                self._client = None
                with suppress(Exception):
                    await _await_if_needed(client.aclose())
            raise

    async def acquire_maintenance(self, name: "str", token: "str", *, ttl: "timedelta") -> "bool":
        """Acquire or renew namespaced maintenance ownership for ``token``.

        Returns:
            True when ownership was acquired or renewed for ``token``.
        """
        client = await self._get_client()
        ttl_ms = max(1, int(ttl.total_seconds() * 1000))
        outcome = await _eval_script(
            client, _ACQUIRE_MAINTENANCE_SCRIPT, [self._maintenance_key(name)], [token, str(ttl_ms)]
        )
        return bool(outcome and int(outcome[0]) == 1)

    async def release_maintenance(self, name: "str", token: "str") -> "bool":
        """Release maintenance ownership via token-checked Lua compare-and-delete.

        Returns:
            True when ownership held under ``token`` was deleted.
        """
        client = await self._get_client()
        outcome = await _eval_script(client, _RELEASE_MAINTENANCE_SCRIPT, [self._maintenance_key(name)], [token])
        return bool(outcome and int(outcome[0]) == 1)

    async def reserve_identity(self, key: "str", *, task_id: "UUID", task_name: "str") -> "TaskReservation | None":
        """Reserve a forever identity via an atomic HGET-or-HSET script.

        The task-reservation hash is separate from ``:task:``/``:keys`` and is never
        touched by terminal cleanup.

        Returns:
            ``None`` when this caller won the reservation; otherwise the existing
            owner reservation.
        """
        client = await self._get_client()
        created_at = _utc_now()
        payload = _encode_json({
            "key": key,
            "task_id": str(task_id),
            "task_name": task_name,
            "created_at": _serialize_datetime(created_at),
        })
        result = await _eval_script_raw(client, _RESERVE_IDENTITY_SCRIPT, [self._task_reservation_key], [key, payload])
        if result is None or result is False:
            return None
        return _reservation_from_payload(_decode(result))

    async def has_identity(self, key: "str") -> "TaskReservation | None":
        """Return the reservation owning a reserved forever identity, if any."""
        raw = await self._client_hget(self._task_reservation_key, key)
        if raw is None:
            return None
        return _reservation_from_payload(_decode(raw))

    async def reset_identity(self, key: "str", *, expected_task_id: "UUID | None" = None) -> "bool":
        """Delete a forever identity reservation via atomic compare-and-delete.

        Args:
            key: The exact effective identity key.
            expected_task_id: Optional task owner required for deletion.

        Returns:
            ``True`` when a reservation was removed.
        """
        client = await self._get_client()
        outcome = await _eval_script(
            client,
            _RESET_IDENTITY_SCRIPT,
            [self._task_reservation_key],
            [key, str(expected_task_id) if expected_task_id is not None else ""],
        )
        return bool(outcome and int(outcome[0]) == 1)

    async def notify_new_task(self, record: "QueuedTaskRecord") -> "None":
        """Publish a Redis-protocol pub/sub message when work is available."""
        if self._notifications and record.status in _DUE_STATUSES and record.is_due:
            client = await self._get_client()
            await client.publish(self._wakeup_channel, _TASK_AVAILABLE_PAYLOAD)
            self._record_wakeup_emitted()

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        """Wait for a Redis-protocol pub/sub message when notifications are enabled.

        A single pub/sub receive is retained across worker poll timeouts; only
        a real message, a read failure, or backend close ends it.

        Returns:
            True when a notification was observed.
        """
        if not self._notifications:
            return await super().wait_for_wakeups(timeout=timeout)
        pubsub = await self._get_pubsub()
        task = await self._pending_read.race(lambda: _receive_pubsub_message(pubsub), timeout)
        if task is None:
            return False
        exc = task.exception()
        if exc is not None:
            try:
                await self._reset_pubsub()
            except Exception:
                with suppress(Exception):
                    self._logger.warning("Redis subscription cleanup after receive failure failed.", exc_info=True)
            raise exc
        return bool(task.result())

    async def notify_worker_control(self, worker_id: "str | None") -> "None":
        """Publish a worker-control hint on the Redis-protocol control channel.

        The hint is lossy by contract: it only shortens the wait before the
        owning worker reconciles durable status.
        """
        if not self._notifications:
            return
        client = await self._get_client()
        await client.publish(self._control_channel, _encode_json({"event": "worker_control", "worker_id": worker_id}))

    async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
        """Wait for a Redis-protocol worker-control hint.

        The control subscription and its pending receive are retained across
        worker poll timeouts, exactly like the wakeup subscription, and are
        never shared with it: one in-flight read per subscription.

        Returns:
            True when a control hint was observed.

        Raises:
            Exception: Whatever the pub/sub receive raised, after the
                subscription is reset so the next wait reconnects.
        """
        if not self._notifications:
            return await super().wait_for_worker_control(worker_id=worker_id, timeout=timeout)
        pubsub = await self._get_pubsub(control=True)
        task = await self._control_pending_read.race(lambda: _receive_pubsub_message(pubsub), timeout)
        if task is None:
            return False
        exc = task.exception()
        if exc is not None:
            try:
                await self._reset_pubsub(control=True)
            except Exception:
                with suppress(Exception):
                    self._logger.warning("Redis subscription cleanup after receive failure failed.", exc_info=True)
            raise exc
        return bool(task.result())

    async def time_until_next_due(self, *, queues: "tuple[str, ...]" = ()) -> "float | None":
        """Return seconds until the earliest not-yet-due scheduled record.

        Reads the lowest-scored member of the global ``scheduled`` sorted set
        (scored by ``scheduled_at``): an O(1) lookup independent of queue
        size. ``queues`` is not applied because the sorted set is not
        queue-scoped; an unfiltered bound is always safe here (it can only
        wake the worker sooner than strictly necessary, never later).

        Returns:
            Seconds until the next due record, or ``None`` when there is no
            upcoming scheduled work.
        """
        del queues
        client = await self._get_client()
        entries = await client.zrange(self._scheduled_key, 0, 0, withscores=True)
        if not entries:
            return None
        _, score = entries[0]
        return max((float(score) / 1000.0) - _utc_now().timestamp(), 0.0)

    async def wait_for_completion(self, task_id: "UUID", *, timeout: "float | None" = None) -> "bool":
        """Wait for a terminal completion message naming ``task_id``.

        Returns:
            True when a completion signal for ``task_id`` arrived before the deadline.
        """
        if not self._notifications:
            return False
        loop = asyncio.get_running_loop()
        waiter: "asyncio.Future[bool]" = loop.create_future()
        target = str(task_id)
        async with self._completion_lock:
            await self._ensure_completion_subscriber()
            self._completion_waiters.setdefault(target, set()).add(waiter)
        try:
            record = await self.get_task(task_id)
            if record is not None and record.status in _TERMINAL_STATUSES:
                return True
            if timeout is None:
                return await waiter
            try:
                return await asyncio.wait_for(waiter, timeout=timeout)
            except TimeoutError:
                return False
        finally:
            async with self._completion_lock:
                waiters = self._completion_waiters.get(target)
                if waiters is not None:
                    waiters.discard(waiter)
                    if not waiters:
                        self._completion_waiters.pop(target, None)

    async def _reset_pubsub(self, *, control: "bool" = False) -> "None":
        """Drop a pub/sub subscription so the next wait re-establishes it."""
        pending_read = self._control_pending_read if control else self._pending_read
        await pending_read.aclose()
        if control:
            pubsub, self._control_pubsub = self._control_pubsub, None
            channel = self._control_channel
        else:
            pubsub, self._pubsub = self._pubsub, None
            channel = self._wakeup_channel
        if pubsub is not None:
            await _close_pubsub(pubsub, channel)

    async def _ensure_completion_subscriber(self) -> "None":
        """Create the subscriber while ``_completion_lock`` is held."""
        if self._completion_reader_task is not None and not self._completion_reader_task.done():
            return
        prior_reader, self._completion_reader_task = self._completion_reader_task, None
        prior_pubsub, self._completion_pubsub = self._completion_pubsub, None
        if prior_reader is not None and not prior_reader.cancelled():
            exc = prior_reader.exception()
            if exc is not None:
                self._logger.warning(
                    "Prior %s completion subscriber failed.",
                    self._backend_name,
                    exc_info=(type(exc), exc, exc.__traceback__),
                )
        if prior_pubsub is not None:
            with suppress(Exception):
                await _close_pubsub(prior_pubsub, self._completion_channel)
        client = await self._get_client()
        pubsub = client.pubsub()
        try:
            await _await_if_needed(pubsub.subscribe(self._completion_channel))
        except BaseException:
            with suppress(Exception):
                await _close_pubsub(pubsub, self._completion_channel)
            raise
        self._completion_pubsub = pubsub
        self._completion_reader_task = asyncio.create_task(
            self._read_completion_messages(pubsub), name=f"{self._backend_name}-queue-completions"
        )

    async def _read_completion_messages(self, pubsub: "PubSubLike") -> "None":
        try:
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=None)
                if message is None:
                    continue
                target = str(_decode(message.get("data")))
                for waiter in tuple(self._completion_waiters.get(target, ())):
                    if not waiter.done():
                        waiter.set_result(True)
        finally:
            for waiters in tuple(self._completion_waiters.values()):
                for waiter in tuple(waiters):
                    if not waiter.done():
                        waiter.set_result(False)

    async def _close_completion_subscriber(self) -> "None":
        async with self._completion_lock:
            reader, self._completion_reader_task = self._completion_reader_task, None
            pubsub, self._completion_pubsub = self._completion_pubsub, None
        await self._stop_completion_subscriber(reader, pubsub)

    async def _stop_completion_subscriber(
        self, reader: "asyncio.Task[None] | None", pubsub: "PubSubLike | None"
    ) -> "None":
        error: BaseException | None = None
        if reader is not None:
            reader.cancel()
            try:
                results = await asyncio.gather(reader, return_exceptions=True)
                outcome = results[0]
                if isinstance(outcome, BaseException) and not isinstance(outcome, asyncio.CancelledError):
                    error = outcome
            except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 - finish owned cleanup before reraising.
                error = exc
        if pubsub is not None:
            try:
                await _close_pubsub(pubsub, self._completion_channel)
            except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 - finish owned cleanup before reraising.
                if error is None or (isinstance(error, Exception) and not isinstance(exc, Exception)):
                    error = exc
        if error is not None:
            raise error

    def _create_client(self, url: "str") -> "ClientLike":
        from redis import asyncio as redis_asyncio

        return cast("ClientLike", redis_asyncio.from_url(url, decode_responses=True))

    async def _get_client(self) -> "ClientLike":
        if self._client is None:
            await self.open()
        return cast("ClientLike", self._client)

    async def _get_pubsub(self, *, control: "bool" = False) -> "PubSubLike":
        existing = self._control_pubsub if control else self._pubsub
        if existing is not None:
            return existing
        client = await self._get_client()
        channel = self._control_channel if control else self._wakeup_channel
        pubsub = client.pubsub()
        try:
            await _await_if_needed(pubsub.subscribe(channel))
        except BaseException:
            with suppress(Exception):
                await _close_pubsub(pubsub, channel)
            raise
        if control:
            self._control_pubsub = pubsub
        else:
            self._pubsub = pubsub
        return pubsub

    def _transition_args(
        self,
        task_id: "UUID",
        *,
        expected_status: "str",
        new_status: "str" = "",
        patch: "Mapping[str, str] | None" = None,
        zset_action: "str" = "none",
        score: "str" = "",
        expected_retry_count: "int | None" = None,
        expected_worker_id: "str" = "",
        publish_channel: "str" = "",
        publish_payload: "str" = "",
        max_heartbeat_score: "datetime | None" = None,
        require_empty_execution_ref: "bool" = False,
        expected_execution_ref: "str | None" = None,
    ) -> "list[str]":
        args = [
            self._key_prefix,
            str(task_id),
            expected_status,
            "" if expected_retry_count is None else str(expected_retry_count),
            new_status,
            zset_action,
            score,
            publish_channel,
            publish_payload,
            expected_worker_id,
            str(self._terminal_ttl_ms),
            "" if max_heartbeat_score is None else repr(_scheduled_score(max_heartbeat_score)),
            "1" if require_empty_execution_ref else "",
            "" if expected_execution_ref is None else expected_execution_ref,
        ]
        if patch:
            if "execution_backend" in patch:
                args.extend(("repair_index_key", self._dispatch_repair_key(patch["execution_backend"])))
            for field, value in patch.items():
                args.append(field)
                args.append(value)
        return args

    async def _commit_transition(
        self,
        task_id: "UUID",
        *,
        expected_status: "str",
        new_status: "str" = "",
        patch: "Mapping[str, str] | None" = None,
        zset_action: "str" = "none",
        score: "str" = "",
        expected_retry_count: "int | None" = None,
        expected_worker_id: "str" = "",
        publish_channel: "str" = "",
        publish_payload: "str" = "",
        max_heartbeat_score: "datetime | None" = None,
        require_empty_execution_ref: "bool" = False,
        expected_execution_ref: "str | None" = None,
    ) -> "bool":
        client = await self._get_client()
        args = self._transition_args(
            task_id,
            expected_status=expected_status,
            new_status=new_status,
            patch=patch,
            zset_action=zset_action,
            score=score,
            expected_retry_count=expected_retry_count,
            expected_worker_id=expected_worker_id,
            publish_channel=publish_channel,
            publish_payload=publish_payload,
            max_heartbeat_score=max_heartbeat_score,
            require_empty_execution_ref=require_empty_execution_ref,
            expected_execution_ref=expected_execution_ref,
        )
        outcome = await _eval_script(
            client, _TRANSITION_SCRIPT, [self._task_key(task_id), self._ready_key, self._scheduled_key], args
        )
        return bool(outcome and int(outcome[0]) == 1)

    async def _prune_expired_terminal(self, *, limit: "int" = 64) -> "int":
        client = await self._get_client()
        cutoff = _scheduled_score(_utc_now()) - self._terminal_ttl_ms
        outcome = await _eval_script(
            client, _PRUNE_EXPIRED_TERMINAL_SCRIPT, [], [self._key_prefix, repr(cutoff), str(limit)]
        )
        return int(outcome[0]) if outcome else 0

    async def _expire_record(self, record: "QueuedTaskRecord", *, now: "datetime | None" = None) -> "bool":
        expired_at = now or _utc_now()
        return await self._commit_transition(
            record.id,
            expected_status=record.status,
            expected_retry_count=record.retry_count,
            new_status="expired",
            patch={
                "completed_at": _serialize_datetime(expired_at),
                "completed_score": repr(_scheduled_score(expired_at)),
                "heartbeat_at": "",
                "heartbeat_score": "0",
            },
            zset_action="remove",
            publish_channel=self._completion_channel if self._notifications else "",
            publish_payload=str(record.id),
            require_empty_execution_ref=True,
        )

    def _decode_keyed_outcome(self, outcome: "Sequence[Any]") -> "QueuedTaskRecord | None":
        if len(outcome) <= _KEYED_OUTCOME_RECORD_INDEX or not outcome[_KEYED_OUTCOME_RECORD_INDEX]:
            return None
        decoded = _decode_flat_mapping(outcome[_KEYED_OUTCOME_RECORD_INDEX])
        if not decoded:
            return None
        return self._record_from_mapping(decoded)

    async def _enqueue_keyed(self, record: "QueuedTaskRecord", key: "str", *, publish: "bool") -> "QueuedTaskRecord":
        client = await self._get_client()
        args = self._enqueue_args(record, publish=publish)
        args = [*args[:8], key, *args[8:]]
        keys = [self._ready_key, self._scheduled_key, self._queue_index_key(record.queue)]
        for _ in range(_ENQUEUE_KEYED_MAX_ATTEMPTS):
            outcome = await _eval_script(client, _ENQUEUE_KEYED_SCRIPT, keys, args)
            if outcome and int(outcome[0]) == 1:
                if publish and self._notifications and record.status == "pending" and record.is_due:
                    self._record_wakeup_emitted()
                return record
            existing = self._decode_keyed_outcome(outcome)
            if existing is not None:
                return existing
        msg = f"Deduplication key {key!r} repeatedly pointed to a missing task record."
        raise RuntimeError(msg)

    def _index_action(self, record: "QueuedTaskRecord") -> "tuple[str, str]":
        if record.status == "pending" and record.is_due:
            return "ready", repr(_ready_score(record))
        if record.status in _DUE_STATUSES:
            return "scheduled", repr(_scheduled_score(record.scheduled_at))
        return "remove", ""

    def _create_record(
        self,
        task_name: "str",
        *,
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any] | None",
        queue: "str",
        priority: "int",
        max_retries: "int",
        scheduled_at: "datetime | None",
        expires_at: "datetime | None",
        key: "str | None",
        execution_backend: "str",
        execution_profile: "str | None",
        metadata: "dict[str, Any] | None",
    ) -> "QueuedTaskRecord":
        now = _utc_now()
        return QueuedTaskRecord(
            task_name=task_name,
            args=args,
            kwargs=dict(kwargs or {}),
            queue=queue,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            status="scheduled" if scheduled_at is not None and scheduled_at > now else "pending",
            priority=priority,
            max_retries=max_retries,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            key=key,
            metadata=dict(metadata or {}),
            created_at=now,
            queued_at=now,
        )

    async def _save_new_record(self, record: "QueuedTaskRecord", *, publish: "bool") -> "None":
        client = await self._get_client()
        await _eval_script(
            client,
            _ENQUEUE_SCRIPT,
            [self._ready_key, self._scheduled_key, self._queue_index_key(record.queue)],
            self._enqueue_args(record, publish=publish),
        )

    def _enqueue_args(self, record: "QueuedTaskRecord", *, publish: "bool") -> "list[str]":
        due = record.status == "pending" and record.is_due
        score = _ready_score(record) if due else _scheduled_score(record.scheduled_at)
        args = [
            self._key_prefix,
            str(record.id),
            record.status,
            "1" if due else "0",
            repr(score),
            self._wakeup_channel,
            _TASK_AVAILABLE_PAYLOAD,
            "1" if publish and self._notifications else "0",
            repr(_scheduled_score(record.expires_at)),
        ]
        for field, value in self._record_to_mapping(record).items():
            args.append(field)
            args.append(value)
        return args

    async def _list_records_by_statuses(self, statuses: "tuple[str, ...]") -> "list[QueuedTaskRecord]":
        if not statuses:
            return []
        client = await self._get_client()
        pipeline = client.pipeline(transaction=False)
        for status in statuses:
            pipeline.smembers(self._status_key(status))
        member_sets = await _execute_pipeline(pipeline)
        task_ids = {value for member_set in member_sets for value in (member_set or ())}
        return await self._records_from_ids(tuple(task_ids))

    async def _list_candidate_ids(
        self, client: "ClientLike", *, statuses: "tuple[TaskStatus, ...] | None", queue: "str | None"
    ) -> "list[str]":
        if statuses is None:
            key = self._tasks_key if queue is None else self._queue_index_key(queue)
            raw_ids: "Iterable[Any]" = await client.smembers(key)
        elif len(statuses) == 1:
            status_key = self._status_key(statuses[0])
            raw_ids = (
                await client.smembers(status_key)
                if queue is None
                else (await _await_if_needed(client.sinter(status_key, self._queue_index_key(queue))) or ())
            )
        elif queue is None:
            raw_ids = await _await_if_needed(client.sunion(*(self._status_key(item) for item in statuses))) or ()
        else:
            queue_key = self._queue_index_key(queue)
            pipeline = client.pipeline(transaction=False)
            for item in statuses:
                pipeline.sinter(self._status_key(item), queue_key)
            sets = await _execute_pipeline(pipeline)
            raw_ids = {member for member_set in sets for member in (member_set or ())}
        return list({str(_decode(task_id)) for task_id in raw_ids})

    async def _load_listing_candidates(
        self, client: "ClientLike", candidate_ids: "Sequence[str]", *, task_name: "str | None", key: "str | None"
    ) -> "list[tuple[float, str]]":
        matched: "list[tuple[float, str]]" = []
        for start in range(0, len(candidate_ids), _LIST_HMGET_BATCH_SIZE):
            batch_ids = candidate_ids[start : start + _LIST_HMGET_BATCH_SIZE]
            pipeline = client.pipeline(transaction=False)
            for task_id in batch_ids:
                pipeline.hmget(f"{self._key_prefix}:task:{task_id}", _LIST_HMGET_FIELDS)
            batch_rows = await _execute_pipeline(pipeline)
            for values in batch_rows:
                candidate = self._parse_listing_candidate(list(values or ()), task_name=task_name, key=key)
                if candidate is not None:
                    matched.append(candidate)
        return matched

    @staticmethod
    def _parse_listing_candidate(
        values: "Sequence[Any]", *, task_name: "str | None", key: "str | None"
    ) -> "tuple[float, str] | None":
        if len(values) < len(_LIST_HMGET_FIELDS):
            return None
        raw_id = _decode(values[0])
        if raw_id in {None, ""}:
            return None
        raw_task_name = _decode(values[1])
        if task_name is not None and (raw_task_name is None or str(raw_task_name) != task_name):
            return None
        raw_key = _decode(values[2])
        resolved_key = str(raw_key) if raw_key not in {None, ""} else None
        if key is not None and resolved_key != key:
            return None
        raw_score = _decode(values[3])
        raw_created_at = _decode(values[4])
        score = (
            float(str(raw_score))
            if raw_score not in {None, ""}
            else _scheduled_score(_deserialize_datetime(raw_created_at))
        )
        return (score, str(raw_id))

    async def _require_maintenance_indexes(self) -> "None":
        client = await self._get_client()
        outcome = await _eval_script(
            client,
            _CHECK_MAINTENANCE_INDEX_SCRIPT,
            [self._maintenance_index_version_key, self._tasks_key],
            [_MAINTENANCE_INDEX_VERSION],
        )
        version = str(_decode(outcome[0])) if outcome else ""
        if version == _MAINTENANCE_INDEX_VERSION:
            return
        msg = (
            f"{self._backend_name} maintenance indexes are missing for populated key prefix "
            f"{self._key_prefix!r}. Stop all queue writers using this namespace and run "
            "`await backend.rebuild_maintenance_indexes()` once before bounded maintenance."
        )
        raise QueueConfigurationError(msg)

    async def _records_from_ids(self, task_ids: "Iterable[Any]") -> "list[QueuedTaskRecord]":
        task_keys = [f"{self._key_prefix}:task:{_decode(value)}" for value in task_ids]
        if not task_keys:
            return []
        client = await self._get_client()
        pipeline = client.pipeline(transaction=False)
        for key in task_keys:
            pipeline.hgetall(key)
        mappings = await _execute_pipeline(pipeline)
        records: "list[QueuedTaskRecord]" = []
        for mapping in mappings:
            decoded = _decode_mapping(cast("dict[Any, Any]", mapping))
            if decoded:
                records.append(self._record_from_mapping(decoded))
        return records

    async def _client_hget(self, name: "str", key: "str") -> "Any":
        client = await self._get_client()
        return await client.hget(name, key)

    @property
    def _tasks_key(self) -> "str":
        return f"{self._key_prefix}:tasks"

    @property
    def _keys_key(self) -> "str":
        return f"{self._key_prefix}:keys"

    @property
    def _task_reservation_key(self) -> "str":
        return f"{self._key_prefix}:task_reservations"

    @property
    def _ready_key(self) -> "str":
        return f"{self._key_prefix}:ready"

    @property
    def _scheduled_key(self) -> "str":
        return f"{self._key_prefix}:scheduled"

    @property
    def _maintenance_running_key(self) -> "str":
        return f"{self._key_prefix}:maintenance:running"

    @property
    def _maintenance_index_version_key(self) -> "str":
        return f"{self._key_prefix}:maintenance:index-version"

    def _dispatch_repair_key(self, execution_backend: "str") -> "str":
        return f"{self._key_prefix}:maintenance:dispatch-repair:{hashed_index_value(execution_backend)}"

    @property
    def _dispatch_repair_registry_key(self) -> "str":
        return f"{self._key_prefix}:maintenance:dispatch-repair:keys"

    @property
    def _maintenance_external_key(self) -> "str":
        return f"{self._key_prefix}:maintenance:external"

    @property
    def _maintenance_expiry_key(self) -> "str":
        return f"{self._key_prefix}:maintenance:expiry"

    @property
    def _maintenance_terminal_key(self) -> "str":
        return f"{self._key_prefix}:maintenance:terminal"

    @property
    def _terminal_meta_key(self) -> "str":
        return f"{self._key_prefix}:terminal_meta"

    @property
    def _completion_channel(self) -> "str":
        return f"{self._key_prefix}:completions"

    def _status_key(self, status: "str") -> "str":
        return f"{self._key_prefix}:status:{status}"

    def _queue_index_key(self, queue: "str") -> "str":
        return f"{self._key_prefix}:queue:{hashed_index_value(queue)}"

    def _task_key(self, task_id: "UUID") -> "str":
        return f"{self._key_prefix}:task:{task_id}"

    def _maintenance_key(self, name: "str") -> "str":
        return f"{self._key_prefix}:maintenance:{name}"

    def _event_log_global_key(self) -> "str":
        return f"{self._key_prefix}:events"

    def _event_log_event_key(self, event_id: "str") -> "str":
        return f"{self._key_prefix}:events:record:{event_id}"

    def _event_log_task_key(self, task_id: "str") -> "str":
        return f"{self._key_prefix}:events:task:{hashed_index_value(task_id)}"

    def _event_log_task_name_key(self, task_name: "str") -> "str":
        return f"{self._key_prefix}:events:task_name:{hashed_index_value(task_name)}"

    def _event_log_event_type_key(self, event_type: "str") -> "str":
        return f"{self._key_prefix}:events:event_type:{hashed_index_value(event_type)}"

    def _event_log_scope_key_key(self, scope_key: "str") -> "str":
        return f"{self._key_prefix}:events:scope_key:{hashed_index_value(scope_key)}"

    def _event_log_entity_key(self, entity: "str") -> "str":
        return f"{self._key_prefix}:events:entity:{hashed_index_value(entity)}"

    def _record_to_mapping(self, record: "QueuedTaskRecord") -> "dict[str, str]":
        return {
            "id": str(record.id),
            "task_name": record.task_name,
            "args": _encode_json(list(record.args)),
            "kwargs": _encode_json(record.kwargs),
            "queue": record.queue,
            "queue_index_key": self._queue_index_key(record.queue),
            "execution_backend": record.execution_backend,
            "repair_index_key": self._dispatch_repair_key(record.execution_backend),
            "execution_profile": record.execution_profile or "",
            "execution_ref": record.execution_ref or "",
            "worker_id": record.worker_id or "",
            "status": record.status,
            "priority": str(record.priority),
            "max_retries": str(record.max_retries),
            "retry_count": str(record.retry_count),
            "scheduled_at": _serialize_datetime(record.scheduled_at),
            "expires_at": _serialize_datetime(record.expires_at),
            "expires_score": repr(_scheduled_score(record.expires_at)),
            "dispatch_checked_at": _serialize_datetime(record.dispatch_checked_at),
            "dispatch_checked_score": repr(_scheduled_score(record.dispatch_checked_at))
            if record.dispatch_checked_at is not None
            else "",
            "created_at": _serialize_datetime(record.created_at),
            "created_score": repr(_scheduled_score(record.created_at)),
            "queued_at": _serialize_datetime(record.queued_at),
            "started_at": _serialize_datetime(record.started_at),
            "started_score": repr(_scheduled_score(record.started_at)),
            "completed_at": _serialize_datetime(record.completed_at),
            "completed_score": repr(_scheduled_score(record.completed_at)),
            "heartbeat_at": _serialize_datetime(record.heartbeat_at),
            "heartbeat_score": repr(_scheduled_score(record.heartbeat_at)),
            "result": _encode_json(record.result),
            "error": record.error or "",
            "key": record.key or "",
            "metadata": _encode_json(record.metadata),
            "ready_score": repr(_ready_score(record)),
        }

    def _record_from_mapping(self, mapping: "dict[str, Any]") -> "QueuedTaskRecord":
        return QueuedTaskRecord(
            id=UUID(str(mapping["id"])),
            task_name=str(mapping["task_name"]),
            args=tuple(_decode_json(mapping.get("args"), [])),
            kwargs=dict(_decode_json(mapping.get("kwargs"), {})),
            queue=str(mapping.get("queue") or "default"),
            execution_backend=str(mapping.get("execution_backend") or "local"),
            execution_profile=str(mapping["execution_profile"]) if mapping.get("execution_profile") else None,
            execution_ref=str(mapping["execution_ref"]) if mapping.get("execution_ref") else None,
            worker_id=str(mapping["worker_id"]) if mapping.get("worker_id") else None,
            status=_coerce_status(mapping.get("status")),
            priority=int(str(mapping.get("priority") or 0)),
            max_retries=int(str(mapping.get("max_retries") or 0)),
            retry_count=int(str(mapping.get("retry_count") or 0)),
            scheduled_at=_deserialize_datetime(mapping.get("scheduled_at")),
            expires_at=_deserialize_datetime(mapping.get("expires_at")),
            dispatch_checked_at=_deserialize_datetime(mapping.get("dispatch_checked_at")),
            created_at=_deserialize_datetime(mapping.get("created_at")) or _utc_now(),
            queued_at=_deserialize_datetime(mapping.get("queued_at")) or _utc_now(),
            started_at=_deserialize_datetime(mapping.get("started_at")),
            completed_at=_deserialize_datetime(mapping.get("completed_at")),
            heartbeat_at=_deserialize_datetime(mapping.get("heartbeat_at")),
            result=_decode_json(mapping.get("result"), None),
            error=str(mapping["error"]) if mapping.get("error") else None,
            key=str(mapping["key"]) if mapping.get("key") else None,
            metadata=dict(_decode_json(mapping.get("metadata"), {})),
        )


def _utc_now() -> "datetime":
    return datetime.now(UTC)


def _stale_sort_key(record: "QueuedTaskRecord") -> "tuple[datetime, str]":
    return (record.heartbeat_at or _MIN_DATETIME, str(record.id))


def _deserialize_datetime(value: "Any") -> "datetime | None":
    value = _decode(value)
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value))
    return _as_utc(parsed)


def _ready_score(record: "QueuedTaskRecord") -> "float":
    queued_ms = _as_utc(record.queued_at).timestamp() * 1000.0
    return (-record.priority) * _PRIORITY_STRIDE + queued_ms


def _scheduled_score(value: "datetime | None") -> "float":
    if value is None:
        return 0.0
    return _as_utc(value).timestamp() * 1000.0


def _reservation_from_payload(raw: "Any") -> "TaskReservation":
    data = _decode_json(raw, {})
    return TaskReservation(
        key=str(data["key"]),
        task_id=UUID(str(data["task_id"])),
        task_name=str(data["task_name"]),
        created_at=_deserialize_datetime(data.get("created_at")) or _utc_now(),
    )


def _coerce_status(value: "Any") -> "TaskStatus":
    status = str(_decode(value))
    if status not in VALID_TASK_STATUSES:
        msg = f"Unknown queued task status from Redis-protocol queue backend: {status!r}"
        raise ValueError(msg)
    return cast("TaskStatus", status)


async def _receive_pubsub_message(pubsub: "PubSubLike") -> "bool":
    """Block until a real published ``message`` arrives on the subscription.

    ``get_message(timeout=None)`` blocks indefinitely; subscribe/unsubscribe
    confirmations are filtered to ``None`` by ``ignore_subscribe_messages``, so
    they are skipped without ending the retained read. This coroutine carries
    no deadline of its own — worker poll timeouts race it via
    ``PendingNativeRead``, leaving it pending until a message lands.

    Returns:
        True once a real published message is observed.
    """
    while True:
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=None)
        if message is not None:
            return True


async def _close_pubsub(pubsub: "PubSubLike", channel: "str") -> "None":
    """Attempt both unsubscribe and close, retaining cancellation priority."""
    error: BaseException | None = None
    try:
        await _await_if_needed(pubsub.unsubscribe(channel))
    except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 - finish owned cleanup before reraising.
        error = exc
    try:
        await _await_if_needed(pubsub.aclose())
    except (Exception, asyncio.CancelledError) as exc:  # noqa: BLE001 - finish owned cleanup before reraising.
        if error is None or (isinstance(error, Exception) and not isinstance(exc, Exception)):
            error = exc
    if error is not None:
        raise error
