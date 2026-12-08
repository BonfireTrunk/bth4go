package redis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"strconv"
	"strings"

	goredis "github.com/redis/go-redis/v9"
)

const (
	// maxFailures is the number of failures kept per task in f:<id>.
	maxFailures = 20

	// typeSetTTLMs is the lifetime of a ts:<digest> set after the last claim referencing it (24 hours).
	typeSetTTLMs = 86_400_000

	// purgeRunnersPage caps runners removed per PURGE_RUNNERS call so Redis is not blocked for long.
	purgeRunnersPage = 500
)

// claimFields lists the task hash fields read by CLAIM in reply order.
// The first seven drive the script; the store populates state, sc, rev, att, ca, lease, and wid from what the script wrote.
var claimFields = []string{
	"ty", "state", "sb", "rev", "att", "uk", "kk", "q", "pv", "max", "created", "due", "acc", "hdr", "ku", "rp",
	"sid", "rof", "mr", "cra", "crs", "prg", "hs", "fc",
}

// reclaimFields lists the task hash fields read by RECLAIM for each expired lease.
var reclaimFields = []string{
	fRevision, fAttempts, fMaxAttempts, fQueue, fType, fCancelAt,
}

type luaScript struct {
	src string
	sha string
}

func newLuaScript(src string) luaScript {
	sum := sha1.Sum([]byte(src))
	return luaScript{
		src: src,
		sha: hex.EncodeToString(sum[:]),
	}
}

func quoteLuaFields(fields []string) string {
	quoted := make([]string, len(fields))
	for i, f := range fields {
		quoted[i] = "'" + f + "'"
	}
	return strings.Join(quoted, ", ")
}

func withClaimFieldPositions(script string) string {
	for i, f := range claimFields {
		script = strings.ReplaceAll(script, "@"+f+"@", strconv.Itoa(i+1))
	}
	return script
}

const luaPrelude = `local P = ARGV[1]
local adds, rems, touched = {}, {}, {}

local function now()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function zadd(key, score, id)
  local a = adds[key]
  if not a then a = {}; adds[key] = a end
  a[#a + 1] = score
  a[#a + 1] = id
end

local function zrem(key, id)
  local r = rems[key]
  if not r then r = {}; rems[key] = r end
  r[#r + 1] = id
end

-- Removals go first, so an id removed from and added to the same zset in one call ends up in it.
-- Then active:<qid> follows the type zsets the call touched: a type is in it exactly while its
-- zset in that queue is not empty.
local function flush()
  for key, m in pairs(rems) do
    for i = 1, #m, 1000 do redis.call('ZREM', key, unpack(m, i, math.min(i + 999, #m))) end
  end
  for key, m in pairs(adds) do
    for i = 1, #m, 2000 do redis.call('ZADD', key, unpack(m, i, math.min(i + 1999, #m))) end
  end
  for key, qt in pairs(touched) do
    if adds[key] then
      redis.call('SADD', P .. 'active:' .. qt[1], qt[2])
    elseif redis.call('EXISTS', key) == 0 then
      redis.call('SREM', P .. 'active:' .. qt[1], qt[2])
    end
  end
  adds, rems, touched = {}, {}, {}
end

-- Every write to a type zset goes through here, so that flush can keep active:<qid> in step.
local function queueKey(id, qid, tid)
  tid = tid or redis.call('HGET', P .. 't:' .. id, 'ty')
  local key = P .. 'q:' .. qid .. ':' .. tid
  if not touched[key] then touched[key] = {qid, tid} end
  return key
end

local function queuedCounts(qid)
  local counts = {}
  for _, tid in ipairs(redis.call('SMEMBERS', P .. 'active:' .. qid)) do
    local count = redis.call('ZCARD', P .. 'q:' .. qid .. ':' .. tid)
    if count > 0 then counts[#counts + 1] = {tid, count} end
  end
  return counts
end

-- A QUEUED task is in the zset of its type and in qa:<qid>, the zset of every queued task of the queue,
-- under the same score; both are written here and nowhere else, so they cannot drift.
-- A terminal task is in idx scored by stateChanged, which PURGE reads, whether or not its key window is
-- open: the k: string keeps the key taken on its own once the task is gone.
-- tid is optional: callers that already know the type pass it and save an HGET.
local function enter(id, qid, state, score, at, tid)
  if state == 0 then
    zadd(queueKey(id, qid, tid), score, id)
    zadd(P .. 'qa:' .. qid, score, id)
  elseif state == 1 then
    zadd(P .. 'sched:' .. qid, score, id)
  else
    if state == 2 then zadd(P .. 'leased', score, id) end
    zadd(P .. 'idx:' .. state .. ':' .. qid, at, id)
  end
end

local function leave(id, qid, state, tid)
  if state == 0 then
    zrem(queueKey(id, qid, tid), id)
    zrem(P .. 'qa:' .. qid, id)
  elseif state == 1 then
    zrem(P .. 'sched:' .. qid, id)
  else
    if state == 2 then zrem(P .. 'leased', id) end
    zrem(P .. 'idx:' .. state .. ':' .. qid, id)
  end
end

-- The zset side of a state change; the caller writes state, sc and the new rev with its own HSET.
local function move(id, qid, from, to, at, score, tid)
  leave(id, qid, from, tid)
  enter(id, qid, to, score, at, tid)
end

-- Reads rev, state, q and the given fields; nil unless the task is LEASED at that revision.
local function fence(tkey, rev, ...)
  local v = redis.call('HMGET', tkey, 'rev', 'state', 'q', ...)
  if v[1] ~= rev or v[2] ~= '2' then return nil end
  return v
end

-- Settles the unique key of a task that ended. A kept window keeps the k: string alive through
-- PEXPIREAT and, when the hash is kept, its uk, kk and ku fields through HPEXPIREAT (the caller
-- stored ku = at + kk already); without a window both go now. The k: string is only touched while
-- it still names this task.
local function finishKey(tkey, id, uk, kk, at, hashKept)
  if not uk then return end
  local kkey = P .. 'k:' .. uk
  local owned = redis.call('GET', kkey) == id
  if kk then
    local until_ = at + tonumber(kk)
    if owned then redis.call('PEXPIREAT', kkey, until_) end
    if hashKept then redis.call('HPEXPIREAT', tkey, until_, 'FIELDS', 3, 'uk', 'kk', 'ku') end
  else
    if owned then redis.call('DEL', kkey) end
    if hashKept then redis.call('HDEL', tkey, 'uk', 'kk') end
  end
end

-- Ends a task in the terminal state to. Kept: one HSET of state, sc, rev, ku and the extra
-- field/value pairs; the lease field stays and readers ignore it outside LEASED. Not kept: every
-- key of the task is removed, and a key window lives on in the k: string alone. Either way the
-- unique key is settled. A keep window or revision that cannot be read counts as none and 0, so that
-- a corrupt field cannot stop the script after it wrote the hash but before the flush.
local function finish(tkey, id, qid, from, to, at, rev, uk, kk, extra, kept)
  if kk and not tonumber(kk) then kk = nil end
  if kept then
    move(id, qid, from, to, at, at)
    local f = {'state', to, 'sc', at, 'rev', (rev or 0) + 1}
    if kk then f[#f + 1] = 'ku'; f[#f + 1] = at + tonumber(kk) end
    for _, x in ipairs(extra) do f[#f + 1] = x end
    redis.call('HSET', tkey, unpack(f))
  else
    leave(id, qid, from)
    redis.call('UNLINK', tkey, P .. 'd:' .. id, P .. 'st:' .. id, P .. 'f:' .. id)
  end
  finishKey(tkey, id, uk, kk, at, kept)
end

-- The schedule change that rides on a task transition, in the same script run so a crash cannot split
-- them. It does nothing unless the definition's occ field names this task (the definition was
-- replaced, or a newer occurrence took over, or it was deleted); the field is cleared when it applies.
-- A paused definition keeps the next fire time out of the cron zset until it is resumed. An empty
-- next pauses; a next fire time written here is not a triggered one. Returns 1 when it changed the
-- definition, else 0.
local function effect(sid, occ, nextMs)
  if sid == '' then return 0 end
  local ckey = P .. 'cron:' .. sid
  if redis.call('HGET', ckey, 'occ') ~= occ then return 0 end
  redis.call('HDEL', ckey, 'occ')
  if nextMs == '' then
    redis.call('HSET', ckey, 'paused', 1)
    redis.call('ZREM', P .. 'cron', sid)
  else
    redis.call('HSET', ckey, 'next', nextMs)
    redis.call('HDEL', ckey, 'trg')
    if redis.call('HGET', ckey, 'paused') ~= '1' then
      redis.call('ZADD', P .. 'cron', nextMs, sid)
    end
  end
  return 1
end

-- startby only tracks tasks that wait (QUEUED or SCHEDULED). Callers put a task back in with track
-- whenever it returns to a waiting state, and take it out when it leaves one.
local function track(id, sb)
  if sb then zadd(P .. 'startby', sb, id) end
end

-- fields come from ARGV[from..to]. Returns {0} when the id exists, {2, id} when the unique key is
-- held, {1} when stored. A k: string without TTL whose task is gone is stale and is overwritten.
-- A k: string with a TTL that names this id is the kept key of this task, removed since: {0}.
-- The hash and the key are written at once, so a later store in the same call sees them; the zset
-- writes wait for the caller's flush. A task that comes without a created time gets this one.
local function store(id, dueArg, uk, qid, sb, data, from, to, forceScheduled, token, at)
  local tkey = P .. 't:' .. id
  if redis.call('EXISTS', tkey) == 1 then
    if token and redis.call('HGET', tkey, 'wt') == token then return {1, ''} end
    return {0, ''}
  end
  if uk then
    local kkey = P .. 'k:' .. uk
    local holder = redis.call('SET', kkey, id, 'NX', 'GET')
    if holder then
      if redis.call('PTTL', kkey) ~= -1 or redis.call('EXISTS', P .. 't:' .. holder) == 1 then
        if holder == id then return {0, ''} end
        return {2, holder}
      end
      redis.call('SET', kkey, id)
    end
  end
  at = at or now()
  local due = dueArg and tonumber(dueArg) or at
  local state = (forceScheduled or due > at) and 1 or 0
  local fields, tid, created = {}, nil, false
  for i = from, to, 2 do
    fields[#fields + 1] = ARGV[i]
    fields[#fields + 1] = ARGV[i + 1]
    if ARGV[i] == 'ty' then tid = ARGV[i + 1] elseif ARGV[i] == 'created' then created = true end
  end
  if not created then
    fields[#fields + 1] = 'created'
    fields[#fields + 1] = at
  end
  fields[#fields + 1] = 'state'
  fields[#fields + 1] = state
  fields[#fields + 1] = 'due'
  fields[#fields + 1] = due
  fields[#fields + 1] = 'sc'
  fields[#fields + 1] = at
  redis.call('HSET', tkey, unpack(fields))
  if data then redis.call('SET', P .. 'd:' .. id, data) end
  enter(id, qid, state, due, at, tid)
  track(id, sb)
  return {1, ''}
end
`

const luaMergeHeap = `local function before(a, b)
  return a.score < b.score or (a.score == b.score and a.id < b.id)
end
local function push(heap, source)
  local i = #heap + 1
  while i > 1 do
    local parent = math.floor(i / 2)
    if not before(source, heap[parent]) then break end
    heap[i] = heap[parent]
    i = parent
  end
  heap[i] = source
end
local function pop(heap)
  local first, last = heap[1], table.remove(heap)
  if #heap > 0 then
    local i = 1
    while i * 2 <= #heap do
      local child = i * 2
      if child < #heap and before(heap[child + 1], heap[child]) then child = child + 1 end
      if not before(heap[child], last) then break end
      heap[i] = heap[child]
      i = child
    end
    heap[i] = last
  end
  return first
end
`

const luaSucceed = `local at
local function succeed(id, rev, keep, keepPayload)
  local tkey = P .. 't:' .. id
  local v = fence(tkey, rev, 'uk', 'kk')
  if not v then return false end
  local qid, uk, kk = tonumber(v[3]), v[4], v[5]
  at = at or now()
  if keep == '1' then
    finish(tkey, id, qid, 2, 3, at, tonumber(v[1]), uk, kk, {}, true)
    if keepPayload ~= '1' then redis.call('UNLINK', P .. 'd:' .. id) end
  else
    finish(tkey, id, qid, 2, 3, at, tonumber(v[1]), uk, kk, {}, false)
  end
  return true
end
`

const luaScheduleGuard = `local ckey = P .. 'cron:' .. ARGV[2]
if redis.call('EXISTS', ckey) == 0 then return 'NOT_FOUND' end
if ARGV[3] ~= '' and redis.call('HGET', ckey, 'rev') ~= ARGV[3] then return 'STALE' end
`

var (
	scriptEnqueue = newLuaScript(luaPrelude + `local uk = ARGV[4] ~= '' and ARGV[4] or nil
local due = ARGV[3] ~= '' and ARGV[3] or nil
local sb = ARGV[6] ~= '' and ARGV[6] or nil
local data = ARGV[7] == '1' and ARGV[8] or nil
local r = store(ARGV[2], due, uk, ARGV[5], sb, data, 9, #ARGV, false, ARGV[#ARGV])
flush()
return r
`)

	scriptEnqueueAll = newLuaScript(luaPrelude + `local at = now()
local out = {}
local i = 2
while i <= #ARGV do
  local n = tonumber(ARGV[i])
  local uk = ARGV[i + 3] ~= '' and ARGV[i + 3] or nil
  local due = ARGV[i + 2] ~= '' and ARGV[i + 2] or nil
  local sb = ARGV[i + 5] ~= '' and ARGV[i + 5] or nil
  local data = ARGV[i + 6] == '1' and ARGV[i + 7] or nil
  out[#out + 1] = store(ARGV[i + 1], due, uk, ARGV[i + 4], sb, data, i + 8, i + n, false, ARGV[i + n], at)
  i = i + n + 1
end
flush()
return out
`)

	scriptClaim = newLuaScript(luaPrelude + luaMergeHeap + withClaimFieldPositions(
		strings.ReplaceAll(
			strings.ReplaceAll(`local F = {@FIELDS@}
local at = now()
local count = tonumber(ARGV[2])
local lease = at + tonumber(ARGV[3])
local tset = ARGV[5] ~= '' and P .. 'ts:' .. ARGV[5] or nil
if tset then
  local left = redis.call('PTTL', tset)
  if left == -2 then return {-1} end
  if left < @TTL@ / 2 then redis.call('PEXPIRE', tset, @TTL@) end
end
local remaining, result, grants = count, {at}, {}
local function advance(source, size)
  if source.pos > #source.page then
    source.page = redis.call('ZRANGE', source.key, '-inf', at, 'BYSCORE',
      'LIMIT', source.offset, size, 'WITHSCORES')
    source.offset = source.offset + #source.page / 2
    source.pos = 1
  end
  if #source.page == 0 then return false end
  source.id = source.page[source.pos]
  source.score = tonumber(source.page[source.pos + 1])
  source.pos = source.pos + 2
  return true
end
local function claimQueue(g, take)
  if take <= 0 then return 0 end
  if not g.heap then
    g.heap = {}
    local eligible, single = nil, true
    if tset then
      -- a queue without queued tasks costs this one read
      local active = P .. 'active:' .. g.qid
      local waiting = redis.call('SCARD', active)
      if waiting == 0 then return 0 end
      eligible = redis.call('SINTER', active, tset)
      single = #eligible == waiting
    end
    if single then
      -- the runner handles every type that waits here: qa:<qid> is the only source
      local source = {key = P .. 'qa:' .. g.qid, offset = 0, pos = 1, page = {}}
      if advance(source, math.max(1, math.min(64, g.budget, take))) then push(g.heap, source) end
    else
      -- the first page splits the take between the types, so one type needs one ZRANGE
      local first = math.max(1, math.min(64, g.budget, math.ceil(take / math.max(1, #eligible))))
      for _, tid in ipairs(eligible) do
        local source = {key = P .. 'q:' .. g.qid .. ':' .. tid, tid = tid,
          offset = 0, pos = 1, page = {}}
        if advance(source, first) then push(g.heap, source) end
      end
    end
  end
  local size = math.min(count, g.budget, 64)
  if g.pending then
    if g.budget > 0 and advance(g.pending, size) then push(g.heap, g.pending) end
    g.pending = nil
  end
  local got = 0
  while got < take and g.budget > 0 and #g.heap > 0 do
    local source = pop(g.heap)
    local id = source.id
    g.budget = g.budget - 1
    local tkey = P .. 't:' .. id
    local v = redis.call('HMGET', tkey, unpack(F))
    -- an unreadable number must not stop the script after it leased other tasks: such a task is
    -- leased anyway, the store finds the field unreadable and ends the lease, and maintenance ends it
    local sb = v[@sb@] and tonumber(v[@sb@])
    local tid = source.tid or v[@ty@]
    local belongs = v[@state@] == '0' and v[@q@] == g.qid and v[@ty@]
    if not belongs or v[@ty@] ~= tid then
      -- a stale entry: drop it from the zset it was read from, and from qa:<qid> and the zset of the
      -- type its hash names unless it is queued here, where only the entry of the wrong type is stale
      if source.tid then zrem(queueKey(id, g.qid, source.tid), id) end
      if not belongs then
        zrem(P .. 'qa:' .. g.qid, id)
        if v[@ty@] then
          if v[@ty@] ~= source.tid then zrem(queueKey(id, g.qid, v[@ty@]), id) end
        elseif not source.tid then
          -- nothing names the type of this entry, so it goes from every type zset of the queue
          g.types = g.types or redis.call('SMEMBERS', P .. 'active:' .. g.qid)
          for _, t in ipairs(g.types) do zrem(queueKey(id, g.qid, t), id) end
        end
      end
    elseif not (sb and sb <= at) then
      -- a task past its start-by deadline stays queued: maintenance expires it and reports the expiry
      move(id, g.qid, 0, 2, at, lease, tid)
      if v[@sb@] then zrem(P .. 'startby', id) end
      redis.call('HSET', tkey, 'state', 2, 'sc', at, 'rev', (tonumber(v[@rev@]) or 0) + 1,
        'att', (tonumber(v[@att@]) or 0) + 1, 'ca', at, 'lease', lease, 'wid', ARGV[4])
      local entry = {id, redis.call('GET', P .. 'd:' .. id),
        v[@hs@] == '1' and redis.call('GET', P .. 'st:' .. id) or false,
        v[@fc@] == '1' and redis.call('LRANGE', P .. 'f:' .. id, 0, -1) or {}}
      for j = 1, #F do entry[#entry + 1] = v[j] end
      result[#result + 1] = entry
      got = got + 1
      remaining = remaining - 1
    end
    -- the source's next head is only needed if the refill pass returns to this queue
    if got >= take then
      g.pending = source
    elseif g.budget > 0 and advance(source, math.min(count, g.budget, 64)) then
      push(g.heap, source)
    end
  end
  return got
end
for i = 6, #ARGV, 3 do
  local g = {qid = ARGV[i], share = tonumber(ARGV[i + 1]), cap = tonumber(ARGV[i + 2]),
    budget = math.min(count * 4, 1000), got = 0}
  grants[#grants + 1] = g
  if remaining > 0 and g.share > 0 and redis.call('SISMEMBER', P .. 'paused', g.qid) == 0 then
    local take = math.min(g.share, remaining)
    g.got = claimQueue(g, take)
    g.filled = g.got == take
  end
end
for _, g in ipairs(grants) do
  if remaining <= 0 then break end
  if g.filled then claimQueue(g, math.min(g.cap - g.got, remaining)) end
end
flush()
return result
`, "@FIELDS@", quoteLuaFields(claimFields)),
			"@TTL@", strconv.Itoa(typeSetTTLMs),
		),
	))

	scriptTypeSet = newLuaScript(luaPrelude + strings.ReplaceAll(`local key = P .. 'ts:' .. ARGV[2]
for i = 3, #ARGV, 1000 do redis.call('SADD', key, unpack(ARGV, i, math.min(i + 999, #ARGV))) end
redis.call('PEXPIRE', key, @TTL@)
return 1
`, "@TTL@", strconv.Itoa(typeSetTTLMs)))

	scriptQueuedByType = newLuaScript(luaPrelude + `local out = {}
for _, qid in ipairs(redis.call('HVALS', P .. 'reg:queue')) do
  local counts = queuedCounts(qid)
  if #counts > 0 then out[#out + 1] = {qid, counts} end
end
return out
`)

	scriptCounts = newLuaScript(luaPrelude + `local out = {}
for _, qid in ipairs(redis.call('HVALS', P .. 'reg:queue')) do
  local row = {qid, redis.call('ZCARD', P .. 'qa:' .. qid), redis.call('ZCARD', P .. 'sched:' .. qid),
    redis.call('ZCARD', P .. 'idx:2:' .. qid)}
  for state = 3, 6 do
    row[#row + 1] = redis.call('ZCARD', P .. 'idx:' .. state .. ':' .. qid)
  end
  out[#out + 1] = row
end
return out
`)

	scriptEndLeases = newLuaScript(luaPrelude + `local at = ARGV[2]
for i = 4, #ARGV do
  local id = ARGV[i]
  local tkey = P .. 't:' .. id
  local v = redis.call('HMGET', tkey, 'state', 'wid', 'ca')
  if v[1] == '2' and v[2] == ARGV[3] and v[3] == at then
    redis.call('HSET', tkey, 'lease', at)
    zadd(P .. 'leased', tonumber(at), id)
  end
end
flush()
return 0
`)

	scriptRenew = newLuaScript(luaPrelude + `local at = now()
local lease = at + tonumber(ARGV[2])
local out = {}
for i = 3, #ARGV, 2 do
  local id = ARGV[i]
  local tkey = P .. 't:' .. id
  local v = fence(tkey, ARGV[i + 1], 'cra', 'lease')
  local held = v and tonumber(v[5])
  if held and held > at then
    zadd(P .. 'leased', lease, id)
    redis.call('HSET', tkey, 'lease', lease)
    out[#out + 1] = v[4] and 2 or 1
  else
    out[#out + 1] = 0
  end
end
flush()
return out
`)

	scriptAck = newLuaScript(luaPrelude + luaSucceed + `if not succeed(ARGV[2], ARGV[3], ARGV[4], ARGV[5]) then return 0 end
local fx = effect(ARGV[6], ARGV[7], ARGV[8])
flush()
return 1 + fx
`)

	scriptAckAll = newLuaScript(luaPrelude + luaSucceed + `local out = {}
for i = 4, #ARGV, 2 do
  out[#out + 1] = succeed(ARGV[i], ARGV[i + 1], ARGV[2], ARGV[3]) and 1 or 0
end
flush()
return out
`)

	scriptFail = newLuaScript(luaPrelude + strings.ReplaceAll(`local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = fence(tkey, ARGV[3], 'lease', 'att', 'max', 'uk', 'kk', 'sb')
if not v then return 'LOST' end
local at = now()
local held, att, max = tonumber(v[4]), tonumber(v[5]), tonumber(v[6])
if ARGV[6] == '1' and held and held > at then return 'LOST' end
local qid, rev, uk, kk = v[3] or '', tonumber(v[1]), v[7], v[8]
-- no zset of a state can take a task whose queue cannot be read, so it neither waits for a retry nor stays
local placed = tonumber(v[3]) ~= nil
if not placed then
  -- the queue whose index holds it as leased is unknown, so it leaves that index of every queue
  for _, q in ipairs(redis.call('HVALS', P .. 'reg:queue')) do zrem(P .. 'idx:2:' .. q, id) end
end
local fkey = P .. 'f:' .. id
local function record()
  if redis.call('RPUSH', fkey, ARGV[7]) > @MAX@ then redis.call('LTRIM', fkey, -@MAX@, -1) end
end
if ARGV[4] ~= '' and placed and att and max and att < max then
  local retryAt = tonumber(ARGV[4])
  record()
  move(id, qid, 2, 1, at, retryAt)
  redis.call('HSET', tkey, 'state', 1, 'sc', at, 'rev', rev + 1, 'due', retryAt, 'fc', 1)
  redis.call('HDEL', tkey, 'wid')
  track(id, tonumber(v[9]) and v[9])
  flush()
  return 'RETRY'
end
if ARGV[5] == '1' and placed then
  record()
  finish(tkey, id, qid, 2, 4, at, rev, uk, kk, {'fc', 1}, true)
else
  finish(tkey, id, qid, 2, 4, at, rev, uk, kk, {}, false)
end
local fx = effect(ARGV[8], ARGV[9], ARGV[10])
flush()
return fx == 1 and 'DEAD+' or 'DEAD'
`, "@MAX@", strconv.Itoa(maxFailures)))

	scriptReschedule = newLuaScript(luaPrelude + `local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = fence(tkey, ARGV[3], 'att', 'sb')
if not v then return 0 end
local at = now()
local due = tonumber(ARGV[4])
move(id, tonumber(v[3]), 2, 1, at, due)
redis.call('HSET', tkey, 'state', 1, 'sc', at, 'rev', tonumber(v[1]) + 1, 'att', tonumber(v[4]) - 1, 'due', due)
redis.call('HDEL', tkey, 'wid')
track(id, v[5])
flush()
return 1
`)

	scriptUnclaim = newLuaScript(luaPrelude + `local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = fence(tkey, ARGV[3], 'att', 'sb', 'due')
if not v then return 0 end
local at = now()
move(id, tonumber(v[3]), 2, 0, at, tonumber(v[6]))
redis.call('HSET', tkey, 'state', 0, 'sc', at, 'rev', tonumber(v[1]) + 1, 'att', tonumber(v[4]) - 1)
redis.call('HDEL', tkey, 'wid')
track(id, v[5])
flush()
return 1
`)

	scriptWrite = newLuaScript(luaPrelude + `local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = fence(tkey, ARGV[3], 'hs')
if not v then return 0 end
if ARGV[4] == 'steps' then
  if ARGV[5] == '' then
    redis.call('UNLINK', P .. 'st:' .. id)
    if v[4] then redis.call('HDEL', tkey, 'hs') end
  else
    redis.call('SET', P .. 'st:' .. id, string.sub(ARGV[5], 2))
    if not v[4] then redis.call('HSET', tkey, 'hs', 1) end
  end
elseif ARGV[5] == '' then
  redis.call('HDEL', tkey, ARGV[4])
else
  redis.call('HSET', tkey, ARGV[4], string.sub(ARGV[5], 2))
end
return 1
`)

	scriptPromote = newLuaScript(luaPrelude + `local at = now()
local remaining = tonumber(ARGV[2])
local moved = 0
local nextDue = -1
local due = {}
for _, qid in ipairs(redis.call('HVALS', P .. 'reg:queue')) do
  local head = redis.call('ZRANGE', P .. 'sched:' .. qid, 0, 0, 'WITHSCORES')[2]
  if head then
    head = tonumber(head)
    if head <= at then
      due[#due + 1] = {qid = qid, head = head}
    elseif nextDue < 0 or head < nextDue then
      nextDue = head
    end
  end
end
table.sort(due, function(a, b) return a.head < b.head end)
local worked = {}
for _, q in ipairs(due) do
  if remaining > 0 then
    local qid = q.qid
    local skey = P .. 'sched:' .. qid
    worked[#worked + 1] = qid
    local ids = redis.call('ZRANGE', skey, '-inf', at, 'BYSCORE', 'LIMIT', 0, remaining)
    for _, id in ipairs(ids) do
      local tkey = P .. 't:' .. id
      local v = redis.call('HMGET', tkey, 'state', 'due', 'rev', 'ty')
      -- an unreadable due is promoted as due now and an unreadable revision restarts at 1, as a
      -- claim does, so that one corrupt task cannot stop promotion for every queue
      if v[1] == '1' and v[4] then
        move(id, qid, 1, 0, at, tonumber(v[2]) or at, v[4])
        redis.call('HSET', tkey, 'state', 0, 'sc', at, 'rev', (tonumber(v[3]) or 0) + 1)
        moved = moved + 1
      else
        zrem(skey, id)
      end
    end
    remaining = remaining - #ids
  elseif nextDue < 0 or q.head < nextDue then
    nextDue = q.head
  end
end
flush()
for _, qid in ipairs(worked) do
  local head = redis.call('ZRANGE', P .. 'sched:' .. qid, 0, 0, 'WITHSCORES')[2]
  if head and (nextDue < 0 or tonumber(head) < nextDue) then nextDue = tonumber(head) end
end
return {moved, nextDue}
`)

	scriptPurge = newLuaScript(luaPrelude + `local cutoff = now() - tonumber(ARGV[3])
local remaining = tonumber(ARGV[4])
local removed = 0
for _, qid in ipairs(redis.call('HVALS', P .. 'reg:queue')) do
  local ikey = P .. 'idx:' .. ARGV[2] .. ':' .. qid
  while remaining > 0 do
    local ids = redis.call('ZRANGE', ikey, '-inf', cutoff, 'BYSCORE', 'LIMIT', 0, math.min(remaining, 500))
    if #ids == 0 then break end
    for _, id in ipairs(ids) do
      zrem(ikey, id)
      redis.call('UNLINK', P .. 't:' .. id, P .. 'd:' .. id, P .. 'st:' .. id, P .. 'f:' .. id)
    end
    removed = removed + #ids
    remaining = remaining - #ids
    flush()
  end
  if remaining <= 0 then break end
end
return removed
`)

	scriptInit = newLuaScript(`local P = ARGV[1]
local found = redis.call('HGET', P .. 'meta', 'schema')
if found then return found end
if redis.call('EXISTS', P .. 'seq:id', P .. 'seq:worker', P .. 'seq:queue', P .. 'seq:type',
    P .. 'reg:queue', P .. 'reg:type', P .. 'workers', P .. 'crondefs', P .. 'cronrev') > 0 then
  return ''
end
redis.call('HSET', P .. 'meta', 'schema', ARGV[2])
return ARGV[2]
`)

	scriptRegister = newLuaScript(luaPrelude + `local reg = P .. 'reg:' .. ARGV[2]
local id = redis.call('HGET', reg, ARGV[3])
if id then return tonumber(id) end
local seq = P .. 'seq:' .. ARGV[2]
if tonumber(redis.call('GET', seq) or '0') >= 32767 then
  return redis.error_reply('too many ' .. ARGV[2] .. ' names registered (limit 32767)')
end
id = redis.call('INCR', seq)
redis.call('HSET', reg, ARGV[3], id)
return id
`)

	scriptCronPut = newLuaScript(luaPrelude + `local ckey = P .. 'cron:' .. ARGV[2]
local raw = redis.call('HGETALL', ckey)
local existed = #raw > 0
local old, new, fields = {}, {}, {}
for i = 1, #raw, 2 do old[raw[i]] = raw[i + 1] end
for i = 5, #ARGV, 2 do
  new[ARGV[i]] = ARGV[i + 1]
  fields[#fields + 1] = ARGV[i]
  fields[#fields + 1] = ARGV[i + 1]
end
local own = {rev = true, next = true, occ = true, paused = true, trg = true}
local same = existed
for k, v in pairs(new) do
  if same and not own[k] and old[k] ~= v then same = false end
end
for k in pairs(old) do
  if same and not own[k] and new[k] == nil then same = false end
end
local kept, occ = old.next, old.occ
local running = false
local keep = false
if kept and old.cron == new.cron and old.zone == new.zone and old.fd == new.fd then
  local st = occ and redis.call('HGET', P .. 't:' .. occ, 'state')
  running = st and tonumber(st) < 3 or false
  keep = running or tonumber(kept) <= tonumber(ARGV[4])
end
if same and keep and (running or not occ) then return {'UNCHANGED', kept} end
-- counter first, so a counter failure leaves the old definition intact; read back as a string
-- because the INCR reply would pass through a Lua double
redis.call('INCR', P .. 'cronrev')
local rev = redis.call('GET', P .. 'cronrev')
redis.call('DEL', ckey)
redis.call('HSET', ckey, unpack(fields))
local nextFire = keep and kept or ARGV[3]
if running then redis.call('HSET', ckey, 'occ', occ) end
redis.call('HSET', ckey, 'rev', rev, 'next', nextFire)
if keep and old.trg then redis.call('HSET', ckey, 'trg', old.trg) end
if existed then
  if old.paused then redis.call('HSET', ckey, 'paused', old.paused) else redis.call('HDEL', ckey, 'paused') end
end
redis.call('ZADD', P .. 'crondefs', 0, ARGV[2])
if redis.call('HGET', ckey, 'paused') == '1' then
  redis.call('ZREM', P .. 'cron', ARGV[2])
else
  redis.call('ZADD', P .. 'cron', nextFire, ARGV[2])
end
return {existed and 'CHANGED' or 'CREATED', nextFire}
`)

	scriptCronDelete = newLuaScript(luaPrelude + luaScheduleGuard + `redis.call('ZREM', P .. 'cron', ARGV[2])
redis.call('ZREM', P .. 'crondefs', ARGV[2])
redis.call('DEL', ckey)
return 'APPLIED'
`)

	scriptCronCommit = newLuaScript(luaPrelude + `local ckey = P .. 'cron:' .. ARGV[2]
if redis.call('HGET', ckey, 'rev') ~= ARGV[3] then return 0 end
if redis.call('HGET', ckey, 'paused') == '1' then return 0 end
local score = redis.call('ZSCORE', P .. 'cron', ARGV[2])
if not score or tonumber(score) ~= tonumber(ARGV[4]) then return 0 end
local uk = ARGV[7] ~= '' and ARGV[7] or nil
local sb = ARGV[9] ~= '' and ARGV[9] or nil
local data = ARGV[10] == '1' and ARGV[11] or nil
local stored = store(ARGV[6], ARGV[4], uk, ARGV[8], sb, data, 12, #ARGV, true)
if stored[1] == 0 then return 0 end
flush()
if redis.call('HEXISTS', ckey, 'fd') == 1 then
  if stored[1] == 1 then
    redis.call('HSET', ckey, 'occ', ARGV[6])
  elseif stored[1] == 2 and redis.call('HEXISTS', ckey, 'occ') == 0 then
    local holder = redis.call('HMGET', P .. 't:' .. stored[2], 'sid', 'state')
    local open = holder[2] == '0' or holder[2] == '1' or holder[2] == '2'
    if holder[1] == ARGV[2] and open then redis.call('HSET', ckey, 'occ', stored[2]) end
  end
end
redis.call('ZADD', P .. 'cron', ARGV[5], ARGV[2])
redis.call('HSET', ckey, 'next', ARGV[5])
redis.call('HDEL', ckey, 'trg')
return stored[1]
`)

	scriptReclaim = newLuaScript(luaPrelude + strings.ReplaceAll(`local F = {@FIELDS@}
local out = {}
for _, id in ipairs(redis.call('ZRANGE', P .. 'leased', '-inf', now(), 'BYSCORE', 'LIMIT', 0, ARGV[2])) do
  local v = redis.call('HMGET', P .. 't:' .. id, unpack(F))
  local row = {id}
  for j = 1, #F do row[j + 1] = v[j] end
  out[#out + 1] = row
end
return out
`, "@FIELDS@", quoteLuaFields(reclaimFields)))

	scriptRepairRevision = newLuaScript(luaPrelude + `local n = 0
for i = 2, #ARGV do
  local tkey = P .. 't:' .. ARGV[i]
  local v = redis.call('HMGET', tkey, 'rev', 'state')
  local r = tonumber(v[1])
  if v[1] and v[2] == '2' and (not r or r ~= math.floor(r) or r < -2147483648 or r > 2147483647) then
    redis.call('HSET', tkey, 'rev', 0)
    n = n + 1
  end
end
return n
`)

	scriptList = newLuaScript(luaPrelude + luaMergeHeap + `local function follows(a, b)
  for i = 1, math.min(#a, #b) do
    local x, y = string.byte(a, i), string.byte(b, i)
    if x ~= y then return x > y end
  end
  return #a > #b
end
local mode, state, cscore, cmember, limit = ARGV[2], ARGV[3], ARGV[4], ARGV[5], tonumber(ARGV[6])
local qids = {}
for i = 7, #ARGV do qids[#qids + 1] = ARGV[i] end
if #qids == 0 then qids = redis.call('HVALS', P .. 'reg:queue') end
local first = math.min(limit, 2)
local function advance(source)
  if source.pos > #source.page then
    source.page = redis.call('ZRANGE', source.key, source.offset, source.offset + source.size - 1, 'WITHSCORES')
    source.size = math.min(source.size * 2, limit)
    source.offset = source.offset + #source.page / 2
    source.pos = 1
  end
  if #source.page == 0 then return false end
  source.id = source.page[source.pos]
  source.text = source.page[source.pos + 1]
  source.score = tonumber(source.text)
  source.pos = source.pos + 2
  return true
end
local function open(key)
  local source = {key = key, offset = 0, pos = 1, page = {}, size = first}
  if cmember ~= '' then
    local lo = redis.call('ZCOUNT', key, '-inf', '(' .. cscore)
    source.offset = lo
    local page = redis.call('ZRANGE', key, lo, lo + first - 1, 'WITHSCORES')
    if #page > 0 and tonumber(page[2]) == tonumber(cscore) then
      local hi = redis.call('ZCOUNT', key, '-inf', cscore)
      local own = redis.call('ZSCORE', key, cmember)
      if own and tonumber(own) == tonumber(cscore) then
        source.offset = redis.call('ZRANK', key, cmember) + 1
      else
        while lo < hi do
          local mid = math.floor((lo + hi) / 2)
          if follows(redis.call('ZRANGE', key, mid, mid)[1], cmember) then hi = mid else lo = mid + 1 end
        end
        source.offset = lo
      end
    else
      source.page = page
      source.offset = lo + #page / 2
    end
  end
  return source
end
local heap = {}
local function add(key)
  local source = open(key)
  if advance(source) then push(heap, source) end
end
for _, qid in ipairs(qids) do
  if mode == 'q' then
    add(P .. 'qa:' .. qid)
  elseif mode == 's' then
    add(P .. 'sched:' .. qid)
  else
    add(P .. 'idx:' .. state .. ':' .. qid)
  end
end
local out = {}
while #out < limit * 2 and #heap > 0 do
  local source = pop(heap)
  out[#out + 1] = source.id
  out[#out + 1] = source.text
  if advance(source) then push(heap, source) end
end
return out
`)

	scriptExpire = newLuaScript(luaPrelude + `local at = now()
local ids = redis.call('ZRANGE', P .. 'startby', '-inf', at, 'BYSCORE', 'LIMIT', 0, ARGV[2])
local out = {}
for _, id in ipairs(ids) do
  local tkey = P .. 't:' .. id
  local v = redis.call('HMGET', tkey, 'state', 'q', 'rev', 'uk', 'kk', 'ty')
  local state = tonumber(v[1])
  if (state == 0 or state == 1) and v[2] and v[6] then
    finish(tkey, id, v[2], state, 6, at, tonumber(v[3]), v[4], v[5], {}, true)
    out[#out + 1] = id
    out[#out + 1] = tostring(tonumber(v[2]) or 0)
    out[#out + 1] = tostring(tonumber(v[6]) or 0)
  end
  zrem(P .. 'startby', id)
end
flush()
return out
`)

	scriptFinishCancelled = newLuaScript(luaPrelude + `local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = fence(tkey, ARGV[3], 'uk', 'kk', 'cra', 'lease')
if not v then return 0 end
local at = now()
if ARGV[6] == '1' and tonumber(v[7]) > at then return 0 end
local extra = {}
if not v[6] then extra = {'cra', at} end
if ARGV[4] ~= '' then extra[#extra + 1] = 'crs'; extra[#extra + 1] = string.sub(ARGV[4], 2) end
finish(tkey, id, tonumber(v[3]), 2, 5, at, tonumber(v[1]), v[4], v[5], extra, true)
if ARGV[4] == '' then redis.call('HDEL', tkey, 'crs') end
if ARGV[5] ~= '1' then redis.call('UNLINK', P .. 'd:' .. id) end
local fx = effect(ARGV[7], ARGV[8], ARGV[9])
flush()
return 1 + fx
`)

	scriptCancel = newLuaScript(luaPrelude + `local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = redis.call('HMGET', tkey, 'rev', 'state', 'q', 'uk', 'kk')
if not v[1] then return 'NOT_FOUND' end
if v[1] ~= ARGV[3] then return 'STALE' end
local state = tonumber(v[2])
local at = now()
local extra = {'cra', at}
if ARGV[4] ~= '' then extra[3] = 'crs'; extra[4] = string.sub(ARGV[4], 2) end
if ARGV[4] == '' and (state == 0 or state == 1 or state == 2) then redis.call('HDEL', tkey, 'crs') end
if state == 0 or state == 1 then
  finish(tkey, id, v[3], state, 5, at, tonumber(v[1]), v[4], v[5], extra, true)
  zrem(P .. 'startby', id)
  local fx = effect(ARGV[5], ARGV[6], ARGV[7])
  flush()
  return fx == 1 and 'CANCELLED+' or 'CANCELLED'
elseif state == 2 then
  redis.call('HSET', tkey, unpack(extra))
  return 'REQUESTED'
end
if state and state >= 3 then return 'FINISHED' end
return 'STALE'
`)

	scriptRetry = newLuaScript(luaPrelude + `local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = redis.call('HMGET', tkey, 'rev', 'state', 'q', 'uk', 'kk')
if not v[1] then return 'NOT_FOUND' end
if v[1] ~= ARGV[3] then return 'STALE' end
local state = tonumber(v[2])
if state < 4 or state > 6 then return 'NOT_RETRYABLE' end
local at = now()
local f = {'state', 0, 'sc', at, 'rev', tonumber(v[1]) + 1, 'due', at, 'att', 0}
if v[4] then
  local kkey = P .. 'k:' .. v[4]
  local holder = redis.call('SET', kkey, id, 'NX', 'GET')
  if holder then
    if holder ~= id and (redis.call('PTTL', kkey) ~= -1 or redis.call('EXISTS', P .. 't:' .. holder) == 1) then
      return 'KEY_HELD'
    end
    redis.call('SET', kkey, id)
  end
  f[#f + 1] = 'uk'; f[#f + 1] = v[4]
  if v[5] then f[#f + 1] = 'kk'; f[#f + 1] = v[5] end
else
  redis.call('HDEL', tkey, 'kk')
end
move(id, v[3], state, 0, at, at)
zrem(P .. 'startby', id)
redis.call('HSET', tkey, unpack(f))
redis.call('HDEL', tkey, 'wid', 'lease', 'cra', 'crs', 'ku', 'sb')
flush()
return 'RETRIED'
`)

	scriptDelete = newLuaScript(luaPrelude + `local id = ARGV[2]
local tkey = P .. 't:' .. id
local v = redis.call('HMGET', tkey, 'rev', 'state', 'q', 'uk')
if not v[1] then return 'NOT_FOUND' end
if v[1] ~= ARGV[3] then return 'STALE' end
local state = tonumber(v[2])
if state == 2 then return 'LEASED' end
-- with an unreadable state or queue the zset entry is left behind; every reader drops an entry whose
-- hash is gone
if state and v[3] then leave(id, v[3], state) end
zrem(P .. 'startby', id)
if v[4] then
  local kkey = P .. 'k:' .. v[4]
  if redis.call('GET', kkey) == id then redis.call('DEL', kkey) end
end
redis.call('UNLINK', tkey, P .. 'd:' .. id, P .. 'st:' .. id, P .. 'f:' .. id)
local fx = effect(ARGV[4], ARGV[5], ARGV[6])
flush()
return fx == 1 and 'DELETED+' or 'DELETED'
`)

	scriptRunnerRegister = newLuaScript(luaPrelude + `local id = redis.call('INCR', P .. 'seq:worker')
local at = now()
redis.call('HSET', P .. 'w:' .. id, 'label', ARGV[2], 'started', at, 'seen', at, 'running', 0, 'accepting', 1,
  'queues', ARGV[3], 'types', ARGV[4])
redis.call('ZADD', P .. 'workers', at, id)
return id
`)

	scriptHeartbeat = newLuaScript(luaPrelude + `local id = ARGV[2]
local key = P .. 'w:' .. id
local at = now()
if redis.call('EXISTS', key) == 0 then
  redis.call('HSET', key, 'label', ARGV[5], 'started', at, 'queues', ARGV[6], 'types', ARGV[7])
end
redis.call('HSET', key, 'seen', at, 'running', ARGV[3], 'accepting', ARGV[4])
redis.call('ZADD', P .. 'workers', at, id)
return 1
`)

	scriptPurgeRunners = newLuaScript(luaPrelude + `local ids = redis.call('ZRANGE', P .. 'workers', '-inf', '(' .. (now() - tonumber(ARGV[2])), 'BYSCORE',
  'LIMIT', 0, tonumber(ARGV[3]))
if #ids > 0 then
  local keys = {}
  for i, id in ipairs(ids) do keys[i] = P .. 'w:' .. id end
  redis.call('UNLINK', unpack(keys))
  redis.call('ZREM', P .. 'workers', unpack(ids))
end
return #ids
`)

	scriptPauseQueue = newLuaScript(luaPrelude + `local id = tonumber(ARGV[2])
if id < 1 or id > tonumber(redis.call('GET', P .. 'seq:queue') or '0') then return 0 end
redis.call('SADD', P .. 'paused', ARGV[2])
return 1
`)

	scriptCronPause = newLuaScript(luaPrelude + luaScheduleGuard + `redis.call('HSET', ckey, 'paused', 1)
redis.call('ZREM', P .. 'cron', ARGV[2])
return 'APPLIED'
`)

	scriptCronResume = newLuaScript(luaPrelude + luaScheduleGuard + `if redis.call('HGET', ckey, 'paused') ~= '1' then return 'APPLIED' end
redis.call('HDEL', ckey, 'paused')
if ARGV[4] ~= '' then
  local occ = redis.call('HGET', ckey, 'occ')
  local st = occ and redis.call('HGET', P .. 't:' .. occ, 'state')
  if not (st and tonumber(st) < 3) then
    redis.call('INCR', P .. 'cronrev')
    redis.call('HSET', ckey, 'next', ARGV[4], 'rev', redis.call('GET', P .. 'cronrev'))
    redis.call('HDEL', ckey, 'trg')
  end
end
redis.call('ZADD', P .. 'cron', redis.call('HGET', ckey, 'next'), ARGV[2])
return 'APPLIED'
`)

	scriptCronTrigger = newLuaScript(luaPrelude + luaScheduleGuard + `redis.call('INCR', P .. 'cronrev')
redis.call('HSET', ckey, 'next', ARGV[4], 'rev', redis.call('GET', P .. 'cronrev'), 'trg', 1)
redis.call('HDEL', ckey, 'occ')
if redis.call('HGET', ckey, 'paused') ~= '1' then
  redis.call('ZADD', P .. 'cron', ARGV[4], ARGV[2])
end
return 'APPLIED'
`)

	scriptCronAdvance = newLuaScript(luaPrelude + `local ckey = P .. 'cron:' .. ARGV[2]
if redis.call('HGET', ckey, 'rev') ~= ARGV[3] then return 0 end
if redis.call('HGET', ckey, 'paused') == '1' then return 0 end
if tonumber(redis.call('HGET', ckey, 'next')) ~= tonumber(ARGV[4]) then return 0 end
redis.call('HSET', ckey, 'next', ARGV[5])
redis.call('HDEL', ckey, 'trg')
redis.call('ZADD', P .. 'cron', ARGV[5], ARGV[2])
return 1
`)
)

// scriptRunner runs Lua scripts by SHA-1 and falls back to EVAL on NOSCRIPT.
// Each call declares one routing key carrying the namespace hash tag and prepends the namespace prefix to ARGV.
type scriptRunner struct {
	client  goredis.UniversalClient
	routing []string
	prefix  string
}

func newScriptRunner(client goredis.UniversalClient, routingKey, prefix string) *scriptRunner {
	return &scriptRunner{
		client:  client,
		routing: []string{routingKey},
		prefix:  prefix,
	}
}

func (r *scriptRunner) run(ctx context.Context, script luaScript, args []string) (any, error) {
	full := r.withPrefix(args)
	val, err := r.client.EvalSha(ctx, script.sha, r.routing, full...).Result()
	if err != nil && goredis.HasErrorPrefix(err, "NOSCRIPT") {
		val, err = r.client.Eval(ctx, script.src, r.routing, full...).Result()
	}
	return val, err
}

// runAll sends all calls in one pipelined round trip, falling back to EVAL for any calls rejected with NOSCRIPT.
func (r *scriptRunner) runAll(ctx context.Context, script luaScript, calls [][]string) ([]any, error) {
	if len(calls) == 0 {
		return nil, nil
	}
	results := make([]any, len(calls))
	indexes := make([]int, len(calls))
	for i := range calls {
		indexes[i] = i
	}
	missing, err := r.pipeline(ctx, script.sha, calls, indexes, results)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		// EVAL on the first missing call executes it and caches the script on the routing slot.
		first := missing[0]
		val, err := r.client.Eval(ctx, script.src, r.routing, r.withPrefix(calls[first])...).Result()
		if err != nil {
			return nil, err
		}
		results[first] = val
		if len(missing) > 1 {
			stillMissing, err := r.pipeline(ctx, script.sha, calls, missing[1:], results)
			if err != nil {
				return nil, err
			}
			for _, idx := range stillMissing {
				val, err := r.run(ctx, script, calls[idx])
				if err != nil {
					return nil, err
				}
				results[idx] = val
			}
		}
	}
	return results, nil
}

func (r *scriptRunner) pipeline(ctx context.Context, sha string, calls [][]string, indexes []int, results []any) ([]int, error) {
	pipe := r.client.Pipeline()
	cmds := make([]*goredis.Cmd, len(indexes))
	for k, idx := range indexes {
		cmds[k] = pipe.EvalSha(ctx, sha, r.routing, r.withPrefix(calls[idx])...)
	}
	_, execErr := pipe.Exec(ctx)
	var missing []int
	for k, idx := range indexes {
		cmdErr := cmds[k].Err()
		if cmdErr == nil {
			results[idx] = cmds[k].Val()
			continue
		}
		if goredis.HasErrorPrefix(cmdErr, "NOSCRIPT") {
			missing = append(missing, idx)
			continue
		}
		return nil, cmdErr
	}
	if execErr != nil && len(missing) == 0 {
		return nil, execErr
	}
	return missing, nil
}

func (r *scriptRunner) withPrefix(args []string) []any {
	full := make([]any, len(args)+1)
	full[0] = r.prefix
	for i, a := range args {
		full[i+1] = a
	}
	return full
}
