package auth

import "github.com/redis/go-redis/v9"

// All time decisions use the Redis primary's clock. Only the verifier hashes
// travel to Redis. Every key a script can touch is declared by its caller.
const clock = `
local t = redis.call('TIME')
local now = t[1]*1000 + math.floor(t[2]/1000)
`

var takeQuota = redis.NewScript(`
for i,key in ipairs(KEYS) do
  if tonumber(redis.call('GET',key) or '0') >= tonumber(ARGV[i]) then return 0 end
end
for _,key in ipairs(KEYS) do
  if redis.call('INCR',key) == 1 then redis.call('PEXPIRE',key,60000) end
end
return 1
`)

// A fresh random generation fences disabled accounts even after re-enabling.
// The old device pointer is read optimistically and checked again here so
// two concurrent logins can never leave two valid sessions on one device.
var issue = redis.NewScript(clock + `
local users, credential, device, index, session, previous = unpack(KEYS)
local uid, sid, did, name, password, generation, old, access, refresh = unpack(ARGV)
if password ~= '' then
  if redis.call('EXISTS',credential) == 1 then return {'taken'} end
else
  generation = redis.call('HGET',users,uid)
  if not generation or #generation ~= 32 or not string.match(generation,'^[a-f0-9]+$')
     or redis.call('HGET',credential,'uid') ~= uid then
    return {'disabled'}
  end
end
if (redis.call('GET',device) or '') ~= old then return {'retry'} end
local expires = now + tonumber(ARGV[10])
local deadline = now + tonumber(ARGV[11])
local last = redis.call('ZREVRANGE',index,0,0,'WITHSCORES')
if password ~= '' then
  redis.call('HSET',credential,'uid',uid,'password',password)
  redis.call('HSET',users,uid,generation)
end
if old ~= '' then
  redis.call('DEL',previous)
  redis.call('ZREM',index,old)
end
redis.call('ZREMRANGEBYSCORE',index,'-inf',now)
redis.call('ZADD',index,deadline,sid)
redis.call('PEXPIREAT',index,math.max(deadline,tonumber(last[2]) or 0))
redis.call('SET',device,sid,'PXAT',deadline)
redis.call('HSET',session,'uid',uid,'device',did,'name',name,'created',now,
  'generation',generation,'expires',expires,'deadline',deadline,'access',access,'refresh',refresh)
redis.call('PEXPIREAT',session,deadline)
return {'ok',expires,deadline}
`)

// Both tokens rotate in the same operation. Refresh never extends the
// original device lifetime or revives a revoked or replaced session.
var rotate = redis.NewScript(clock + `
local session = KEYS[2]
local uid, gen, refresh, deadline = unpack(redis.call('HMGET',session,'uid','generation','refresh','deadline'))
if not uid or not gen or #gen ~= 32 or not string.match(gen,'^[a-f0-9]+$') or refresh ~= ARGV[1] or tonumber(deadline) <= now
   or redis.call('HGET',KEYS[1],uid) ~= gen then return {} end
local expires = math.min(tonumber(deadline),now+tonumber(ARGV[4]))
redis.call('HSET',session,'access',ARGV[2],'refresh',ARGV[3],'expires',expires)
return {uid,expires,tonumber(deadline)}
`)

// A single atomic read for up to 256 sessions. Only CheckSession (a private
// RPC for a long running invocation) may bind a known session to a UID
// instead of presenting a bearer token.
var validate = redis.NewScript(clock + `
local out = {}
for i=2,#KEYS do
  local uid, gen, expires, access, device = unpack(redis.call('HMGET',KEYS[i],
    'uid','generation','expires','access','device'))
  local ok = uid and gen and #gen == 32 and string.match(gen,'^[a-f0-9]+$') and device and expires and tonumber(expires)>now
    and ((ARGV[1] == '' and access == ARGV[i]) or (ARGV[1] ~= '' and uid == ARGV[1]))
    and redis.call('HGET',KEYS[1],uid) == gen
  out[#out+1] = ok and uid or ''
  out[#out+1] = ok and device or ''
end
return out
`)

var revoke = redis.NewScript(`
if redis.call('HGET',KEYS[1],'uid') ~= ARGV[1] then return 0 end
redis.call('DEL',KEYS[1])
redis.call('ZREM',KEYS[2],ARGV[2])
if redis.call('GET',KEYS[3]) == ARGV[2] then redis.call('DEL',KEYS[3]) end
return 1
`)

var setEnabled = redis.NewScript(`
local current = redis.call('HGET',KEYS[1],ARGV[1])
if not current then return -1 end
if (current == '-') == (ARGV[2] == '-') then return 0 end
redis.call('HSET',KEYS[1],ARGV[1],ARGV[2])
return 1
`)
