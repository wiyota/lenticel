-- Carries commands out behind the fence, and records their replies if a turn is open.
-- ARGV: generation key, generation, journal key, turn or 0, its trigger, field of the
-- record, "one" or "all", database, and for each command: how to carry it out (see
-- `carry_out`), how many words, the words.
local FIRST_COMMAND = 9
redis.call('SELECT', 0)
local owner = tonumber(redis.call('GET', ARGV[1]) or 0)
if owner > tonumber(ARGV[2]) then
  return {err = 'LENTICELFENCED another generation owns the Plot'}
elseif owner < tonumber(ARGV[2]) then
  redis.call('SET', ARGV[1], ARGV[2])
end

local journal, turn, trigger, field = ARGV[3], tonumber(ARGV[4]), ARGV[5], ARGV[6]
if turn > 0 then
  local stored = redis.call('HMGET', journal, 'turn', 'trigger')
  local current = tonumber(stored[1] or 0)
  if turn < current then
    -- A command of an earlier turn that arrives late.
    turn = 0
  elseif turn > current or stored[2] ~= trigger then
    redis.call('DEL', journal)
  else
    local known = redis.call('HGET', journal, field)
    if known then return cmsgpack.unpack(known) end
  end
end

local function reply_of(value)
  if value == nil then return false end
  if type(value) == 'table' and value.err then return {err = value.err} end
  return value
end

local function run_script(script, from, to)
  local keys, args, count = {}, {}, tonumber(ARGV[from]) or 0
  for at = from + 1, to do
    if at - from <= count then keys[#keys + 1] = ARGV[at] else args[#args + 1] = ARGV[at] end
  end
  local done, value = pcall(theirs[script], keys, args)
  if done or type(value) == 'table' then return value end
  value = tostring(value)
  return {err = value:match('^%u%u[%u%d]* ') and value or 'ERR ' .. value}
end

-- Numbers are strings in version 2 of the protocol.
local function with_numbers(value)
  if type(value) == 'table' then
    for at = 1, #value do value[at] = with_numbers(value[at]) end
    return value
  end
  local number = type(value) == 'string' and tonumber(value)
  return number and {double = number} or value
end

-- `how` is the number of a script, or the form of the reply. Version 3 of the protocol tells
-- types apart, but here it loses every element of an array after one that has no value.
local function carry_out(how, from, to)
  if tonumber(how) then return run_script(tonumber(how), from, to) end
  if how == 'typed' then redis.setresp(3) end
  local value = redis.pcall(unpack(ARGV, from, to))
  if how == 'typed' then redis.setresp(2) end
  if how == 'numbers' then return with_numbers(value) end
  return value
end

redis.call('SELECT', ARGV[8])
local at, replies = FIRST_COMMAND, {}
while ARGV[at] do
  local from, to = at + 2, at + 1 + tonumber(ARGV[at + 1])
  replies[#replies + 1] = reply_of(carry_out(ARGV[at], from, to))
  at = to + 1
end
local reply = replies
if ARGV[7] == 'one' then reply = replies[1] end

if turn > 0 then
  redis.call('SELECT', 0)
  local record = cmsgpack.pack(reply)
  redis.call('HSET', journal, 'turn', ARGV[4], 'trigger', trigger, field, record)
  -- Reads the record, so that a map has the same order now as when the turn runs again.
  reply = cmsgpack.unpack(record)
end
return reply
