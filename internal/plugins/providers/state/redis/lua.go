/*
Copyright (c) 2022 RaptorML authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package redis

import (
	"context"
	"github.com/go-redis/redis/v8"
	"github.com/raptor-ml/raptor/api"
)

type redisScripts []*redis.Script

func (rs redisScripts) Load(scripter redis.Scripter) error {
	for _, s := range rs {
		if err := s.Load(context.Background(), scripter).Err(); err != nil {
			return err
		}
	}
	return nil
}

var scripts = redisScripts{luaHMax, luaHMin, luaMax, luaMaxExpAt, luaCASPrimitive}

// casWriteRejected is returned by the Go wrapper when the CAS script declines an outdated write.
var casWriteRejected = api.ErrStaleWrite

// luaCASPrimitive performs a compare-and-swap primitive write together with an atomic
// historical-version rotation in a single server-side round trip.
//
// Contract:
//   - KEYS[1]: the live (version 0) primitive key
//   - ARGV[1]: incoming timestamp in Unix microseconds
//   - ARGV[2]: staleness TTL in milliseconds for the live key (<=0 means persist)
//   - ARGV[3]: number of historical versions to retain (0 disables rotation)
//   - ARGV[4]: per-version TTL in milliseconds (0 means persist retained versions)
//   - ARGV[5]: operation: "set" (scalar) | "setlist" (replace list) | "append" | "incr"
//   - ARGV[6]: the scalar value, OR the first list element for "append"/"setlist"
//   - ARGV[7..]: remaining list elements (only for list operations with multiple elements)
//
// Returns 1 when the write was applied and 0 when it was rejected because a value with a
// newer (or equal) timestamp is already stored. Version rotation is part of the same atomic
// unit, so interleaved writes can never make version N point at the wrong write batch.
var luaCASPrimitive = redis.NewScript(`
local key = KEYS[1]
local num = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local keep = tonumber(ARGV[3])
local over = tonumber(ARGV[4])
local op = ARGV[5]

local tsKey = key .. ':ts'
local current = redis.call('GET', tsKey)
if current and num <= tonumber(current) then
  -- A value with a newer or equal timestamp is already stored; reject the stale write.
  return 0
end

-- Atomically rotate retained historical versions (live -> 1, 1 -> 2, ...).
-- Running the loop before overwriting the live key keeps every COPY source present.
-- The live value key has no "/0" suffix (see primitiveKey); only versioned keys do.
-- Both the value and its ":ts" sibling are copied so version N keeps the timestamp of the
-- write that produced it rather than inheriting the current write's timestamp.
if keep > 0 then
  for i = keep, 1, -1 do
    local oldK
    if i == 1 then
      oldK = key
    else
      oldK = key .. '/' .. (i - 1)
    end
    local newK = key .. '/' .. i
    redis.call('COPY', oldK, newK, 'DB', 0, 'REPLACE')
    redis.call('COPY', oldK .. ':ts', newK .. ':ts', 'DB', 0, 'REPLACE')
    if over > 0 then
      redis.call('PEXPIRE', newK, over * i)
      redis.call('PEXPIRE', newK .. ':ts', over * i)
    else
      redis.call('PERSIST', newK)
      redis.call('PERSIST', newK .. ':ts')
    end
  end
end

if op == 'set' then
  -- Scalar replacement: store a plain string value.
  redis.call('SET', key, ARGV[6])
elseif op == 'setlist' then
  -- Whole-list replacement: clear first, then push every element. A single sentinel element
  -- means "replace with an empty list": the DEL already happened and nothing is pushed.
  redis.call('DEL', key)
  if not (ARGV[6] == '__raptor_empty_list__' and #ARGV == 6) then
    for i = 6, #ARGV do
      redis.call('RPUSH', key, ARGV[i])
    end
  end
elseif op == 'append' then
  for i = 6, #ARGV do
    redis.call('RPUSH', key, ARGV[i])
  end
elseif op == 'incr' then
  redis.call('INCRBYFLOAT', key, ARGV[6])
end

if ttl > 0 then
  redis.call('PEXPIRE', key, ttl)
else
  redis.call('PERSIST', key)
end
redis.call('SET', tsKey, num)
if ttl > 0 then
  redis.call('PEXPIRE', tsKey, ttl)
end
return 1
`)

// luaHMin doing an atomic MIN operation on a given Hash's Field
// Arguments:
//   - KEYS[1] - Hash Key
//   - KEYS[2] - Field key
//   - ARGV[1] - Numeric Value
//
// Returns 1 if there was a change or 0 if not
var luaHMin = redis.NewScript(`
local key = KEYS[1]
local field = KEYS[2]
local num = tonumber(ARGV[1])

local value = redis.call('HGET', key, field)
if not value or num < tonumber(value) then
  return redis.call('HSET', key, field, num)
end

return 0
`)

// luaHMax doing an atomic MAX operation on a given Hash's Field
// Arguments:
//   - KEYS[1] - Hash Key
//   - KEYS[2] - Field key
//   - ARGV[1] - Numeric Value
//
// Returns 1 if there was a change or 0 if not
var luaHMax = redis.NewScript(`
local key = KEYS[1]
local field = KEYS[2]
local num = tonumber(ARGV[1])

local value = redis.call('HGET', key, field)
if not value or num > tonumber(value) then
  return redis.call('HSET', key, field, num)
end

return 0
`)

// luaMax doing an atomic MAX operation on a regular key
// Arguments:
//   - KEYS[1] - Key
//   - ARGV[1] - Numeric Value
//   - ARGV[2] - Optional expiration
//
// Returns 1 if there was a change or 0 if not
var luaMax = redis.NewScript(`
local key = KEYS[1]
local num = tonumber(ARGV[1])
local ttl = ARGV[2]

local value = redis.call('GET', key)
if not value or num > tonumber(value) then
  if not not ttl then
    local dur = tonumber(ttl)
    if dur > 0 or dur == -1 then
      return redis.call('SET', key, num, 'PX', ttl)
    end
  end
  return redis.call('SET', key, num)
end

return 0
`)

// luaMaxExpAt doing an atomic MAX operation on a regular key
// Arguments:
//   - KEYS[1] - Key
//   - ARGV[1] - Numeric Value
//   - ARGV[2] - ExpireAt
//
// Returns 1 if there was a change or 0 if not
var luaMaxExpAt = redis.NewScript(`
local key = KEYS[1]
local num = tonumber(ARGV[1])
local xat = ARGV[2]

local value = redis.call('GET', key)
if not value or num > tonumber(value) then
  redis.call('SET', key, num, 'PXAT', xat)
end

return 0
`)
