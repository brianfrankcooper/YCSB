-- Copyright (c) 2026 YCSB contributors. All rights reserved.
--
-- Licensed under the Apache License, Version 2.0 (the "License"); you
-- may not use this file except in compliance with the License. You
-- may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
-- implied. See the License for the specific language governing
-- permissions and limitations under the License. See accompanying
-- LICENSE file.

local fiber = require('fiber')
local log = require('log')
local vshard = require('vshard')

-- The storages may start later than the router.
while true do
   local ok, err = vshard.router.bootstrap({if_not_bootstrapped = true})
   if ok then
      break
   end
   log.info('Waiting for the storages: %s', err)
   fiber.sleep(0.5)
end
