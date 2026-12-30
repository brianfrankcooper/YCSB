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

local space = box.schema.space.create('ycsb', {
   if_not_exists = true,
   format = {
      {name = 'key', type = 'string'},
      {name = 'bucket_id', type = 'unsigned'},
      {name = 'fields', type = 'map'},
   },
})
space:create_index('primary', {parts = {'key'}, if_not_exists = true})
space:create_index('bucket_id', {parts = {'bucket_id'}, unique = false, if_not_exists = true})
