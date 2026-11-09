# Copyright (c) 2022-2026, Battelle Memorial Institute
# All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
# compliance with the License. You may obtain a copy of the License at
# http://www.apache.org/licenses/LICENSE-2.0 or in the LICENSE file at the root of the repository. See the
# NOTICE file there for the United States Government disclaimer.
#
# Unless required by applicable law or agreed to in writing, software distributed under the License is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and limitations under the License.

"""VOLTTRON agent that runs a TENT transactive node. HOST_KEYS and strip_host_keys (the agent's own configuration keys)
are importable without the platform; everything else needs volttron."""
from transactive_node.host_keys import HOST_KEYS, strip_host_keys

__all__ = ['HOST_KEYS', 'strip_host_keys']
