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

"""The configuration keys the TransactiveNodeAgent owns.

A node configuration is one document, but two readers consume it: TENT builds the node from it, and the agent reads the
keys that describe the node's transport on the message bus. TENT's configuration models reject keys they do not know,
so the agent takes its own keys out before TENT sees the document. HOST_KEYS is the one statement of which keys those
are; the agent's own popping goes through strip_host_keys, and tools that validate a node configuration with TENT's
models (tent-analysis) strip the same keys first. This module imports nothing from the platform, so it can be imported
wherever the agent package is installed.
"""
from collections.abc import Mapping
from copy import deepcopy
from types import MappingProxyType

__all__ = ['HOST_KEYS', 'strip_host_keys']

HOST_KEYS: Mapping[str, frozenset[str]] = MappingProxyType({
    # Top-level keys of the node configuration.
    '': frozenset({
        'db_topic',                 # root of the message-bus topics the agent derives
        'subscribe_all_platforms',  # subscribe across the federation's platforms
        'topics',                   # subscribe key -> topic
        'slow_iteration_warning',   # [s] state-machine iteration length that is logged as slow
    }),
    # Keys of the entries of a node list (list name -> keys).
    'neighbors': frozenset({
        'sender',                   # identity the platform must present for this neighbor's signals
    }),
})


def strip_host_keys(configuration: Mapping) -> tuple[dict, dict]:
    """
    Split a node configuration into what TENT reads and what the agent reads.

    Returns ``(tent_configuration, host_values)``: a deep copy of `configuration` without any HOST_KEYS key, and the
    values taken out as ``{'': {key: value, ...}, 'neighbors': {entry name: {key: value, ...}, ...}}`` (only the keys
    that were present). Nothing else is removed or changed, so a key that is neither TENT's nor the agent's still
    reaches TENT and is rejected there.
    """
    if not isinstance(configuration, Mapping):
        raise TypeError(f'A node configuration is a mapping, not {type(configuration).__name__}.')
    remaining = deepcopy(dict(configuration))
    host_values: dict = {'': {}}
    for key in HOST_KEYS['']:
        if key in remaining:
            host_values[''][key] = remaining.pop(key)
    for list_name, keys in HOST_KEYS.items():
        if not list_name:
            continue
        host_values[list_name] = {}
        for entry in remaining.get(list_name) or []:
            if not isinstance(entry, dict):
                continue
            taken = {key: entry.pop(key) for key in keys if key in entry}
            if taken:
                host_values[list_name][entry.get('name')] = taken
    return remaining, host_values
