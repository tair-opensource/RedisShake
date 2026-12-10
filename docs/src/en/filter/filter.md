---
outline: deep
---
# Built-in Filter Rules

RedisShake evaluates filter rules after commands are parsed but before anything is sent to the destination. The filter therefore controls which commands ever leave RedisShake, and only the commands that pass this stage are eligible for further processing by the optional [function](./function.md) hook.

## Where filtering happens

```
source reader  -->  filter rules  -->  (optional Lua function)  -->  writer / target
```

* Commands enter the filter after RedisShake has parsed the RESP payload from the reader. At this point the request is already considered valid and would be forwarded if no filters were configured.
* Filtering happens before any other transformation stage, so blocked commands never reach the optional Lua function or the writer.
* The stage operates on the same command representation that writers use, which keeps behaviour consistent for all readers.

## How Filter Evaluation Works

1. **Block rules run first.** If a key, hash slot, database, command, or command group matches a `block_*` rule, the entire entry is dropped immediately.
2. **Allow lists are optional.** When no `allow_*` rule is configured for a category, everything is permitted by default. As soon as you define an allow list, only the explicitly listed items will pass.
3. **Multi-key consistency.** Commands with multiple keys (for example, `MSET`) must either pass for all keys or the entry is discarded. RedisShake also emits logs when a mixed result is detected to help you troubleshoot your patterns.

Combining allow and block lists lets you quickly express exceptions such as “allow user keys except temporary cache variants.” Block rules take precedence, so avoid listing the same pattern in both allow and block lists.

## Key Filtering

RedisShake supports filtering by key names, prefixes, suffixes, and regular expressions. For example:

```toml
[filter]
allow_keys = ["user:1001", "product:2001"]          # allow-listed key names
allow_key_prefix = ["user:", "product:"]             # allow-listed key prefixes
allow_key_suffix = [":active", ":valid"]             # allow-listed key suffixes
allow_key_regex = [":\\d{11}:"]                     # allow-listed key regex (11-digit phone numbers)
block_keys = ["temp:1001", "cache:2001"]              # block-listed key names
block_key_prefix = ["temp:", "cache:"]                # block-listed key prefixes
block_key_suffix = [":tmp", ":old"]                  # block-listed key suffixes
block_key_regex = [":test:\\d{11}:"]                # block-listed key regex with "test" prefix
```

Regular expressions follow Go’s syntax. Escape backslashes carefully when writing inline TOML strings. Regex support allows complex tenant-isolation scenarios, such as filtering phone numbers or shard identifiers.

## Database Filtering

Limit synchronization to specific logical databases or skip known noisy ones:

```toml
[filter]
allow_db = [0, 1, 2]
block_db = [3, 4, 5]
```

If neither `allow_db` nor `block_db` is set, all databases are synchronized.

## Command and Command-Group Filtering

Restrict the traffic by command name or by the Redis command group. This is useful when the destination lacks support for scripting or cluster administration commands.

```toml
[filter]
allow_command = ["GET", "SET"]
block_command = ["DEL", "FLUSHDB"]

allow_command_group = ["STRING", "HASH"]
block_command_group = ["SCRIPTING", "PUBSUB"]
```

Command groups follow the [Redis command key specifications](https://redis.io/docs/reference/key-specs/). Use groups to efficiently exclude entire data structures (for example, block `SCRIPTING` to avoid unsupported Lua scripts when synchronizing to a cluster).

## Slot Filtering

Every key belongs to one of the 16,384 Redis Cluster hash slots. RedisShake calculates the slot the same way Redis Cluster does: `CRC16(key) mod 16384`, using only the part inside `{...}` when the key has a hash tag. Slot filtering therefore also works when the source is a standalone instance.

```toml
[filter]
allow_slot = ["0-5460"]          # only keys in slots 0–5460
block_slot = ["100", "200-299"]  # but skip slot 100 and slots 200–299
```

* Each entry is a string holding a single slot (`"100"`) or an inclusive range (`"0-5460"`). Slots must be between 0 and 16383, and a range must not start after it ends. An invalid value makes RedisShake exit with an error.
* A key passes when its slot is in `allow_slot` (if set) and not in `block_slot`.
* Slot rules are checked before all other filter rules.
* A multi-key command passes only if the slots of all its keys pass. Mixed results are logged and the command is dropped. Keys that share a hash tag always share a slot.
* Commands without keys, such as `FLUSHALL`, `FLUSHDB`, or `PING`, are not affected by slot rules. Use `block_command` if they must not reach the destination.

A common use is splitting one large migration across several RedisShake instances, each with its own `allow_slot` range, or moving only the slots owned by one shard:

```toml
# instance A
[filter]
allow_slot = ["0-8191"]

# instance B
[filter]
allow_slot = ["8192-16383"]
```

Each instance still reads the whole source. Slot rules reduce what is written to the destination, not what is read from the source.

## Configuration Reference

| Option | Type | Description |
| --- | --- | --- |
| `allow_keys` / `block_keys` | `[]string` | Exact key names to allow or block. |
| `allow_key_prefix` / `block_key_prefix` | `[]string` | Filter keys by prefix. |
| `allow_key_suffix` / `block_key_suffix` | `[]string` | Filter keys by suffix. |
| `allow_key_regex` / `block_key_regex` | `[]string` | Regular expressions evaluated against the full key. |
| `allow_slot` / `block_slot` | `[]string` | Redis Cluster hash slots, as single slots (`"100"`) or inclusive ranges (`"0-5460"`) within 0–16383. |
| `allow_db` / `block_db` | `[]int` | Logical database numbers to include or exclude. |
| `allow_command` / `block_command` | `[]string` | Redis command names. |
| `allow_command_group` / `block_command_group` | `[]string` | Redis command groups such as `STRING`, `HASH`, `SCRIPTING`. |

All options are optional. When both an allow and block rule apply to the same category, block rules win. Keep configurations symmetrical across active/standby clusters to avoid asymmetric data drops during failover.
