---
outline: deep
---
# 内置过滤规则

RedisShake 在命令完成解析后、写入目标端之前应用过滤规则。过滤器决定哪些命令能够离开 RedisShake，只有通过该阶段的命令才会进入可选的 [function](./function.md) 钩子继续处理。

## 过滤所在位置

```
源端 reader  -->  过滤规则  -->  （可选 Lua function）  -->  writer / 目标端
```

* 命令在 reader 解析 RESP 之后进入过滤阶段，此时已经确认请求合法，如未配置过滤器就会被直接转发。
* 过滤早于其他加工阶段执行，被拦截的命令不会传递给可选的 Lua 脚本或 writer。
* 该阶段使用与 writer 相同的命令表示形式，因此对所有 reader 都保持一致的行为。

## 过滤流程说明

1. **优先执行阻止规则。** 只要命中任意 `block_*` 规则（键、slot、DB、命令或命令组），整个命令会立即被丢弃。
2. **允许列表是可选的。** 未配置某类 `allow_*` 时，该类别默认全部放行。一旦配置允许列表，就只有明确列出的项才能通过。
3. **多 Key 命令需全部通过。** `MSET` 等多 Key 命令需要全部 Key 同时满足过滤条件，否则整条命令会被丢弃，并在日志中提示混合结果，便于排查配置。

通过组合允许与阻止规则，可以快速表达诸如“允许 user 前缀但排除临时缓存”等需求。阻止规则优先生效，请避免同一模式同时出现在允许与阻止列表中。

## 过滤 Key

RedisShake 支持通过键名、前缀、后缀以及正则表达式进行过滤，例如：

```toml
[filter]
allow_keys = ["user:1001", "product:2001"]          # 允许的键名
allow_key_prefix = ["user:", "product:"]             # 允许的键名前缀
allow_key_suffix = [":active", ":valid"]             # 允许的键名后缀
allow_key_regex = [":\\d{11}:"]                     # 允许的键名正则（11 位手机号）
block_keys = ["temp:1001", "cache:2001"]              # 阻止的键名
block_key_prefix = ["temp:", "cache:"]                # 阻止的键名前缀
block_key_suffix = [":tmp", ":old"]                  # 阻止的键名后缀
block_key_regex = [":test:\\d{11}:"]                # 阻止的键名正则，带 test 前缀
```

正则表达式使用 Go 语法，书写内联 TOML 时请注意反斜杠转义。借助正则可以灵活实现租户隔离或按编号过滤等场景。

## 过滤数据库

可限制同步的逻辑库，或跳过已知的噪声库：

```toml
[filter]
allow_db = [0, 1, 2]
block_db = [3, 4, 5]
```

如果未同时配置 `allow_db` 和 `block_db`，默认同步全部数据库。

## 过滤命令与命令组

可以按命令名称或 Redis 命令组进行限制，常用于目标端不支持某些脚本或管理命令的场景。

```toml
[filter]
allow_command = ["GET", "SET"]
block_command = ["DEL", "FLUSHDB"]

allow_command_group = ["STRING", "HASH"]
block_command_group = ["SCRIPTING", "PUBSUB"]
```

命令组遵循 [Redis command key specifications](https://redis.io/docs/reference/key-specs/)。通过命令组可以快速过滤整类数据结构，例如在向集群迁移时阻止 `SCRIPTING`，避免目标不支持的 Lua 脚本。

## 过滤 Slot

每个 Key 都属于 Redis Cluster 16384 个哈希槽（slot）之一。RedisShake 使用与 Redis Cluster 相同的算法计算 slot：`CRC16(key) mod 16384`；若 Key 含有 `{...}` 哈希标签，则只对标签内的部分计算。因此即使源端是单机实例，也可以按 slot 过滤数据。

```toml
[filter]
allow_slot = ["0-5460"]          # 只同步 slot 0–5460 中的 Key
block_slot = ["100", "200-299"]  # 但跳过 slot 100 以及 200–299
```

* 每一项为字符串，可以是单个 slot（`"100"`），也可以是闭区间（`"0-5460"`）。slot 取值范围为 0–16383，且区间起点不能大于终点；配置非法时 RedisShake 会报错退出。
* 只有当 Key 的 slot 位于 `allow_slot` 中（若已配置）且不在 `block_slot` 中时，才会通过。
* slot 规则先于其他所有过滤规则执行。
* 多 Key 命令需要所有 Key 的 slot 都通过，否则整条命令会被丢弃，并在日志中提示混合结果。使用相同哈希标签的 Key 一定位于同一个 slot。
* 不含 Key 的命令（如 `FLUSHALL`、`FLUSHDB`、`PING`）不受 slot 规则影响；如不希望它们写入目标端，请使用 `block_command` 拦截。

常见用法是把一次大规模迁移拆分给多个 RedisShake 实例，每个实例配置不同的 `allow_slot` 区间，或者只迁移某个分片负责的 slot：

```toml
# 实例 A
[filter]
allow_slot = ["0-8191"]

# 实例 B
[filter]
allow_slot = ["8192-16383"]
```

每个实例仍会完整读取源端数据。slot 规则减少的是写入目标端的数据量，而不是从源端读取的数据量。

## 配置项速查

| 配置项 | 类型 | 说明 |
| --- | --- | --- |
| `allow_keys` / `block_keys` | `[]string` | 精确匹配的键名白名单 / 黑名单。 |
| `allow_key_prefix` / `block_key_prefix` | `[]string` | 按键名前缀过滤。 |
| `allow_key_suffix` / `block_key_suffix` | `[]string` | 按键名后缀过滤。 |
| `allow_key_regex` / `block_key_regex` | `[]string` | 使用正则表达式匹配完整键名。 |
| `allow_slot` / `block_slot` | `[]string` | Redis Cluster 哈希槽，可写单个 slot（`"100"`）或闭区间（`"0-5460"`），取值范围 0–16383。 |
| `allow_db` / `block_db` | `[]int` | 包含或排除的逻辑库编号。 |
| `allow_command` / `block_command` | `[]string` | 指定允许或阻止的命令名称。 |
| `allow_command_group` / `block_command_group` | `[]string` | 指定允许或阻止的命令组，如 `STRING`、`HASH`、`SCRIPTING`。 |

上述配置均为可选项；当允许与阻止规则同时命中时，以阻止为准。建议在主备实例之间保持一致的过滤配置，以避免切换后出现数据差异。
