# Rules from Git, and rules set live

Rules and limits come from two sides. Some are declared in files and set again and again by a program: an operator for Kubernetes, Ansible, a job in CI. Others are set live, by a DBA in an incident or by an [assistant](mcp.md). FunCache keeps them apart, so that neither side loses its rules to the other.

## Rules with an owner

A program sends **all** of its rules, under a name of its choice:

```sh
curl -X PUT "http://127.0.0.1:3380/v1/rules/owned/git%3Ashop?server_group=shop" -H 'Content-Type: application/json' -d '{
  "tables":  { "shop.items": { "ttl": "30s" } },
  "users":   { "reports": { "ttl": "5m", "group": "reports" } },
  "queries": [ { "sql": "SELECT * FROM items WHERE id = ?", "database": "shop", "ttl": "1m" } ],
  "quota":   { "max_connections": 500 },
  "user_quotas": { "*": { "database_running": 20 } }
}'
```

- What is new or different is set. Rules that this owner had before, and that are missing now, are removed. **All others stay as they are.**
- It happens in one step, on all proxies. Sending the same again changes nothing.
- The answer has the rules that are different now, in `changed`, and the version of the rules.

`{}` removes everything of this owner.

| | |
|---|---|
| The same rule was set live before | status 409 and the list, in `conflicts`; nothing is changed. With `take_over=true`, the owner gets them |
| The rule belongs to another owner | status 409, also with `take_over=true` |

`funcache rules`, `GET /v1/rules` and the tool `list_rules` show `owners`, by the names of rules, such as `tables/shop.items`, `users/reports`, `queries/…`, `quota`, `quota/reports`. `funcache explain` shows the owners of the rules that matter for a query.

**Queries by their text.** `sql` and `database` can be given instead of the 16 digits, also in `funcache set query --sql "…" --database shop --ttl 1m`. Values can be `?`, or any. The answer has the ids, in `query_ids`, in the same order. In files, use the text: people can review it, and **an id can be different in another release**, if it understands a query better. Then the next synchronization finds the new one. Not for MongoDB.

## Changing them live

```
$ funcache set table shop.items --ttl 5s
error: This rule is managed by `git:shop`. Change it there, or use --force; then it lasts until the next synchronization.
```

Assistants cannot use force.

**Emergencies always work,** and are not taken back by a synchronization:

| | Until |
|---|---|
| `funcache suspend USER`, `--everyone` | `funcache resume` |
| `funcache set query ID --blocked true` | `--blocked false` |

They are kept apart from the rule, in `emergency`, and count more than it. It also works the other way: `funcache resume` lets in who is suspended by a rule with an owner.

**Everything from Git:** with `live_rules = "deny"` in `[admin]`, or in a `[[group]]` for it alone, only emergencies can be set live, and results discarded.

## Two programs at the same time

`GET /v1/rules` has the `version` of the rules, also as an `ETag`. It grows with each change, and when results are discarded. Send it as `If-Match` with a change: if anybody was faster, the answer is 412, and nothing is changed.

## Keeping and moving rules

```sh
funcache export > rules.json                       # all server groups, or one with -g
funcache import rules.json
```

The file has rules, limits, owners and emergencies. Import replaces rules with the same name, and leaves others alone. If there is one group in the file and one is chosen, their names may differ. So you can try something live, export it, and put it into Git.

`export` also works without a proxy: `--cluster-file /etc/foundationdb/fdb.cluster`, and `--prefix`, if `fdb.prefix` is not `funcache`.

## When a server group is gone

FoundationDB keeps the rules, limits and usage of a server group that is no longer configured, and a new one with the same name would have them. Remove them:

```sh
funcache -g shop purge                                              # a proxy that does not serve it does this
funcache -g shop purge --cluster-file /etc/foundationdb/fdb.cluster   # no proxy is needed
funcache purge --everything --cluster-file ...                      # of all groups and cache nodes below the prefix
```

It is refused while a proxy serves the group, and up to 30 seconds after one has crashed. Results that cache nodes still have are not used any more. Over HTTP: `POST /v1/purge` with `{"server_group": "shop"}`.

Without FoundationDB, all of this works for the rules of one proxy, which are in `policy.file`. There is nothing to purge then.
