---
name: funcache-tuning
description: Find out which MySQL or MariaDB queries are worth caching with FunCache, choose a TTL from measurements, set rules without changing the application, check the effect and take changes back; also block bad queries, limit how many of them run, or give a query more or less time. Use when asked to reduce database load or speed up reads with FunCache, to review whether the cache helps, to set or change caching rules, to keep one bad query from filling the server when the application cannot be changed, or to interpret funcache report output.
license: Apache-2.0
compatibility: Needs the FunCache MCP server or the funcache command with access to the admin interface of a running proxy.
metadata:
  source: https://github.com/Percona-Lab/FunCache
---

# Choosing what FunCache caches

Use the MCP tools of FunCache if they are there, otherwise the command line (`FUNCACHE_ADMIN` and `FUNCACHE_TOKEN` say which proxy).

| MCP tool | Command |
|---|---|
| `overview` | `funcache status`, `funcache servers` |
| `report` | `funcache report --since 1h` |
| `list_queries` | `funcache queries --sort load --json` |
| `explain_query` | `funcache explain "SELECT ..." --user app --database shop` |
| `changes` | `funcache changes` |
| (none) | `funcache capture --for 10m -o FILE` |
| `list_rules` | `funcache rules` |
| `set_query_rule` | `funcache set query ID --ttl 10s` |
| `set_table_rule`, `set_user_rule` | `funcache set table db.t --ttl 5m`, `funcache set user u --ttl 10s` |
| `remove_rule` | `funcache unset query ID` |

## Steps

1. **Measure first.** The application has to run through the proxy for a while with its usual load; no rules are needed. Look at `report` for a
   typical period. Below about 1,000 calls of a query, its percentages say little.
2. **Pick by saved database time**, not by number of calls: the list "Worth caching", or `list_queries` sorted by `repeat`.
3. **Choose the TTL** from `would_hit_pct` and `outdated_pct`, which are given for 1 s, 10 s, 1 min and 10 min:
   - Take the shortest one that already gives most of the hits. If 10 s gives 90% and 1 min 93%, take 10 s.
   - `outdated_pct` is the share of cached answers that would have differed from the database. Near 0 means the data hardly changes.
     A high value is not wrong by itself: for a counter it may be fine, for a price it may not.
4. **Ask before setting a rule** if you do not know whether results may be that old. Show the query, the proposed TTL, the share of outdated
   answers and the time saved. The numbers cannot say what is acceptable.
5. **Set the narrowest rule that does it**, one step at a time:
   - A query rule changes one pattern. Start with these.
   - A table rule caches every query that reads only tables with rules. Good for tables that hardly change, such as countries or settings.
   - A user rule caches everything that a user reads. Good for reporting accounts. Bad for the main account of an application.
   - `SET @sqlcache = 'ttl=30s'` (PostgreSQL: `SET sqlcache.hint = ...`) in the application covers one connection, such as a report.
   - Comments in the code count more than rules. They are better if the developers own the decision, since they stay with the query.
6. **Note what was there before.** The MCP tools return it as `Before`. With the command line, run `funcache rules` first.
7. **Check after a few minutes** with `report` and a short `since`: did "database time saved" go up, is the query answered from the
   cache, do its refreshes get used? If not, remove the rule. A rule that saves nothing is only a risk.

## Queries that hurt the server

Caching does not help with a query that is slow each time and always different. `set_query_rule` can handle its pattern without a change in the application
(`funcache://docs/query-rules`):

1. **Find it**: `list_queries` sorted by `load`, then look at `avg_ms` and `calls`. `explain_query` gives the id of a statement from a log or a process list.
2. **Limit before you block.** `database_running: 1` or `2` keeps it from filling the server, and it still works. Start near the usual number: `calls` x `avg_ms` / length of the period is
   how many run at the same time on average.
3. **`blocked: true` breaks whatever needs the query.** Ask first, unless you were told to block it. Give a `message` that says why and whom to ask: developers see it in their logs.
4. **More time for one query**: `database_timeout` on its pattern counts more than all other limits. Better than a higher limit for the whole user.
5. **Check** `refused`, `waited`, `running` and `waiting` of the pattern in `list_queries` after a few minutes. Many refusals: raise the limit or the wait, or tell the owner of the application.

## If the reasons are not clear

`funcache capture --for 10m -o FILE` records what happens to each query, and `tools/capture.py FILE` from the repository of FunCache says why queries were not answered from the cache, what clients waited for,
what was done in vain, and how the same requests would have gone with other settings. Use it when the hit rate is low although rules exist, or when clients wait for queries that are cached. Compare "model of the present behaviour" with
"what really happened" first; if they differ much, do not use the other lines. The file has names and texts of queries without values: ask before it leaves the company (`--no-names` leaves them out).

## If changes in the database are followed

`changes` says whether FunCache follows the binary log. If so, results end when their tables change, and the TTL is only the upper limit:

- For tables that change rarely, a long TTL such as 10 min or 1 h costs no accuracy, apart from the limits in `funcache://docs/invalidation`.
- `report` lists queries under *Data changes often*. For them, propose a `min_ttl`: how long a result may be used although its data has changed. This is
  a decision about the product, like a TTL without invalidation. 1 to 5 s is often enough.
- For data that must not be old, set `min_ttl: 0` with `hard` on the table.

## Reading the numbers

- **Database time saved** is the result that counts. The hit rate alone misleads: many hits on a 0.1 ms query save nothing.
- A negative value, or many *unused* refreshes: turn refreshing off for that query (`prefetch: false`) or lengthen its TTL.
- "Returned the same result as before" near 100%: a longer TTL would save work without a visible difference.
- "Asked for a result that had been removed": `cache.local_size` is too small.
- The shared cache is asked only for patterns where that saves time (`shared.share = "auto"`): `explain` shows `shared_cache` with the measured times and the reason. It pays off with
  several proxies and slow queries, hardly for queries of 1 ms on a database nearby. It needs at least one cache node (`funcache node`). `share = "always"` if it should take load off the database whatever the latency.
- Queries "not cacheable" have a reason with them. `no_rule` can be changed here; others need a change in the application, see
  the skill `funcache-in-code`.
- One proxy measures its own traffic. Use `all_proxies` (`--all-nodes`) to add them up.

## Careful with

- **`group` in user rules.** Users of a group get each other's results without the database checking privileges. Only for users that may see
  exactly the same data.
- **`hard` table rules** also shorten comments in the code. Good to enforce a limit, surprising otherwise.
- **`flush all`** sends every query to the database again. Prefer a table or a query.
- `ttl: 0` means never cache, which is different from having no rule.
- Data that decides about money, access or stock should not be cached, however good its numbers look.
