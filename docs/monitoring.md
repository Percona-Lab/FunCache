# Is it worth it? Reports and monitoring

Ways to look at the same numbers:

| | Good for |
|---|---|
| `funcache report` | Does the cache help this application, and what should I change? Start here. |
| [`funcache capture`](#recording-for-an-analysis) | A file with everything that happened for a few minutes, to find out why the cache does not do better |
| `funcache queries` | All query patterns, sorted by `load`, `calls`, `repeat`, `hits`, `saved` or `refresh` |
| `funcache explain "SELECT ..."` | Would this statement be cached, for how long and by which rule, or why not? |
| [MCP server](mcp.md) | The same for AI assistants |
| `/metrics` | Prometheus, with an [example dashboard](../contrib/grafana/funcache.json) for Grafana |
| `funcache status` | All counters as JSON |
| `funcache groups` | [Server groups](server-groups.md#who-uses-what) side by side: request units, load, savings, memory, storage, connections |
| `funcache usage --since 7d` | What each group or user has used, [by hour or in total](server-groups.md#usage-by-hour), from all proxies |
| `funcache users` | The same for each user |
| `funcache servers` | The database servers with role, lag and sessions |

`report` and `queries` have `--json`. Both look at the last 24 hours; `--since 10m` is better for a problem that has just started, and `--since start` shows
everything since the proxy started. For times that are over, FunCache keeps the 100 patterns with the most database time of each piece of ten minutes.

## Reading the report

**Database time saved** compares two sums: the time queries took on the database, and the time they would have taken
without the cache. Every answer from the cache counts with the time its query took when it last ran.
Refreshes count as a cost. The result can be negative, which means the cache makes more work than it saves.

**Answers from** splits the queries by where the answer came from, with response times measured in the proxy, from the
arrival of the query to the end of its answer:

- *local cache*: the memory of this proxy
- *shared cache*: a [cache node](shared-cache.md), put there by another proxy or before a restart, or no longer in local memory
- *shared a running query*: another client had just sent the same query, so FunCache waited for its answer and gave it to both. It ran once
- *database, not in cache*: may be cached, but was not there
- *database, not cacheable*: no rule, or a reason listed at the end of the report

**Local cache.** "Asked for a result that had been removed" counts queries whose result had to make room for others although
it was still valid. If there are many, a larger `cache.local_size` helps, or [compressing results](design.md#compressed-results). The proxy remembers only some of the removed
results, so the number is a lower limit.

**Shared cache.** A lookup that finds nothing also brings the right to run the query, so it takes about as long.
For queries where asking takes longer than it saves, FunCache [leaves the shared cache out](design.md#when-the-shared-cache-is-asked); the report says how often.
`funcache explain` shows the measured times for one query.

**Refreshes** happen shortly before a popular result expires. When a refreshed result leaves the cache, it counts as

- *used*, if at least one client got it. Without the refresh, one client would have had to wait for the database. The time
  saved is one run of the query for each such result.
- *unused*, if nobody did. Its database time was wasted. Other proxies that share the cache may have used it; one proxy
  cannot see that.

*Missed* are popular results that expired without a refresh, for example because no connection was free or the database was too busy, with
the time their queries take. "Returned the same result" close to 100% means that a longer TTL would save work.

**Changes in the database** is there if FunCache [follows the binary log](invalidation.md). It counts the queries that were asked again because the
data of their result had changed, and how old these results were. *Data changes often* lists queries for which this happens so much that the cache helps little,
with a minimum TTL that would change it. Whether results may be that old is your decision. `funcache changes` shows the tables.

**Worth caching** lists queries that no rule covers yet. The proxy follows a sample of the queries and plays a cache with a
TTL of 1 s, 10 s, 1 min and 10 min, without storing results. *cached* is the share of calls such a cache would have
answered. *outdated* is how many of these answers would have differed from what the database really returned. The proposed
TTL is the shortest one that gives at least 80% of what a longer one would give, among those with at most 5% outdated
answers. If the result changes all the time, it is 1 s, and you have to decide whether that is acceptable.
A query whose rows come back in a different order each time also counts as changed.

The report covers one proxy. `funcache queries --all-nodes` and Grafana add up several.

## Recording for an analysis

The report has sums. Why a query had to wait at a certain moment, and whether something else would have been better, needs the order of events:

```sh
funcache capture --for 10m -o shop.gz     # on the machine of the proxy, or with --admin and --token
tools/capture.py shop.gz                  # anywhere with Python 3
```

Record at a time with the usual load, or while the problem is there. The script says

- why queries went to the database although they may be cached: *first time*, *expired*, *changed* data, *removed to make room*, an *own write*, and how long clients waited for each reason
- which patterns made clients wait the longest
- what was done in vain: results that nobody used, queries that ran again and returned the same
- how the same requests would have gone with other settings: without refreshes, with more memory, a longer TTL, a minimum TTL, or popular results refreshed as soon as their data changes.
  This is a simple model. It shows its version of the present behaviour next to what really happened, so you see how far to trust it.

You can also give the file to an AI assistant, together with the question how old results may be.

**What is in it.** Texts of queries with `?` in place of values, names of tables and users, rules, settings, statistics, and for each query its time, reason and duration. No values, results, passwords or addresses; which queries and results are
the same is known by hashes. `--no-names` leaves out texts and names, too. Look into the file before you give it away: `zcat shop.gz | less`.

**What it costs.** Nothing is written to disk by the proxy, and it uses at most about 100 MB of memory. Queries are followed completely or not at all; if there are many, FunCache follows only a part of them, so that a file has about 1 million events.
At 85,000 queries per second on 4 CPUs, recording 1 million events within 8 seconds took 2.7 µs of CPU time per query, and the throughput was 4% lower. Spread over 10 minutes it is a small part of that. Without a recording it costs nothing that we could measure.
The recording stays in the proxy for an hour if the command was interrupted: `GET /v1/trace/data`.

## Prometheus and Grafana

Set `admin.listen` to an address Prometheus can reach, and `admin.token`. [contrib/prometheus.yml](../contrib/prometheus.yml)
shows the scrape settings. Then import [contrib/grafana/funcache.json](../contrib/grafana/funcache.json).

![The first part of the dashboard, with a test workload](grafana.png)

Every metric has the label `db_cluster` with the setting `cluster`, or the name of the server group. The most useful ones:

| Metric | |
|---|---|
| `funcache_info{version, tree}` | always 1; the [version](../README.md#versions) of the proxy, and the source that it was built from |
| `funcache_answers_total{source}` | `local`, `shared`, `waited`, `database`, `not_cached` |
| `funcache_response_seconds{source}` | histogram |
| `funcache_database_seconds_total{by}` | `clients`, `refreshes` |
| `funcache_database_saved_seconds_total` | what the answers from the cache would have taken |
| `funcache_local_cache_removed_total{reason}` | `expired`, `evicted` |
| `funcache_memory_bytes{kind}` | memory of the whole proxy: `process`, as the system counts it; `in_use` by the program; `overhead`, which is [taken from the space for results](design.md#memory); with [`memory.limit`](running.md#memory-in-a-container) also `limit`, and `counted`, which is what counts for it. The same for all server groups |
| `funcache_load` | how full the process is, from 0 to 1: the larger of processor time and connections, as parts of what it may use. For [adding proxies automatically](running.md#state-for-programs) |
| `funcache_problems{code, db_cluster}` | how many problems there are now, by [code](running.md#state-for-programs), also at 0. `db_cluster` is there for those of a server group, except for `GroupInvalid`, whose group may not run. Good for alerts |
| `funcache_certificate_expires_seconds{file}` | how long the certificate in this file is still valid |
| `funcache_evicted_too_early_total{found}` | asked again; found in `shared`, or had to ask the `database` |
| `funcache_shared_lookups_total{result}` | `found`, `missing`, `busy` |
| `funcache_shared_lookup_seconds{found}` | histogram |
| `funcache_foundationdb_available` | 1 if it answers. Without it, rules and the list of cache nodes stay as they are |
| `funcache_cache_node_available{cache_node}` | 1 if this proxy can reach it |
| `funcache_cache_node_bytes`, `funcache_cache_node_max_bytes`, `funcache_cache_node_entries`, `funcache_cache_node_evicted_total` | the memory of each cache node. The same in all proxies, so use `max by (cache_node)` |
| `funcache_cache_node_moved_results_total` | results found at their former node after nodes came or went |
| `funcache_refreshed_results_total{used}`, `funcache_refreshed_results_seconds_total{used}` | were refreshes useful, and their database time |
| `funcache_refresh_queue{state}` | refreshes now: `running`, `waiting`, and how many are `allowed` at once, which follows the speed of the database |
| `funcache_refresh_saturation`, `funcache_refresh_slowdown` | why: do queries take longer the more of them run (0 to 1), and how much longer than their best run do refreshes take |
| `funcache_refresh_missed_seconds_total` | query time of popular results that expired without a refresh |
| `funcache_not_cached_total{reason}` | why queries could not use the cache |
| `funcache_changes_followed` | 1 if the binary log is being followed and up to date. Not there with `writes = true`, which follows no log |
| `funcache_changes_up_to_date_seconds` | the time since the last proof that no change is missing, normally about 1 |
| `funcache_changed_total`, `funcache_changed_younger_total{than}` | queries asked again because their data had changed, and how old the results were |
| `funcache_unconfirmed_total` | queries asked again because it was not known whether the data had changed |
| `funcache_changes_transactions_total`, `funcache_changes_bytes_total` | what was read from the binary log or WAL |
| `funcache_server_primary{server}`, `funcache_server_readable{server}` | the role of each database server |
| `funcache_server_up{server}`, `funcache_server_lag_seconds{server}`, `funcache_server_sessions{server}` | with a monitoring user |
| `funcache_local_cache_bytes`, `funcache_local_cache_max_bytes{cache}` | groups with the same `cache` use the same space, so add up the limit with `sum(max by (instance, cache) (...))` |
| `funcache_local_cache_compressed_entries`, `funcache_local_cache_saved_bytes` | with `cache.compress`: compressed results, and the memory this saves |
| `funcache_compression_cpu_seconds_total{work}`, `funcache_decompressions_total` | what that costs: `compress`, `decompress` |
| `funcache_connections{state}` | client connections now: `active` (waiting for an answer or receiving it), `in_transaction` (idle, but with a transaction or table locks open), `idle` |
| `funcache_database_connections{state}`, `funcache_database_connections_open` | the same for connections to the database, with those for refreshes, monitoring and the binary log; `pool`: free for new clients |
| `funcache_server_connections_open{server}`, `funcache_server_connections_active{server}` | by server |
| `funcache_connections_open`, `funcache_connections_max`, `funcache_connections_refused_total` | the limit is the quota of the group, if it has one |
| `funcache_limit_wait_seconds_total`, `funcache_limit_waits_total` | queries that waited because of a [limit of request units](server-groups.md#request-units) |
| `funcache_database_limit_waits_total`, `funcache_database_limit_wait_seconds_total`, `funcache_database_limit_refused_total` | queries that waited because of a [limit of the database](server-groups.md#limits-of-the-database), and those that failed after `database_wait` |
| `funcache_database_timeouts_total`, `funcache_database_overran_total` | ended by the server because of `database_timeout`; ran longer all the same |
| `funcache_database_would_wait_total` | with `database_trial`: queries that would have waited |
| `funcache_database_queries_running`, `funcache_database_queries_waiting`, `funcache_database_limit_*` | now, and the limits of the group |
| `funcache_request_units_total`, `funcache_request_units_limit`, `funcache_request_units_saved_up` | what the cache does for the group, its limit, and what is left for bursts |
| `funcache_mirror_queries_total{server,result}`, `funcache_mirror_seconds_total{server}`, `funcache_mirror_transactions_open`, `funcache_mirror_dropped_total{reason}`, `funcache_mirror_available{server}` | with [mirroring](mirroring.md): `ok` and `error` on the server under test, its time, and what it could not take |
| `funcache_user_*{user}` | units, load, savings, memory, storage, connections and waiting times of the busiest users |
| `funcache_query_*{query}` | the query patterns with the most database time; `funcache_query_info` has their text |

Query texts contain no values: these are replaced by `?`.

Alerts that are usually worth having: `funcache_shared_cache_available == 0`, `funcache_cache_node_available == 0`, `funcache_foundationdb_available == 0`, and with a monitoring user
`sum by (instance, db_cluster) (funcache_server_primary) == 0` and `funcache_server_up == 0`.
When following changes also `funcache_changes_followed == 0`.

**A cache node that runs by itself** has `/metrics` on the port for [health checks](running.md#health-checks), with `metrics = true` in `[health]`: `funcache_node_bytes`, `funcache_node_max_bytes`, `funcache_node_entries`, `funcache_node_evicted_total`, `funcache_node_connections`, `funcache_node_handed_over_total`, `funcache_node_to_hand_over` (results that belong to another node and are still here, also while the node is leaving), `funcache_node_foundationdb_available`, `funcache_node_leaving`.

## What it costs

Measured with [cache-bench](https://github.com/Percona-Lab/cache-bench) (scenario P1, 64 clients, 1 KB results, 4 CPUs for
proxy and driver together, 10 alternating runs, medians): no difference larger than the variation between runs, which was
about 4%.

| CPU time of the proxy per query | before these statistics | all on | all switched off |
|---|---|---|---|
| answered from local memory | 16.3 µs | 16.3 µs | 16.1 µs |
| not cached | 30.9 µs | 31.1 µs | 30.8 µs |
| answered from the shared cache (8 runs, with results in FoundationDB) | 49.8 µs | 50.6 µs | not measured |

The counters themselves are always on. The other parts can be switched off:

```toml
[stats]
timing = true          # response times
sample = 8             # candidates: follow one statement in 8; 0 = off
history = true         # report --since
metrics_queries = 100  # patterns in /metrics; 0 = totals only
metrics_users = 20     # the same for users
metrics_recent = "10m" # they are chosen by their load lately
```
