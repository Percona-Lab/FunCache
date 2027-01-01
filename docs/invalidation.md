# Results that end when their data changes

A TTL says how old a result may be. FunCache can also follow the binary log of the primary, as a replica would, and stop using a
result as soon as one of its tables has changed. The TTL is then only the upper limit and can be much longer.

For data that changes all the time, a *minimum TTL* says how long a result may be used although its data has changed.

It is off by default, and is switched on per server group. This page is about MySQL and MariaDB; PostgreSQL has [its own setup](postgresql.md#following-changes), [MongoDB too](mongodb.md#following-changes), and the rest is the same.

- [Turn it on](#turn-it-on)
- [What to check first](#what-to-check-first), before a real project depends on it
- [Without the log: writes through FunCache](#without-the-log-writes-through-funcache)
- [Queries for single rows](#queries-for-single-rows)
- [Minimum TTL](#minimum-ttl)
- [What can still be out of date](#what-can-still-be-out-of-date)
- [What it costs](#what-it-costs)
- [How it works](#how-it-works)

## Turn it on

**1. The server** must write a binary log with rows.

| | MySQL 8.4, 9.x | MariaDB |
|---|---|---|
| `log_bin` | on by default | off by default: set `log_bin` and restart |
| `binlog_format` | `ROW` by default | `MIXED` by default: set `binlog_format = ROW` |
| Replicas that may become the primary | `log_replica_updates` is on by default | set `log_slave_updates = ON` |
| Galera | `log_replica_updates` | `log_slave_updates = ON`, otherwise writes made on other nodes are not in the log |

A changed `binlog_format` applies to new connections only. Restart the application, or the server, after changing it.
`binlog_do_db` and `binlog_ignore_db` must not leave out databases of the application.

**2. An account.** It can read all data, unlike the monitoring account, so give it a password of its own:

```sql
-- MySQL
CREATE USER funcache_log@'10.0.0.%' IDENTIFIED BY '...';
GRANT SELECT, SHOW VIEW, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO funcache_log@'10.0.0.%';
-- MariaDB
CREATE USER funcache_log@'10.0.0.%' IDENTIFIED BY '...';
GRANT SELECT, SHOW VIEW, REPLICATION SLAVE, BINLOG MONITOR ON *.* TO funcache_log@'10.0.0.%';
```

`REPLICATION SLAVE` is for reading the log. `SELECT` and `SHOW VIEW` are needed to find out which tables are behind a view, and which tables
change through foreign keys: servers show these only to accounts that may read them. FunCache does not read rows of your tables with it.

**3. The configuration**, then restart the proxy:

```toml
[invalidation]
enabled = true
user = "funcache_log"         # without user: the account in [monitor]
password = "..."
```

With several server groups, each has its own reader, log position and settings:

```toml
[[group]]
name = "shop"
# ...
[group.invalidation]
enabled = true
user = "funcache_log"
password = "..."
min_ttl = "2s"
```

**4. Look whether it works:**

```
$ funcache changes
Server group default
  Changes are followed: results end when their data changes
  Read from 127.0.0.1:13401 by proxy 67868109337080b6
  70 transactions, 19 KB of binary log
  9 queries were asked again because of changes
  Results younger than 1s: 100.0%, 10s: 100.0%, 1m: 100.0%, 10m: 100.0%

  table          changes  last change  queries asked again
  shop.products       10   108 ms ago                    9
  shop.orders         60   119 ms ago                    0
```

A line with `PROBLEM` says what is missing, such as a privilege or a server setting. Results are then used for at most
`fallback_ttl` (10 s), or their minimum TTL if that is longer. `funcache status` and `overview` of the [MCP server](mcp.md) show the problem as well.

Nothing else changes: a query is still cached only if a [rule or a comment](../README.md#choosing-what-to-cache) says so.

## What to check first

FunCache is young. Before a real project depends on it:

1. **Start with a copy or a test system**, or one part of the application that can be sent back to the database by changing its address.
   Note that address: connecting directly again is always the way out.
2. **Run without rules for a day.** Every query goes to the database, so this only tests whether logins, drivers and unusual statements work through the
   proxy. `funcache report --since 1d` then lists the queries worth caching.
3. **Switch on following the changes**, and run `funcache changes` while the application is busy. Do the tables you know to change show up? Is there no
   `PROBLEM`? Is the last change recent?
4. **Look for the exceptions** [below](#what-can-still-be-out-of-date): jobs with `sql_log_bin = 0`, stored functions that read tables,
   writes that go to another server than this primary.
5. **Cache one or two queries** with a short TTL, such as 10 s. If something is missed, results are wrong for 10 s and not for an hour.
   Make a change directly on the database, and look at the page that shows it.
6. **Then lengthen the TTL** and add queries. After each step: `funcache report --since 1h` for the time saved, `funcache changes` for the
   tables that end most results.
7. **Know how to go back**: `funcache unset query ID` takes back a rule, `funcache flush --all` discards all results, both without a restart.

Alert on `funcache_changes_followed == 0`: results are then used for a short time only, and the database gets more queries.

## Without the log: writes through FunCache

If the server has no binary log, or nobody may read it:

```toml
[invalidation]
writes = true
```

A result then ends when a write to one of its tables passes through FunCache, from whichever client. It needs no account and no settings on the server. Minimum TTLs work the same way. Use one or the other: with the log, `writes` adds nothing and is refused.

- **On the same proxy** a result has ended before the writing client gets its answer, or that of its `COMMIT`. So a client that is told about the write by the other one never gets the older result.
- **Other proxies** learn it through FoundationDB, usually within milliseconds. Without FoundationDB they do not, so use this with one proxy, or with short TTLs. While FoundationDB is not available,
  the news waits, and results on other proxies live until their TTL at most.

**What it does not see**, so that results live until their TTL:

| | |
|---|---|
| Writes that do not go through FunCache | jobs, migrations, administrators, other applications with a direct connection |
| MySQL and MariaDB: triggers, `ON DELETE CASCADE`, writes through a view, and queries that read a view when a table behind it changes | FunCache knows the names in the statement only. In PostgreSQL it asks for them, and these cases are covered |
| `REVOKE` and `DROP USER` | [as without invalidation](../README.md#what-to-expect-from-cached-results) |

`CALL`, `EXECUTE` of a text that FunCache does not know, and other statements that may write anything end **all** results of the server group. If your application uses procedures all the time, follow the log instead.

So choose the TTL as if there was no invalidation: as old as a result may be if a write is missed. `funcache changes` shows which tables were written to, as with the log.

## Queries for single rows

The result of `SELECT * FROM products WHERE id = 5` ends when row 5 changes, and stays when other rows of the table do. So a table with many writes does not empty the cache for queries by primary key.
There is nothing to switch on: it works for MySQL, MariaDB and PostgreSQL whenever the log is followed, and for [`_id` in MongoDB](mongodb.md#following-changes). With `writes = true`, without the log, every write still counts for the whole table.

**This is no exception from "what may be cached".** Such a query is cached only if a comment or a rule allows it, as any other. And a change still takes a moment to arrive: [about 10 ms](#what-can-still-be-out-of-date) in our tests, longer on a busy or distant server.
Until then, others can get the old row. Do not cache a query if this matters, such as one that reads a balance and then decides about a payment.

It works for a query that

| | |
|---|---|
| reads one table | no join, subquery, `UNION` or `WITH`, and not a view |
| has the key in its `WHERE` | `id = 5`, `id IN (5, 6)`, in PostgreSQL also `id = ANY (...)`. More conditions with `AND` are fine, with `OR` not. At most 1,000 keys |
| gives the value as it is | a number, a string, or a parameter of a prepared statement. Not `id = 2 + 3` |
| has a key of a common type | whole numbers, text, `binary` and `varbinary`, in PostgreSQL also `uuid`. Not dates, `decimal`, `enum`, or MariaDB's `uuid` |
| calls no functions of its own | MySQL and MariaDB: a stored function could read other rows. The usual built-in ones are fine |

With a key of several columns, such as `(tenant, id)`, the first column is enough: `WHERE tenant = 7` ends with changes of any row of this tenant.

**For all other queries, and whenever FunCache is not sure, a change counts for the whole table**, as it did before. This includes: statements that change more than about 250 rows at once, rows deleted or changed by foreign keys in MySQL and MariaDB, text that is not plain ASCII,
the first change of a table after FunCache has started or after a definition has changed (it then looks up the key), `binlog_row_value_options = PARTIAL_JSON`, and MariaDB's `log_bin_compress`.

## Minimum TTL

A table that changes many times per second would make its results useless at once. If they need not be up to date, allow some seconds:

```sql
SELECT /* sqlcache: ttl=10m, min_ttl=5s */ count(*) FROM orders WHERE state = 'open'
```

This result is used for 5 s whatever happens. After that, it is used as long as its data has not changed since the query started, and for at most 10 min.
So the database runs it at most about every 5 s, however many clients ask and however often the table changes.

It can be set at every place where a TTL can. The first one that is set counts:

| Where | Example |
|---|---|
| Comment | `/* sqlcache: ttl=10m, min_ttl=5s */` |
| Query rule | `funcache set query 2c0c9e3f7a514b7e --ttl 10m --min-ttl 5s` |
| Setting of the session | `SET @sqlcache = 'ttl=10m, min_ttl=5s'` |
| Table rule | `funcache set table shop.orders --ttl 10m --min-ttl 5s` |
| User rule | `funcache set user reports --ttl 10m --min-ttl 1m` |
| All others | `min_ttl` in `[invalidation]`, 0 by default: every change counts |

- With table rules, each table in a join keeps its own. With 5 s for `orders` and none for `prices`, a changed price ends the result at once,
  a new order after 5 s.
- `--hard` makes the minimum of a table rule a limit for comments and query rules too. `--min-ttl 0 --hard` for `accounts` means that no query may
  use old data of this table.
- A popular result whose data has changed is refreshed shortly before its minimum TTL ends, so nobody waits for it. Without a minimum TTL
  it cannot be refreshed ahead of a change, and the next client waits for the database.
- A minimum longer than the TTL has no effect beyond the TTL.
- A session still sees its own writes at once. Other sessions may not, within the minimum TTL. This includes the next request
  of the same person if the application has a connection pool.

**Which queries need one?** `funcache report` lists them under *Data changes often*, with a command to copy. `funcache changes` shows how old the results were when a
change ended them: if most were younger than 1 s, the cache helps little for these tables without a minimum TTL.

## Revoked privileges

`REVOKE`, `DROP USER`, `DROP ROLE` and the like are in the log as well. The cached results of the users concerned end as soon as FunCache reads them, and
their next query goes to the server, which decides. Other users keep their results. There is nothing to switch on.

- **Roles**: when a role loses something, this counts for all its members, also through other roles.
- **Refreshes** stop for results from before. The [account for refreshes](design.md#prefetching) may see more than the user does.
- **Open sessions.** The server lets a session keep some privileges until it ends: MySQL reads the global ones only at login, and MariaDB leaves a role active that
  the session uses. Such a session still gets its answers, as it would without FunCache, but new sessions of the user do not get results from it.
- **Users in a group** get each other's results without a question to the server. If one of them loses privileges, FunCache writes a warning to its log. Change the rule then.
- **Not noticed** are changes made with `sql_log_bin = 0` or directly on another server than the primary, and a new value of `mandatory_roles`. These take effect when results
  expire. `funcache flush --all` ends all results at once.
- After `FLUSH PRIVILEGES`, all results of the server group end, because the privilege tables may have been changed by hand.

## What can still be out of date

- **A moment after each change.** The log has to arrive and be read. In our tests this took [about 10 ms](#what-it-costs), more over a slower network. A client that must see a change
  made on *another* connection right away should read with `/* sqlcache: off */`.
- **Changes that are not in the log**: sessions with `sql_log_bin = 0`, writes made directly on another server than the primary, and changes to
  tables in databases that the log leaves out.
- **Tables that FunCache cannot see in the query**: those read by a stored function. If it knows that it does not know the tables of a query, or may not read the
  definition of a view, every change in the server group counts.
- **Most changes count for the whole table.** An update of one row ends all results of that table, except for [queries for single rows](#queries-for-single-rows). This is safe, but costs hits on tables with many writes;
  a minimum TTL helps.
- **Tables that show other tables**: `MERGE` tables (MyISAM), and tables of engines that read from elsewhere, such as `FEDERATED` and `SPIDER`. A change to the tables underneath
  is not recognized as one of them.
- **What the database changes on the side.** A session sees its own `INSERT`, `UPDATE` and `DELETE` at once. But if such a statement changes *other* tables, by a trigger,
  `ON DELETE CASCADE` or the like, or through a view, FunCache learns it from the log, like the changes of others: about 10 ms later, or after the minimum TTL.
- **After the log of MySQL has been reset** with `RESET BINARY LOGS AND GTIDS`. FunCache notices within about 2 s and then uses no result from before.
  MariaDB refuses `RESET MASTER` while FunCache reads the log.
- **If the log cannot be read** for 5 s, because the server or the reader is gone, results are used for at most `fallback_ttl`. With `fallback_ttl = "0s"`
  they are not used at all until the log can be read again, apart from their minimum TTL. That is the strictest setting, and it sends all queries to the
  database when the reader has a problem.

Results from replicas are safe as well: a result remembers which changes the replica had, and not only when it was read.

## What it costs

One proxy per server group reads the log (without FoundationDB, each proxy does). Measured on one machine with 8 CPUs, with 12 clients inserting as fast as they could and
the proxy, the server and the clients sharing the machine:

| Server | Transactions/s | Binary log | CPU of the proxy | Change visible through the proxy: median, 95%, longest |
|---|---|---|---|---|
| MySQL 8.4 with GTIDs | 5,615 | 27 MB/s | 17% of one core | 10 ms, 13 ms, 19 ms |
| MySQL 8.4 without GTIDs | 3,560 | 17 MB/s | 15% of one core | 9 ms, 11 ms, 12 ms |
| MariaDB 12.3 | 8,387 | 39 MB/s | 22% of one core | 11 ms, 14 ms, 16 ms |

These are single runs of 8 s, with about 250 changes each, and the CPU includes the client that looked for the changes. They say what to expect, not which server is faster.

Answers from the cache do not get slower: 35,200 per second when following, 35,500 with the version before (median of 10 runs each, which differ by more than that).

## How it works

One proxy of each server group reads the log. With FoundationDB, the proxies agree on one, and another takes over at the same position
within seconds if it fails. Without FoundationDB, each proxy reads for itself.

1. The reader connects to the primary as a replica does. It uses which tables have changed, and the primary keys of the rows, nothing else of them. Only a hash of a key is passed on to other proxies. One such connection
   receives the whole log, so count its size as network traffic. The server does not wait for it as it would for a semi-synchronous replica.
2. Changes appear in the log a moment before other sessions can see them. The reader waits until they are visible (`WAIT_FOR_EXECUTED_GTID_SET`
   with MySQL, `binlog_snapshot_position` with MariaDB). Otherwise, a query at that moment could store the old data as new. MySQL without GTIDs has
   nothing to ask, so the change is announced at once and a second time 200 ms later.
3. Each batch of changes gets a number. Every result carries the number that was current when its query started. It is outdated if one of
   its tables has changed with a higher number and the minimum TTL is over.
4. All proxies follow these numbers through FoundationDB. About once per second the reader confirms that it has read everything. Without this confirmation
   nobody assumes that nothing has changed.

Views are resolved to their tables, and `ON DELETE CASCADE`, `ON UPDATE CASCADE` and `SET NULL` to the tables they change, which the log does not mention.

**After a failover** the reader continues on the new primary: with GTIDs at the same place, without a gap. If that place is unknown there, for
example without GTIDs or when the log was purged, everything counts as changed once, and the cache fills again.

Results do not get removed one by one. An outdated one is found when somebody asks for it, or it leaves with its TTL.
