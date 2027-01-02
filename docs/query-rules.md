# Rules for queries that you cannot change

FunCache knows each query by its **pattern**: the text without the values. `select * from items where id = 7` and `... where id = 8` have the same pattern, and so the same id.
A rule for that id changes what happens to the query, **without a change in the application**: useful if its source is not available, or the next release is weeks away.

| You want to | Rule |
|---|---|
| keep results for some time | `funcache set query ID --ttl 30s` |
| never cache it, whatever other rules say | `funcache set query ID --ttl 0` |
| stop it altogether | `funcache set query ID --blocked true --message "ask the DBA team"` |
| keep it from filling the server | `funcache set query ID --database-running 2 --database-wait 5s` |
| give it more time than others | `funcache set query ID --database-timeout 10m` |
| give it less | `funcache set query ID --database-timeout 2s` |

They can be combined. What you do not name stays as it is, `default` takes one setting back, and `funcache unset query ID` all of them. A rule applies at once, to open connections too, on all proxies that share
FoundationDB, and it is there after a restart.

## Finding the id

- `funcache queries` lists the patterns with the most database time and their ids; `funcache report` those that are worth caching.
- `funcache explain "select * from items where id = 7"` gives the id for any statement, also one that has not run yet, and the rule that applies.

Different spacing, letter case of keywords, comments and values give the same id. Another column, table or condition gives another one, and so does a program that writes its queries differently each time. If a query comes in many
patterns, limit its [user](server-groups.md#limits-of-the-database) instead.

An AI assistant can do all of this [over MCP](mcp.md), with `list_queries` and `set_query_rule`.

`funcache set query --sql "select * from items where id = ?" --database shop --ttl 30s` needs no id. Rules can also be [declared in files](managed-rules.md).

## Blocking

Clients get an error at once, and the query does not reach the database, also if its result is in the cache:

```
ERROR 1148 (42000): query '2c0c9e3f7a514b7e' is blocked: ask the DBA team (FunCache)
```

With PostgreSQL the code is `42501`. This works for every kind of statement, prepared or not, except those that control sessions and transactions, such as `COMMIT` and `SET`.

- **In a transaction**, the error is like one from the server. MySQL and MariaDB go on with the transaction. PostgreSQL ends it: what it did before is undone, unless the client goes back to a savepoint.
- **The application has to cope with the error.** Some try again at once, which costs little here, but fills their logs. If the query may run now and then, limit it instead.
- `funcache queries --json` counts the refused calls of each pattern as `refused`.

## How many at the same time

`--database-running 2` lets two of them run on the database, counted over all users and [all proxies](server-groups.md#limits-of-the-database). The others stand in line, and get error 1226 (PostgreSQL: `53400`) after `--database-wait`, 10 seconds
if not set. Answers from the cache need no turn.

- Together with a `ttl`, clients that want the same result share one turn.
- **Inside of transactions they wait as well**, unlike with the limits of a user: many applications do everything in transactions. While waiting, such a client holds its locks, so choose a short `--database-wait` for
  queries that come after writes. `0s`, as long as it takes, means 10 seconds there.
- The limits of the user and the server group apply in addition.
- If several statements are sent to PostgreSQL in one batch, only the last one is counted.

## How long it may run

`--database-timeout` **replaces** all other limits for this query, whether it is shorter or longer: `database_timeout` of the user and the group, what the client has set in its session, and the default of the server. `0s` means no limit.
So you can set a short limit for everybody, and allow the monthly report its ten minutes.

The server ends the query, by `max_execution_time` (MySQL), `max_statement_time` (MariaDB) or `statement_timeout` (PostgreSQL). MySQL applies it only to `SELECT`. When a connection goes from a query with one limit to a query with another, that takes one Seldom, MySQL reports the end of the time as `1045 Access denied`: if it comes while MySQL looks up the account that has defined a view, and accounts are being changed.
more round trip to the server. A time limit in the statement itself, such as the hint `MAX_EXECUTION_TIME(n)`, counts more.

## Where the rules are

In FoundationDB, or in `policy.file`:

```toml
[queries.2c0c9e3f7a514b7e]
ttl = "30s"
database_running = 2
database_wait = "5s"
database_timeout = "10m"
note = "select * from items where name = ?"
```

`funcache rules` shows them. Over HTTP: `PATCH /v1/rules/queries/ID` with the fields to change, `null` to remove one.
