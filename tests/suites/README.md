# The test suites of MySQL and MariaDB, through FunCache

MySQL and MariaDB come with thousands of tests for their own SQL. We use the statements in them, but not the recorded results, since these belong to one version and configuration.
Instead, `mtr.py` runs every statement on two equal servers, side by side: on one directly, on the other through FunCache. Then it compares the replies packet by packet: columns, rows, errors, warnings, and what the server says
at the end. Any difference is one that an application could see.

`mtr.py` understands enough of the test language for this: connections, `send` and `reap`, variables, loops, included files. Tests that restart the server, or need plugins, replication or debug builds, stop at that point or are left out.

```sh
# The tests are part of the servers and under the GPL, so they are not in this repository.
get() { git clone -q --depth 1 --filter=blob:none --sparse -b "$2" "$1" "$3"; git -C "$3" sparse-checkout set mysql-test/include mysql-test/std_data "mysql-test/$4"; }
get https://github.com/mysql/mysql-server mysql-9.7.4 ~/suites/mysql t
get https://github.com/MariaDB/server mariadb-12.3.4 ~/suites/mariadb main

pip install pymysql cryptography
SUITES=~/suites/mysql FUNCACHE=target/release/funcache tests/suites/run.sh mysql plain /tmp/plain
SUITES=~/suites/mysql FUNCACHE=target/release/funcache tests/suites/run.sh mysql control /tmp/control
tests/suites/left.py /tmp/control -- /tmp/plain      # what differs only with FunCache
```

It needs Docker, starts `PARTS` pairs of servers (default 4, with up to 1.2 GB of memory each server) that listen on 127.0.0.1 only and have random passwords, and removes them at the end. With names of tests as last arguments, only these run.

| mode | second side | finds |
|---|---|---|
| `control` | another server | what differs anyway: times, random values, estimates of the optimizer, counters |
| `plain` | FunCache without caching | mistakes in the protocol |
| `prepare` | the same, with prepared statements | mistakes in the binary protocol |
| `cached` | FunCache caches all it can for an hour and follows the binary log; every query runs twice | outdated or mixed-up results |
| `comment` | the same, and a comment asks for caching even where FunCache would not do it on its own | the same, with many more answers from the cache; results are kept compressed |

If a cached answer is wrong, the query is sent again after 0.2 seconds. If it is right then, the difference is counted as "only after a wait": following changes takes a moment.
A session always sees its own changes, except those that the server makes on the side (triggers, cascades of foreign keys); see [invalidation](../../docs/invalidation.md).

## Results

2026-12-30, MySQL 9.7.4 and MariaDB 12.3.4, FunCache of that day:

| | mode | tests | statements | different |
|---|---|---|---|---|
| MySQL | `plain` | 1,400 | 501,106 | 873 |
| MySQL | `prepare` | 1,400 | 474,360 | 697 |
| MySQL | `comment` | 1,400 | 573,712 | 1,257 |
| MariaDB | `plain` | 1,335 | 347,145 | 474 |
| MariaDB | `prepare` | 1,335 | 343,534 | 533 |
| MariaDB | `comment` | 1,335 | 392,351 | 1,298 |

Most differences are at statements that differ between two servers without FunCache too, or change from run to run: estimates of the optimizer, times, random values, counters, the order of equal rows, and which
session loses a deadlock. The rest that we looked at have these causes:

- Caching works as documented: a result stays in use after a `REVOKE` until its TTL ends, and a counter does not move when the server is not asked.
- `comment` and `cached` send each query twice, which counters of the server show.

The suites found mistakes that are fixed now: some settings of character sets were missing in the cache key, functions that read variables inside of XPath were cached, a rare reply to a prepare
ended the connection, and changes were not followed any more after a reset of MySQL's binary log. `funcache*.log` in the output directory shows problems of the last kind, which the differences alone hide.

What this does not show: tests that need a restart, plugins, replication or a debug build did not run, or only up to that point.

## PostgreSQL

The tests of PostgreSQL connect with its own `psql` and compare with recorded results, so they run as they are, once directly and once through FunCache. `pg.sh` compiles PostgreSQL 18 in a Docker image, which takes a few minutes the first time:

```sh
FUNCACHE=target/release/funcache tests/suites/pg.sh /tmp/pg
```

2026-12-30, PostgreSQL 18.7: 235 of 235 regression tests and 130 of 130 isolation tests pass, directly and through FunCache.

With `TTL=1h`, every query that can be cached is, for an hour. This tests above all that a session sees its own changes. Then `event_trigger_login` differs, as it must: it counts what a *login* has written, which is another session.
This way `pg.sh` found that a session did not see what its statements had changed by triggers, cascades, rules, partitions or through views; that is fixed.

**AI disclosure.** The runner was written, and the differences were sorted, by an AI assistant (Claude). A person has only spot-checked them. There may be mistakes.
