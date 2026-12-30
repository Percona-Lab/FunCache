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
