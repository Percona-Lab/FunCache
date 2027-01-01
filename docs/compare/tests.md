# What each test does

The tests behind the tables for [MySQL](mysql.md#performance) and [PostgreSQL](postgresql.md#performance): what happens, why it matters, and how to read the numbers.

They come from [cache-bench](https://github.com/Percona-Lab/cache-bench), which plays both the clients and the database. So it knows each query that reached the database, and can make the database slow. The cache has 64 MB where nothing else is said. On which hardware and system they ran is on the pages with the results: [MySQL](mysql.md#environment), [PostgreSQL](postgresql.md#environment).

- **Popular** results are not all equally popular: a few are asked for very often, and most seldom.
- **Slowest 1%** means that 99% of the requests were faster than this.
- **Requests per second** come at a fixed rate in the tests under stress, whether the answers are fast or not, as from real users.

<!-- table tests -->
## Speed

### Small results

64 clients read results of 1 KB that are all in the cache, each again as soon as it has the answer.

**Why it matters:** It shows how much the proxy can answer before its processor is full.

**The numbers:** 1,000 different queries for 5 seconds. Clients, proxy and the simulated database share 8 CPUs. So the processor time for each request says more than the number of requests, and holds on other machines, too.

### Large results

16 clients read results of 1 MB that are all in the cache, as fast as they can.

**Why it matters:** Reports and lists are large, and copying them costs more than finding them.

**The numbers:** 20 different queries for 5 seconds.

### Not cached

64 clients send queries that nobody asked to cache. They pass through to a database that answers at once.

**Why it matters:** Most queries of an application are not cached, and each of them pays for the way through the proxy.

**The numbers:** Results of 1 KB, for 5 seconds. [How much time it adds to one query](../latency.md) was measured separately, with real databases.

## Under stress

### Hot result expires

2,000 requests per second ask for the same result. The query takes 0.1 s, and the result may live for 1 s, so it expires ten times.

**Why it matters:** When a popular result ends, hundreds of clients can miss it at the same moment and all ask the database: a stampede.

**The numbers:** 10 queries would be enough: one each time the result expires. Up to 15 is no load that a database notices; without protection it would be about 2,000. The slowest 1% shows whether clients had to wait for the new result. They do not if it is fetched before the old one expires, or if the old one is still served meanwhile. ProxySQL and MaxScale do the latter with a *soft* time to live, which we set for them; it is off by default.

### Many expire together

2,000 different results are stored at the same moment, and so they all expire at the same moment, every 3 s. 4,000 requests per second ask for them.

**Why it matters:** This is what happens after a start, a flush or a batch job: the database is idle, and then gets everything at once.

**The numbers:** Measured is the largest number of queries that the database had at the same time. Fewer is better. No product avoids the wave here, they only flatten it. The query takes 50 ms, so about 50 ms for the slowest 1% means that these clients waited for the database once.

### Slow query, short life

A query takes 600 ms, and its result may be only 200 ms old. 500 requests per second ask for it, for 8 s.

**Why it matters:** It happens when the database gets slower than anybody expected. If each client that asks meanwhile starts the same query again, a slow database gets thousands of queries instead of a dozen.

**The numbers:** If the query runs only once at a time, 10 to 13 queries are enough. **Thousands** mean that every client that arrives in these 600 ms starts the same query again: about 300 at the same time. ProxySQL, MaxScale and Pgpool-II do that. FunCache and ReadySet run it once, and the others wait for the result.

**Why 10 for one and 13 or 14 for the other?** They count the age of a result differently. FunCache counts from the *start* of the query, since the data can change from then on. So the result is too old as soon as it arrives: those who were waiting get it, and the next client starts the query again. That is one query every 600 ms. ReadySet counts from when the result *arrives* and keeps it for 200 ms more: one query every 800 ms, with data that is up to 800 ms old. Neither is better for the database in practice, so both are marked as best.

### Result turns out uncacheable

100 clients ask for the same result at the same time, and wait for the one that runs the query. Then the result comes with a warning, and is not cached.

**Why it matters:** Waiting for each other is good if there is something to share. If not, a proxy that lets them go one after the other makes the last one wait very long.

**The numbers:** Measured is how long the last client waited, as a multiple of the 100 ms that the query takes. 1× is the best possible: all run their own query at once. That is also the largest load for the database. FunCache runs at most 32 at a time here, to protect it, and so the last one waits for about five queries. After three such results in a row, clients of that kind of query no longer wait for each other.

### One huge result

The cache is 70% full of popular results. Then one client reads a single result as large as the whole cache.

**Why it matters:** One export or report should not throw out what everybody else uses.

**The numbers:** Measured is how many of the 3,356 popular results had to be fetched from the database again in the next 10 s.

### Used only once

The cache is 70% full of popular results. Then 1,000 queries per second come that are never repeated, with results of 16 KB, for 10 s.

**Why it matters:** A search engine's robot, or a batch job that walks through a table, does this. A cache that always keeps the newest results loses the useful ones.

**The numbers:** The new results are two to three times the size of the cache. Measured is how many of the popular results had to be fetched from the database again in these 10 s.

### Restart

The proxy is stopped and started again under load, so its cache is empty. 2,000 requests per second go on, but the database can only run 400 of these queries per second.

**Why it matters:** Systems that depend on their cache often do not recover from losing it: clients give up after a second and ask again, which makes even more load.

**The numbers:** A query takes 40 ms, and the database runs 16 at a time. A client gives up after 1 s and tries again, up to three times. **Time to recover** is the time until 99% of the requests are fast again, and stay so. **Failed requests** are those that got no answer in any of the four attempts, in the 20 s after the restart.

With 2,000 different queries the database needs 5 s to run each of them once, but many times longer if clients that want the same result each run their own.

### Slow database

The database gets slow for 5 s: each query takes 510 ms instead of 10 ms. Then it is fast again. Results live for 2 s, and 1,000 requests per second go on all the time.

**Why it matters:** A backup, a lock or a failing disk does this. A short problem must not become a long one because of all the queries that pile up.

**The numbers:** The database runs 16 queries at a time. A client gives up after 1 s and tries again, up to three times. Measured are the requests that got no answer in any of the four attempts, from the moment the database got slow until 10 s after it was fast again.

## Memory

### Full cache, small results

The cache is filled with twice as many results of 200 bytes as fit.

**Why it matters:** With small results, the memory for bookkeeping is larger than the data. Some products count it, and others take it on top of the limit that you set.

**The numbers:** Two numbers belong together: the memory that the process really takes, where the best is closest to the limit, and how many results it holds for that. More memory than the limit can end a process in a container; much less means that you paid for memory which is not used.

### Mixed sizes

Results of very different size replace each other in a full cache, until ten times the size of the cache has passed through.

**Why it matters:** Memory gets fragmented this way, and a process can grow far over the limit in the course of days.

**The numbers:** Memory of the process in the last round. The best is closest to the limit.

### Most expire

The cache is full, then 95% of the results expire.

**Why it matters:** Other programs on the machine could use this memory, if it is given back.

**The numbers:** Memory of the process when the cache is full, where the best is closest to the limit, and 20 s after the results have expired, where less is better.

### Connections

5,000 clients connect, each reads one result of 20 KB, and they stay connected.

**Why it matters:** Applications keep many connections open that do nothing most of the time.

**The numbers:** Memory of the process for each connection.

### Slow clients

50 clients read a result of 20 MB each, at 5 MB per second.

**Why it matters:** A proxy that first reads the whole result into memory needs 1 GB here, whatever the size of its cache.

**The numbers:** Memory that the process takes in addition. The results add up to 1 GB, and the cache has 64 MB. When they are to be cached, a proxy may have to hold more of them, until it knows that they are too large.

### Many statements

50,000 statements that differ in more than their values, for example in the number of elements of a list.

**Why it matters:** Generated SQL looks like this. What a proxy remembers about each statement can add up to more than the cache.

**The numbers:** Memory that the process takes in addition to a full cache.

### Light load

50 requests per second for 3 MB of popular results, and now and then a large result.

**Why it matters:** On a small server, the memory that a proxy needs anyway counts more than the cache.

**The numbers:** Memory of the process after one minute.
<!-- end -->
