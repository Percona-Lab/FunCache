# Many connections

FunCache was tested with 100,000 client connections at the same time. It needs little for each of them. What limits you first is the
number of network ports, and then the database, because **every client has a connection of its own to the server**.

## Measured

FunCache, the test client and a simulated database on one machine with 8 CPUs, so the proxy had only a part of it. Every client asked one query
of about 200 bytes every 5 to 10 seconds, answered from local memory. (30 December 2026)

| | |
|---|---|
| Opening 100,000 connections | 8 s, about 12,000 per second, none refused |
| Memory | 1.3 GB, 12 to 14 KB per client connection including the one to the server |
| Response time with 100,000 connections, 10,000 queries/s | median 0.16 ms, 99% 0.42 ms, 99.9% 0.60 ms, no errors |

Connections that do nothing do not slow down the others. 128 clients that send one query after the other:

| Other connections, idle | Cached | Not cached |
|---|---|---|
| none | 152,700 queries/s, 99%: 1.97 ms | 74,400 queries/s, 99%: 3.46 ms |
| 100,000 | 151,400 queries/s, 99%: 2.04 ms | 75,100 queries/s, 99%: 3.53 ms |

The differences are within the usual variation. These are results of single runs. They can be repeated with `cache-bench connections` of
[cache-bench](https://github.com/Percona-Lab/cache-bench).

**A real server feels them more.** MySQL 8.4 with its default settings grew from 0.9 to 4.4 GB for 9,915 idle connections, about 350 KB for each, and
has a thread for each. That is 30 times as much as in the proxy. We have not tested 100,000 connections to a real MySQL server.
Sharing server connections between clients would change this; FunCache cannot do that yet.

## Settings

**Clients.** `max_connections = 10000` is the limit of the proxy. The server has its own, 151 by default. Limits for
[groups and users](server-groups.md#tenants-usage-and-limits) come on top.

**Ports.** With the usual settings of Linux, one address can have about 28,000 connections to one server. Then logins fail and the log says
`no local port is free`. Give the machine more addresses and list them:

```toml
max_connections = 100000
[backend]
source = ["10.0.0.5", "10.0.0.6", "10.0.0.7", "10.0.0.8"]
```

They are used in turn. A larger `net.ipv4.ip_local_port_range` helps as well, up to about 64,000, but the closer you get to the end, the longer
Linux searches for a free port: at 60,000 connections from one address, a login took 8 times the CPU time that it took with eight
addresses and 100,000 connections. The accounts on the server must allow all addresses.

**Open files.** Each client takes two. FunCache raises its limit as far as it may, and warns at the start if that is not enough for
`max_connections`. With systemd, set `LimitNOFILE=250000`.

**Connection tracking.** If a firewall tracks connections, its table must have room: `net.netfilter.nf_conntrack_max`, two
entries per client. When it is full, connections are lost or time out, and the kernel log says `table full, dropping packet`.

## Applications that connect for every request

`[pool]` keeps the server connections of clients that left, and gives them to the next ones after a reset. This saves the server
the work of a new connection. It does not reduce the number of connections that are open at the same time.
