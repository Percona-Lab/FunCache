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

## Proxies that were added

Connection pools keep their connections for hours. So a proxy that was added behind a load balancer gets no work from them, and the others stay as busy as they were. Let connections end after a while:

```toml
connection_max_age = "30m"
```

An older connection is closed when it is idle and not in a transaction, as if the server had closed it, and the pool opens another one. Up to a tenth of the time earlier, so that connections which came together do not go together. Those with something that would be lost stay: `LOCK TABLES` until `UNLOCK TABLES`; and once they have used a temporary table, a lock by name, `LISTEN` or a cursor `WITH HOLD`, until the client resets the session (`COM_RESET_CONNECTION`, `DISCARD ALL`), as many pools do, or ends it. Off by default (`0s`), and it can be changed [without a restart](running.md#changing-the-configuration).

**What clients see** is what they see when [a proxy stops](running.md#stopping-without-failed-transactions). Pools that check a connection before they use it do not notice. For others, set their own maximum age, if they have one, such as `maxLifetime` of HikariCP, to less than this. That is the better choice where you can: only the pool knows when nobody is about to use a connection.

**MongoDB:** drivers open all connections of a pool anew when one ends in this way, and repeat the operation. In our test with writes, reads and transactions all the time, no operation failed.

## Unix sockets

`listen` can be a list, and an address that starts with `/` is the path of a socket:

```toml
listen = ["0.0.0.0:3307", "/run/funcache/mysql.sock"]
socket_mode = "0777"            # who may connect: the permissions of the file. Default: everybody, as with MySQL
[backend]
address = "/var/run/mysqld/mysqld.sock"
```

For an application on the same machine, this saves the cost of TCP. Results are shared between all clients, however they connect.

**With the socket of the server** in `backend.address`:

- The server sees all clients as local, so the accounts `...@localhost` are used, also for clients that connect to FunCache over the network. Check that no account
  without a good password relies on being reachable from this machine only.
- Some accounts need no password because of the user of the operating system (`auth_socket`, `unix_socket`; often `root`). For the server, that user is
  the one that FunCache runs as. So FunCache refuses these logins, and logins with its own name, unless the client uses a socket too and runs as the same user.
  Run FunCache as a user of its own, not as `root`.

## Ending queries with several proxies

Ctrl-C in `mysql` and `psql`, `setQueryTimeout` in JDBC and the like open a new connection to end the query of another one. Behind a load balancer, this connection often comes to another proxy. FunCache passes the request on:

- **MySQL and MariaDB** with `[fdb]`: the connection ids that clients get contain a number of their proxy. For `KILL`, a proxy asks the other one, through FoundationDB, which connection to the server belongs to the id, and sends the `KILL` itself. So the privileges of the client that asks count, as always. It took 10 to 20 ms longer than without the detour in our test. There is no port to open between proxies.
- **PostgreSQL**: clients have the key that the server gave them. A proxy that does not know the key passes the request to all servers of its groups, and the one with this key ends the query. It works without FoundationDB. Servers log a line about a request that is not for them.
- **MongoDB**: drivers use `maxTimeMS` for this. What else has to stay with one proxy is [here](mongodb.md#several-proxies-behind-one-address).

If the other proxy is gone, the answer is the one for an unknown id, after at most 2.5 seconds. Without FoundationDB, `KILL` works only through the proxy that has the connection. The session that sends the `KILL` must be on the same server, so it does not reach sessions on a replica from the normal port. Up to 2,047 proxies can share one FoundationDB prefix that way.

## Behind a load balancer: PROXY protocol

HAProxy, AWS Network Load Balancer and others can send the address of the client ahead of the connection (`send-proxy` or `send-proxy-v2` in HAProxy).
FunCache accepts this only from the addresses that you name, because anybody could claim to be someone else:

```toml
proxy_protocol_from = ["10.0.0.7", "10.0.1.0/24"]
```

Versions 1 and 2 are understood, and connections without it still work, such as health checks. The address appears in the log, and on MySQL as `_proxy_client` in
`performance_schema.session_connect_attrs`.

## Showing the server who the client is

For the server, all connections come from FunCache. If accounts are bound to addresses of clients, or the process list should show them, MariaDB and Percona Server
can be told; MySQL cannot:

```toml
[backend]
proxy_protocol = true
```

The server must allow it: `proxy_protocol_networks` with the address of FunCache. Accounts are then chosen by the address of the client. The same name can be several accounts, so
FunCache asks for `CURRENT_USER()` at each login, which takes one more round trip, and shares results only within one account. Pooled connections are reused only for the same address.
Clients on the same machine as FunCache are not named: for the server, they come from FunCache.

## Encryption

The connection to the server is encrypted if the server offers it (`backend.tls`), whether the client encrypts its own or not. So an account with `REQUIRE SSL` can also log in
from a client that does not encrypt the way to FunCache.

### MariaDB clients and certificates

The `mariadb` client checks the certificate of the server by default since 11.4, if it logs in with a password over the network. It refuses the certificate that FunCache makes for
itself at start (`The certificate is NOT trusted`), and also a FunCache without TLS (`SSL is required`). Give FunCache a certificate for its host name:

```toml
[tls]
cert = "/etc/funcache/server-cert.pem"
key = "/etc/funcache/server-key.pem"
```

and the client the authority that signed it (`--ssl-ca`, or `ssl-ca` in the `[client]` section of its option file). This works with all login methods. Without `--ssl-ca`, a direct
connection to MariaDB works because the server proves with the password that the certificate is its own. Through FunCache this works only for `mysql_native_password`, and if FunCache
has the same certificate and key as the server. `--skip-ssl-verify-server-cert` turns the check off.

## Login methods

FunCache passes the messages of the login between client and server and stores no passwords, so most methods work. This was tested with the clients of
MySQL 9.7, Percona Server 8.4 and MariaDB 12.3, with and without TLS on each side:

| Method | Through FunCache |
|---|---|
| `mysql_native_password`, `caching_sha2_password`, `sha256_password` | work. MariaDB's `caching_sha2_password` needs TLS from FunCache to the server, unless the server has an RSA key; without FunCache it is the same |
| `ed25519`, `parsec`, several methods for one account (`VIA ... OR ...`) | work |
| PAM (`pam`, `auth_pam`, `auth_pam_compat`), and two factors with a password and PAM | work. See below for TLS |
| `REQUIRE SSL` | works if the connection from FunCache to the server is encrypted; the way from the client does not count |
| `REQUIRE X509`, `ISSUER`, `SUBJECT` | cannot work: only the client has the key of its certificate |
| `auth_socket`, `unix_socket` | only for clients on the same machine with the same system user as FunCache; others are refused. See [Unix sockets](#unix-sockets) |
| LDAP, OpenID Connect, Kerberos (GSSAPI), WebAuthn | not tested |

Some methods, such as PAM, send the password as it is and rely on TLS. If the client encrypts its connection and FunCache has none to the server, FunCache refuses such a login
instead of sending the password in the open, and logs why. Use `backend.tls = "required"`, a Unix socket, or a server on the same machine. In a network that you trust,
`backend.cleartext_logins = true` allows it.

## Compression

Clients that ask for compression get it, with zstd or zlib, whatever the server can do. This is worth it between data centers or cloud zones, where traffic costs money or time.
On one network it is usually slower: every answer is compressed for its client, also one from the cache. In a test, a result of 74 kB from the cache took 0.07 ms of CPU
time without compression, 0.5 ms with zstd at level 1, 0.8 ms at level 3, and 1.5 ms with zlib at level 3.

```toml
compression = ["zstd", "zlib"]  # offered to clients; [] = none
compression_level = 3           # for zlib, 1 to 9. With zstd, clients choose the level
[backend]
compression = ["zstd", "zlib"]  # ask the server for it: the first one that it has. Default: none
compression_level = 3
```

For example, `mysql --compression-algorithms=zstd`. Nothing is compressed on the way to a server with a Unix socket.

## Session tracking

The server can report what a statement has changed in the session, such as the schema, settings, or the GTID of a transaction (`session_track_schema`,
`session_track_system_variables`, `session_track_gtids` ...). FunCache passes this on to clients that ask for it. Answers with such a report are never cached.

## Applications that connect for every request

`[pool]` keeps the server connections of clients that left, and gives them to the next ones after a reset. This saves the server
the work of a new connection. It does not reduce the number of connections that are open at the same time.
