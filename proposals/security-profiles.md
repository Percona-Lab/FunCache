# Security profile for shared FunCache deployments

**Reviewed draft, revision 2 · checked against main at 8f17894 · no runtime changes**

Revision 1 asked for a review with a verdict for each decision. This revision has the verdicts, and the design is changed to match them.
Everything new here (options, fields, names) is a proposal. Nothing changes for an installation that does not opt in.

**In short**

| Milestone | Verdict | Why |
|---|---|---|
| **A**: `funcache check --security-profile production` | **Go**, with the changes in §3 | Small, offline, and uses the parser that exists. As drafted it could never have exited with 0 |
| **B**: requirements that a running proxy enforces | **No-go as one package.** Three parts of it can ship alone | Roles and durable audit are large, and nobody has asked for them yet. The gaps below them are small and real |
| **C**: bounded age of authorization | **No-go until its blockers are solved**, and smaller than drafted | Most of it exists. One number can replace two modes and the state machine |

Ship first, in this order: client TLS that can be *required*, a log of administrative changes, milestone A, then tokens for one server group.

## 1. Decisions

| # | Decision | Verdict | What the code does today | Compatibility | Test that settles it |
|---|---|---|---|---|---|
| 1 | One evaluator for the offline check and the running proxy | **Accept** | `funcache check` already uses the parser of the proxy, reads certificates, and opens no port ([reload.rs](../src/reload.rs), `check`). Only a running proxy knows what is listed under *At runtime* in §3 | none: a new flag | A2 |
| 2 | Verified backend connections, even on loopback | **Amend**: exempt Unix sockets and loopback | `verify` with a Unix socket is refused as a mistake. Loopback and sockets are the [recommended deployment](../docs/deployment.md). Verifying them protects from nobody who is not on the machine already | none | A4, B2 |
| 3 | Evidence of freshness for each protocol | **Amend** for MySQL, MariaDB, PostgreSQL. **Defer** the bound for MongoDB | Following changes ends the results of a user who loses privileges, but the sign of life covers only the change stream. Details in §5 | opt-in setting | C1 to C4 |
| 4 | An administrator for one tenant | **Defer roles.** Accept a token for one server group | Two tokens, both for all groups. The owner of a rule is a name that the caller chooses, so [managed rules](../docs/managed-rules.md) prevent accidents and are no permission check | new settings; older versions refuse the file | B3 |
| 5 | What can ship alone, with mixed versions | **Accept**: the four items above and all of §7 | A version refuses a file with a setting that it does not know | replace all proxies first, then use the setting (§6) | B1 |

### What else the review changed

- **Client TLS cannot be required today.** `tls.mode` is `on` (offered) or `off`. A client that does not ask for TLS gets a plain connection. So NET01 needs a new value first, and this is useful without any profile.
- **Administrative changes are not recorded.** No log line says who changed a rule. This matters more than a durable queue for it.
- **`strict` is dropped for now.** It asked for things that do not exist (durable audit, roles, a second authorization mode). A profile that no configuration can pass helps nobody. `production` can be stricter in a later schema.
- **MCP with changes stays allowed** if it is authenticated. An assistant has no more power than the HTTP interface with the same token, so forbidding it alone closes nothing. Who wants less has the read-only token and `admin.mcp = "read"`.
- **A mistake in one server group does not reject the whole file.** One tenant could then block the changes of all others. See §4.
- **Missing in the matrix:** passwords that go to a server in the open, and logs with values of queries. Both are added.

## 2. Scope

A [tenant](../docs/tenants.md) is a server group, a database user within one, or both. Operators of proxies, databases and FoundationDB are trusted
with what they run: **who can read FoundationDB can read all shared results**. Use separate clusters where that is not acceptable.

The database decides about logins and privileges. FunCache keeps no passwords and passes each login on. A client that must have its permission checked
for every read sends it to the database, with `/* sqlcache: off */`.

### What somebody keeps who has lost a privilege

This is the threat of milestone C, and it is narrower than it sounds. A new connection always logs in at the server. Without following changes, what remains is:

| | For how long |
|---|---|
| Results that this user's own queries have stored | until the TTL ends |
| The same results with *new* data, if an account for refreshes is set (`prefetch.user`) | up to `prefetch.max_age` (10 min) |
| Results of other members of the same user group | **until somebody changes the rule** |

With changes followed, the first two end as soon as FunCache has read the change. The third stays, with a warning in the log: it is the main gap.

### Controls of `production`

Each applies to every listener, server group and destination that is in use. What is not used needs nothing.
*Exempt* means a Unix socket or a loopback address.

| ID | Control | Requirement | Can be checked today |
|---|---|---|---|
| NET01 | Clients | TLS required, with a configured certificate. Exempt: local listeners | no: needs `tls.mode = "required"` |
| NET02 | Database servers and mirrors | `tls = "verify"`. Exempt: local addresses | yes |
| NET03 | Passwords | `backend.cleartext_logins` is off | yes |
| ADM01 | Admin interface | A token on every address. HTTPS unless the address is loopback | yes |
| ADM02 | MCP | Advisory: `read` or `off`, if people do not review what assistants change | yes |
| OBS01 | Health port | No metrics on that of a proxy. Advisory for a cache node | yes |
| SEC01 | Passwords and tokens | Advisory: from files | yes |
| FDB01 | FoundationDB | All coordinators with `:tls`; certificate, key and authority are set | mostly, see §3 |
| ISO01 | Results shared between users | Advisory: list the user groups, for a person to confirm | only at runtime |
| ISO02 | Limits | Advisory: memory and connections for each group | files only |
| REV01 | Lost privileges | Changes are followed (`invalidation.enabled`) in groups that use the cache | setting yes, result at runtime |
| LOG01 | Administrative changes | Recorded in the log | no: needs the log |
| LOG02 | Values of queries | Log level `info` or above | the start value only |

Reasons for the less obvious ones:

- **NET01, PostgreSQL.** libpq, JDBC, Npgsql and pgx bind the login to the certificate if both sides have TLS. This works if FunCache has the [certificate and key of the server](../docs/postgresql.md#logins). There is one `[tls]` section for
  the process, so several servers with different keys do not fit into one proxy. With a managed database, clients need `channel_binding=disable`. This weakens the login, and the check must say so and not only print *pass*.
- **Cache nodes** need no control of their own. Their traffic has TLS 1.3, with a certificate and a secret from FoundationDB. So FDB01 protects it as well.
- **OBS01.** `/metrics` of a proxy has names of users and texts of queries. A process that is only a cache node has no admin interface, and its [state and metrics](../docs/running.md#state-for-programs) are only on the health port.
  A requirement would leave operators blind. An optional token for that port would allow a requirement later.
- **ADM01 on loopback.** Without a token, every program on the machine has full access. HTTPS on loopback would add nothing.
- **REV01 with `writes = true`** does not pass: privileges changed elsewhere are not noticed.

## 3. Milestone A: the check

```sh
funcache check -c funcache.toml --security-profile production --format json
```

- Without the new flags, output and exit status stay as they are.
- It reads the configuration, the files that it names, the cluster file, and the `FDB_TLS_*` variables. It opens no connection, resolves no name and writes nothing.
- It uses the settings as the proxy would: with defaults, and with what groups inherit.
- Several problems are reported together, not only the first.

**Exit status**

| | |
|---|---|
| 0 | no requirement failed |
| 1 | a requirement failed, **or the file is not valid** |
| 2 | wrong command line, such as an unknown profile |

Revision 1 had 2 for invalid files and 3 for *unknown*. But `funcache check` already gives 1 for an invalid file and 2 for a wrong command line, and a program would get two answers for the same file.
And some evidence exists only at runtime, always. So every check would have ended with 3, and 0 could not be reached. What was not checked is now a list of its own, which does not change the status.

```json
{
  "schema": 1,
  "profile": "production",
  "passed": false,
  "findings": [
    { "id": "ADM01", "scope": "admin", "status": "fail", "reason": "https_required",
      "key": "admin.tls", "remediation": "Configure a certificate and key for this listener." }
  ],
  "not_checked": [
    { "id": "REV01", "scope": "group:shop", "reason": "only_at_runtime" }
  ]
}
```

`status` is `pass`, `warn` or `fail`. A requirement that this version cannot check is in `not_checked` with the reason `not_supported`; it must never look like a pass. Findings are sorted by `id` and `scope`. Groups have their names, since an operator with 50 of them
cannot use a number; names of groups are already in metrics and logs.

**No secrets in the output.** No contents of files, passwords, tokens, keys or values of environment variables. Diagnostics name the setting and the line.

**At runtime.** These cannot be known from files:

- the identity of a server that answers, and whether the coordinators in the cluster file are still those in use;
- rules, limits and user groups that are in FoundationDB;
- whether changes are followed, for which databases, and whether the account may see users and roles;
- the log level now, and the environment of the real process, if the check runs elsewhere, as in CI. There, missing `FDB_TLS_*` variables are `not_checked`, not `fail`.

So the second step of A is the same evaluator in the running proxy, read-only: `GET /v1/security` and `funcache security`, with the same JSON. That answers for the deployment what the offline check answers for the file. It changes nothing and blocks nothing.

## 4. Milestone B: enforcement

### Parts that can ship alone

1. **`tls.mode = "required"`.** A client without TLS gets the error of its protocol before it sends a password. Unix sockets are exempt. PostgreSQL clients ask for TLS first, so refusing is easy; for MySQL the
   check belongs before the login is passed on, as with `require_secure_transport`.
2. **A log of administrative changes.** One line for each change by HTTP, command or MCP, and for each reload: time, token, source, action, server group, name of the rule, version before and after, and result. Also refused ones. No values of queries, no
   bodies, no secrets. It uses the log that exists (`FUNCACHE_LOG_FORMAT=json`), with a target of its own, so that it can be sent elsewhere. Each token gets a name for it.
3. **Tokens for one server group.** `[[admin.token_for]]` with a name, a token file, a list of groups, and `read` or `change`.
   - Routes for one group check the list. Everything for the process is refused: `reload`, `log`, `trace`, `purge`, and `/metrics`. A new route is refused until somebody has decided.
   - The token may set rules, flush, and use the emergency operations `suspend` and `blocked` in its groups.
   - It may not change the limits of the group itself, which protect others from it, and not put users into a user group.
   - Each proxy checks tokens by itself, so all proxies need the same ones.
   - Most changes name one server group already; `import` can have several, and is refused as a whole if one of them is not allowed. Reading without a group means all groups, and for this token only its own.
These need no profile. The five roles of revision 1 wait until users ask for more than *read* and *change*.

### The profile

The proxy refuses to start, or to use a changed file, if a requirement fails.

- **Chosen by `FUNCACHE_SECURITY_PROFILE` or `--security-profile`**, for `check` and `serve` alike, before there is a setting in the file. An older version would refuse the whole file because of an unknown `[security]` section, which makes a rolling upgrade or a way back impossible. The same was done for `skip_invalid_groups`.
- **A changed file** with a failure for the process is not used, as with any other mistake in it today.
- **A failure in one group** follows the setting [`skip_invalid_groups`](../docs/running.md). Off, the whole file is refused. On, this group keeps the settings that it had, which have passed, or is not served if it is new, and the state has `GroupInvalid`. So no group ever runs with settings that failed, and no tenant can hold up the others.
- **Rules in FoundationDB are not blocked** by the profile. Other proxies, perhaps without it, share them. They are findings at runtime.
- **If something fails later**, such as FoundationDB being away, the proxy goes on as it does today. The profile is about configuration.

### Not recommended

- **Refusing connections when the own certificate has expired.** Clients that check it refuse by themselves. For the others it would turn a warning into an outage. FunCache has the problem `CertificateExpiring` and a metric well before.
- **A durable intent before each change, and an outcome after it.** If durable records are needed: rules are changed in one transaction in FoundationDB, and a record written in the same transaction exists exactly if the change does. That needs no queue, no reconciliation, and no refusal
  of emergencies while a log server is down.

**Blockers of B as a profile:** items 1 and 2; A in use, so that it is known what real configurations fail; REV01 for MongoDB (§5) or its documented exclusion.

## 5. Milestone C: how old may authorization be?

### What exists

With `invalidation.enabled`, `REVOKE`, `DROP USER` and the like end the results of the users concerned, in both caches and for refreshes, with a position for each user that also holds for queries that were running at that moment (`allowed` in [invalidate.rs](../src/invalidate.rs)).
A sign of life, about once per second, says that changes up to a known position were read. Without one for 5 s, only results younger than `fallback_ttl` or a minimum TTL are used. A proxy that has just started has no such sign, and begins the same way.

So generations, resynchronization and the check before both caches are there. Two things are missing: **a bound that a minimum TTL cannot extend**, and **user groups**.

### One number in place of two modes

```toml
[invalidation]
enabled = true
max_privilege_age = "10s"     # proposed; not set by default. Per group
```

*A result is used only if the privileges of the user are known as they were at most this long ago. Otherwise the query goes to the database, with the client's own login.*

- `tracked` and `strict` of revision 1 differ in what happens "immediately on loss of evidence". A loss cannot be seen immediately: it is a silence, and takes some time to be one. So both are the same rule with another number.
- No comment, rule, `min_ttl` or `fallback_ttl` extends it.
- While the bound is exceeded, nothing is stored or refreshed either. Then the whole load goes to the database. The limits for it (`database_running`, `database_wait`) protect it, and the documentation must say to set them.
- The age counts **from when the position was asked for**, not from when the sign of life arrived. Otherwise the time to catch up is missing in it.
- Values below what a protocol can prove are refused at the start, with the smallest possible one.
- The state has the age for each group, and metrics have it and the queries that passed the cache because of it.

**User groups.** When a member loses privileges, FunCache stops sharing for this user: the user gets a private cache, as without a group, until the rule is set again. This is safer than today's warning and costs only hits. It needs no setting, but it changes behaviour, so it belongs in the release notes.

### What each protocol can prove

| | Lost privileges are seen by | Smallest bound | Missing |
|---|---|---|---|
| MySQL, MariaDB | the binary log, in order with all other changes | a few seconds, to be measured | the time of the question in the sign of life |
| PostgreSQL | comparing the catalog, at least every second when there are changes, otherwise every `fallback_ttl` | `fallback_ttl` (10 s by default) | the comparison needs a time of its own in the sign of life |
| MongoDB | asking for users and roles every 5 s | none yet | the sign of life covers the change streams and says nothing about this question. Without `viewUser` and `viewRole`, the group still counts as followed |

**Not supported, and refused together with `max_privilege_age`:**

- `invalidation.writes`, and groups that do not follow changes;
- MongoDB, until its question about users is part of the evidence;
- PostgreSQL databases that are not followed: there the query goes to the database.

**Cannot be seen, and must be documented as outside the bound:**

- changes with `sql_log_bin = 0`, or made directly on a replica, and a new value of `mandatory_roles` (MySQL);
- groups in a directory such as LDAP that give privileges. The database itself learns of these at the next login;
- what an open session keeps in the database itself, as [described](../docs/invalidation.md#revoked-privileges).

**Blockers of C:** the time of the question in the sign of life; a sign for privileges in PostgreSQL and MongoDB; stopping to share after a loss; a measurement of the real bound for each protocol, also with a large transaction in the log; a measurement of the load when everything passes the cache.

## 6. Tests, rollout, way back

Use servers made for the test, generated credentials, and synthetic markers in place of secrets.

| Test | Expected |
|---|---|
| A1 | Without the new flags, output and status of `check` are the same as before, for a valid file, an invalid one and a wrong command line |
| A2 | The check and a running proxy give the same findings for the same file, with inherited settings and one group that differs. The check makes no network call (`strace`) |
| A3 | Markers in every setting and file that takes a secret never appear in the output, for valid and invalid files |
| A4 | Unix sockets, `127.0.0.1`, `::1` and `localhost` are exempt; `0.0.0.0`, `::` and other names are not |
| B1 | With the profile, a changed file with one failing group: with and without `skip_invalid_groups` as in §4. The version before starts with the same file |
| B2 | TLS required: refused without TLS, for each protocol, before a password is sent. PostgreSQL with `channel_binding=require` and the server's certificate. Unix sockets go on |
| B3 | A token for one group: every route, found from the router and not from a list in the test, over HTTP and MCP, for its own group, another one and none |
| B4 | Each change, and each refused one, has one line in the log with the right token, without markers from the request |
| C1 | `REVOKE` while a query runs: its result is not used afterwards. One proxy, and two that share |
| C2 | A member of a user group loses a privilege: no result of the others from then on, and the others go on |
| C3 | The reader is stopped: just before the bound results are used, after it none, with `min_ttl` longer than the bound |
| C4 | Two proxies of different versions share results during an upgrade, with the bound in one of them |
| C5 | Hit latency with and without the bound, and load of the database while everything passes the cache. With workload and hardware |

**Upgrade of a fleet**

1. Run the check against the file in use. Change what can be changed with the version in use.
2. Replace all proxies and cache nodes, one after another, with the same file. Nothing changes.
3. Use new settings in the file (`tls.mode = "required"`, tokens for groups, `max_privilege_age`). They need all proxies on the new version, as older ones refuse the file.
4. Set the profile for one proxy, then for the others. This needs a restart.

No separate name for the results in FoundationDB is needed: the format stays, and the bound is checked when a result is used, not when it is stored. But a proxy of an older version does not check it, so the bound holds only when step 2 is complete.

**Way back:** remove the new settings from the file, then replace the proxies. The other order leaves proxies that do not start. Nothing weakens the profile by itself.

## 7. Independent of all this

All four are worth doing now.

| | State today | Recommendation |
|---|---|---|
| `SECURITY.md` | missing; private reports are switched off on GitHub | Switch on *private vulnerability reporting*, and name it there, with the supported versions: the newest release. **The maintainers have to decide who answers** |
| Advisories and licenses | no check | `cargo deny` for each pull request and every night, as new advisories come without a commit. An exception needs a reason and a date |
| Actions | tags such as `actions/checkout@v4` | Commit hashes, with Dependabot to renew them. Write permissions are already limited to the jobs that publish |
| Releases | `SHA256SUMS` only | Attestations of GitHub for archives and image (`gh attestation verify`), and a CycloneDX list. First for one release, then as a condition |

## 8. Open questions for the maintainers

1. Who answers security reports, and how fast?
2. Is stopping to share after a lost privilege right as a default, or should it be a setting?
3. Are tokens for one server group wanted now, or when somebody asks?

## Appendix A — MySQL service accounts and local validation

**Review decision.** Should FunCache ship a MySQL provisioning example and an
opt-in, read-only grant report? The existing [monitoring](../docs/server-groups.md)
and [binary log](../docs/invalidation.md) guides specify grants. This proposal
adds a combined template, source address guidance and a way to compare effective
permissions with those documented for enabled features.

### A.1 Provisioning template

Use a separate identity for each function. The monitor needs replication
status and performance metadata. The log reader needs access to the binary
log and metadata about views and foreign keys. Its global SELECT also allows
reading application data directly. Treat its credentials as sensitive as a
full database export. Omit this account when binary log tracking is disabled.
Keep application privileges independent of either service account.

The following template reproduces the final lab grants. Replace every
`172.17.0.1` with the source address MySQL sees for the intended client.
This was the lab's Docker gateway. Multiple processes can share that address,
so the host restriction alone cannot distinguish them. Account for all approved
proxy egress addresses during failover. Avoid a wildcard host by default.

For a new disposable MySQL 8.4 instance, create the fixture table first.
Have the provisioning system capture each generated password directly into
a separate secret store. Keep password output out of deployment logs.

```sql
CREATE USER 'fc_mon'@'172.17.0.1' IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL;
GRANT REPLICATION CLIENT ON *.* TO 'fc_mon'@'172.17.0.1';
GRANT SELECT ON performance_schema.* TO 'fc_mon'@'172.17.0.1';

CREATE USER 'fc_log'@'172.17.0.1' IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL;
GRANT SELECT, SHOW VIEW, REPLICATION SLAVE, REPLICATION CLIENT
  ON *.* TO 'fc_log'@'172.17.0.1';

CREATE USER 'fc_reader'@'172.17.0.1' IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL;
GRANT SELECT ON lab.items TO 'fc_reader'@'172.17.0.1';
```

The lab generated passwords outside MySQL. The template uses MySQL's password
generator for convenience. Set independent user and password_file values in
`[monitor]` and `[invalidation]`. Only the test client receives the reader
credential. Inspect SHOW GRANTS for each account after provisioning. The lab
had no role assignments, SUPER or GRANT OPTION. The tested grants establish
a working baseline. Individual grants were not removed to prove minimality.

### A.2 Recorded observations

Tested the checksum-verified FunCache 27.1.3 Linux x86-64 release (tree
`2e7a2bce98e5073aadb700115c1de3d793da867b`) with MySQL Community 8.4.13.
One proxy used a local cache and a single writable primary with row-based
binary logging. Discovery was disabled. After restricting all three accounts
to the observed gateway, the proxy restarted and established fresh connections.

| Check | Final run |
| --- | --- |
| Monitoring | FunCache identified MySQL 8.4.13 as the writable primary |
| Reader | Direct and proxied results agreed on all six reads per path |
| Cache | Four hits in six proxied SELECTs (66.7%). Session setup statements excluded |
| Change tracking | One transaction observed and one query fetched again after the update |
| Transport | Accounts required SSL. Backend TLS was required. NET02 would exempt this loopback connection. Remote certificate verification was outside this run |

To repeat, use a synthetic table `lab.items(id INT PRIMARY KEY, label VARCHAR(40))`
with row 1. Connect to database lab in autocommit mode as fc_reader. Run the
following statement three times directly and three times through the proxy.

```sql
SELECT /* sqlcache: ttl=5m */ label FROM items WHERE id=1;
```

Change the label through a separate fixture writer on MySQL. The lab waited
one second and repeated both sets of reads within the TTL. Compare the label
with the writer's committed value and inspect `funcache changes` and
`funcache queries`. The wait is an observation interval, not a latency guarantee.
This exercise covered data changes only. Privilege revocation, role changes,
cross-user isolation and shared cache behavior remain unverified.

### A.3 Proposed grant report and acceptance criteria

Extend the proposed online `funcache security` command with an explicit
`--mysql-grants` option for administrators.
Keep the offline check in §3 free of network calls. For each enabled MySQL
service, connect using its configured credentials and transport policy.
Inspect only that session's matched account, active roles and grants. Never
require an administrative login, modify grants or read application rows.
Compare privilege scope as well as privilege name. Report separately whether
a broader grant satisfies a requirement and whether it exceeds the baseline.

Use the §3 status and exit conventions. Include service, group name,
required scope, observed scope and reason code in JSON. Redact raw grant
statements, host addresses, credentials and database identifiers. Limit
detailed output to authorized operators.

| ID | Acceptance criterion |
| --- | --- |
| MY1 | The template provisions three distinct TLS-required identities on a fresh fixture. The monitor identifies the primary and the reader and log checks reproduce A.2 |
| MY2 | A wildcard service host and a shared monitor/log identity each produce a distinct warning. The scoped template triggers neither |
| MY3 | Synthetic grant fixtures distinguish missing scope, sufficient scope and unnecessarily broad scope. Flag global SELECT for the monitor and explain why it is expected for the log reader |
| MY4 | Resolve active role grants when observable. List incomplete role evidence, unsupported server versions or unavailable connections in `not_checked` with a reason. Never infer permission from login alone |
| MY5 | With invalidation disabled, skip the log account entirely. Verify no mutations, no application reads and no secret values in either output format |
