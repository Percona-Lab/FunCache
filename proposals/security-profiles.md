# Security profiles for shared FunCache deployments

**Draft for review · based on main at 8f17894 · no runtime changes**

Decide first whether to ship an offline production check. It lets an operator answer
“Can I put this configuration on a shared network?” before starting a proxy.
The larger decision is what to do when a proxy cannot establish how recently it
checked a user's permissions. We propose passing queries to the database under
the user's own identity while cache use is suspended.

All new options, output fields and policy names below are proposals. Existing
installations keep their behavior until an operator opts in. Each milestone
requires its own implementation review.

## 1. Decisions for the reviewing agent

Review the contracts below against the linked documentation and the current
configuration parser, reload path and integration fixtures. Return a table with
one row per decision, a verdict (accept, amend or defer), a repository reference,
a compatibility consequence and the test that would settle any uncertainty.

1. Can the current offline checker and runtime use one policy evaluator without
   opening sockets during validation? Identify inputs only the runtime can know.
2. Should production require verified backend connections even on loopback?
   Check the PostgreSQL channel binding and local deployment cases.
3. Is the proposed per-protocol evidence of freshness sufficient for a stated
   time bound? List unsupported combinations explicitly. Recommend deferral
   where a bound cannot be measured.
4. Can a scoped administrator reconcile rules without acquiring authority over
   other tenants? Cover the existing emergency operations and managed rules.
5. Which controls can ship independently? Specify migration steps for an
   existing fleet with mixed versions, including any required restart.

Finish with a go or no-go decision for milestone A and separate blockers for
B and C. Review the design only. Use synthetic fixtures for any test proposals.
Do not change running services or publish configuration or credentials.

## 2. Scope and compatibility

A [tenant](../docs/tenants.md) can be a server group, a database user within
one, or both. A user sharing group is a separate, explicit grant to reuse
results across identities. Treat proxy operators, database administrators and
FoundationDB operators as trusted for the infrastructure they control.
Profiles cannot isolate data from an administrator of the underlying storage.
Use separate clusters for separate administrative trust domains.

The database remains responsible for login and authorization. A bounded delay
in observing changes is different from checking permissions on every read.
Applications requiring the latter must send those reads to the database.
Profiles do not change transaction semantics, database session lifetimes,
or the database's own rules for already open sessions.

### Proposed policy matrix

Each cell is a requirement unless marked advisory. Apply checks to every active
listener, server group and configured destination, including inherited settings.
An unused feature has no prerequisites. An unsupported required control blocks
enforcement for that configuration.

| ID | Control | production | strict |
| --- | --- | --- | --- |
| NET01 | Database links | Require client TLS with configured certificate and key. Verify server identity and chain for backends and mirrors | Same |
| ADM01 | Admin listener | Authenticate on every address. Require HTTPS outside loopback | Authenticate and require HTTPS everywhere |
| ADM02 | MCP | Allow read or off | Off |
| OBS01 | Health listener | Keep unauthenticated metrics disabled | Same |
| SEC01 | Configured passwords and tokens | Recommend file sources | Require file sources |
| FDB01 | Shared storage | Require TLS endpoints, client credentials and server identity policy | Same |
| ISO01 | Sharing between users | Explicit membership approved by a group administrator | Disallow sharing |
| ISO02 | Tenant capacity | Recommend explicit memory and connection limits | Require positive bounds for each tenant, including new users via defaults |
| REV01 | Authorization changes | Require tracked or strict mode for cached groups | Require strict mode |
| LOG01 | Administrative audit | Enable structured events | Also require durable recording of administrative changes |

Omitting a profile preserves today's defaults, including the behavior of
[the example configuration](../funcache.example.toml). Do not label that
configuration production-ready. Profile selection validates effective settings.
It never silently changes a listener, enables tracking or installs a certificate.

## 3. Milestone A — offline assessment

Extend [funcache check](../docs/running.md) using the existing parser and
configuration resolution rules. A separate check-security command would
duplicate the operator workflow.

```sh
funcache check -c funcache.toml --security-profile production --format json
```

- With no new flags preserve legacy output and status. Accept production
  and strict for assessment. Unknown names are invocation errors.
- Read local configuration, referenced files and relevant FoundationDB client
  settings. Do not start listeners, contact services, query live rules, resolve
  DNS or write state. Use the same defaults and group overrides as startup.
- Report every applicable control. Use pass, warn, fail and unknown. Report
  unknown for runtime-only evidence and for requirements not implemented yet.
  Include a coverage flag so automation can distinguish a clean offline check
  from full deployment verification. Omit inapplicable controls.
- Exit 0 if all applicable required checks pass, 1 if any fail, 2 for invocation,
  parse or unreadable configuration errors, 3 for incomplete required evidence
  with no failure. Precedence is 2, 1, 3, 0. Advisory warnings alone return 0.
  Missing required settings are policy failures. Never treat unknown as pass.
- JSON output is one object on stdout. Sort findings by control and scope.
  Use stable reason codes, configuration key paths and remediation text.
  Use ordinal group identifiers. Exclude raw file contents, DSNs, query text,
  credentials, key material and environment values from all diagnostics.
  Text output must carry the same decisions.

Example excerpt for a remote admin listener with authentication and no TLS
(other findings omitted).

```json
{
  "schema": 1,
  "profile": "production",
  "coverage_complete": false,
  "findings": [
    {
      "id": "ADM01",
      "scope": "admin",
      "status": "fail",
      "reason": "https_required",
      "key": "admin.tls",
      "remediation": "Configure a certificate and key for this listener."
    }
  ]
}
```

Ship with an annotated example, a checklist for runtime evidence and a migration
guide. Link to [file rotation and TLS](../docs/running.md), [MCP access](../docs/mcp.md)
and [shared cache operations](../docs/shared-cache.md). The first release can
report partial coverage. It must not advertise runtime enforcement.

## 4. Milestone B — enforce deployment policy

Proposed persistent selection is `[security]` with `profile = "production"`
or `"strict"`. The check flag can assess a different profile without editing
the file. Startup uses only the file. Changing or removing an active profile
requires a restart. Reject unknown profiles and unsupported capabilities
before binding any listener.

Validate the complete candidate at startup and on reload. With a profile active,
a policy failure rejects the entire candidate, even when partial group reload
is configured. Keep the previous configuration, emit a reason code and report
the rejection in status. Recheck the effective rules on each managed or live
change before publication. Reject the entire change atomically on failure.
A runtime dependency becoming unavailable uses the state transitions in §5.

### Transport and secret lifecycle

- For NET01, distinguish offering TLS from requiring it. Verify identity against
  the configured destination name and trust roots. Do not silently downgrade.
  Include monitoring, prefetch and change tracking connections in the inventory.
  Test [PostgreSQL channel binding](../docs/postgresql.md) with supported
  drivers before claiming support. Defer incompatible configurations explicitly.
- For ADM01, wildcard binds count as remote. Preserve separate read and write
  credentials. Use the existing file rotation overlap for planned replacements.
  Report reload failures and certificate expiration without printing secrets.
  Keep a last valid certificate only while valid. Reject new TLS handshakes
  after expiry. Document emergency credential revocation separately from rotation.
- For FDB01, check every coordinator address for the TLS suffix and require
  configured client certificate, key, CA and peer verification criteria.
  Local checks cannot prove the identity of a remote peer. Confirm connectivity
  and verification at runtime before using shared results. Document cluster
  network restrictions, encrypted storage and backup ownership as operator tasks.
- For OBS01, keep liveness and readiness distinct from protected metrics. Use
  authenticated admin metrics for dashboards. Treat captures and query samples
  as sensitive exports with explicit access and an operator-set deletion date.

### Administrative authority

Use a server-side permission check shared by HTTP, CLI and MCP. Effective
authority is the intersection of credential scope, role, transport policy,
MCP mode where applicable, and [managed rule ownership](../docs/managed-rules.md).
Unclassified actions are denied for scoped identities. A client-side read-only
flag can narrow authority. It cannot grant it.

| Proposed role | Allowed operations |
| --- | --- |
| Observer | Aggregate health and metrics within scope |
| Analyst | Observer plus normalized query reports within scope |
| Operator | Observer plus scoped flush and refresh |
| Tenant administrator | Analyst and operator plus rules and quotas within delegated bounds |
| Administrator | Global configuration, assignments, exports and emergency operations subject to profile |

Require an explicit group for scoped actions. Reject a bulk operation spanning
unassigned groups before changing any group. Exclude raw captures, identity
management and sharing grants from tenant roles by default. Grant sharing
approval separately to an administrator responsible for the whole server group.
Preserve existing full and read tokens under the legacy configuration. Require
distinct principal IDs for automation and people under enforced profiles.
A preview of a proposed change must not mutate state. Reauthorize at apply time.

### Audit events

Write versioned JSON with UTC time, event ID, principal ID, source (HTTP, MCP,
reload or internal), action, opaque scope ID, decision, reason code and policy
revision. Record administrative decisions, changes to sharing and credentials,
tracking state transitions and configuration reloads. Avoid query literals,
result data, request bodies and secret values. Never log each cache hit.

Production uses a bounded queue and exposes dropped event counts. Strict mode
requires a durable intent record before an administrative mutation and a
correlated outcome afterward. Reject new mutations when the sink cannot accept
intent records. Surface incomplete outcomes for reconciliation after restart.
Keep database forwarding available. Document retention, access and rotation.

## 5. Milestone C — authorization freshness and tenant isolation

Define a per-server-group policy with proposed keys `authorization_mode`
and `max_auth_age` under the group's security settings. A group inherits the
global values and may tighten them. Require an explicit positive duration in
tracked and strict modes. A query hint, minimum TTL or user rule cannot extend
this bound. Keep legacy behavior for unprofiled groups without these keys.

| Mode | When evidence is unavailable |
| --- | --- |
| ttl | Retain existing expiration behavior. Only available without enforcement |
| tracked | Serve only previously eligible entries until the last verified observation plus max_auth_age. Stop populating immediately |
| strict | Stop serving and populating immediately on loss of evidence or when the bound expires |

A verified observation proves that relevant authorization changes through a
known source position or snapshot have been applied. Use monotonic elapsed
time and account for source lag. A connected socket or a recent unrelated
data change alone is insufficient. If coverage cannot be established, mark
the group ineligible. A quiet source needs a verified watermark or a fresh
snapshot. A restart always starts without evidence.

1. **Starting or recovering.** Forward to the database using the client's
   authorized session. Skip local hits, shared hits, fills and prefetch until
   a consistent baseline and current position are established.
2. **Current.** Bind results and in-flight work to a group, effective identity,
   session context and authorization generation. Apply the same eligibility
   check before serving either tier and before publishing a completed fill.
3. **Change observed.** Advance the affected generation before allowing reuse.
   Invalidate affected memberships and derived refresh work. When affected
   identities are uncertain, invalidate the whole group. Suspend any sharing
   grant whose equivalence must be reconfirmed.
4. **Evidence lost.** Apply the mode table. At the exact age boundary, bypass
   the cache. If authorized forwarding is unavailable, return the normal
   database availability error. Never substitute a more privileged session.
5. **Resynchronized.** Require a verified replay or a new baseline and a fresh
   generation before re-enabling hits. Old shared entries must remain
   ineligible across proxy restarts and concurrent fills.

For a shared tier, require compatible policy revisions and a common generation
scheme across proxies. Isolate old and new namespaces during migration.
If coordination cannot establish compatibility, disable shared reuse.
A local cache still needs independent valid authorization evidence.

### Protocol-specific review gates

| Protocol | Evidence the reviewer must establish before enabling strict mode |
| --- | --- |
| [MySQL and MariaDB](../docs/invalidation.md) | Coverage of account and role changes, binary log position and lag, source transitions and open-session semantics. Document administrative changes outside the observed stream |
| [PostgreSQL](../docs/postgresql.md) | Coverage across databases for role changes, table grants and row security context. Define a fallback when a relevant database is outside WAL coverage |
| [MongoDB](../docs/mongodb.md) | Successful user and role observations with the necessary metadata permissions. Include observation interval and processing delay in the bound |

When evidence cannot support the requested guarantee, reject that mode for
the affected configuration. Do not promise immediate global revocation.
Publish per-group mode, state, last verified age and bounded reason codes in
authenticated status. Export counts of cache bypasses and recovery transitions
without user or query labels. Alert on extended bypass and watch database load.

## 6. Acceptance tests and rollout

Use throwaway services, generated credentials and a controllable clock. Run the
cache cases with one proxy and with two proxies sharing a tier. Exercise each
supported protocol and record explicit skips with the unsupported reason.

| Test | Fixture and expected result |
| --- | --- |
| A1 | Compare existing check output and exit status before and after the change with no flags. No difference |
| A2 | Evaluate inherited settings with one group override. Only the affected scope fails. Assert stable JSON ordering and no network activity |
| A3 | Cover all four exit codes, mixed outcomes and unknown profiles. Verify synthetic secret markers never appear in stdout or stderr |
| B1 | Load a compliant configuration, then reload a candidate containing one incompatible group. Verify the prior revision and listener set remain active |
| B2 | Rotate test certificates and token files. Verify overlap, removal, invalid replacement diagnostics and expiry handling |
| B3 | Exercise each role across HTTP and MCP with an in-scope group, an unrelated group and a mixed batch. Check authorization, state and audit agreement |
| B4 | Pause the audit sink. Verify production drop reporting, strict mutation refusal and continued authorized database forwarding |
| B5 | Check local and remote admin binds, health metrics, peer identity validation and FoundationDB configuration with synthetic certificates |
| C1 | Fill distinct tenant results for identical reads. Verify group, user and session isolation across local hits, shared hits, pool reuse and refresh |
| C2 | Apply a role change during a fill. Verify a previous generation cannot publish or serve results after the change is applied |
| C3 | Pause observations just before, at and after the configured bound. Assert tracked and strict behavior separately, including no fills |
| C4 | Restart one proxy, change source and restore tracking. Require resynchronization before reuse. Verify unrelated groups stay available |
| C5 | Compare database-only, legacy and enforced modes for hit latency, throughput, memory and database load during bypass. Report p50 and p99 with workload and hardware |

**Delivery order.** Ship A independently. Implement B transport, permissions
and audit behind explicit opt-in controls. Ship full profile enforcement only
when every required control including C is supported for that deployment.
Document user-visible changes in [Next release](../docs/releases.md) when
implementation lands.

**Migration.** Run A against the existing fleet. Resolve failures and obtain
runtime evidence for unknowns. Measure database capacity for full bypass.
Canary one isolated server group with separate cache storage or namespace.
Observe authorization age, bypass rate, audit delivery and backend saturation.
Expand only after tests pass and operators approve the measured load.
Keep older binaries on their original configuration and namespace.

**Rollback.** Drain the canary, stop shared reuse, restore the previous
binary and matching configuration, and start with empty caches. Confirm
database forwarding and monitoring before restoring traffic. If the earlier
policy is unacceptable, keep caching disabled until the issue is resolved.
Never downgrade a policy automatically during recovery.

## 7. Independent repository work

These changes can proceed without the profile implementation.

- Publish SECURITY.md after maintainers confirm a private reporting channel,
  supported versions and response ownership. Link it from the README.
- Add a scheduled and pull-request Rust advisory check against Cargo.lock.
  Record an owner, rationale and expiration for each approved exception.
  Review dependency licenses and sources separately with cargo-deny.
- Pin actions to reviewed commit IDs in [CI](../.github/workflows/ci.yml)
  and [release builds](../.github/workflows/release.yml). Keep write permissions
  scoped to publishing jobs. Automate updates through reviewed pull requests.
- Attach a CycloneDX inventory and signed provenance for release archives and
  image digests alongside current checksums. Document verification against
  the expected repository, workflow and release tag. Verify a sample release
  from a clean environment before requiring this in the publication job.
