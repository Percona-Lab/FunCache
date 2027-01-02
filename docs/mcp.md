# AI assistants: MCP server and skills

Two things, which work together or alone:

- The **MCP server** lets an assistant see what a running proxy does, and change its rules and limits.
- The **skills** teach an assistant to use FunCache well: caching hints in the code, choosing a TTL, finding problems, running the proxy.

## MCP server

It is part of the proxy, at `/mcp` on the admin address. Nothing has to be installed.

```sh
# Claude Code
claude mcp add --transport http funcache http://127.0.0.1:3380/mcp
claude mcp add --transport http funcache http://proxy:3380/mcp --header "Authorization: Bearer $FUNCACHE_TOKEN"

# Codex
codex mcp add funcache --url http://127.0.0.1:3380/mcp
codex mcp add funcache --url http://proxy:3380/mcp --bearer-token-env-var FUNCACHE_TOKEN
```

For programs that start MCP servers themselves, `funcache mcp` does the same on standard input and output and talks to the proxy over the network:

```json
{
  "mcpServers": {
    "funcache": {
      "command": "funcache",
      "args": ["--admin", "proxy:3380", "mcp", "--read-only"],
      "env": { "FUNCACHE_TOKEN": "..." }
    }
  }
}
```

### Try

- "Is the cache worth it for this application? What else could we cache?"
- "Why is this query not cached: SELECT ..."
- "Which user makes the most load, and what would be a sensible limit?"
- "Cache the three queries that save the most, with at most 10 seconds, and check the effect in five minutes."

### Tools

| Only read | |
|---|---|
| `overview` | All [problems](running.md#state-for-programs) with their codes, whether the configuration is in use, servers, both cache tiers, connections |
| `report` | Is the cache worth it, what else could be cached: like `funcache report` |
| `list_queries` | Statistics of query patterns |
| `explain_query` | Would this statement be cached, and why not? The statement is not run |
| `usage` | What server groups and users take |
| `list_rules` | Rules and limits |
| `mirroring` | Copies of SELECTs for a test server: reached, finished, failed, dropped, and how fast: like `funcache mirror` |
| `changes` | Is the binary log followed, and which tables end the most results: like `funcache changes` |

| Change something | |
|---|---|
| `set_query_rule` | Cache a query pattern, block it, limit how many run at once, or give it more or less time: [rules for queries](query-rules.md) |
| `set_table_rule`, `set_user_rule`, `remove_rule` | Caching rules for tables and users; remove any rule |
| `set_limits` | Limits for a server group, a user, or every user |
| `suspend` | Refuse a user, or let them in again |
| `flush` | Discard results |
| `set_mirroring` | Send copies of SELECTs to the configured test server, or stop that; for this proxy only |

Changes apply at once, to all proxies that share FoundationDB, and remain after a restart. The tools return what was there before, so a change can be
taken back. The documentation of the running version is there as resources, `funcache://docs/...`.

### What an assistant can see and do

- It sees the texts of query patterns, without their values (with full access also examples of [mirrored](mirroring.md) queries that failed, with values), and the names of users, tables and servers. It sees no results and no passwords, and cannot run SQL.
- **With full access it can change what your applications get**: a rule for the wrong query gives them old data, or an error. Most assistants ask before
  they use a tool that changes something; keep it that way for production.
- For looking only, use the second token, or `--read-only`. The tools that change something are then not offered, and refused.

```toml
[admin]
token = "..."         # everything
read_token = "..."    # /metrics, reports, and the tools that only read
mcp = "full"          # "read": no changes over MCP, whatever the token; "off": no MCP
```

- Without a token, everybody who can reach the admin address may use it, as with the other commands. FunCache therefore needs one for any address but the local ones.
- Each change is in the log with the name that the client gave itself: `mcp: claude-code 2.1 called set_query_rule {"id":"63066f99da9e708c","ttl":"10s"}`.

Supported are the protocol versions 2026-07-28 and, for older clients, 2024-11-05 to 2025-11-25. Tested with Claude Code and the official Python library, versions 1 and 2,
over HTTP and standard input. There are no sessions, so several proxies can be behind one load balancer; reports then describe the one that answered.

## Skills

| Skill | For |
|---|---|
| [funcache-in-code](../skills/funcache-in-code/SKILL.md) | Developers: caching hints in SQL and in [the frameworks of seven languages](../skills/funcache-in-code/references/frameworks.md), how old data may be, transactions |
| [funcache-tuning](../skills/funcache-tuning/SKILL.md) | Finding queries worth caching, setting rules, checking the effect |
| [funcache-troubleshooting](../skills/funcache-troubleshooting/SKILL.md) | Not cached, too old, slow, refused |
| [funcache-operations](../skills/funcache-operations/SKILL.md) | Installing, configuring, watching |

They follow the open [Agent Skills](https://agentskills.io) format.

```sh
# Claude Code, inside of a session
/plugin marketplace add Percona-Lab/FunCache
/plugin install funcache@funcache

# Codex, Cursor and others: into the project
npx skills add Percona-Lab/FunCache

# By hand: into the repository of your application, for everybody who works on it
cp -r FunCache/skills/funcache-in-code .agents/skills/      # Codex
cp -r FunCache/skills/funcache-in-code .claude/skills/      # Claude Code
```

The first skill needs no access to a proxy. The examples in it are run against a real proxy by `tests/frameworks/run.sh`.
