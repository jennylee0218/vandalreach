# Demo: Claude over the MongoDB MCP server

Claude Code reads the `wikiwatch` Atlas database through the official MongoDB MCP server
(`mongodb-mcp-server@3.4.0`, configured in [`.mcp.json`](../.mcp.json)). It is read-only twice over:
the server runs with `--readOnly`, and its connection string is the `wikiwatch_mcp` user, which has only
the `read` role on `wikiwatch`. The config file holds no secret: `${MDB_MCP_CONNECTION_STRING}` comes from
`env.sh`.

## Run it

Start Claude Code with the connection string in the environment:

```bash
source env.sh
claude
```

Type `/mcp` and check that `mongodb` shows as connected, then ask the questions below. Each question has a
DuckDB query that answers it a second way, from the Parquet files. The two answers must match.

To run it without a session (used for the recorded check on 2026-12-01):

```bash
source env.sh
echo "<question>" | claude -p --tools "" --mcp-config .mcp.json --strict-mcp-config --allowedTools mcp__mongodb
```

## Questions and their checks

**1. Which 3 pages had the most total exposure, and how many incidents did each have?**

```bash
.venv/bin/python -c "import duckdb; print(duckdb.sql(\"select title, round(sum(exposure_views)) exposure, count(*) incidents from 'data/lake_full/gold/incidents/*.parquet' group by 1 order by 2 desc limit 3\"))"
```

**2. Of incidents started by temporary accounts in October, what share were reverted by ClueBot NG, and what was their median time to revert?**

```bash
.venv/bin/python -c "import duckdb; print(duckdb.sql(\"select round(100*avg((reverter_kind='ClueBot NG')::int),1) pct_cluebot, median(duration_s) filter (where reverter_kind='ClueBot NG') med_s from 'data/lake_full/gold/incidents/*.parquet' where editor_type='temporary' and start_ts >= '2026-10-01'\"))"
```

**3. Find incidents whose revert reason mentions 'BLP' (biographies of living people). Which page had the most exposure?**
Atlas Search is the natural tool here. Claude should use `aggregate` with a `$search` stage on the `incidents_search` index.

```bash
.venv/bin/python -c "import duckdb; print(duckdb.sql(\"select title, round(exposure_views) from 'data/lake_full/gold/incidents/*.parquet' where regexp_matches(revert_comment, '\\\\bBLP\\\\b') order by 2 desc limit 1\"))"
```

**4. Right now, what are the 5 riskiest open edits in the live review queue?**
This one reads `live_queue`. Check it against the dashboard's "Review next" table, which shows the same documents.

## Recorded run (one-day sample, 2026-12-01)

For question 1, Claude made four read-only calls: `collection-schema`, `aggregate` (group by `page.id`), a
data-quality `aggregate`, then a `find` on the top pages. It answered:

| Page | Total exposure | Incidents |
|---|---|---|
| Anna's_Archive | ~29,621 | 3 |
| Carrie_(miniseries) | ~29,011 | 1 |
| Clayface_(film) | ~20,991 | 2 |

DuckDB on the same data gives `Anna's_Archive 29621.0 3`, `Carrie_(miniseries) 29011.0 1` and
`Clayface_(film) 20991.0 2`, so the two match. Unprompted, Claude also flagged that 1,152 incidents are
`truncated`. Their bad version outlasted the one-day pageview window, so their exposure is a lower bound.
