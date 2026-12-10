# River Air Flight Recovery — Streamhouse Walkthrough

Built on [Confluent Cloud for Apache Flink](https://docs.confluent.io/cloud/current/flink/overview.html),
[Lightning Tables](https://docs.confluent.io/cloud/current/lightning/overview.html),
[RTCE](https://docs.confluent.io/cloud/current/ai/real-time-context-engine/overview.html), and
[Tableflow](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html).

River Air runs 180 flights a day through its SFO hub. Flight RA417 from Chicago slips by nearly two
hours, and 150 of its passengers miss their connections. The demo has three scenes:

1. **Live flights and passengers.** The app reads `flight_status`, `flight_impact`, and `passenger_state`
   through Lightning Tables: every flight today, its delay, how many passengers it puts at risk, and its seat map.
2. **Connection risk and hotel-aware recovery.** Flink recomputes each connection as flight updates
   arrive. Each HIGH-risk passenger gets two rebooking offers; overnight ones include a hotel. When
   the Grand Hyatt at SFO sells out, selecting it swaps in the Hilton, so the passenger chooses between the Marriott and the Hilton.
3. **History in Iceberg.** Tableflow writes `flight_impact` and `passenger_recommendations` to
   Iceberg in S3 with an AWS Glue catalog, and Athena answers: how many flights were delayed in the
   last 30 days, how many passengers were impacted, what it cost, and how long recovery takes.

The Flink SQL is in [`terraform/airline-demo/sql/`](../../terraform/airline-demo/sql/) (files `20`–`25`),
and the [data model](./data-model.md) explains every field.

## Run the demo

`uv run deploy --with-labs` provisions everything, publishes 30 days of history and today's flights, starts a
90-minute live stream in the background (log: `tmp/datagen.log`), enables Lightning Tables and RTCE,
and offers to start the app at http://127.0.0.1:8000.

RA417 is scheduled 50 minutes after the stream starts. It starts 10 minutes late; from +8 its delay grows every
30 seconds (red on the map from about +8:30, all 150 connections at risk by +30), and the Grand Hyatt at SFO sells out at +40. To restart the scene, run `uv run airport-datagen`; it
stops any stream already running, republishes the data, and streams for another 90 minutes. For a
quicker rehearsal, add `--skip-history`, and `--speed 5` plays the stream five times faster (the 90 minutes take 18). `--dry-run` prints the records without publishing, and
`--reset` writes tombstones for every generated key.

In the app, open RA417, hover its seat map, and pick a passenger (click a seat or a table row). **Hotel options** replaces **Biggest delays** and shows
the Grand Hyatt's rooms counting down. Select the Grand Hyatt offer after the sellout: it shows as
sold out and the app replaces it with a Hilton offer, so the passenger now chooses between the Marriott and the Hilton.
Select the Hilton and book it.

For Demo 3, enable Tableflow on `passenger_recommendations` on screen (Tableflow on `flight_impact`
is already enabled by Terraform), then run the Athena queries in the [data model](./data-model.md#work-backwards-from-the-questions).
Ask the questions as "in the last 30 days"; the data covers a trailing 30-day window.

Deploy also starts the recovery agent. It is Claude hosted in Confluent, reading live flights and
hotel rooms through RTCE/MCP, and it writes the live day's offers for RA417 and for RA183 and
RA185, whose delays build after it ([SQL 26–32](../../terraform/airline-demo/sql/)). The generator
writes every other flight's offers.
A deployment from before the agent moved off Amazon Bedrock still has a Bedrock model, which stops
working once the next deploy removes the Bedrock connection. Run `uv run reset-demo-2 --full` to
swap it for the hosted one. The Webhooks source connector is still
planned, so the generator publishes hotel updates directly to Kafka.

To record Demo 2 with its statements run live, run `uv run reset-demo-2` first. It keeps Demo 1
(the source tables, `passenger_state`, `flight_impact`, Lightning Tables, RTCE), drops the
agent's model, the `hotel_inventory_live_context` tool, the agent, and its INSERT,
rebuilds the two staging tables off screen, deletes today's RA417 offers, and restarts the stream.
It prints when RA417 flips and when the Grand Hyatt sells out. Then run CREATE MODEL, CREATE TOOL,
CREATE AGENT, and the INSERT on screen ([SQL 32, 29, 30, 31](../../terraform/airline-demo/sql/)).
Show the `passenger_state` join as `CREATE OR ALTER`; it already exists. To skip the live run,
`uv run reset-demo-2 --restore` deletes any on-screen copy and starts the agent the way deploy does.

When replaying `CREATE OR ALTER MATERIALIZED TABLE`, preserve the schema and `WITH` options in
[`sql/24-serving-passenger-state.sql`](../../terraform/airline-demo/sql/24-serving-passenger-state.sql),
and take the existing table's exact distribution from `SHOW CREATE MATERIALIZED TABLE`
before evolving it. A query-only definition defaults to Avro keys and can mix Avro records
with the existing raw keys, making `SELECT` fail at the first old record.
`reset-demo-2`, even with `--full`,
preserves `passenger_state` and cannot repair mixed key encodings; its derived topic must
be rebuilt from the source feeds, along with any staging tables that copied the malformed keys.

## Prerequisites

### Local dependencies

```bash
brew install uv git python && brew tap hashicorp/tap && brew install hashicorp/tap/terraform && brew install --cask confluent-cli
```

**Windows:**

Open PowerShell (Start menu → type **PowerShell** → **Windows PowerShell**) and run these. If winget asks you to accept its terms, enter `Y`. None of them needs administrator rights.

```powershell
winget install --id Git.Git -e --scope user --source winget
winget install --id astral-sh.uv -e --source winget
winget install --id Hashicorp.Terraform -e --source winget
winget install --id ConfluentInc.Confluent-CLI -e --source winget
```

Then **close PowerShell and open a new window**, so it finds the new tools.

**`winget` is not recognized, blocked on your work laptop, or you're on Windows on Arm?** See the Windows prerequisites in the [README](../../README.md#prerequisites).

**Linux:** see the Linux prerequisites in the [README](../../README.md#prerequisites).

### API keys & access

> [!NOTE]
>
> This repository deploys to AWS `us-east-1` on a Standard Kafka cluster. To use another region, set `TF_VAR_cloud_region` in `credentials.env` before deploying. A region deploys a Dedicated cluster (1 CKU) when `DEDICATED_CLUSTER_REGIONS` in [tfvars.py](../../scripts/tfvars.py) lists it (`us-west-2` does), or when you set `TF_VAR_kafka_cluster_type=dedicated`. Dedicated adds the hotel webhook connector; Standard has none, so the generator publishes hotel availability straight to Kafka. Changing the type of an existing deployment replaces its cluster.

- **Confluent Cloud** account with rights to create environments, clusters, Flink pools, and API keys.
- **The AWS CLI, signed in** (optional), for the Tableflow S3/Glue and Athena scene. Deploy uses its
  identity (`aws login`, `aws sso login`, or a profile) and copies no AWS keys. Without it, or if you
  answer no when deploy asks, everything else still deploys, the recovery agent included.

## Deploy the Demo

Clone and pull the latest:

```bash
git clone https://github.com/confluentinc/quickstart-streamhouse.git
cd quickstart-streamhouse
uv sync
```

Deploy the platform (`terraform/core` then `terraform/airline-demo` — cluster, Flink pool, the
source tables, `passenger_state`, `flight_impact`, and Tableflow to S3/Glue when AWS creds are present):

```bash
uv run deploy --with-labs
```

`--with-labs` builds the whole demo. Without it, deploy builds only the [workshop](./workshop.md)'s starting point. It asks which lab to deploy (choose **Agentic Airline Operations** or **Both**), then asks for your Confluent Cloud login if you aren't signed in (it reuses the Cloud API key in `credentials.env`, or creates one), whether you want to demo Tableflow and Athena (default no; say yes to deploy them on your AWS CLI identity), and which coding agent should get the RTCE MCP server. After Terraform finishes, it publishes 30 days of history and today's flights, starts a 90-minute live stream in the background, enables RTCE and Lightning on the demo topics, and offers to start the app at http://127.0.0.1:8000. Later, run `uv run airport-app` to restart the app, `uv run airport-datagen` to restart the scene, or `uv run setup-rtce` to re-register the MCP server.

> [!NOTE]
>
> Deploy mints an org-wide (Global) API key for the reader service account and writes it to the
> git-ignored `credentials.env`. It's the key the app and Lightning queries authenticate with —
> keep it out of screenshots and recordings.

### Updating an existing deployment

After you pull a change that adds a topic (the `flight_telemetry` feed, for example), run `uv run deploy` again before `uv run airport-datagen`. Deploy creates the new topic and its schema; until then the generator stops with a "No schema" error. If you deployed the workshop starting point or the full demo, rerun it the same way (`--workshop` or `--with-labs`).

### Fixed resource names

Resource names get a random suffix so workshop deployments can share an org. For a recording, add `TF_VAR_deployment_name=RIVER-AIR-PROD` to `credentials.env` before deploying to get fixed names: `RIVER-AIR-PROD-ENV`, `RIVER-AIR-PROD-CLUSTER`, and so on. Service account names must be unique across the org, so a second fixed deployment needs its own `TF_VAR_deployment_name`. To still show `RIVER-AIR-PROD` on screen, set `TF_VAR_environment_name=RIVER-AIR-PROD`, which renames only the environment, cluster, and compute pool.

## The app

`uv run airport-app` serves the FastAPI app:

- **Operations:** today's 180 flights with delay and passengers at risk, the biggest delays, and a drill-down into each flight's passengers.
- **Passenger:** two rebooking offers, live hotel options in place of the biggest delays, offer selection and booking, and a replacement hotel offer when the chosen room has sold out.

The browser polls every 2.5 seconds. Lightning credentials stay server-side. A recovery agent (Claude hosted in Confluent, reading RTCE/MCP) writes the live day's offers for RA417, RA183, and RA185; the generator writes every other flight's. Hotel changes publish directly to Kafka because no Webhooks source connector is deployed yet.

## Conclusion

The demo maintains passenger state in Flink, serves current rows to the app through Lightning
Tables and to a connected agent through RTCE/MCP, and enables Tableflow for Iceberg history.

## Troubleshooting

<details>
<summary>Click to expand</summary>

- **App shows `503 … No RTCE/Lightning Global API key`** — run `uv run setup-rtce`; it writes the
  Global key to `credentials.env`.
- **`/api/state` empty or no passengers at risk** — the stream hasn't reached RA417's first delay
  (+5 minutes), the stream has stopped (check `tmp/datagen.log`), or Flink is catching up. Run
  `uv run airport-datagen` to restart the scene.
- **Lightning returns at most 200 rows** — every Lightning query is capped at 200 rows, and OFFSET,
  COUNT, and GROUP BY are rejected. The app filters to one service day (180 flights) and pages
  larger results by key (`WHERE "key" > 'last' ORDER BY "key"`).
- **Lightning `curl` / app read returns 401** — Global key still propagating (retry), or the topic
  lacks `DeveloperRead` for the reader SA.
- **`queryData` errors on missing args** — pass **all** of `topic_name`, `query`, and
  `max_result_rows`. `getMetadata` takes a single `topic_name` string.
- **Tableflow topics not listed** — rerun `uv run deploy --with-labs` signed in to the AWS CLI
  and answer yes to Tableflow and Athena (saved as `DEMO_TABLEFLOW=true` in `credentials.env`).
- **Targeted Terraform change** — never `apply` the full stack for a targeted change; use `-target`.

</details>

## 🧹 Clean-up

```bash
uv run destroy
```

Removes the Terraform-managed resources (core, airline-demo and tableflow, plus minted keys).
Confirm the environment is gone in the Confluent Cloud console, and rotate any credentials used for
a recording. Synthetic data only — no real PII; never commit secrets.

## Navigation

- **Overview:** [README](../../README.md)
- **Workshop:** [workshop.md](./workshop.md)
- **Data model:** [data-model.md](./data-model.md)
