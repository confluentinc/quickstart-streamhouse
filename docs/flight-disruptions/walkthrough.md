# River Air Flight Recovery — Streamhouse Walkthrough

Follow flight RA417 as a delay puts 150 connections at risk. Watch the recovery agent offer new flights and check hotel availability. To build the pipeline yourself, follow the [attendee workshop](./workshop.md).

## Prerequisites

Follow the [README prerequisites](../../README.md#prerequisites). For the optional Athena scene, sign in to the AWS CLI before deploying.

## Deploy the Demo

Clone the repository.

```bash
git clone https://github.com/confluentinc/quickstart-streamhouse.git
cd quickstart-streamhouse
```

Deploy the full presenter demo with `--with-labs`.

```bash
uv run deploy --with-labs
```

Choose **Agentic Airline Operations**. Enable Tableflow and Athena if you plan to show the historical queries. Deploy starts the live stream and offers to open the dashboard.

## Run the Demo

Open [http://127.0.0.1:8000](http://127.0.0.1:8000). If the dashboard is closed, start it with `uv run airport-app`.

<a href="../images/flight-disruptions/dashboard-workshop.png"><img src="../images/flight-disruptions/dashboard-workshop.png" alt="River Air dashboard with the live flight map and delays" width="66%"></a>

Restart the live stream with `uv run airport-datagen`.

### Watch RA417 and book a recovery

1. Open **RA417** in the dashboard. Its delay grows about eight minutes into the stream.
2. Select an at-risk passenger on the seat map. Check the two offers under **Passenger recovery** and the live room count under **Hotel options**.
3. At about 40 minutes, select the sold-out Grand Hyatt offer. The app replaces it with the Hilton. Select the Hilton offer and book it.

<a href="../images/flight-disruptions/dashboard-passenger-hotel-options.png"><img src="../images/flight-disruptions/dashboard-passenger-hotel-options.png" alt="Passenger recovery with two offers and live hotel availability" width="66%"></a>

## Optional Tableflow and Athena Scene

Run this scene only if you signed in with the AWS CLI and answered **yes** to Tableflow and Athena during `uv run deploy --with-labs`.

1. Confirm `flight_impact` already has Tableflow enabled by Terraform, then enable Tableflow on `passenger_recommendations` on screen in Confluent Cloud.
2. Run the Athena analytics queries from the [data model query guide](./data-model.md#work-backwards-from-the-questions) using a trailing 30-day window to inspect delayed flight counts, impacted passengers, cost, and recovery duration.

## Presenter notes

<details>
<summary>Before you present or record</summary>

- **Timeline and generator flags:** RA417's minute-by-minute script and the `airport-datagen` flags (`--skip-history`, `--speed`, `--reset`) are in the [data model](./data-model.md). To record Demo 2 with its statements run live, see [`reset-demo-2`](./demo-script-screens.md).
- **Keep the Global API key off screen.** Deploy mints an org-wide (Global) API key for the reader service account and writes it to the git-ignored `credentials.env`. The app and Lightning queries authenticate with it.
- **Fixed resource names:** names get a random suffix so deployments can share an org. For a recording, add `TF_VAR_deployment_name=RIVER-AIR-PROD` to `credentials.env` before deploying to get `RIVER-AIR-PROD-ENV`, `RIVER-AIR-PROD-CLUSTER`, and so on. Service account names must be unique across the org, so a second fixed deployment needs its own name. To show `RIVER-AIR-PROD` on screen anyway, set `TF_VAR_environment_name=RIVER-AIR-PROD`, which renames only the environment, cluster, and compute pool.
- **Region and cluster type:** deploys go to AWS `us-east-1` on a Standard cluster. Set `TF_VAR_cloud_region` in `credentials.env` for another region. A region in `DEDICATED_CLUSTER_REGIONS` ([tfvars.py](../../scripts/tfvars.py)), or `TF_VAR_kafka_cluster_type=dedicated`, deploys a Dedicated cluster (1 CKU) with the hotel webhook connector. Changing the type of an existing deployment replaces its cluster.
- **After pulling a change that adds a topic:** run `uv run deploy --with-labs` again before `uv run airport-datagen`. Until deploy creates the topic and its schema, the generator stops with a "No schema" error.
- **Replaying `CREATE OR ALTER MATERIALIZED TABLE`:** keep the schema and `WITH` options in [`sql/24-serving-passenger-state.sql`](../../terraform/airline-demo/sql/24-serving-passenger-state.sql), and copy the existing table's distribution from `SHOW CREATE MATERIALIZED TABLE`. A query-only definition defaults to Avro keys and mixes them with the existing raw keys, so `SELECT` fails at the first old record. `reset-demo-2`, even with `--full`, cannot repair mixed keys: rebuild the topic from the source feeds, along with any staging tables that copied them.

</details>

<details>
<summary>Troubleshooting</summary>

- **App shows `503 … No RTCE/Lightning Global API key`:** run `uv run setup-rtce`. It writes the Global key to `credentials.env`.
- **No passengers at risk:** the stream hasn't reached RA417's first delay (about +8 minutes), the stream stopped (check `tmp/datagen.log`), or Flink is catching up. Run `uv run airport-datagen` to restart the scene.
- **Lightning read returns 401:** the Global key is still propagating (retry), or the topic lacks `DeveloperRead` for the reader service account.
- **Lightning returns at most 200 rows:** every Lightning query is capped at 200 rows, and `OFFSET`, `COUNT`, and `GROUP BY` are rejected.
- **Tableflow topics not listed:** rerun `uv run deploy --with-labs` signed in to the AWS CLI and answer yes to Tableflow and Athena.

</details>

## Clean Up

Run destroy and confirm with `y`. It stops the dashboard and live stream.

```bash
uv run destroy
```

See the [data model](./data-model.md) for schemas and queries, or [present the always-on demo](./presenter-guide.md).
