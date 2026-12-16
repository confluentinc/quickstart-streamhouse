# AGENTS.md

Instructions for AI coding agents and contributors working in this repository. It lives in `docs/` to keep the repo root tidy; Claude Code does not load it on its own, so import it with `@docs/AGENTS.md` from your own `CLAUDE.md`.

## Project mission

This repository is the River Air flight recovery demo on Confluent Cloud. The demo script is the source of truth for the story; the [data model](./flight-disruptions/data-model.md) is the data contract that serves it. The Flink SQL is in `terraform/airline-demo/sql/20` through `32`; `uv run airport-datagen` and `uv run airport-app` run the generator and app. The [self-service workshop](./flight-disruptions/workshop.md) turns the first two scenes into hands-on labs.

## Labs

The repo holds two labs that share `terraform/core`. `uv run deploy` asks which to deploy (`--lab flight-disruptions|agentic-pit-decisions|both`) and saves the answer as `DEPLOY_LABS` in `credentials.env`. Both labs deploy their attendee starting point by default; `--with-labs` prebuilds what attendees write (for Agentic Airline Operations, the full demo). Everything below "Demo direction" is the Agentic Airline Operations lab. Agentic Pit Decisions is described under its own heading.

## Demo direction

* Use the script's three demo scenes: live flight and passenger queries, Flink connection risk with hotel-aware recovery, then Tableflow to Iceberg and AWS Glue/Athena for the historical questions.
* Work backwards from those questions (delayed flights, impacted passengers, and hotel cost in the last 30 days; average recovery time). Add a field only when a named scene, calculation, or query needs it.
* Use four source feeds: `flight_status`, `passenger_itineraries` (five columns: the inbound and connecting flights and a seat on each; the connecting columns are null when the trip ends at SFO), `hotel_inventory`, and `flight_telemetry` (one reading per airborne live-day flight every 5 seconds, from the flight profile in `scripts/flight_profile.py`; it feeds only the live flight map). Every flight uses one 182-seat layout modeled after a two-class Boeing 737-900ER (`SEATS` in the generator), so no flight carries more than 182 passengers. Flink produces `passenger_state` and `flight_impact`; offers go to `passenger_recommendations`.
* Keep the hotel availability change and the passenger recovery visible. Each HIGH-risk passenger gets two offers; the app checks hotel inventory through Lightning before selection and booking. The recovery agent (`sql/26`–`32`) writes the live day's offers for three scripted flights: RA417, the flight the demo follows, and RA183 and RA185, whose delays build after it (`AGENT_FLIGHTS` in the generator); the generator writes every other flight's. It reads flights and hotels through RTCE/MCP. It runs on Claude hosted in Confluent (`sql/32`, Flink Native Inference), the same model the workshop's agent uses, so it needs no AWS credentials. For history days the generator writes the same offers, and `uv run airport-datagen --offers generator` writes those three flights' offers when the agent can't run. `sql/27` keeps only passengers who turn HIGH before their inbound flight's estimated arrival, so history days and old streams never reach the agent, whatever the UTC date. `AI_RUN_AGENT` reads only append-only input, so it reads the `passenger_state_changes` and `impacted_passengers` staging tables rather than the upsert `passenger_state`. A Flink statement can hold only one `TO_CHANGELOG`.
* Recovery time is `recommended_at - impacted_at`; it excludes the customer's decision time.
* Keep the generator behind `uv run airport-datagen`. `uv run deploy --with-labs` publishes the same data, starts the 90-minute live stream in the background, then enables Lightning Tables and RTCE. People run only `uv run deploy` (presenters add `--with-labs`); its `--automated`/`--testing` flags are for bots and deploy the full demo, unless combined with `--workshop`: `uv run deploy --workshop --testing` deploys the workshop with no prompts, and `uv run destroy --testing` tears either down with no prompts (it also stops the local datagen stream). Use targeted Terraform apply for incremental changes to an existing deployment.
* Always-on mode (`uv run deploy --always-on`, `--reset-data` to start the data over) runs the full demo around the clock for colleagues. `uv run airport-datagen --continuous` streams 180 flights a day (eight RA417s, random delays elsewhere) and simulated customers answer offers; `TF_VAR_continuous` drops `sql/27`'s three-flight filter so the agent handles every flight and adds Tableflow on `passenger_recommendations`. `terraform/always-on/` runs the app on AWS Lambda (a public function URL behind the app's Basic auth, one provisioned instance) and the generator on ECS Fargate, and serves presenters a `/presenter` setup page (the RTCE key and commands, from the deployment's settings, behind the board's password; `uv run presenter-card` prints what to send them), and shares an Athena-backed Amazon Quick Topic over the Tableflow tables with the demo users who have a Quick user (never the account's Quick subscription, which the whole AWS account shares); the operator guide is [docs/flight-disruptions/always-on.md](./flight-disruptions/always-on.md).
* The workshop covers scenes 1 and 2 without Tableflow or the Webhooks connector. `uv run deploy` deploys it when you pick Agentic Airline Operations (`--workshop` skips the lab question), unless the checkout already has the full demo. It sets `TF_VAR_workshop` in `credentials.env` (so later runs stay in workshop mode) and creates only `sql/20`–`23`, `sql/35` (`flight_telemetry`), the agent's Confluent-hosted model (`sql/32`), and the Global API key. Attendees start the data with `uv run airport-datagen --skip-history`, paste `sql/24`–`27` and `sql/29`–`31` from the guide, and turn on RTCE per topic in the Console. They need no AWS credentials. The statements that read `CURRENT_TIMESTAMP` or cast `$rowtime` to `TIMESTAMP` (`sql/27`, `31`) get a leading `SET 'sql.local-time-zone' = 'UTC';` in the guide. `scripts/tests/test_workshop.py` keeps the guide's SQL identical to the files. When an attendee's agent writes no offers, `uv run airport-datagen --resume --offers generator` writes the three agent flights' offers on the same clock. Attendees skip steps, so `airport-datagen`, `airport-app`, and `setup-rtce` check what the earlier steps left behind (`scripts/workshop_checks.py`), name the missing step, and point to it in the guide; `uv run workshop-status` runs every check and reports the same way. None of them runs a step, because a prize-winning attendee could otherwise finish the labs with one command (`--testing` is the hidden flag that catches up for bots and tests; it sets `WORKSHOP_ASSUME_YES=1`). `setup-rtce` is the exception that predates the checks: it turns on the Lightning Tables itself, and `deploy --with-labs` relies on that, so it only points an attendee back to Lab 2 when Flink hasn't built the topics yet. When you add a workshop step that a later step depends on, add its check there.
* In an existing environment (`uv run deploy --environment env-xxxxx`, workshops only, saved as `TF_VAR_existing_environment_id`), everything runs as the attendee: `app_manager_service_account_id` can be the attendee's user ID, and the RTCE Global key comes from Terraform (`rtce_global_api_key`, core output) in both flows. Destroy keeps the environment, its Schema Registry subjects and `rtce-connection`.

## Agentic Pit Decisions

* The [walkthrough](./agentic-pit-decisions/walkthrough.md) is the source of truth. Attendees write `car_state`, `pit_strategy_agent`, and `pit_decisions` by hand; the reference SQL is in `docs/agentic-pit-decisions/sql/`.
* `terraform/agentic-pit-decisions/` creates only the source tables (`car_telemetry`, `race_standings`, `driver_race_history`) and `llm_textgen_model` (Claude hosted in Confluent). Deploy then writes the credential card `tmp/agentic-pit-decisions-card.env` (gitignored, `F1_*` keys) and seeds `driver_race_history`.
* The code is in `scripts/pit_decisions/`: `uv run f1-race` (simulator), `uv run f1-pitwall` (dashboard on port 8001, since `airport-app` uses 8000), `uv run f1-sql`, and `uv run f1-reset`.
* The labs share one environment, so lab object names must not overlap, and `f1-reset` stops and drops only statements and topics that name this lab's objects.
* RTCE reuses `uv run setup-rtce` and its one `confluent-streamhouse-rtce` MCP server for both labs.

## Technical boundaries

* Run joins, aggregations, enrichment, and complex computation in Flink, not Lightning Tables.
* The app reads current state through Lightning Tables, and the live flight map's positions and "Live telemetry" box from the `flight_telemetry` reading (extrapolated between polls); connected agents can query it through RTCE/MCP. Flink output reaches Lightning only at its once-a-minute commit, so the app reads flight status and delay from the `flight_status` source and uses `flight_impact` for at-risk counts.
* Every Lightning query returns at most 200 rows, even with `LIMIT 500` or a filter, and OFFSET, COUNT, and GROUP BY are rejected. Keep one service day at 180 flights so a single windowed query usually returns it, and page anything larger by key (`WHERE "key" > 'last' ORDER BY "key" LIMIT 200`). The app pages its flights window by each flight's time at SFO instead: arrivals by `scheduled_arrival`, departures by `scheduled_departure`.
* Lightning returns every version of an upsert row, not just the latest, in key order and capped at 200 (seen on `hotel_inventory`, `flight_status`, `passenger_state`, and `flight_telemetry` on 2026-11-16; it never compacted). `hotel_inventory` has an `as_of` column for this: the app's `_hotels()`, the agent's `hotel_query` (`sql/31`), and `setup-rtce --lightning` read `ORDER BY as_of DESC` and take the first row per hotel. `ORDER BY` sorts across all versions, so a read of the newest rows still sees every hotel.
* After Lightning is enabled on `flight_status`, it can keep a frozen copy of a flight's row beside the live one (seen in the 2026-10-28 workshop run), and no column tells them apart. The app keeps one row per flight: the copy whose delay `flight_impact` reports, or, before Flink catches up, the copy furthest along.
* Tableflow writes Iceberg to a customer-owned S3 bucket with an AWS Glue catalog (`terraform/tableflow/analytics.tf`): always in always-on mode, and in a `--with-labs` deploy only when the presenter says yes to demoing Tableflow and Athena (default no, saved as `DEMO_TABLEFLOW`). Everything on AWS runs as the AWS CLI's identity; deploy never copies AWS keys into `credentials.env` or Terraform (it removes keys an older deploy saved). No Webhooks source connector is deployed yet; the generator publishes hotel rows directly.
* Use synthetic data only; no real passenger/customer PII.
* Keep secrets and internal material out of tracked files.

## Repository layout

* [`scripts/`](./scripts/) — a Python package (`scripts/pit_decisions/` holds the second lab): deploy/destroy, credential and Terraform helpers, RTCE setup, the generator (`airport_datagen.py`), and the app (`airport_app.py`, `static/`).
* [`terraform/core/`](./terraform/core/) — Confluent Cloud environment, cluster, Flink pool, service accounts, and keys.
* [`terraform/airline-demo/`](./terraform/airline-demo/) — the Agentic Airline Operations pipeline (Flink SQL in `sql/`). Separate root because its provider reads core's outputs.
* [`terraform/tableflow/`](./terraform/tableflow/) — Tableflow to S3/Glue for the full demo and always-on. The only lab-side root with the AWS provider: deploy applies it only outside the workshop, for always-on or a `--with-labs` deploy that chose Demo 3, so workshop attendees never download AWS.
* [`terraform/always-on/`](./terraform/always-on/) — the always-on demo on AWS: ECR, Secrets Manager, Lambda with a function URL (the app), ECS Fargate (the continuous generator), and Athena plus an Amazon Quick Topic over the Tableflow tables (`quick.tf`). Reads core's and tableflow's outputs.
* [`terraform/agentic-pit-decisions/`](./terraform/agentic-pit-decisions/) — the Agentic Pit Decisions source tables and hosted model; also reads core's outputs.
* [`scripts/tests/`](../scripts/tests/) — pytest suites.
* [`docs/`](./) — one folder per lab (`flight-disruptions/`, `agentic-pit-decisions/`) holding its walkthrough and guides, plus `images/<lab>/` for screenshots and architecture diagrams.

Entry points are defined in [`pyproject.toml`](./pyproject.toml) (`uv run deploy`, `uv run airport-datagen`, `uv run airport-app`, ...). Add to an existing module before creating a new directory.

## Implementation rules

* Use `uv` for everything Python (`uv sync`, `uv run ...`); never bare `pip`.
* Keep Windows working (CI runs the tests on it): pass `encoding="utf-8"` to every text `open`/`read_text`/`write_text` and `encoding="utf-8", errors="replace"` to `subprocess` calls that capture text; start external tools as `processes.exe("name")`; and check, stop, or detach local processes through `scripts/processes.py` rather than `ps`, `lsof`, `kill`, or `os.kill(pid, 0)`.
* Commands in docs and printed hints must work in Windows PowerShell too, or have a Windows equivalent next to them.
* Every data generator must accept a seed and controllable clock.
* Provide idempotent deploy, reset, validate, and teardown paths.
* Keep external integrations behind adapters so the core scenario can run deterministically.
* Store no credentials in source, docs, sample output, terminal history, screenshots, or recordings. `credentials.env` is gitignored.
* Prefer readable demo code over generalized framework code. Optimize for a clean first run, not maximal configurability; don't prompt for values the tooling can choose itself.
* Use business-readable names for topics, tables, fields, agents, and actions. Avoid unexplained acronyms in UI.
* In markdown, link to other local files with relative paths.
* Name new files and directories kebab-case (Python modules excepted: snake_case). No spaces, parentheses, or uppercase.
* Before changing Terraform, connectors, or deployment configuration, read existing resource names, environment variables, credentials handling, and naming conventions. Use targeted Terraform apply for targeted changes.

## Validation checklist

Before merging a change:

* Do the docs match the current SQL and app paths?
* Does the app read through Lightning Tables and the connected agent through RTCE/MCP?
* Can the demo run without a fragile third-party dependency?
* Can someone outside the core team deploy and understand it from the README?
* `uv run pytest` and `uv run ruff check scripts` pass.
