# River Air Agentic Airline Operations Workshop

A delay on RA417 puts 150 passengers at risk of missing their connections. Build a Flink pipeline, a live operations dashboard, and a recovery agent to rebook them. Allow about 60 minutes.

![River Air flight recovery architecture](../images/flight-disruptions/architecture.png)

## Prerequisites

Follow the [README prerequisites](../../README.md#prerequisites). Use your workshop login if your host provided one. Otherwise, sign up on the **[Confluent Cloud sign-up page](https://www.confluent.io/confluent-cloud/tryfree/?utm_campaign=tm.plg_cd.fy26-streamhouse_buildersday_q42026&utm_source=slide&utm_medium=event)**.

## Deploy to Confluent Cloud

1. Clone the repository and go into the folder.

    ```bash
    git clone https://github.com/confluentinc/quickstart-streamhouse.git
    cd quickstart-streamhouse
    ```

2. Sign in to the Confluent CLI only if you signed up to Confluent Cloud with SSO. Skip this step if you use email and password.

    ```bash
    confluent login
    ```

3. Deploy your environment, which takes about 10 minutes.

    ```bash
    uv run deploy
    ```

    Enter `1` for **Agentic Airline Operations** and sign in if prompted. Deploy selects your assigned workshop environment automatically. If it asks for an environment, press **Enter** to create one or paste your environment ID. Confirm with `y` and keep the environment and cluster names for Lab 2.

4. Start the data generator in a **new terminal** inside `quickstart-streamhouse`.

    ```bash
    uv run airport-datagen --skip-history
    ```

    Leave the generator running. If it stops, run `uv run airport-datagen --resume`.

## Lab 1 — Explore the live feeds

1. Open [Topics](https://confluent.cloud/go/topics) and select your environment and cluster (`streamhouse-…-cluster`) to view `flight_status`, `passenger_itineraries`, `hotel_inventory`, `flight_telemetry`, and `passenger_recommendations`.

    <a href="../images/flight-disruptions/topics-view.png"><img src="../images/flight-disruptions/topics-view.png" alt="The cluster topics list starting with flight_status" width="66%"></a>

2. Click a topic name and open **Messages** to watch keys and values arrive in real time.

    <a href="../images/flight-disruptions/topic-exploration.png"><img src="../images/flight-disruptions/topic-exploration.png" alt="The flight_status Messages tab with Message details open" width="66%"></a>

## Lab 2 — Compute connection risk with Flink

Join each passenger itinerary with the live status of both flights so connection risk updates as delays change.

1. Open the [Flink UI](https://confluent.cloud/go/flink), select your environment, open a **SQL workspace**, and set **Catalog** to your environment and **Database** to your cluster using the names printed by `uv run deploy`.

    <a href="../images/set-catalog-database.png"><img src="../images/set-catalog-database.png" alt="The SQL workspace with Catalog and Database selected" width="66%"></a>

2. Check the five source tables (`flight_status`, `passenger_itineraries`, `hotel_inventory`, `flight_telemetry`, and `passenger_recommendations`).

    ```sql
    SHOW TABLES;
    ```

    <a href="../images/flight-disruptions/show-tables.png"><img src="../images/flight-disruptions/show-tables.png" alt="SHOW TABLES results listing the five starting tables" width="66%"></a>

3. Create `passenger_state` to maintain every passenger's live connection status and flag connections under 45 minutes as `HIGH` risk.

    ```sql
    CREATE OR ALTER MATERIALIZED TABLE passenger_state (
      `key` STRING NOT NULL,
      inbound_flight_id STRING,
      inbound_seat STRING,
      connecting_flight_id STRING,
      connecting_seat STRING,
      final_destination STRING,
      connection_minutes INT,
      risk STRING,
      inbound_estimated_arrival TIMESTAMP(3),
      PRIMARY KEY (`key`) NOT ENFORCED
    ) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'key.format' = 'raw',
      'kafka.cleanup-policy' = 'compact',
      'value.format' = 'avro-registry'
    )
    START_MODE = FROM_BEGINNING
    AS SELECT
      p.`key`,
      p.inbound_flight_id,
      p.inbound_seat,
      p.connecting_flight_id,
      p.connecting_seat,
      COALESCE(onward.destination, inbound.destination) AS final_destination,
      TIMESTAMPDIFF(MINUTE, inbound.estimated_arrival, onward.estimated_departure) AS connection_minutes,
      CASE
        WHEN p.connecting_flight_id IS NULL THEN 'NO_CONNECTION'
        WHEN TIMESTAMPDIFF(MINUTE, inbound.estimated_arrival, onward.estimated_departure) < 45 THEN 'HIGH'
        ELSE 'OK'
      END AS risk,
      inbound.estimated_arrival AS inbound_estimated_arrival
    FROM passenger_itineraries p
    JOIN flight_status inbound ON p.inbound_flight_id = inbound.`key`
    LEFT JOIN flight_status onward ON p.connecting_flight_id = onward.`key`;
    ```

4. Create `flight_impact` in a new cell to track each flight's delay and count of `HIGH`-risk passengers.

    ```sql
    CREATE OR ALTER MATERIALIZED TABLE flight_impact (
      `key` STRING NOT NULL,
      origin STRING,
      destination STRING,
      scheduled_departure TIMESTAMP(3),
      scheduled_arrival TIMESTAMP(3),
      status STRING,
      delay_minutes INT,
      affected_passengers INT,
      PRIMARY KEY (`key`) NOT ENFORCED
    ) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
    WITH (
      'changelog.mode' = 'upsert',
      'key.format' = 'raw',
      'kafka.cleanup-policy' = 'compact',
      'value.format' = 'avro-registry'
    )
    START_MODE = FROM_BEGINNING
    AS SELECT
      f.`key`,
      f.origin,
      f.destination,
      f.scheduled_departure,
      f.scheduled_arrival,
      f.status,
      TIMESTAMPDIFF(MINUTE, f.scheduled_arrival, f.estimated_arrival) AS delay_minutes,
      COALESCE(impact.affected_passengers, 0) AS affected_passengers
    FROM flight_status f
    LEFT JOIN (
      SELECT inbound_flight_id, CAST(COUNT(*) FILTER (WHERE risk = 'HIGH') AS INT) AS affected_passengers
      FROM passenger_state /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */
      GROUP BY inbound_flight_id
    ) impact ON f.`key` = impact.inbound_flight_id;
    ```

5. Watch RA417's passengers in a new cell. RA417 may still be on time initially, and passengers change from `OK` to `HIGH` as its delay grows.

    ```sql
    SELECT `key`, inbound_seat, final_destination, connection_minutes, risk
    FROM passenger_state
    WHERE inbound_flight_id LIKE 'RA417-%';
    ```

    <a href="../images/flight-disruptions/passenger-state-query.png"><img src="../images/flight-disruptions/passenger-state-query.png" alt="Query results from passenger_state showing RA417 passengers and connection risk" width="66%"></a>

6. Check RA417 in `flight_impact` in a new cell. You see today's and tomorrow's RA417, and `affected_passengers` climbs as today's delay grows.

    ```sql
    SELECT `key`, status, delay_minutes, affected_passengers
    FROM flight_impact
    WHERE `key` LIKE 'RA417-%';
    ```

    <a href="../images/flight-disruptions/flight-impact-query.png"><img src="../images/flight-disruptions/flight-impact-query.png" alt="Query results from flight_impact showing today and tomorrow RA417" width="66%"></a>

> [!NOTE]
> Click **Stop** in any `SELECT` preview cell once you finish checking results to free up your compute pool. Leave materialized tables running.

## Lab 3 — Power a live operations dashboard with Lightning Tables

1. Open [Topics](https://confluent.cloud/go/topics) for your cluster and click **+ Enable** then **Enable** in the **Lightning Tables** column for `flight_status`, `flight_impact`, `hotel_inventory`, `passenger_itineraries`, `passenger_recommendations`, `passenger_state`, and `flight_telemetry`.

    <a href="../images/flight-disruptions/enable-lightning-tables.png"><img src="../images/flight-disruptions/enable-lightning-tables.png" alt="Enable Lightning Tables from the Topics list" width="66%"></a>

2. Wait a couple of minutes until all seven tables show **Active**.

    <a href="../images/flight-disruptions/lightning-tables-active.png"><img src="../images/flight-disruptions/lightning-tables-active.png" alt="Active Lightning Tables in the Topics list" width="66%"></a>

3. In the cluster sidebar, select **Lightning Tables**, then click **Preview** on the `hotel_inventory` row. Run this query to see the latest room counts and rates.

    ```sql
    SELECT * FROM `hotel_inventory` ORDER BY as_of DESC LIMIT 10;
    ```

    <a href="../images/flight-disruptions/lightning-hotel-results.png"><img src="../images/flight-disruptions/lightning-hotel-results.png" alt="Lightning query showing room counts and rates for three SFO hotels" width="66%"></a>

4. Start the dashboard in a **new terminal** inside `quickstart-streamhouse`. Open [http://127.0.0.1:8000](http://127.0.0.1:8000) and leave the app running.

    ```bash
    uv run airport-app
    ```

    <a href="../images/flight-disruptions/dashboard-workshop.png"><img src="../images/flight-disruptions/dashboard-workshop.png" alt="Operations dashboard overview" width="66%"></a>

5. Check **In the air** and **Biggest delays**, then select **RA417** (look under **Day view** if RA417 is still on time). Hover a seat to view its itinerary and watch telemetry update every five seconds, or check that `flight_telemetry` is **Active** on the Topics page if the map says **Waiting for telemetry**.

    <a href="../images/flight-disruptions/dashboard-ra417-workshop.png"><img src="../images/flight-disruptions/dashboard-ra417-workshop.png" alt="RA417 seat map and live telemetry" width="66%"></a>

## Lab 4 — Build the recovery agent

Build a Flink SQL recovery agent that queries live flights and hotel inventory through RTCE and writes rebooking offers for disrupted passengers. Run each SQL block in a new cell.

1. Create the Flink connection to RTCE in a **new terminal** inside `quickstart-streamhouse` so the data generator and dashboard stay running.

    ```bash
    uv run setup-rtce --agent-connection
    ```

2. Create `passenger_state_changes` in a new Flink SQL cell.

    ```sql
    CREATE OR ALTER MATERIALIZED TABLE passenger_state_changes (
      `key` STRING NOT NULL,
      inbound_flight_id STRING,
      connecting_flight_id STRING,
      final_destination STRING,
      risk STRING,
      inbound_estimated_arrival TIMESTAMP(3)
    ) DISTRIBUTED BY (`key`) INTO 4 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'key.format' = 'raw',
      'value.format' = 'avro-registry'
    )
    START_MODE = FROM_BEGINNING
    AS SELECT
      `key`,
      inbound_flight_id,
      connecting_flight_id,
      final_destination,
      risk,
      inbound_estimated_arrival
    FROM TO_CHANGELOG(
      input      => TABLE passenger_state PARTITION BY `key`,
      op_mapping => MAP['INSERT, UPDATE_AFTER', 'UPSERT']
    );
    ```

3. Create `impacted_passengers` to emit one append-only row per newly `HIGH`-risk passenger, keeping the UTC `SET` line in the same cell.

    ```sql
    SET 'sql.local-time-zone' = 'UTC';
    CREATE OR ALTER MATERIALIZED TABLE impacted_passengers (
      `key` STRING NOT NULL,
      inbound_flight_id STRING,
      connecting_flight_id STRING,
      final_destination STRING,
      impacted_at TIMESTAMP(3)
    ) DISTRIBUTED BY (`key`) INTO 4 BUCKETS
    WITH (
      'changelog.mode' = 'append',
      'key.format' = 'raw',
      'value.format' = 'avro-registry'
    )
    START_MODE = FROM_BEGINNING
    AS WITH first_high AS (
      SELECT
        `key`,
        inbound_flight_id,
        connecting_flight_id,
        final_destination,
        CAST(MIN($rowtime) AS TIMESTAMP(3)) AS impacted_at
      FROM passenger_state_changes
      WHERE risk = 'HIGH'
        AND SPLIT_INDEX(inbound_flight_id, '-', 0) IN ('RA417', 'RA183', 'RA185')
        AND CAST($rowtime AS TIMESTAMP(3)) < inbound_estimated_arrival
      GROUP BY `key`, inbound_flight_id, connecting_flight_id, final_destination
    )
    SELECT `key`, inbound_flight_id, connecting_flight_id, final_destination, impacted_at
    FROM TO_CHANGELOG(
      input      => TABLE first_high PARTITION BY `key`,
      op_mapping => MAP['INSERT', 'FIRST_HIGH']
    );
    ```

4. Run `CREATE TOOL` to give Flink live read access to RTCE.

    ```sql
    CREATE TOOL IF NOT EXISTS hotel_inventory_live_context
    USING CONNECTION `rtce-connection`
    WITH (
      'type' = 'mcp',
      'allowed_tools' = 'getMetadata,queryData',
      'request_timeout' = '30'
    );
    ```

5. Run `CREATE AGENT` to define the recovery agent and its booking rules.

    ```sql
    CREATE AGENT IF NOT EXISTS passenger_recovery_agent
    USING MODEL passenger_recovery_model
    USING PROMPT 'You are the River Air recovery agent. The passengers on the inbound flight in the task
    will miss their connections to the final destination, and they all get the same two offers.
    Use the queryData tool (arguments: topic_name, query, max_result_rows) to run the three queries in the task.
    The queries already use the right column names, so run them as given without calling getMetadata first.

    1. inbound_query returns the inbound flight. Its estimated_arrival is when the passenger lands at SFO.
    2. departures_query returns flights from SFO to the final destination. Offer the first two flights whose
       estimated_departure is at least 45 minutes after the inbound estimated_arrival. Skip CANCELLED flights.
    3. An offered flight whose estimated_departure is 6 hours or more after the inbound estimated_arrival needs a hotel.
       Run hotel_query. It returns the hotel updates, newest first, so each hotel appears several times:
       use only the row with the latest as_of for each hotel. List the hotels whose latest available_rooms
       is above 0 in this order: Grand Hyatt at SFO, SFO Airport Marriott Waterfront, Hilton SFO Airport
       Bayfront. The first offer uses the first hotel in that list and the second offer uses the second.
       The hotel cost is that hotel nightly_rate.
       A flight that leaves sooner needs no hotel: write NONE for its hotel and cost.

    Reply with exactly one line and nothing else:
    O1_FLIGHT=<flight key>;O1_HOTEL=<hotel name or NONE>;O1_COST=<nightly_rate or NONE>;O2_FLIGHT=<flight key or NONE>;O2_HOTEL=<hotel name or NONE>;O2_COST=<nightly_rate or NONE>'
    USING TOOLS hotel_inventory_live_context
    WITH (
      'max_iterations' = '15',
      'handle_exception' = 'continue'
    );
    ```

6. Confirm the agent exists.

    ```sql
    SHOW AGENTS;
    ```

    <a href="../images/flight-disruptions/show-agents.png"><img src="../images/flight-disruptions/show-agents.png" alt="SHOW AGENTS results" width="66%"></a>

7. Start the continuous `INSERT` statement, keeping the UTC `SET` line in the same cell. Do not stop or delete this statement.

    ```sql
    SET 'sql.local-time-zone' = 'UTC';
    INSERT INTO passenger_recommendations
    WITH first_group AS (
      SELECT
        CONCAT(inbound_flight_id, '>', final_destination) AS group_key,
        inbound_flight_id,
        final_destination,
        MIN(impacted_at) AS impacted_at
      FROM impacted_passengers
      GROUP BY inbound_flight_id, final_destination
    ),
    new_groups AS (
      SELECT *
      FROM TO_CHANGELOG(
        input      => TABLE first_group PARTITION BY group_key,
        op_mapping => MAP['INSERT', 'FIRST_GROUP']
      )
    ),
    plans AS (
      SELECT g.inbound_flight_id, g.final_destination, r.response
      FROM new_groups g,
      LATERAL TABLE(AI_RUN_AGENT(
        'passenger_recovery_agent',
        CONCAT(
          'inbound_flight_id=', g.inbound_flight_id,
          '; final_destination=', g.final_destination,
          '; inbound_query=SELECT * FROM `flight_status` WHERE "key" = ''', g.inbound_flight_id, ''' ORDER BY estimated_arrival DESC LIMIT 1',
          '; departures_query=SELECT * FROM `flight_status` WHERE origin = ''SFO'' AND destination = ''',
          g.final_destination, ''' AND scheduled_departure >= TIMESTAMP ''',
          DATE_FORMAT(g.impacted_at - INTERVAL '1' HOUR, 'yyyy-MM-dd HH:mm:ss'),
          ''' ORDER BY scheduled_departure ASC LIMIT 12',
          '; hotel_query=SELECT * FROM `hotel_inventory` ORDER BY as_of DESC LIMIT 30'
        ),
        g.group_key
      )) AS r(agent_status, response)
    ),
    offers AS (
      SELECT
        h.`key` AS passenger_id,
        h.inbound_flight_id,
        h.final_destination,
        h.impacted_at,
        o.n,
        NULLIF(REGEXP_EXTRACT(p.response, CONCAT('O', o.n, '_FLIGHT=([^;\s]+)'), 1), 'NONE') AS recommended_flight_id,
        NULLIF(TRIM(REGEXP_EXTRACT(p.response, CONCAT('O', o.n, '_HOTEL=([^;\n]+)'), 1)), 'NONE') AS hotel_name,
        TRY_CAST(REGEXP_EXTRACT(p.response, CONCAT('O', o.n, '_COST=([0-9.]+)'), 1) AS DECIMAL(10, 2)) AS hotel_cost
      FROM impacted_passengers h
      JOIN plans p
        ON h.inbound_flight_id = p.inbound_flight_id AND h.final_destination = p.final_destination
      CROSS JOIN UNNEST(ARRAY['1', '2']) AS o(n)
    )
    SELECT
      CONCAT(passenger_id, '-O', n) AS `key`,
      passenger_id,
      recommended_flight_id,
      hotel_name,
      'OFFERED' AS status,
      hotel_cost,
      impacted_at,
      CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS recommended_at
    FROM offers AS o
    JOIN LATERAL SNAPSHOT(
      input => TABLE flight_status,
      on_time => DESCRIPTOR($rowtime),
      load_completed_idle_timeout => INTERVAL '10' SECOND
    ) AS inbound ON o.inbound_flight_id = inbound.`key`
    JOIN LATERAL SNAPSHOT(
      input => TABLE flight_status,
      on_time => DESCRIPTOR($rowtime),
      load_completed_idle_timeout => INTERVAL '10' SECOND
    ) AS onward ON o.recommended_flight_id = onward.`key`
    WHERE onward.origin = 'SFO'
      AND onward.destination = o.final_destination
      AND onward.status NOT IN ('CANCELLED', 'DEPARTED')
      AND onward.estimated_departure >= inbound.estimated_arrival + INTERVAL '45' MINUTE;
    ```

8. Query `passenger_recommendations` for RA417, then stop the `SELECT` preview once you inspect the rows. Offers arrive in waves as passengers reach `HIGH` risk and live lookups finish.

    ```sql
    SELECT `key`, recommended_flight_id, hotel_name, hotel_cost, status
    FROM passenger_recommendations
    WHERE passenger_id LIKE 'P-____-417-%';
    ```

    <a href="../images/flight-disruptions/flink-workshop-offers.png"><img src="../images/flight-disruptions/flink-workshop-offers.png" alt="RA417 recovery offer rows" width="66%"></a>

## Lab 5 — Recover a passenger

1. Open RA417 in the [dashboard app](http://127.0.0.1:8000) and click a `HIGH`-risk seat to view its two offers under **Passenger recovery**.

    <a href="../images/flight-disruptions/dashboard-passenger-hotel-options.png"><img src="../images/flight-disruptions/dashboard-passenger-hotel-options.png" alt="Hotel options and Passenger recovery with two offers" width="66%"></a>

2. Watch the Grand Hyatt’s room count under **Hotel options**. The hotel feed updates every 15 seconds, and the dashboard reads the latest count live through **Lightning Queries** on `hotel_inventory`, so it never books a room that's already gone.

3. Click **Select**, then **Book** when it appears (usually within a minute). If the Grand Hyatt sells out, select the replacement Hilton offer and book it.

    <a href="../images/flight-disruptions/dashboard-booked-offer.png"><img src="../images/flight-disruptions/dashboard-booked-offer.png" alt="Passenger recovery showing the Marriott offer booked and the Grand Hyatt offer closed" width="66%"></a>

4. Query `passenger_recommendations` in your SQL workspace to confirm one offer is `BOOKED` and the other is `CLOSED`, then stop the `SELECT` preview.

    ```sql
    SELECT `key`, recommended_flight_id, hotel_name, status
    FROM passenger_recommendations
    WHERE passenger_id LIKE 'P-____-417-%' AND status IN ('BOOKED', 'CLOSED');
    ```

    <a href="../images/flight-disruptions/passenger-hotel-booking.png"><img src="../images/flight-disruptions/passenger-hotel-booking.png" alt="Query results showing one BOOKED and one CLOSED offer" width="66%"></a>

## 🧩 (Optional) Challenge — Ask your coding agent about the live operation

If you have Claude Code or Codex installed, connect it to RTCE before cleaning up.

1. Register RTCE with your coding agent in a terminal inside `quickstart-streamhouse`, choose `1` for Claude Code or `2` for Codex, and restart the coding agent if it is already open.

    ```bash
    uv run setup-rtce
    ```

    <a href="../images/flight-disruptions/setup-rtce.png"><img src="../images/flight-disruptions/setup-rtce.png" alt="Output of uv run setup-rtce showing MCP connection test passed" width="66%"></a>

2. Start your coding agent in `quickstart-streamhouse` (wait a minute or two and run `/mcp` in Claude Code to verify `confluent-streamhouse-rtce` is connected) and ask about the live operation.

    ```text
    What topics do I have access to in the Real-Time Context Engine?
    ```

    ```text
    Which flight today puts the most passengers at risk of missing a connection, and where are they headed?
    ```

    ```text
    How many rooms does each SFO hotel have left right now?
    ```

    <a href="../images/flight-disruptions/rtce-question-2.png"><img src="../images/flight-disruptions/rtce-question-2.png" alt="Claude Code answering which flight puts the most passengers at risk via RTCE" width="66%"></a>

## Skipped a step?

If a later Flink step fails because an earlier object is missing, run this check from `quickstart-streamhouse`.

```bash
uv run workshop-status
```

## Clean up

Run destroy and enter `y` to confirm. It stops the local dashboard and data generator.

```bash
uv run destroy
```

To remove only this lab, run `uv run destroy --lab flight-disruptions`.

[Back to overview](../../README.md)
