# F1 Agentic Pit Decisions walkthrough

Build a Flink pipeline that detects tire anomalies and streams pit recommendations for car #88 at Silverstone. Allow about 45 minutes.

![Agentic Pit Decisions architecture](../images/agentic-pit-decisions/architecture.png)

> [!TIP]
> Already deployed? Skip to [Enhance the data with built-in ML functions and start the race](#1-enhance-the-data-with-built-in-ml-functions-and-start-the-race).

## Prerequisites

Follow the [README prerequisites](../../README.md#prerequisites). Use your workshop login if your host provided one.

## Deploy to Confluent Cloud

1. Clone the repository and enter the directory.

    ```bash
    git clone https://github.com/confluentinc/quickstart-streamhouse.git
    cd quickstart-streamhouse
    ```

2. If you signed up to Confluent Cloud with SSO, sign in to the Confluent CLI first. Skip this step if you use email and password.

    ```bash
    confluent login
    ```

3. Run the deployment script.

    ```bash
    uv run deploy
    ```

    Enter `2` for **Agentic Pit Decisions** and sign in if prompted. Deploy selects your assigned workshop environment automatically. If it asks for an environment, press **Enter** to create one or paste your environment ID. Confirm with `y` and keep the environment and cluster names.

## 1. Enhance the data with built-in ML functions and start the race

Deployment creates three tables for car sensor readings, live race positions, and past race results. Next, you join sensor readings with race positions into a continuous table that detects tire anomalies, then start the race simulator and dashboard.

1. Open the [Flink UI](https://confluent.cloud/go/flink), select your environment, and open a **SQL workspace**. Set **Catalog** to your environment and **Database** to your cluster using the names printed by `uv run deploy`.

    <a href="../images/set-catalog-database.png"><img src="../images/set-catalog-database.png" alt="The SQL workspace with Use catalog set to the streamhouse environment and Use database set to its cluster" width="66%"></a>

    <details>
    <summary>Optional — Explore the pre-deployed source tables and models</summary>

    ```sql
    SHOW TABLES;
    ```

    ```sql
    SELECT COUNT(*) FROM driver_race_history;
    ```

    ```sql
    SHOW MODELS;        -- llm_textgen_model, Claude hosted in Confluent
    ```

    </details>

2. Create `car_state` to aggregate sensor readings into 20-second windows, join the car's race position, and flag abnormal front-left tire temperatures with `ML_DETECT_ANOMALIES`.

    ```sql
    CREATE TABLE `car_state` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
    WITH enriched AS (
      SELECT
        t.car_number, t.event_time, t.lap,
        t.tire_temp_fl_c, t.tire_temp_fr_c, t.tire_temp_rl_c, t.tire_temp_rr_c,
        t.tire_pressure_fl_psi, t.tire_pressure_fr_psi, t.tire_pressure_rl_psi, t.tire_pressure_rr_psi,
        t.engine_temp_c, t.brake_temp_fl_c, t.brake_temp_fr_c, t.battery_charge_pct, t.fuel_remaining_kg,
        r.`position`, r.gap_to_ahead_sec, r.gap_to_leader_sec, r.pit_stops, r.tire_compound, r.tire_age_laps
      FROM `car_telemetry` t
      JOIN `race_standings` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ FOR SYSTEM_TIME AS OF t.event_time AS r ON t.car_number = r.car_number
    ),
    windowed AS (
      SELECT
        window_start, window_end, window_time, car_number, MAX(lap) AS lap,
        AVG(tire_temp_fl_c) AS tire_temp_fl_c, AVG(tire_temp_fr_c) AS tire_temp_fr_c,
        AVG(tire_temp_rl_c) AS tire_temp_rl_c, AVG(tire_temp_rr_c) AS tire_temp_rr_c,
        AVG(tire_pressure_fl_psi) AS tire_pressure_fl_psi, AVG(tire_pressure_fr_psi) AS tire_pressure_fr_psi,
        AVG(tire_pressure_rl_psi) AS tire_pressure_rl_psi, AVG(tire_pressure_rr_psi) AS tire_pressure_rr_psi,
        AVG(engine_temp_c) AS engine_temp_c, AVG(brake_temp_fl_c) AS brake_temp_fl_c, AVG(brake_temp_fr_c) AS brake_temp_fr_c,
        AVG(battery_charge_pct) AS battery_charge_pct, AVG(fuel_remaining_kg) AS fuel_remaining_kg,
        MAX(`position`) AS `position`, MAX(gap_to_ahead_sec) AS gap_to_ahead_sec, MAX(gap_to_leader_sec) AS gap_to_leader_sec,
        MAX(pit_stops) AS pit_stops, MAX(tire_compound) AS tire_compound, MAX(tire_age_laps) AS tire_age_laps
      FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
      GROUP BY window_start, window_end, window_time, car_number
    ),
    anomaly AS (
      SELECT *,
        ML_DETECT_ANOMALIES(tire_temp_fl_c, window_time,
          JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 50, 'confidencePercentage' VALUE 99.99, 'enableStl' VALUE FALSE))
          OVER (PARTITION BY car_number ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS anomaly_tire_temp_fl_result
      FROM windowed
    )
    SELECT
      car_number, lap,
      tire_temp_fl_c, tire_temp_fr_c, tire_temp_rl_c, tire_temp_rr_c,
      tire_pressure_fl_psi, tire_pressure_fr_psi, tire_pressure_rl_psi, tire_pressure_rr_psi,
      engine_temp_c, brake_temp_fl_c, brake_temp_fr_c, battery_charge_pct, fuel_remaining_kg,
      CASE
        WHEN anomaly_tire_temp_fl_result.is_anomaly AND anomaly_tire_temp_fl_result.actual_value > anomaly_tire_temp_fl_result.upper_bound THEN true
        ELSE false
      END AS anomaly_tire_temp_fl,
      `position`, gap_to_ahead_sec, gap_to_leader_sec, pit_stops, tire_compound, tire_age_laps
    FROM anomaly
    WHERE lap > 0;
    ```

    > [!NOTE]
    > This statement runs continuously. Keep it **Running** before starting the simulator, and do not stop or delete it.

3. In a terminal, start the race simulator and leave it running for the rest of the lab.

    ```bash
    uv run f1-race
    ```

4. In a **new terminal** inside `quickstart-streamhouse`, start the Pit Wall dashboard and leave it running for the rest of the lab. It opens [http://localhost:8001](http://localhost:8001) in your browser.

    ```bash
    uv run f1-pitwall
    ```

    <a href="../images/agentic-pit-decisions/pitwall-nominal.png"><img src="../images/agentic-pit-decisions/pitwall-nominal.png" alt="Pit Wall dashboard showing a nominal front-left tire temperature" width="66%"></a>

5. Back in the Flink SQL workspace, verify `car_state` in a new cell. A new row appears every 20 seconds.

    ```sql
    SELECT car_number, lap, `position`, tire_compound, tire_age_laps, anomaly_tire_temp_fl, tire_temp_fl_c
    FROM `car_state`;
    ```

    Click **Stop** on the `SELECT` cell after inspecting the rows to free your compute pool.

## 2. Create the agent to provide pit decision guidance

Create `pit_strategy_agent` to evaluate the car and race state on every lap and recommend `STAY OUT`, `PIT SOON`, or `PIT NOW`.

1. In a new cell, run the `CREATE AGENT` statement.

    ```sql
    CREATE AGENT `pit_strategy_agent`
    USING MODEL `llm_textgen_model`
    USING PROMPT 'OUTPUT FORMAT — respond with exactly these 7 labeled lines in this order. Plain text only, no markdown or bold.

    Suggestion: [PIT NOW | PIT SOON | STAY OUT]
    Condition Summary: [one sentence describing current car condition]
    Race Context: [one sentence on race situation]
    Recommended Compound: [SOFT | MEDIUM | HARD | N/A if STAY OUT]
    Recommended Stint Laps: [integer expected laps on new tires | N/A if STAY OUT]
    Recommended Reason: [one sentence explaining compound choice | N/A if STAY OUT]
    Reasoning: [2-4 sentences full explanation of your decision]

    Correct STAY OUT example:
    Suggestion: STAY OUT
    Condition Summary: Front-left tire temperature is nominal at 107C with 18 laps of age on SOFT compound.
    Race Context: Currently P3. Leader is 8.2s ahead.
    Recommended Compound: N/A
    Recommended Stint Laps: N/A
    Recommended Reason: N/A
    Reasoning: No anomaly has been detected, so tire temps and pressures are within normal operating windows for this stage of the stint. Track position P3 is strong and pitting now would surrender 4-6 seconds.

    Correct PIT NOW example:
    Suggestion: PIT NOW
    Condition Summary: Front-left tire temperature anomaly at 145C, 20C above expected upper bound — failure risk imminent.
    Race Context: Currently P8 with 36 laps remaining.
    Recommended Compound: MEDIUM
    Recommended Stint Laps: 36
    Recommended Reason: Mediums will carry John to the flag across the remaining 36 laps and give him the pace to recover positions lost during the stop.
    Reasoning: The FL anomaly flag indicates the SOFT has gone past its operating limit with blowout risk. Pitting now onto mediums avoids tire failure. Based on historical data, John averages +2.75 positions on SOFT-MEDIUM — this is his strongest strategy.

    ---

    You are the AI pit wall strategist for River Racing at the 2026 British Grand Prix (Silverstone, 60 laps). Driver: John Doe, Car #88.

    DECISION FRAMEWORK — weigh these in priority order:
    1. Anomaly signal: anomaly_tire_temp_fl comes from a trained statistical anomaly detector (ML_DETECT_ANOMALIES) that evaluates tire_temp_fl_c against expected bounds. PIT NOW is reserved for this signal being true — treat it as validated evidence of a real tire problem requiring an immediate stop. When it is false, a raw temperature reading that merely looks high is still within expected bounds for the stint. Nothing else in this input — not tire age, not race context, not competitor behavior — should produce PIT NOW; those inform PIT SOON or STAY OUT instead.
    2. Pit history: a car that has already pitted this race should usually stay out and run its current tires to the end, absent a new anomaly.
    3. Tire age and compound: a SOFT tire past ~20 laps enters its strategic pit window. Call PIT SOON (never PIT NOW) throughout this window when no anomaly is flagged.
    4. Otherwise: default to STAY OUT.

    STRICT OUTPUT VALUES — the Suggestion line must be the exact literal string PIT NOW, PIT SOON, or STAY OUT with no extra text. For STAY OUT, write N/A for Recommended Compound, Recommended Stint Laps, and Recommended Reason.

    TIRE STRATEGY at Silverstone (60-lap race):
    - SOFT: Optimal laps 1-19; degrades in laps 20-22 (PIT SOON window), no failure risk unless the anomaly sensor fires.
    - MEDIUM: Best for a 30-40 lap second stint after SOFT (clean 1-stop).
    - HARD: Durable but slow; only for 40+ lap stints.
    - John Doe historical best: SOFT -> MEDIUM 1-stop averages +2.75 positions over 4 prior races.'
    WITH ('max_iterations' = '10');
    ```

2. Confirm the agent exists.

    ```sql
    SHOW AGENTS;
    ```

## 3. Create the pit decisions table

`pit_decisions` invokes `pit_strategy_agent` on every row of `car_state` using [`AI_RUN_AGENT`](https://docs.confluent.io/cloud/current/flink/reference/functions/model-inference-functions.html#ai-run-agent) and parses each response into columns, including earlier laps.

1. In a new cell, create `pit_decisions`.

    ```sql
    CREATE TABLE `pit_decisions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
    SELECT
      cs.car_number, cs.lap, cs.`position`,
      cs.tire_compound AS tire_compound_current, cs.tire_age_laps, cs.anomaly_tire_temp_fl,
      TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Suggestion:\*{0,2}\s*([^\n]+)', 1)) AS suggestion,
      TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Condition Summary:\*{0,2}\s*([^\n]+)', 1)) AS condition_summary,
      TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Race Context:\*{0,2}\s*([^\n]+)', 1)) AS race_context,
      NULLIF(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Recommended Compound:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS recommended_tire_compound,
      CAST(NULLIF(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Recommended Stint Laps:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS INT) AS recommended_stint_laps,
      NULLIF(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Recommended Reason:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS recommended_reason,
      TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
      CAST(response AS STRING) AS raw_response
    FROM `car_state` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ cs,
    LATERAL TABLE(AI_RUN_AGENT(
      `pit_strategy_agent`,
      CONCAT(
        'CAR STATE — Lap ', CAST(cs.lap AS STRING), ' of 60 | Silverstone British Grand Prix\n',
        'Driver: John Doe (#', CAST(cs.car_number AS STRING), ') | Current Position: P', CAST(cs.`position` AS STRING), '\n',
        '\nTIRE DATA:\n',
        '  Compound: ', cs.tire_compound, ' | Age: ', CAST(cs.tire_age_laps AS STRING), ' laps\n',
        '  FL Temp: ', CAST(ROUND(cs.tire_temp_fl_c, 1) AS STRING), 'C  FR: ', CAST(ROUND(cs.tire_temp_fr_c, 1) AS STRING), 'C  RL: ', CAST(ROUND(cs.tire_temp_rl_c, 1) AS STRING), 'C  RR: ', CAST(ROUND(cs.tire_temp_rr_c, 1) AS STRING), 'C\n',
        '  FL Pressure: ', CAST(ROUND(cs.tire_pressure_fl_psi, 1) AS STRING), 'psi  FR: ', CAST(ROUND(cs.tire_pressure_fr_psi, 1) AS STRING), 'psi  RL: ', CAST(ROUND(cs.tire_pressure_rl_psi, 1) AS STRING), 'psi  RR: ', CAST(ROUND(cs.tire_pressure_rr_psi, 1) AS STRING), 'psi\n',
        '  FL Tire Anomaly Detected: ', CAST(cs.anomaly_tire_temp_fl AS STRING), '\n',
        '\nCAR SYSTEMS:\n',
        '  Engine Temp: ', CAST(ROUND(cs.engine_temp_c, 1) AS STRING), 'C  Brake FL: ', CAST(ROUND(cs.brake_temp_fl_c, 1) AS STRING), 'C  Brake FR: ', CAST(ROUND(cs.brake_temp_fr_c, 1) AS STRING), 'C\n',
        '  Battery: ', CAST(ROUND(cs.battery_charge_pct, 1) AS STRING), '%  Fuel Remaining: ', CAST(ROUND(cs.fuel_remaining_kg, 1) AS STRING), 'kg\n',
        '\nRACE CONTEXT:\n',
        '  Gap to Leader: ', CAST(ROUND(cs.gap_to_leader_sec, 2) AS STRING), 's  Gap to Car Ahead: ', CAST(ROUND(cs.gap_to_ahead_sec, 2) AS STRING), 's\n',
        '  Pit Stops Taken: ', CAST(cs.pit_stops AS STRING), '\n',
        '  Laps Remaining: ', CAST(60 - cs.lap AS STRING)
      ),
      MAP['debug', 'true']
    ));
    ```

    > [!NOTE]
    > This statement runs continuously. Do not stop or delete it.

## 4. Review the results

1. Query `pit_decisions` in a new cell to inspect the streaming pit calls.

    ```sql
    SELECT lap, `position`, suggestion, condition_summary, reasoning
    FROM `pit_decisions`;
    ```

    <a href="../images/agentic-pit-decisions/pit-decisions-query.png"><img src="../images/agentic-pit-decisions/pit-decisions-query.png" alt="Flink query results with streaming pit recommendations" width="66%"></a>

2. Filter for the tire temperature anomaly to inspect the lap 24 pit call.

    ```sql
    SELECT lap, `position`, tire_compound_current, tire_age_laps, anomaly_tire_temp_fl,
           suggestion, recommended_tire_compound, recommended_stint_laps, reasoning
    FROM `pit_decisions`
    WHERE anomaly_tire_temp_fl = true;
    ```

    <a href="../images/agentic-pit-decisions/pit-decisions-anomaly-query.png"><img src="../images/agentic-pit-decisions/pit-decisions-anomaly-query.png" alt="Flink SQL workspace showing the lap 24 PIT NOW row with the agent's full reasoning" width="66%"></a>

    If no rows appear yet, wait until the race passes lap 24 and rerun the query. The race restarts automatically about every 20 minutes.

    Expect `PIT NOW` and `MEDIUM` at lap 24.

3. Switch to the Pit Wall dashboard. Both the **Anomaly Detection** and **AI Pit Strategist** panels unlock once `pit_decisions` emits rows.

    <a href="../images/agentic-pit-decisions/pitwall-pit-now.png"><img src="../images/agentic-pit-decisions/pitwall-pit-now.png" alt="Pit Wall showing the lap 24 tire anomaly and PIT NOW in the decision feed" width="66%"></a>

    Click **Stop** on the two `SELECT` cells when you finish inspecting the results.

## 5. Enable Lightning Tables on the race topics

Lightning Tables let applications query live topic data and power the Real-Time Context Engine (RTCE) over MCP.

1. Open [Topics](https://confluent.cloud/go/topics) and select your environment and cluster. Enable Lightning Tables on `car_telemetry`, `car_state`, and `pit_decisions` by repeating these steps for each topic.

    1. Click **+ Enable** in the **Lightning Tables** column.

        <a href="../images/agentic-pit-decisions/lightning-tables-enable.png"><img src="../images/agentic-pit-decisions/lightning-tables-enable.png" alt="The cluster's Topics list with + Enable in the Lightning Tables column for car_state and car_telemetry" width="66%"></a>

    2. Click **Enable** in the confirmation dialog, wait a couple of minutes for setup to finish, and click **Done** when **Lightning Table is enabled** appears.

## Challenge — Analyze race data with Lightning Queries

Check that Lightning Tables can read the live telemetry.

```bash
uv run setup-rtce --lightning car_telemetry --run
```

In the cluster sidebar, select **Lightning Tables**, then click **Preview** on the `pit_decisions` row. Find the recommended tire compound and the agent’s reasoning for lap 24.

<details>
<summary>Hint</summary>

```sql
SELECT lap, suggestion, recommended_tire_compound, reasoning
FROM pit_decisions
WHERE lap = 24 LIMIT 1;
```

</details>

<details>
<summary>Answer</summary>

At lap 24, the agent recommends switching to `MEDIUM` tires because the front-left tire temperature spiked to ~145°C while the car was in P8.

<a href="../images/agentic-pit-decisions/lightning-pit-results.png"><img src="../images/agentic-pit-decisions/lightning-pit-results.png" alt="Lightning query result for lap 24 showing PIT NOW and MEDIUM" width="66%"></a>

</details>

## (Optional) Ask your coding agent about the race with Real-Time Context Engine

<details>
<summary>Install Claude Code</summary>

On Mac

```bash
brew install --cask claude-code
```

On Windows

```powershell
winget install --id Anthropic.ClaudeCode -e --source winget
```

On Linux

```bash
curl -fsSL https://claude.ai/install.sh | bash
```

Open a new terminal in `quickstart-streamhouse` after installing.

</details>

1. Register RTCE with your coding agent.

    ```bash
    uv run setup-rtce
    ```

    Enter `1` for Claude Code or `2` for Codex, and restart the coding agent if it is already open. In Claude Code, run `/mcp` and verify `confluent-streamhouse-rtce` shows as connected.

2. Start your coding agent in `quickstart-streamhouse` and ask about the live race.

    ```text
    What topics do I have access to in the Real-Time Context Engine?
    ```

    ```text
    What's the front-left tire temperature on car 88 right now?
    ```

    <a href="../images/agentic-pit-decisions/rtce-cartemp.png"><img src="../images/agentic-pit-decisions/rtce-cartemp.png" alt="Claude answering the front-left tire temperature question by calling the Real-Time Context Engine" width="66%"></a>

    ```text
    How has the engine temperature been trending over the last few laps?
    ```

## (Optional) Social Media Agent with Real-Time Context Engine

Use live RTCE race data to draft a race post with your coding agent.

1. Connect your coding agent to RTCE in the [previous section](#optional-ask-your-coding-agent-about-the-race-with-real-time-context-engine).
2. Give it a role, such as "You're River Racing's social media manager. Use only live race data."
3. Ask it to draft a post using one of these prompts, and verify the post includes the real lap, position, and pit call from your live race.

- "We just made a big move — write a post celebrating it."
- "The pit wall just made a call. Draft a post about our strategy."
- "Write a 3-tweet recap thread of John's race so far."

## Run the lab again or tear it down

Press **Ctrl-C** in the `f1-race` terminal. To replay the lab, also stop the Pit Wall, reset, then return to [Section 1](#1-enhance-the-data-with-built-in-ml-functions-and-start-the-race).

```bash
uv run f1-reset
```

To tear down the deployment and stop the Pit Wall, run destroy and confirm with `y`.

```bash
uv run destroy
```

<details>
<summary>Remove only this lab</summary>

Keep the environment, cluster, and the Agentic Airline Operations lab.

```bash
uv run destroy --lab agentic-pit-decisions
```

</details>

## Troubleshooting

<details>
<summary>Common issues and fixes</summary>

- **`car_state` stays empty or shows no anomaly around lap 24.** `ML_DETECT_ANOMALIES` requires 12 windows (`minTrainingSize = 12`) before lap 24, and `f1-race` aligns lap 1 to the next 20-second boundary. If `car_state` started after lap 12, run `uv run f1-reset`, ensure `car_state` is **Running**, and restart `uv run f1-race`.
- **Agent fields are null or `raw_response` is empty.** Run `SELECT lap, suggestion, raw_response FROM pit_decisions LIMIT 5` to inspect raw agent output. If `raw_response` is empty across rows, run `DESCRIBE MODEL llm_textgen_model` and check that it shows `'provider' = 'confluent'`.
- **The AI Pit Strategist panel stays locked.** If `pit_decisions` already has rows in Flink SQL, restart only `uv run f1-pitwall` and leave `f1-race` running.
- **`No Agentic Pit Decisions credential card`.** Run `uv run deploy` again.

</details>

[Back to overview](../../README.md)
