# Present the always-on demo from your laptop

You don't need to deploy anything or clone this repository: the [always-on demo](./always-on.md) runs around the clock.

## 1. Get the presenter card

Ask the operator for the presenter card by direct message. It's a block like this; keep it out of shared channels and screen shares.

```bash
export APP_URL='https://....lambda-url.us-east-1.on.aws/'
export APP_PASSWORD='...'
export ENV_ID='env-...'
export CLUSTER_ID='lkc-...'
export MCP_URL='https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/.../environments/env-.../kafka-clusters/lkc-...'
export TOKEN='...'   # the read-only RTCE key, already base64-encoded for Basic auth
```

Paste it into your terminal. On Windows PowerShell, paste the card's PowerShell version, which sets `$env:APP_URL`, `$env:TOKEN`, and so on.

## 2. Open the dashboard

Open `APP_URL` in a browser and sign in with `APP_PASSWORD`. For the Confluent Cloud side, sign in to [confluent.cloud](https://confluent.cloud) with your own login and open the environment `ENV_ID` (the operator grants you access first).

## 3. Connect Claude Code to RTCE

```bash
claude mcp add -s user --transport http confluent-streamhouse-rtce "$MCP_URL" --header "Authorization: Basic $TOKEN"
```

PowerShell: replace `"$MCP_URL"` with `$env:MCP_URL` and `$TOKEN` with `$($env:TOKEN)`.

Restart Claude Code, run `/mcp` to check it shows **connected**, then ask: *"Which flights into SFO are delayed right now, and how many passengers will miss their connection?"*

## 4. Run a Lightning query with curl

```bash
curl -sS -X POST https://sql.us-east-1.aws.confluent.cloud/query/v1alpha1 \
  -H "Authorization: Basic $TOKEN" -H 'Content-Type: application/json' \
  -d '{"catalog_name": "'"$ENV_ID"'", "database_name": "'"$CLUSTER_ID"'",
       "query": "SELECT * FROM `flight_impact` WHERE delay_minutes >= 15 LIMIT 10"}'
```

PowerShell:

```powershell
$Body = @{ catalog_name = $env:ENV_ID; database_name = $env:CLUSTER_ID; query = 'SELECT * FROM `flight_impact` WHERE delay_minutes >= 15 LIMIT 10' } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri https://sql.us-east-1.aws.confluent.cloud/query/v1alpha1 -Headers @{ Authorization = "Basic $env:TOKEN" } -ContentType 'application/json' -Body $Body
```

Change the table in the query to `flight_status`, `passenger_state`, or `hotel_inventory`. Every query returns at most 200 rows.

---

## For the operator: make the presenter card

On the machine that deployed the demo, from the repository root:

```bash
uv run presenter-card
```

It prints the card for macOS/Linux and for PowerShell from `tmp/always-on-card.env` and `terraform/core`'s outputs. Send it by direct message, and add each presenter's email to `DEMO_USER_EMAILS` (see [Changing users](./always-on.md#changing-users)) so they can open the environment.
