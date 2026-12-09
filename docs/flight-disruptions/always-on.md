# Always-on demo: operator guide

`uv run deploy --always-on` runs the full River Air demo around the clock, so colleagues can open the flight board and the Confluent Cloud environment any time without a presenter. This guide is for the operator who deploys and looks after it. The 90-minute scripted demo (`uv run deploy --with-labs`) and the [workshop](./workshop.md) are unchanged.

## What colleagues see

- The flight board, behind a shared password, with 180 flights per UTC day.
- Eight RA417s a day from Chicago O'Hare (00:40, 03:40, ... 21:40 UTC), each delayed the way the scripted RA417 is and stranding 60 connecting passengers, among the day's biggest impacts. The seeded history (the 29 finished days deploy publishes) flies RA417 on time; days streamed since then keep the delayed ones. The Grand Hyatt sells out at 18:00 UTC and refills at midnight.
- A few random delays on the other flights (one severe a day, 2% moderate), so a month of history stays small. The recovery agent writes offers for every HIGH-risk passenger, not just three flights.
- Simulated customers who book about 85% of offers, the rest expire after 90 minutes. A colleague who books in the app wins over the simulated customer.
- Scene 3 (Tableflow, Glue, Athena, Amazon Quick): demo users with a Quick user in the AWS account can ask the history questions in the **River Air flight history** Topic. Everyone else sees Tableflow in Confluent Cloud only.

## Prerequisites

- The repository's usual [prerequisites](../../README.md#prerequisites) and a Confluent login (`confluent login` for SSO users).
- [Docker](https://www.docker.com), **running**. Deploy builds the demo image and pushes it to Amazon ECR.
- The [AWS CLI](https://aws.amazon.com/cli/), signed in (`aws login`, `aws sso login`, or a profile) as an identity that can create IAM roles and policies (`iam:CreateRole`, `iam:PutRolePolicy`, `iam:AttachRolePolicy`, `iam:CreatePolicy`, `iam:PassRole`). Deploy checks this before it creates anything. Terraform, Tableflow's AWS side, and the image push all run as this identity; deploy copies no AWS keys, so a session that refreshes itself (as `aws login`'s does) works for the whole deploy. Tableflow is always on in always-on mode.
- An [Amazon Quick](https://aws.amazon.com/quick/) subscription in the AWS account, and a Quick user for each demo user who should ask questions in Quick. Deploy finds them by email in Quick's identity region (`us-east-1`), and never creates or changes the subscription, which the whole account shares. Each Quick user is a paid seat; without any, deploy skips Quick and everything else still deploys.
- The demo users' email addresses, which deploy asks for the first time and keeps in `credentials.env` as `DEMO_USER_EMAILS` (comma-separated).

## Deploy

```bash
uv run deploy --always-on
```

It deploys the full Agentic Airline Operations demo with `terraform/core`, `terraform/airline-demo` and `terraform/tableflow` (with `TF_VAR_continuous`, which drops `sql/27`'s three-flight filter so the agent handles every flight, and adds Tableflow on `passenger_recommendations` next to `flight_impact`). It then publishes 29 finished days plus the current state (on a rerun only the current state, so the agent's offers and the customers' answers in history stay as they are), enables Lightning Tables and RTCE, starts the recovery agent, and compacts the source topics.

Then [`terraform/always-on/`](../../terraform/always-on/) creates, on AWS:

- an Amazon ECR repository for the image deploy builds and pushes;
- a Secrets Manager secret holding the settings both services read, including a generated flight board password;
- an AWS Lambda function for the flight board, run from the same image through the Lambda Web Adapter, with a public function URL (the board's own password is the only gate), one instance kept warm on its `live` alias, and a CloudWatch log group for it. Extra concurrent requests (one open board already makes a few in parallel) use on-demand instances, which can take a few seconds to start the first time; raise the provisioned concurrency in `terraform/always-on/aws.tf` to 2–3 if the board feels slow;
- an ECS Fargate cluster and service for the continuous generator (`uv run airport-datagen --continuous`), and a CloudWatch log group for it;
- the IAM roles those need;
- for scene 3 ([`quick.tf`](../../terraform/always-on/quick.tf)): an Athena workgroup with its own results bucket, a role Quick reads Athena through, a Quick Athena data source, two direct-query datasets (**Flight impact**, with a `is_delayed` field for 15 minutes or more, and **Passenger recommendations**, with `recovery_seconds`), and the **River Air flight history** Topic. They're shared with the demo users who have a Quick user. Deploy first waits up to 15 minutes for Tableflow to sync both tables to Glue; if Tableflow failed, it prints the error and the command that recreates the topics, skips Quick, and still finishes the rest. A rerun that can't prepare Quick keeps the Quick setup it made before.

Last, deploy gives each demo user the `EnvironmentAdmin` role on the environment. Users not yet in your Confluent organization are listed. Invite them (below) and rerun deploy. Deploy is idempotent, so rerun it any time.

### The card

Deploy prints the card and writes it to `tmp/always-on-card.env` (gitignored):

- `ALWAYS_ON_APP_URL`: the flight board.
- `ALWAYS_ON_APP_PASSWORD`: the board's sign-in page takes this password (scripts can use `curl -u any:<password>`).
- `ALWAYS_ON_DEMO_USERS`: who has the environment role.
- `ALWAYS_ON_QUICK_TOPIC`: the Quick Topic's ID (empty when Quick was skipped).

Keep the card out of tracked files and share it only through a private channel.

### After deploying (operator checks)

1. The app URL shows a sign-in page, then flights after the password.
2. Within 15 minutes, `passenger_recommendations` has agent rows for flights other than RA417, RA183, and RA185.
3. Within 2 hours, some agent offers turn BOOKED.
4. `aws ecs update-service --force-new-deployment` (see [Logs](#logs-and-restarts) for the cluster and service names) leaves the board where it was: the generator derives every row from the seed and the wall clock.
5. One demo user can sign in to Confluent Cloud and open the environment.
6. Scene 3 works: `flight_impact` and `passenger_recommendations` are `RUNNING` in Tableflow and appear in the Glue database, and in Quick (`us-east-1`) the **River Air flight history** Topic answers both [Appendix E](./demo-script-screens.md#e-athena-questions-3-2) questions. Appendix E's figures are for the scripted demo's seed; the always-on history gives its own. The queries are in [`terraform/always-on/athena/`](../../terraform/always-on/athena/), and deploy saves them in the Athena workgroup (**Saved queries**).

## Cost

On AWS the steady costs are the flight board's Lambda provisioned concurrency (one 1 GB instance kept warm around the clock, billed whether or not anyone opens the board, plus on-demand Lambda time for the extra instances open boards use), the generator's Fargate task, and Secrets Manager, ECR, and CloudWatch logs. Leave it running for 2 days, then read the daily cost in the Confluent Cloud Console (**Billing & payment** → **Cost**) and in AWS Cost Explorer (filtered to the region). Record both as monthly projections here, and share the card only after the cost is accepted.

> TODO(operator): measured monthly cost, Confluent Cloud: ______ ; AWS: ______ (measured over 2 days, date: ______).

## Changing users

Add a user: invite them, add their email to `DEMO_USER_EMAILS` in `credentials.env`, then rerun deploy so it grants the role.

```bash
confluent iam user invitation create <email>
uv run deploy --always-on
```

Remove a user: delete them from the organization, and remove their email from `DEMO_USER_EMAILS`.

```bash
confluent iam user list
confluent iam user delete <user-id>
```

## Rotating the password

Mark the generated password for replacement, then rerun deploy. Deploy applies the new secret. The flight board picks it up on its own: a new secret version publishes a new Lambda version and moves the `live` alias to it. Deploy then restarts the generator so it reads the secret too (whenever the image is unchanged; a new image redeploys it anyway). Then give colleagues the new card.

```bash
terraform -chdir=terraform/always-on taint random_password.app
uv run deploy --always-on
```

## Resetting the data

```bash
uv run deploy --always-on --reset-data
```

This tombstones every generated key (scripted runs and the continuous days within the 35-day retention) before it publishes the history and the current state again. Use it when the board looks wrong or after a long outage. Without it, deploy republishes only the current state and leaves the finished days alone.

Flink keeps each passenger's first HIGH-risk state, so passengers already impacted before the reset get no new offers until their flights land; this heals within about 3 hours.

## Logs and restarts

- Generator: the CloudWatch log group `/ecs/<deployment name>-flight-generator` (Terraform output `generator_log_group`).
- Flight board: the CloudWatch log group `/aws/lambda/<deployment name>-flight-board` (Terraform output `app_log_group`; the function is `app_function_name`).
- Restart the generator: rerun `uv run deploy --always-on`, or use `aws ecs update-service --cluster <ecs_cluster_name> --service <generator_service_name> --force-new-deployment`. The names are Terraform outputs of `terraform/always-on`.
- Restart the board: rerun `uv run deploy --always-on`. A new image or setting publishes a new function version and the `live` alias moves to it; otherwise nothing needs restarting, since Lambda replaces a failed instance on the next request.

## Tearing down

```bash
uv run destroy
```

This destroys `terraform/always-on` first (the Quick Topic, datasets, data source, and Athena workgroup with it, but never the account's Quick subscription or Quick users), then the labs and the core environment, and deletes the card.

## Tell the users

Presenters follow the [presenter guide](./presenter-guide.md). The flight board has a **Presenter setup** page (`/presenter`, behind the board's password) with the RTCE key and copy-ready commands for Claude Code, Gemini CLI, Codex CLI, and Lightning queries with `curl`, built from the deployment's own settings, so it's always current. Send each presenter the output of `uv run presenter-card` (the board's address and password) by direct message.

Anyone can follow the [workshop](./workshop.md) in this environment, but pasting its SQL as written replaces the shared pipeline's tables (the statements use `CREATE OR ALTER`), and the flight board and the agent stop working. Use new table names, such as `my_passenger_state`, in every statement you paste.
