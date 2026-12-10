# Present the always-on demo from your laptop

You don't need to deploy anything, clone this repository, or have a Claude account: the [always-on demo](./always-on.md) runs around the clock, and its flight board has a setup page for presenters.

1. **Get the board's address and password** from the operator, by direct message.
2. **Open the flight board** and sign in with any username and that password.
3. **Open Presenter setup** (the link next to **Live** in the header, or the board's address followed by `/presenter`). It shows this deployment's read-only RTCE key and copy-ready commands to:
   - connect Claude Code, Gemini CLI, or Codex CLI to the Real-Time Context Engine;
   - run a Lightning query with `curl` (or PowerShell's `Invoke-RestMethod` on Windows).
4. **Open Confluent Cloud** from the same page with your own login, once the operator has given you access to the environment.

The setup page reads the deployment's own settings, so it's always current: when the operator rotates the key or redeploys, reload it and run the step 3 command again. Keep the key off shared screens.

---

## For the operator

On the machine that deployed the demo, from the repository root:

```bash
uv run presenter-card
```

It prints the board's address, its Presenter setup page, and the password, from `tmp/always-on-card.env`. Send them to each presenter by direct message. To let a presenter open the environment in Confluent Cloud, add their email to `DEMO_USER_EMAILS` (see [Changing users](./always-on.md#changing-users)).
