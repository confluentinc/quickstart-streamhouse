# Streamhouse Quickstart

Build a Streamhouse on Confluent Cloud so apps, AI agents, and analytics can work from the same live data.

<table>
<tr>
<th width="25%">Lab</th>
<th width="75%">Description</th>
</tr>
<tr>
<td><a href="./docs/flight-disruptions/workshop.md"><strong>Agentic Airline Operations</strong></a></td>
<td>Build a streaming agent that rebooks passengers using live flight and hotel availability. <a href="https://www.youtube.com/watch?v=4pzIwuhAG2s">Watch the demo video</a>.<br><br><img src="./docs/images/flight-disruptions/architecture.png" alt="Agentic Airline Operations architecture diagram"></td>
</tr>
<tr>
<td><a href="./docs/agentic-pit-decisions/walkthrough.md"><strong>F1 Agentic Pit Decisions</strong></a></td>
<td>Call every F1 pit stop with anomaly detection and a streaming agent.<br><br><img src="./docs/images/agentic-pit-decisions/architecture.png" alt="Agentic Pit Decisions architecture diagram"></td>
</tr>
</table>

## Prerequisites

1. A [Confluent Cloud](https://cnfl.io/learnwithcflt) account with a payment method so `deploy` can create your cluster. Add one under **[Billing & payment](https://confluent.cloud/settings/billing/payment)** → **Payment details and contacts** → **Add credit card / bank account**. Free credit is used first, and `deploy` creates the cluster for you. If a workshop host gave you a login, skip signup and payment and enter it when `deploy` asks.

   <img src="./docs/images/add-payment-method.png" alt="Add a payment method in Confluent Cloud" width="500">

2. [Git](https://git-scm.com), [uv](https://github.com/astral-sh/uv), [Terraform](https://github.com/hashicorp/terraform), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html).

<details>
<summary>Install commands (macOS)</summary>

No Homebrew yet? Install it from [brew.sh](https://brew.sh) first.

```bash
brew install git uv
brew tap hashicorp/tap
brew install hashicorp/tap/terraform
brew install --cask confluent-cli
```

</details>

<details>
<summary>Install commands (Windows)</summary>

1. Open **PowerShell** from the Start menu by typing **PowerShell** and selecting **Windows PowerShell**.
2. Install the tools. If `winget` asks you to accept its terms, enter `Y`.

   ```powershell
   winget install --id Git.Git -e --scope user --source winget
   winget install --id astral-sh.uv -e --source winget
   winget install --id Hashicorp.Terraform -e --source winget
   winget install --id ConfluentInc.Confluent-CLI -e --source winget
   ```

3. Close PowerShell and open a new window.
4. When you clone the repository later, do it in your user folder (where PowerShell opens), not OneDrive or Documents, because long paths break the install.

**Problems?**

- **`winget` is not recognized:** install [App Installer](https://apps.microsoft.com/detail/9NBLGGH4NNS1) from the Microsoft Store, then open a new PowerShell window.
- **`winget` fails with `0x8a15000f` (Data required by the source is missing):** run `Add-AppxPackage -Path https://cdn.winget.microsoft.com/cache/source.msix`, then run the installs again.
- **`winget` is blocked on your laptop:** install [Git](https://git-scm.com/downloads/win), [uv](https://docs.astral.sh/uv/getting-started/installation/), [Terraform](https://developer.hashicorp.com/terraform/install), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) from their download pages. Unzip Terraform and the Confluent CLI into one folder, move `confluent.exe` out of its `confluent` subfolder into that folder, add the folder to your `Path` (Start menu → **Edit environment variables for your account**), then open a new PowerShell window.
- **Windows on Arm** (Surface Pro X, Copilot+ PCs): after you `cd quickstart-streamhouse`, run `uv venv --python cpython-3.12-windows-x86_64-none` once.

</details>

<details>
<summary>Install commands (Linux)</summary>

1. Install the tools. These commands are for Ubuntu and Debian, and `sudo` asks for your password.

   ```bash
   sudo apt-get update && sudo apt-get install -y git curl unzip gnupg procps lsof
   curl -LsSf https://astral.sh/uv/install.sh | sh
   curl -sL --http1.1 https://cnfl.io/cli | sh -s -- -b "$HOME/.local/bin"
   curl -fsSL https://apt.releases.hashicorp.com/gpg | sudo gpg --dearmor --yes -o /usr/share/keyrings/hashicorp-archive-keyring.gpg
   echo "deb [arch=$(dpkg --print-architecture) signed-by=/usr/share/keyrings/hashicorp-archive-keyring.gpg] https://apt.releases.hashicorp.com $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}") main" | sudo tee /etc/apt/sources.list.d/hashicorp.list
   sudo apt-get update && sudo apt-get install -y terraform
   ```

2. Close the terminal and open a new one so it finds `uv` and `confluent` in `~/.local/bin`.

**Problems?**

- **Fedora, RHEL, or another distribution:** install Git with your package manager (`sudo dnf install -y git procps-ng lsof`), Terraform from [its install page](https://developer.hashicorp.com/terraform/install) (its dnf repository serves only current Fedora releases; on older ones use the page's binary download), and run the `uv` and `confluent` lines above as they are.
- **`confluent: command not found` in a new terminal:** run `export PATH="$HOME/.local/bin:$PATH"`, and add that line to `~/.bashrc` to keep it.

</details>

## Quick start

1. Clone the repository and enter the directory.

   ```shell
   git clone https://github.com/confluentinc/quickstart-streamhouse.git
   cd quickstart-streamhouse
   ```

2. Only if you signed up to Confluent Cloud with SSO, sign in to the Confluent CLI first.

   ```shell
   confluent login
   ```

3. Deploy and pick a lab (or both) when prompted.

   ```shell
   uv run deploy
   ```

   <details>
   <summary>Deploy into an existing environment</summary>

   ```shell
   uv run deploy --environment env-xxxxx
   ```

   </details>

Continue in your lab's guide after its deploy step in [Agentic Airline Operations](./docs/flight-disruptions/workshop.md#deploy-to-confluent-cloud) (step 4) or [F1 Agentic Pit Decisions](./docs/agentic-pit-decisions/walkthrough.md#1-enhance-the-data-with-built-in-ml-functions-and-start-the-race) (Section 1).

## Clean up

Tear everything down and enter `y` to confirm.

```shell
uv run destroy
```

<details>
<summary>Remove only one lab (keeps the environment and the other lab)</summary>

| To remove | Run |
|---|---|
| Only Agentic Airline Operations | `uv run destroy --lab flight-disruptions` |
| Only F1 Agentic Pit Decisions | `uv run destroy --lab agentic-pit-decisions` |

</details>

## Present or host a workshop

- [Run the full airline demo](./docs/flight-disruptions/walkthrough.md) or [present the always-on demo](./docs/flight-disruptions/presenter-guide.md).
- Pre-provision attendee accounts with [`uv run workshop-logins`](./scripts/workshop_logins.py).
