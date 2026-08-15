# Declarative Automation Bundles Project

This project uses Declarative Automation Bundles (formerly Databricks Asset Bundles) for deployment.

## Prerequisites

Install the Databricks CLI (>= v0.288.0) if not already installed:

- macOS: `brew tap databricks/tap && brew install databricks`
- Linux: `curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh`
- Windows: `winget install Databricks.DatabricksCLI`

Verify: `databricks -v`

## For AI Agents

Read the `databricks-core` skill for CLI basics, authentication, and deployment workflow.
Read the `databricks-jobs` skill for job-specific guidance.
Read the `databricks-pipelines` skill before changing SDP transformations.

If skills are not available, install them: `databricks aitools install`

Never auto-select a Databricks auth profile. List profiles and let the user choose.

Do not run `databricks bundle deploy` or pipeline full-refresh unless the user asks.

## Local ingest (no workspace required)

```
python -m pip install -e ".[dev]"
python -m ercot_ingest list
python -m ercot_ingest poll --source replay
python -m pytest
```
