# kedro-pycafe-data

Data for the Kedro usage dashboard on PyCafe: PyPI download trends and Kedro usage analytics, as CSV files.

The CSVs in `data/02_intermediate/` are refreshed every day by an internal job. It pushes them here in a commit called `Update pipeline outputs [skip ci]`. This repo only holds the data. It doesn't run anything.

## PyPI downloads

| File | What it holds |
|---|---|
| `pypi_kedro_downloads.csv` | Daily downloads per Kedro package: `PROJECT,DATE,COUNT` |
| `pypi_kedro_downloads_split.csv` | The same downloads split by traffic segment: `PROJECT,DATE,SEGMENT,COUNT` |
| `downloads_by_country.csv` | Downloads by country |
| `pypi_plugin_downloads.csv` | Daily downloads per Kedro plugin |

Counts are package-file downloads (`.whl`, `.tar.gz` or `.zip`), not people or completed installations. Metadata requests aren't counted. `pypi_kedro_downloads.csv` and `pypi_kedro_downloads_split.csv` leave out the latest loaded day, which may be incomplete.

`pypi_kedro_downloads_split.csv` has one row per package, date and segment from 1 January 2020:

- `likely_automated`: US country, pip or uv installer, Linux, system release category `azure`, Python `3.12.x` except `3.12.3`, and CI false or missing. Most of this traffic switched from pip to uv on 27 October 2026.
- `other`: all remaining downloads, including reported CI and other automation.

Both segments are part of the total. The `likely_automated` profile suggests automation, but it doesn't identify who runs it or prove that every matching request is automated. A segment with no downloads on a day may be missing; treat it as zero.

## Kedro usage (telemetry)

| File | What it holds |
|---|---|
| `new_kedro_users_monthly.csv` | First-time Kedro users per month (only users active over more than 8 days) |
| `mau_kedro.csv` | Monthly active users by Kedro version |
| `kedro_plugins_mau.csv` | Monthly unique users per plugin (11 plugins tracked) |
| `kedro_commands_mau.csv` | Monthly unique users per core command (7 commands tracked) |
| `cohort_retention.csv` | Monthly cohort retention (long format): for each cohort month, how many users were still active 0–12 months later, with `retention_pct`. The latest 2 cohorts are left out while their size is still settling. |
| `experimental_dataset_usage_monthly.csv` | Monthly use of GenAI and experimental datasets: one row per month and dataset class, with `unique_users`, `project_runs` and `total_catalog_entries`. Labelled with `namespace` (core or experimental), `is_genai` and a `tool` group. Only from users on `kedro-telemetry` 0.8 or later. |
| `experimental_dataset_usage_summary.csv` | All-time rollup per dataset (`unique_users`, `first_seen`, `last_seen`), plus de-duplicated `ALL GenAI datasets` and `ALL experimental datasets` rows. Datasets with very few users are left out. |
| `experimental_tool_usage_summary.csv` | All-time rollup per tool (for example, Langfuse's Prompt, Trace and Evaluation datasets in one `Langfuse` row), with de-duplicated `unique_users` and `project_runs`, and `first_seen`/`last_seen` |
| `builder_events_monthly.csv` | Monthly use of Kedro Pipeline Builder events: one row per month and event, with `events` and `distinct_users`. Internal and test accounts are left out. |
| `builder_events_summary.csv` | All-time rollup per Builder event, with `events`, `distinct_users`, `first_seen` and `last_seen` |

The first five files count only users who've been active over more than 8 days. A user who reaches that later is counted back from the month they started, so recent months can still go up a little.

## Other files

- `vs_code.csv`: VS Code extension statistics, added by hand. The daily job doesn't update it.
