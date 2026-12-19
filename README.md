# Relationship-based interest rate pricing

Prices every savings and loan account, every day, from the customer's relationship with the bank (age, marital status, number of active products), using the eligibility rules delivered in the data. Built as a bronze, silver, gold lakehouse on Databricks.

Start with `docs/architecture.html` (one picture), then `docs/DECISIONS_EXPLAINED.md` (what the data told us and why we chose each approach, in plain English), then `docs/DECISION_LOG.md` (why each choice) and `docs/ASSUMPTIONS.md` (business rules we had to decide, each with a reason and a panel question).

## What it does
1. A daily file `my_bank_DDMMYYYYhhmmss.csv` lands in the source bucket. It holds seven sections (`HEADER|...`, `DATA|...`, `TRAILER|...`).
2. A file-arrival job runs two ordered tasks: `run_pricing_pipeline`, then `alert_parent_wait`. The alert task fails when a new or expired parent wait is detected so the configured job failure notification is sent.
3. **Bronze** keeps every line as delivered (all text), picks columns by header name, and compares row counts with each trailer.
4. **Silver** types and validates. Bad rows go to `silver.quarantine` with the rule that failed. Customers, accounts and tariff rates keep full history (SCD Type 2), ordered by `last_updated`, never by arrival.
5. **Gold** prices each account on each date using the customer, account and rate versions that were in force that day, and records which rule won and why. Five report tables and a dashboard sit on top.
6. **Controls** (`gold.recon_checks`) use `dp.expect_or_fail` for FAIL-severity checks, so a failed check is configured to fail the pipeline update. The recorded test runs had zero failing checks; the failure path has not been deliberately exercised.

## Layout
| Path | What |
|---|---|
| `databricks.yml`, `resources/` | Bundle: pipeline, job, dashboard, variables |
| `src/pricing_etl/transformations/` | 01-03 bronze, 04-07b silver, 08-10 gold, 11 controls |
| `src/pricing_etl/utilities/dq.py` | Shared column helpers (validation flags, keys, active-at test) |
| `src/dashboards/pricing.lvdash.json` | Dashboard definition |
| `tests/acceptance_checks.sql` | 22 known facts about the delivered data; every row must pass |
| `tests/run_stats_and_cost.sql` | Pipeline event-log duration and billing usage queries (replace the placeholder with the test pipeline ID) |
| `src/sql/alert_parent_wait.sql` | Alert query used by the job's second task, `alert_parent_wait` |
| `docs/` | Profile, assumptions, panel questions, decision log, build tracker, architecture |
| `data/raw/` | Copies of the three sample files |

Catalog `interest_pricing` with schemas `bronze`, `silver`, `gold`.

## Run it
Prerequisites: Databricks CLI, a profile for the workspace, the source bucket connected as an external location.

```
# the failure-email address is not stored in git; set it for this shell only
export BUNDLE_VAR_alert_email=<address>        # PowerShell: $env:BUNDLE_VAR_alert_email="<address>"

# Use the isolated test target for validation and test runs; never full-refresh dev.
databricks bundle validate --strict -t test
databricks bundle deploy -t test
databricks bundle run pricing_etl -t test
databricks experimental aitools tools query --warehouse <test-warehouse-id> --file tests/acceptance_checks.sql
```

## Settings (bundle variables, passed to the pipeline)
| Variable | Default | Meaning |
|---|---|---|
| `catalog` | `interest_pricing` | Catalog holding the three schemas |
| `source_path` | `s3://hcltech-source/` | Where the daily files land |
| `projection_dates` | `2027-03-17` | Extra what-if dates, flagged PROJECTION (shows a customer turning 61) |
| `assumed_balance` | `100000` | The data has no balances; cost figures use this and say so |
| `rules_apply_to_loans` | `false` | Loans use the product default tariff unless this is true |
| `floor_at_standard` | `false` | If true, a rule never pays less than the product standard rate |
| `parent_grace_days` | `3` | Batch dates an account may wait for its customer before it expires and alerts |
| `warehouse_id` | starter warehouse | Runs the dashboard queries and the alert task |

## Status and limits (honest list)
- Recorded test-target results: all 14 reconciliation checks and 22 acceptance checks pass; the replay and file-arrival tests passed. The 8 FAIL-severity checks had no failures in those runs, so their failure path remains untested.
- **Not yet verified:** failure-email receipt in the inbox, expiry and late-parent resolution, and schema-change tests (renamed, removed, or reordered columns).
- The dashboard is deployed but its rendering has not been checked by eye.
- Business rules the brief left open use the defaults in `docs/ASSUMPTIONS.md` until the panel answers `docs/PANEL_QUESTIONS.md`.
