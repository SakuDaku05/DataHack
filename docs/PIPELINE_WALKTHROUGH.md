# Relationship-Based Interest Rate Optimization: code and data-flow walkthrough

How the whole pipeline works, file by file, and how one row travels from the bank's file to a report. Written so a teammate who did not write the code can follow it and answer "why".
Companion pages: `DECISIONS_EXPLAINED.md` (data finding, decision, proof), `DECISION_LOG.md` (D-numbers), `ASSUMPTIONS.md` (A-numbers), `PANEL_QUESTIONS.md` (open questions).

## 1. The big picture

One bank file arrives per day (`my_bank_DDMMYYYYhhmmss.csv`). The date in the name is the **batch date**. A file holds seven sections; each section is `HEADER|entity|columns`, then `DATA|...` lines, then `TRAILER|entity|row count`. Data lines do not name their section, so order matters.

| Layer | Question it answers | Tables (schema) |
|---|---|---|
| Bronze | What exactly did the bank send? | `bronze_bank_files`, `bronze_bank_records`, one table per section, `bronze_trailers`, `bronze_schema_check` |
| Silver | What is true after cleaning, and what changed over time? | `customers_std/_scd2`, `accounts_std/_scd2`, `interest_rates_std/_scd2`, `products`, `eligibility_rules`, `quarantine`, `change_log`, `parent_wait` |
| Gold | What rate does each account earn each day, and what do the reports say? | `dim_customer`, `dim_account`, `dim_tariff`, `fact_daily_pricing`, five `report_*` tables |
| Controls | Can we trust the numbers? | `recon_daily`, `recon_checks` |

Everything is catalog `interest_pricing`, schemas `bronze`, `silver`, `gold`. A file-arrival trigger starts the job `interest-rate-pricing-job-<target>`: task 1 runs the pipeline, task 2 (`alert_parent_wait`) fails on purpose when an account is waiting for its customer, so the failure email goes out.

```
S3 file --> bronze_bank_files --> bronze_bank_records --> 7 entity tables --+--> silver *_std (typed, validated)
                                       |                                    |        |  bad rows --> quarantine
                                       +--> bronze_trailers (row counts)    |        v
                                                                            |   *_scd2 history (Auto CDC) --> change_log
                                                                            v
                         parent_wait <--- accounts without customer         gold dims --> fact_daily_pricing --> 5 reports
                                                                                                 |
                                                                                   recon_checks (14) + dashboard
```

## 2. Code tour, file by file

| File | What it does | Why it is built that way |
|---|---|---|
| `databricks.yml` | Bundle settings and two targets: `dev` (real data) and `test` (own catalog `interest_pricing_test`, bucket folder `test/`, 60 s debounce) | Settings (assumed balance, grace days, projection date) are variables, so a rule change is a config change, not a code change. The test target lets us break things safely |
| `resources/pricing.pipeline.yml` | The pipeline: serverless, triggered, passes the settings in | Triggered, not continuous: one file a day |
| `resources/pricing.job.yml` | File-arrival trigger (waits 5 min after the last file, at least 10 min between runs), two tasks, retries on task 1, failure email | Batches a burst of files into one run; alerts and retries were a team decision |
| `01_bronze_files.py` | Reads each file whole (one row per file) with Auto Loader and takes the batch date from the file name. Reads only files directly in the landing folder | Sections are told apart by line order, so the file is read as one piece. The folder filter keeps the test folder out of the real run |
| `01_bronze_files.py` (records) | Splits the text into numbered lines and tags each data line with the section named in the header above it | `DATA` lines carry no entity name |
| `02_bronze_entities.py` | One table per section; picks columns by **header name**, not position; keeps unknown extra columns in `_unmapped_columns`; `bronze_schema_check` lists missing, unexpected or reordered columns | A reordered or added column must not break or silently shift the data |
| `03_bronze_control.py` | Compares each trailer count to the rows actually received | A free control total from the bank |
| `04_silver_customers.py` | Types the columns, validates (impossible dates, bad flags, blank dob), splits good from bad, then applies Auto CDC SCD2 on customers | Validate **before** de-duplicate, so a bad later row cannot beat a good earlier one |
| `05_silver_accounts.py` | Savings, current and loan accounts into one typed table; checks product exists, dates are possible, customer exists; SCD2 | One account table, with an `account_type` column, keeps joins simple |
| `06_silver_rates_and_rules.py` | Interest rates by tariff and product (effective-dated SCD2); products; eligibility rules R01-R04 | Rates change over time and the brief wants history |
| `07_silver_quarantine_and_changes.py` | `quarantine` (every rejected row with its reason) and `change_log` (what each incoming row did: NEW, CHANGED, UNCHANGED, STALE, DUPLICATE, CONFLICT) | Nothing is dropped silently, and every row can be explained |
| `07b_silver_parent_wait.py` | `parent_wait`: accounts whose customer has not arrived; state PENDING, EXPIRED or RESOLVED_LATE_PARENT | The "child before parent" case; the clock counts batch dates, so a replay gives the same answer |
| `08_gold_dimensions.py` | Customer, account and tariff dimensions with surrogate keys, plus the list of pricing dates | Keys use `abs(xxhash64(...))` including version position, and a separate `row_no` for display (team decision) |
| `09_gold_pricing.py` | For each account and date: pick the version that was current, work out age, find matching rules, take the highest priority that has a rate, fall back if not, set status | Pricing depends on time, so it is recomputed from history, not patched |
| `10_gold_reports.py` | The five reports in the brief's columns | See section 5 |
| `11_controls.py` | `recon_daily` and 14 checks: 8 FAIL, 6 WARN | Catches missing rows, overlapping versions, duplicate keys, absent columns |
| `src/sql/alert_parent_wait.sql` | Fails the job if any account has expired, or any account first started waiting in the latest batch | Alert at first detection (early warning) and at expiry ("this is now serious") |
| `src/dashboards/pricing.lvdash.json` | Two pages: Pricing, Data quality | Reads gold only |
| `tests/acceptance_checks.sql` | 22 known-answer checks | Tests the data's planted problems, not just that the code runs |
| `tests/scenarios/make_scenarios.py` | Builds test folders: replay, renamed column, removed column, reorder plus extra column, account before customer (wait, expiry, resolve) | The brief's Day 0/1/2 behaviours cannot all be shown with three files |

## 3. The journey of one row, stage by stage

### 3.1 Customer C00005 (a duplicate with an impossible date)
1. **Bronze.** The Day 0 file has two C00005 lines. Both are kept as received, with file name, batch date and line number.
2. **Silver standardise.** The later line has dob `1980-02-30`, which is not a real date, so it fails the date rule and goes to `quarantine` with the reason.
3. **Silver history.** The valid row (dob 1992-03-03) is the only candidate; Auto CDC opens version 1.
4. **Gold.** `dim_customer` has one current row for C00005, and pricing uses the age worked out from 1992-03-03.
Why: if we had de-duplicated first, we would have kept the later row, which is the bad one.

### 3.2 Customer C00001 (an older row arrives after a newer one)
Day 2 carries a C00001 row stamped 07:00; the version we already hold is stamped 08:01. Auto CDC sequences by `last_updated`, then batch date, then line, so the 07:00 row becomes a closed past version and is never current. `change_log` records it as STALE. Arrival order is never trusted, because all three files landed together.

### 3.3 Account SA999994 (the same account sent twice, different product)
Two lines, same timestamp, products PSA01 and PSA02. The later line wins (PSA02 is current). The earlier one stays as a zero-length version for audit, and `change_log` says CONFLICT. Surrogate keys include the line number, so the two versions cannot collide.

### 3.4 Account SA999991 (customer C88888 does not exist)
It is in the Day 0 file, the baseline, which is complete, so nobody can arrive later to claim it. Rule `unknown_customer_in_baseline` sends it to `quarantine`. It is never priced.

### 3.5 Account SA000013 (three versions)
Product PSA01, then PSA03, then PSA01 again. Three SCD2 versions. The pricing step joins each date to the version valid on that date (`__START_AT <= date < __END_AT`), so a date in the middle uses PSA03.

### 3.6 Tariff 7 (a rate that arrives late)
Rule R03 (age over 60, tariff 7, priority 30) exists from 1 Dec, but tariff 7 has no rate until Day 2 (2.1). On 16 and 17 Dec an R03 account falls back to the next matching rule that has a rate (88 and 82 accounts) and the fallback is recorded. On 18 Dec 81 savings accounts use tariff 7. Rate changes are effective-dated, so no past day is rewritten.

### 3.7 A rate change (tariff 1, 1.0 to 1.1 on 18 Dec)
The interest SCD2 closes the old version on 18 Dec and opens the new one. A Day 1 pricing row shows 1.0; a Day 2 row shows 1.1. Report 5 shows the extra cost with a negative number where the preferential rate is below the standard one.

### 3.8 Customer C00251 (account before customer) - the test scenario
In `s3_wait` the Day 1 file omits C00251 but keeps their accounts CA000171, SA000288, LN000140. These are not in the baseline's orphan rule (this is a later file), so each is kept with the warning `customer_not_received_yet`, priced at the standard rate with status `NO_CUSTOMER_VERSION`, and listed in `parent_wait` as PENDING. The first run that sees them wait fails task 2 and sends an email. If the customer arrives within 3 batch dates, the state becomes RESOLVED_LATE_PARENT and the next run prices them properly. If not, the state becomes EXPIRED, a `parent_missing_expired` row goes to quarantine, status becomes `EXPIRED_NO_PARENT`, and task 2 fails again.

## 4. The pricing step in detail (`09_gold_pricing.py`)
1. Build a list of dates: each batch date, plus any projection date (labelled PROJECTION).
2. For each date, take the customer version and account version valid that day, and only accounts that are open (opened on or before the date, not closed, not past maturity).
3. Work out age as completed years on that date.
4. A customer matches a rule if the rule's condition holds (R01 married Y, R02 married N, R03 age over 60, R04 at least three distinct active products).
5. The highest priority number wins; if its tariff has no rate for that product and date, take the next matching rule; if none, use the product's default rate. The row records which of these happened (`rule_applied`, fallback flag, status).
6. Loans use the product default; deceased customers are priced at default and flagged.
7. Output: one row per account per date; unique on (date, account), which a control checks.

## 5. The five reports
| Report | Grain | Main columns |
|---|---|---|
| `report_daily_savings_pricing` | account, date | applied tariff, rate, standard rate, rule, status |
| `report_daily_loan_interest` | account, date | rate used and `loan_policy` text |
| `report_customer_acquisition` | date | new customers, new savings customers, new multi-product customers, rolling 30 days, customers without accounts |
| `report_tariff_distribution` | date, tariff | distinct customers, accounts, preferential customers |
| `report_preferential_cost` | date, tariff, product | daily cost = balance x rate / (100 x 365) on the assumed balance, extra cost where paid more, saving where paid less, rolling 30-day incremental cost |

## 6. Controls and alerts
- 14 checks in `recon_checks`. FAIL severity (8): bronze equals silver rows, trailers match, required columns present, current versions equal valid keys (customers, accounts), surrogate keys unique, SCD versions do not overlap, one pricing row per date and account. WARN severity (6): no unexpected columns, no equal-priority rules, no expired waits, every priced account has a customer version, no unpriced rows, no conflicting valid rates in a batch.
- Job email on failure (task failure after two retries), and the parent-wait alert (first detection and expiry).
- 22 known-answer acceptance checks pass on the delivered files.

## 7. What was tested and what was not
See the "Test status" section at the end of this page for the current results; items are only marked tested when a run proved them.

## 8. Known limits
- Balances are not in the data; cost uses an assumed balance (setting).
- Gold recomputes from history (fine at 275 accounts; at millions, cluster by date and recompute affected dates).
- Late files restate earlier days; whether that is allowed is panel question Q19.
- Cost per run is not tracked in the pipeline; `system.billing.usage` and the pipeline event log can supply it.
- Dashboard rendering was not seen by me; open it once.

## Test status (2026-12-19, isolated test copy; real data untouched)
| Test | Result |
|---|---|
| Baseline of the 3 real files in the test copy | Passed: same counts as the real pipeline (304 customer versions, 712 account versions, 1636 pricing rows, 10 quarantined, 0 failed checks) |
| Replay: Day 1 re-delivered under a new name | Passed for history and pricing: versions, rows and rate checksum unchanged. Finding: quarantine rose from 10 to 12 (bad rows recorded per delivery) |
| File-arrival trigger | Works: a new file started the job about 2 minutes later. The very first upload after deploy did not start a run within 3.5 minutes |
| Account before customer, waiting state | Passed: 3 accounts PENDING, priced at standard rate as NO_CUSTOMER_VERSION, job's alert task failed on purpose. Email receipt not confirmed |
| Expiry after 3 batch dates, late customer resolve | Not run yet |
| Renamed column, removed column, reordered plus extra column | Not run yet (scenario files ready) |
| Genie space | Not built |
