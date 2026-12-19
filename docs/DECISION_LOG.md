# Decision Log: Interest Rate Pricing

Every technical choice in the build, with the reason and the alternative we rejected. Business-rule decisions (rule priority, loans, deceased customers, rates, dates) are in `ASSUMPTIONS.md` as A01 to A21; this log covers the platform and pipeline choices and points there where they meet.

When an evaluator asks "why did you do that?", answer in this order: *context, what we chose, what we rejected and why, what it costs us.* The final presentation's design-decision slide is built from this log.

**Status values:** Accepted (decided), Built (code written, not yet verified), Verified (run and checked against the data). Entries move forward as the build proceeds. Updated 2026-12-19.

---

## A. Choice and setup

### D01. Problem chosen: Relationship-Based Interest Rate Optimization
- **Context:** Four problems were offered: Car Manufacturing, CSA-Lens, Policy Standardization, Interest Rate.
- **Decision:** Interest Rate.
- **Why:** Same shape as our practice build (Day 0, 1, 2 files, SCD2, replay, point-in-time, reconciliation), the brief asks for documented assumptions, and the replay and as-of proofs make a memorable demo.
- **Rejected:** Car Manufacturing (clearer spec, but the most common pick and less room to stand out), CSA-Lens (needs finance knowledge and PII masking and search that we could not verify on our workspace), Policy Standardization (smallest scope, lowest ceiling).
- **Cost:** More open business rules than Car, handled in `ASSUMPTIONS.md`.
- **Status:** Accepted.

### D02. A new catalog with one schema per layer, separate from the practice build
- **Context:** The practice build used one schema with prefixed table names. You decided to avoid that in the real hackathon.
- **Decision:** Catalog `interest_pricing` with schemas `bronze`, `silver`, `gold`. Nothing in the practice `workspace` catalog is touched.
- **Rejected:** Reusing `workspace.ins_dev` (mixes two projects, layers hidden in table names).
- **Cost:** The catalog and schemas were created once with SQL, because the catalog API call needs an explicit storage location when Default Storage is on. They are not bundle-managed; a bundle cannot adopt existing schemas without an extra bind step.
- **Status:** Verified (catalog and three schemas listed).

### D03. A new S3 bucket and a separate IAM role
- **Context:** The hackathon data should not share storage or permissions with the practice data.
- **Decision:** `s3://hcltech-source` with its own storage credential, IAM role and external location, file events on.
- **Rejected:** Adding the new bucket to the practice role (one role with wide access, harder to explain and to revoke).
- **Cost:** One more role to manage.
- **Status:** Verified (location and credential exist, files listed from Databricks).

### D04. Raw files stay untouched; the batch date comes from the file name
- **Context:** Files `my_bank_DDMMYYYYhhmmss.csv` for 16, 17 and 18 Dec were uploaded together, at the same second.
- **Decision:** Keep the files exactly as received at the bucket root. Read the batch date from the name. Never rely on arrival order.
- **Rejected:** Folder per day (the files are not delivered that way) or renaming files (alters the raw record).
- **Cost:** A malformed file name gives a null batch date, which the control table will show.
- **Status:** Verified (bronze holds batch dates 2026-12-16, 17 and 18 from the three file names).

---

## B. Ingestion (bronze)

### D05. Land each file whole, then split it in a second step
- **Context:** Each file holds seven tables in one pipe-delimited file (`HEADER|entity|columns`, `DATA|...`, `TRAILER|entity|count`). One CSV reader cannot parse it because sections have 2 to 8 columns.
- **Decision:** `bronze_bank_files` stores every file as one row, untouched. `bronze_bank_records` splits it into lines, each with its record type, entity, column names and values.
- **Rejected:**
  - A separate pre-processing script that rewrites the files (an extra moving part outside the pipeline, and the raw data would be altered).
  - Reading as CSV with a fixed schema (fails on the section layout).
- **Cost:** The raw text is stored twice in bronze (whole and split). Small data, so it is fine.
- **Status:** Verified (3 file rows; per-section row counts equal the profile for every day).

### D06. Parse with built-in Spark functions, not a Python UDF
- **Context:** A data line belongs to the last HEADER line above it. That needs context from other lines.
- **Decision:** Find each file's HEADER positions with array functions, then give each line the last header at or above it. No custom Python function.
- **Rejected:** A Python UDF in a shared module (its import path on serverless workers was a risk we could not verify cheaply) and window functions (not allowed on streaming data).
- **Cost:** The expressions are denser than plain Python, so the code is commented step by step.
- **Status:** Verified (the run succeeded on serverless and every DATA line landed under the right section).

### D07. Pick columns by header name, keep unexpected ones
- **Context:** Column order or names may change between days, and we showed schema evolution in the practice build.
- **Decision:** Each entity table finds its columns by name from that record's own header. A missing column becomes NULL. A column we did not expect goes into `_unmapped_columns` instead of being lost.
- **Rejected:** Position-based parsing (a reordered column silently lands in the wrong place).
- **Cost:** Silver must check required columns so a renamed column does not pass as NULL silently.
- **Status:** Verified for the current files (all columns found, no unexpected ones). Reorder, rename and removal cases are not tested yet.

### D08. Bronze keeps every value as STRING
- **Context:** The data has planted bad values (`1980-02-30`, `not_a_rate`, `BAD`).
- **Decision:** No typing or cleaning in bronze. Typing and validation happen in silver.
- **Rejected:** Typed bronze (a bad value would fail or null out at ingestion and could not be quarantined with a reason).
- **Cost:** One more step in silver.
- **Status:** Verified (the invalid values landed unchanged: `1980-02-30`, a blank dob, `UNKNOWN`).

### D09. Trailer control table
- **Context:** Every section ends with a TRAILER giving the row count the sender intended to send.
- **Decision:** `bronze_file_control` compares rows read with rows declared, per file and section, with a warning expectation on mismatch.
- **Rejected:** Ignoring the trailers (we would lose a free control total).
- **Cost:** None. It is the first of the reconciliation checks.
- **Status:** Verified (all 17 file-and-section checks match their trailers).

---

## C. Build and deployment

### D10. Serverless Lakeflow pipeline, deployed with a bundle
- **Context:** Same platform choices as the practice build: serverless only on this workspace, and everything must deploy from code.
- **Decision:** One serverless pipeline resource in `resources/pricing.pipeline.yml`, deployed with `databricks bundle deploy`. Only a `dev` target for now.
- **Rejected:** Creating the pipeline in the UI (not reproducible, nothing to review in Git). A `prod` target now (its catalog does not exist yet; we add it when we deploy there).
- **Cost:** None yet.
- **Status:** Verified (validated, deployed, dry run and a real run all succeeded).

---

## D. Silver, pricing and gold (built and run 2026-12-19)

### D11. Validate in silver, with reasons, and keep rejected rows
- **Context:** 20 planted problems; a silent drop would be an unexplained loss.
- **Decision:** Silver tables carry `dq_failed_rules`, `dq_warnings` and `is_valid`. Invalid rows go to `silver.quarantine` with the rule names and the original record.
- **Rejected:** Dropping bad rows with an expectation (the reason is lost). Failing the pipeline (one bad row would block all data).
- **Cost:** Extra columns and one union table.
- **Status:** Verified (customers 3, savings 3, loans 1, interest 3 quarantined; every reason matches a planted problem).

### D12. Auto CDC SCD Type 2 with a struct sequence
- **Context:** History must be ordered by `last_updated`, then batch, then line, never by arrival (A15).
- **Decision:** `dp.create_auto_cdc_flow` with `sequence_by = struct(ts, batch_date, line_no)` and `track_history_column_list` so contact changes do not open a version.
- **Rejected:** Hand-written MERGE (more code, easy to get out-of-order wrong). Ordering by batch only (the Day 2 C00001 row is older than the one we hold).
- **Cost:** `__START_AT` and `__END_AT` are structs, so gold reads `.ts` or `.batch_date`.
- **Status:** Verified (17 unchanged repeats created no version; stale C00001 sits before the current row; 304 customer versions = 274 first rows + 29 changes + 1 stale).

### D13. Change log classifies every accepted row
- **Decision:** `silver.change_log` labels each valid row NEW, UPDATED, UPDATED_UNTRACKED, UNCHANGED, DUPLICATE, STALE or CONFLICT.
- **Why:** it explains why the history looks the way it does, and the counts match the profile (STALE 1, DUPLICATE 1 customer, UNCHANGED 17, CONFLICT 1).
- **Status:** Verified.

### D14. Rules are data, evaluated by a small parser
- **Decision:** `silver.eligibility_rules` parses the `condition` text into field, operator and value, only for allowed fields (married, age, distinct_active_products). Gold evaluates them generically and picks the highest priority.
- **Rejected:** Hard-coding four `if` statements (a new rule in the table would need a code change). `eval` of free text (unsafe).
- **Status:** Verified (4 rules parsed; priority order R03, R04, R01, R02).

### D15. Fact table is point-in-time and records why
- **Decision:** `gold.fact_daily_pricing` joins the customer, account and rate version in force on each date and stores `pricing_status`, `winning_rule_id`, rules matched and rules skipped for missing rate.
- **Why:** answers "why this rate" for any account. On 16 and 17 Dec, 88 and 82 savings accounts fall back from tariff 7 (no rate yet) to the next rule; on 18 Dec 81 get tariff 7.
- **Status:** Verified (no unpriced rows; the 2027-03-17 projection moves C00196 to tariff 7, 82 accounts).

### D16. Surrogate keys include the sequence position
- **Context:** SA999994 has two versions with the same timestamp, so a key from id plus timestamp collided.
- **Decision:** `abs(xxhash64(id, start ts, batch date, line no))`, plus a separate display `row_no`. A reconciliation check fails the update if any dimension key repeats.
- **Status:** Verified (304 customer rows, 304 distinct keys).

### D17. Reconciliation stops the run on real problems
- **Decision:** `gold.recon_checks` has FAIL checks (`expect_or_fail`): bronze = silver rows, trailers match, required columns present, one current version per valid key, keys unique, one price per account per date. WARN checks cover unexpected columns, unpriced rows, conflicting rates.
- **Status:** Verified (all 11 checks pass on the current data). Failure path not yet exercised.

### D18. Job with file-arrival trigger, retries, timeout and failure email
- **Decision:** `pricing.job.yml`: trigger on the bucket, `performance_target: STANDARD`, 2 retries, 3600 s timeout, `on_failure` email from a variable that is not committed.
- **Status:** Deployed. Trigger firing and email delivery are **untested** on Free Edition.

### D19. Dashboard in the bundle, reading gold only
- **Decision:** `src/dashboards/pricing.lvdash.json` deployed by `resources/pricing.dashboard.yml`. Two pages: pricing (KPIs, standard vs applied rate, tariff mix, why each account got its rate, cost, loans, acquisition) and data quality (checks, row counts, quarantine, change log). Every dataset query was run against the warehouse before deploy.
- **Rejected:** Creating it by hand in the UI (not reproducible). A filter widget (only four dates; charts show them side by side).
- **Cost:** Published with viewer credentials (not embedded), so a viewer needs table access.
- **Status:** Deployed and queries verified. **Visual rendering not yet checked.**

### D20. Acceptance checks as one SQL file
- **Decision:** `tests/acceptance_checks.sql` states 17 known facts about the delivered data (for example "C00005 current row has dob 1992-03-03", "no tariff 7 before 18 Dec"), each with expected and actual.
- **Why:** The reconciliation checks prove nothing was lost; these prove the business answers are right. Both run after every update.
- **Status:** Verified (17 of 17 pass).

## E. Operations, arrival order and cost (2026-12-19, second build pass)

### D21. Triggered pipeline, not continuous
- **Context:** One file a day; the brief asks for daily prices. We had chosen triggered by default; this records the check.
- **Decision:** File-arrival trigger starts a job that runs a triggered (not continuous) serverless pipeline.
- **Rejected:** Continuous (pays for compute all day to read one file). A clock schedule (runs when nothing has arrived).
- **Cost:** Up to the debounce delay after the last file.
- **Revisit if:** files arrive many times a day, or a live-quote need appears.
- **Status:** Deployed; trigger firing untested.

### D22. Batching: one run per burst, no waiting for all files
- **Decision:** The trigger waits 300 s after the last new file and allows at most one run per 600 s. We do not wait for "all three" files.
- **Why:** Ordering comes from batch date, `last_updated` and line, so waiting adds no accuracy and only delays fresh rates. Batching only saves start-up and one gold recompute per extra run.
- **Rejected:** Waiting for a full set (needs a definition of "complete", delays rates, one bad file blocks the rest).
- **Status:** Deployed; Free Edition accepted the settings. Not yet exercised with a burst.

### D23. Account before customer: reject in the baseline, wait in deltas, then expire
- **Context:** A streaming join would reject such an account for good. Day 0 is a full baseline; deltas may be early.
- **Decision:** Baseline: reject at once (nobody can arrive later). Delta: keep, price at the standard rate (`NO_CUSTOMER_VERSION`), list in `silver.parent_wait`. Customer arrives: resolved. After `parent_grace_days` (3 batch dates) with no customer: `EXPIRED`, added to quarantine, and a job task fails so the failure email goes out.
- **Rejected:** Always reject (loses late-parent accounts silently). Hold unpriced (gap in interest). Wall-clock days (replays would differ).
- **Cost:** Up to three batch dates at the standard rate for an account that may deserve a preferential one.
- **Status:** Built, deployed, full refresh of the two accounts silver tables done. The delivered data has no such case, so only the "none waiting" and "baseline orphan rejected" paths are proven. The alert SQL was shown to fail when forced.

### D24. Reports rebuilt to the brief's columns
- **Context:** The first versions were summaries; the brief names exact content.
- **Decision:** Reports 1 and 2 at account level; report 3 daily with rolling 30 days, new savings and new multi-product customers; report 4 with distinct customers and a preferential count using a cube so nothing is double-counted; report 5 per date, tariff and product with the brief's daily cost formula and negative differences shown separately.
- **Status:** Verified by query (for example, the all-tariff row shows 259 distinct customers while the tariff rows sum to more).

### D25. More controls
- **Decision:** Added a check that no two versions of a key overlap in time (FAIL), that no two in-force rules share a priority (WARN), and that no account has expired waiting for a customer (WARN). Acceptance file now has 22 checks.
- **Status:** Verified (14 reconciliation checks pass, 22 of 22 acceptance checks pass).

### D26. Known limits kept as a documented plan, not built
- **Whole-file read:** fine for 885 lines; scaling path is split-per-section or a sender format change (panel question).
- **Incremental gold:** pricing is time-driven (birthdays, rate changes), so the changed set is wider than "new rows". Plan: cluster by date, recompute affected dates.
- **Audit tables:** they read all history; the engine can maintain window functions incrementally, so measure before rewriting.
- **Status:** Documented in `DECISIONS_EXPLAINED.md`.

### D27. Cost tracking from data we can read
- **Decision:** Per-run duration from the pipeline event log and cost from the billing usage table, both readable here. Not yet a saved report.
- **Status:** Access verified; reporting queries to add.

---

## Where the business-rule decisions are
Rule priority, loans, deceased customers, negative rate differences, missing rates, rate effective dates, active-account definition, ordering of changes and the rest are in `ASSUMPTIONS.md` (A01 to A25), each with a reason and a panel question in `PANEL_QUESTIONS.md`.

## Template for new entries
```
### Dnn. <short title>
- Context:
- Decision:
- Rejected:
- Cost:
- Status:
```

### D28. Isolated test target, folder-scoped source path, alert at first detection
- Context: replay, schema and late-customer tests need files the real data does not contain, and must not touch the real catalog or real files.
- Decision: a `test` target with its own catalog (`interest_pricing_test`), its own bucket folder (`test/`) and a 60 s debounce. The bronze reader loads only `my_bank_*.csv` directly in the landing folder, so test files in the sub-folder never reach the real run. The job's second task fails when an account first starts waiting (first detection) and again when it expires.
- Rejected: testing in the real catalog (risks real data); a separate bucket (new credentials and permissions).
- Cost: a second pipeline, job and dashboard to keep in step; a few minutes of compute per test.
- Status: replay test passed (see D29). Late-customer, schema tests still to run.

### D29. Replay test result (2026-12-19, test target)
- Test: baseline of the 3 real files, then Day 1 copied under a new name (`my_bank_17122026121213.csv`).
- Result: the file-arrival trigger started an update about 2 minutes after the upload (the first upload after deploy did not start one within 3.5 minutes: it was taken as part of the trigger's starting state). Customer, account and rate versions unchanged (304, 712, 10); pricing rows unchanged (1636) with the same rate checksum; 0 failed checks.
- Finding: quarantine rose from 10 to 12, because the two bad rows in Day 1 were recorded again for the second delivery. Reading: quarantine records each delivery of a bad row; history is unaffected. Not yet changed; panel question if a re-delivery should add quarantine rows.

### D30. Account-before-customer test, first-detection alert (2026-12-19, test target)
- Test: Day 0 plus a Day 1 file without customer C00251 (their three accounts kept), test pipeline fully refreshed first.
- Result: all three accounts are PENDING in `silver.parent_wait`; the savings and loan accounts are priced at the standard rate with status `NO_CUSTOMER_VERSION`; 0 stop-the-run checks fail; the warning check `every_priced_account_has_a_customer_version` fires as designed. The file arrival started the job by itself: the pipeline task succeeded and `alert_parent_wait` failed on purpose ("NEW WAITING ACCOUNT: 3 account(s)..."), which is what sends the failure email.
- Not confirmed: that the email reached an inbox. Expiry and resolve runs not run yet.

### D50. Test-target operations queries
- **Context:** Per-run duration and pipeline compute usage were identified as useful operational metrics in D27, but the queries were not yet saved.
- **Decision:** Add a test-target query file using the Lakeflow pipeline event log for update status and duration, and `system.billing.usage` joined to `system.billing.list_prices` for DBUs and estimated public list-price cost.
- **Rejected:** Treating DBUs or list-price estimates as the final billed amount; the query labels its cost as an estimate.
- **Cost:** The file needs the test pipeline ID and billing rows can arrive with delay.
- **Status:** Query saved in `tests/run_stats_and_cost.sql`; not run because the project test workspace login has not completed.
