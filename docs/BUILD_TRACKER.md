# Build tracker (live)

One place that always shows where the build stands. **Rule: every time something is built, verified, decided or changed, this file is updated in the same step**, and the matching decision goes into `DECISION_LOG.md`. Last updated: 2026-12-19 (silver, pricing, gold, controls and job built; end-to-end run verified).

Legend: `[x]` done and verified, `[~]` built but not yet verified, `[ ]` not started, `[!]` blocked or waiting.

## Owner and decision links
Decisions: `DECISION_LOG.md` (D-numbers, technical) and `ASSUMPTIONS.md` (A-numbers, business rules). Questions for the panel: `PANEL_QUESTIONS.md` (Q-numbers).

## 0. Setup
- [x] Problem chosen (D01)
- [x] Fresh catalog `interest_pricing` with bronze, silver, gold schemas (D02)
- [x] New bucket `hcltech-source` connected, file events on (D03)
- [x] Data profiled, 20 planted problems catalogued (`DATA_PROFILE.md`)
- [x] Assumptions register with reasons (A01 to A21)
- [x] Panel questions with defaults (Q1 to Q16)
- [x] Three data files uploaded to S3 (D04)
- [ ] Panel questions sent, answers recorded `[!]` waiting on you
- [ ] New GitHub repo created, members added `[!]` needs repo URL
- [ ] Branch per member agreed

## 1. Bronze (D05 to D09)
- [x] Bundle validated (`validate --strict`)
- [x] Bundle deployed to dev
- [x] Dry run completed
- [x] Real run completed on all three files (update 11c06c)
- [x] `bronze_bank_files`: 3 rows, one per file, batch dates 16, 17, 18 Dec
- [x] `bronze_bank_records`: split lines with record type, entity, header, fields
- [x] Seven entity tables, row counts equal the profile for every day
- [x] `bronze_file_control`: all 17 file-and-section checks match the trailers
- [x] No width mismatches and no unexpected columns in the current data
- [ ] Test column reorder, rename and removal against the parser (D07 untested cases)

## 2. Silver (D11 to D13)
- [x] Typed and validated entities with quarantine and reasons (A16, A17): 10 rows quarantined, all explained
- [x] Validate first, then deduplicate (A16): C00005 invalid later row quarantined, earlier row current
- [x] Order changes by last_updated, then batch, then line (A15): stale C00001 kept as past version
- [x] SCD2: customers, accounts, interest rates (A18): 304 / 712 / 10 versions
- [x] Rate versions: bad rates quarantined, duplicate tariff 7 collapsed, tariff 1 1.0 to 1.1 on 18 Dec
- [x] Same-timestamp conflict SA999994: later line wins, logged CONFLICT (A22)
- [x] Required-columns check (`bronze_schema_check`, FAIL check in recon). Failure path not yet exercised.

## 3. Eligibility and pricing (D14, D15)
- [x] Rules parsed from the eligibility table (A01 to A03)
- [x] One tariff per customer per date, winning rule logged (A04)
- [x] Missing-rate fallback chain (A05): 88 and 82 fallbacks on 16 and 17 Dec
- [x] Loans and deceased handling (A06, A07): loans default, 9 deceased savings accounts at default
- [x] Daily savings and loan pricing facts for every batch date and one projection date (A12 to A14, A19)

## 4. Gold and reports (D16)
- [x] Dimensions: customer, account, product, tariff, date (keys unique)
- [x] Report 1: daily savings pricing at account level (D24)
- [x] Report 2: daily loan interest at account level with loan policy (D24)
- [x] Report 3: daily new customers, rolling 30 days, new savings, new multi-product, customers without accounts (D24)
- [x] Report 4: distinct customers and accounts by tariff and product, preferential count, no double counting (D24)
- [x] Report 5: per date, tariff, product: standard, preferential, incremental daily cost, rolling 30 days (D24)

## 5. Proofs and controls
- [~] Point-in-time lookup after Day 2: works from `fact_daily_pricing`; saved demo query still to write
- [x] Age-61 demo with a later as-of date (A14): 2027-03-17 projection moves C00196 to tariff 7 (82 accounts)
- [x] Reconciliation: 14 checks, 8 stop the update (D17, D25)
- [x] SCD overlap check, equal-priority check (D25)
- [x] Accounts before customer: wait, expire, alert (D23). Real late-file test still open
- [x] Acceptance SQL checks: 22 of 22 pass (D20, D25)
- [ ] Replay test: Day 1 delivered twice under a new name `[!]` needs your OK to add a file to the bucket
- [ ] Schema-change tests: renamed, removed, reordered column (required-columns check exists, failure path unexercised)

## 6. Operations and delivery
- [~] Job with file-arrival trigger and 5-minute debounce (deployed unpaused, firing not tested; D21, D22)
- [~] Failure email, retries and timeout (configured, email delivery not tested)
- [~] Dashboard deployed (D19), queries verified, rendering not checked by eye
- [ ] Genie space (if time)
- [x] README and run instructions
- [x] Architecture diagram refreshed to match what was built
- [ ] Presentation built from the decision log
- [ ] Commits per member on their own branches, pull requests merged to main

## Change history
| Date | Change |
|---|---|
| 2026-12-19 | Tracker created. Setup, profiling, assumptions, panel questions done. Bronze code written, validated, deployed, dry run completed. |
| 2026-12-19 | Bronze real run completed and verified: row counts equal the profile for all three days, all 17 trailer checks match, planted rows landed intact. Silver is next. |
| 2026-12-19 | Silver, pricing, gold, five reports, controls and job built. Full run completed; 11 recon checks pass; planted cases verified (D11 to D18). Dashboard, tests, README, architecture refresh next. |
| 2026-12-19 | Dashboard (2 pages), acceptance checks (17/17), README and architecture refresh done (D19, D20). Open: replay test, schema-change tests, trigger and email tests, Genie space, GitHub. |
| 2026-12-19 | Audit against the brief: all five reports exist but none match the required columns yet; marked partial. Also open: overlap check for SCD intervals, ambiguous-priority check, point-in-time demo query, runbook. |
- [ ] Run-stats and cost queries saved (D27)
- [x] `DECISIONS_EXPLAINED.md`: data to decision to pipeline part, trade-off questions
| 2026-12-19 | Second build pass: five reports rebuilt to the brief; parent-missing handling, alert task, debounce, overlap and tie checks; accounts silver tables refreshed. All 14 checks and 22 acceptance checks pass. `DECISIONS_EXPLAINED.md` added. Open: replay and schema tests, trigger and email tests, cost queries, GitHub. |
| 2026-12-19 | Test target built and deployed. Replay test passed (versions, pricing rows and checksum unchanged; trigger fired about 2 min after upload; quarantine +2 on re-delivery, noted). PDFs written: `PIPELINE_WALKTHROUGH.pdf`, `PANEL_PRESENTATION_SCRIPT.pdf`, plus `DEMO_SCRIPT.md`. Open: schema-change runs, expiry and resolve runs, email receipt, Genie, GitHub. |
| 2026-12-19 | Speaker 3: added test-target run-duration and billing-usage SQL; updated the job-task and FAIL-check wording. Project test workspace access is still pending, so the queries, Genie answers, and inbox receipt are not yet verified (D50). |
