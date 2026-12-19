# Decisions explained: what the data told us, what we did, and where

Written so any team member can answer "why did you do it that way?" in plain English.
Technical record: `DECISION_LOG.md` (D-numbers). Business rules: `ASSUMPTIONS.md` (A-numbers). Questions for the panel: `PANEL_QUESTIONS.md` (Q-numbers).

## 1. The pipeline in one paragraph
A bank sends one file a day. Each file holds seven sections (customers, three kinds of account, products, interest rates, eligibility rules), and each section ends with a line saying how many rows it should have. A new file landing in the bucket starts a job. The job runs one pipeline. **Bronze** keeps every line exactly as delivered and checks the row counts. **Silver** cleans and checks each row, sets aside the bad ones with a reason, and keeps the full history of customers, accounts and rates. **Gold** works out, for every account on every date, which rule applies and what rate follows, then builds the five reports. **Controls** compare the layers and stop the run if rows have gone missing. A dashboard reads gold.

| Stage | Where in the code | What it does in plain English |
|---|---|---|
| Land | S3 bucket, file-arrival trigger in `resources/pricing.job.yml` | Wakes the job only when a new file arrives |
| Bronze | `01`-`03` in `src/pricing_etl/transformations/` | Keeps each line as sent, splits it into sections by header name, counts rows against the trailers, checks the column names |
| Silver | `04`-`07b` | Types and validates, quarantines bad rows, keeps history (SCD2), logs what each row did, tracks accounts waiting for a customer |
| Gold | `08`-`10` | Dimensions, daily pricing (`fact_daily_pricing`), the five reports |
| Controls | `11_controls.py`, `tests/acceptance_checks.sql` | 14 checks (8 stop the run) and 22 known-answer checks |
| Serve | `src/dashboards/pricing.lvdash.json` | Two-page dashboard: pricing, data quality |

## 2. What the data told us, and what we did about it
| What we saw in the data | What we decided and why | Where it happens | How we know it works |
|---|---|---|---|
| Each file is one text file with seven sections, and data lines do not name their section | Read each file whole and work out the section from the header line above it; pick columns by header name, not position | `01_bronze_files.py`, `02_bronze_entities.py` | Row counts per section equal the profile; all 17 trailers match |
| Each section ends with a trailer giving its row count | Use it as a free control total | `03_bronze_control.py` | 17 of 17 match; a mismatch stops the run |
| Day 0 is a full baseline; Day 1 and 2 are small deltas (119 lines vs 885) | Only new files are read; history changes only when a value really changes | Auto Loader; Auto CDC in `04`-`06` | 17 unchanged Day 2 repeats created no version |
| C00005 appears twice and the later row has the impossible date 1980-02-30 | Validate first, then keep the valid latest row. If we de-duplicated first we would keep the bad row | `04_silver_customers.py` | C00005 current row is the valid one (dob 1992-03-03); the bad row is in quarantine |
| C00998 blank dob; C00999 deceased = UNKNOWN | Reject with the rule name; nothing is dropped silently | `silver.quarantine` | Three customer rows quarantined, each with a reason |
| C00001 on Day 2 is older (07:00) than the row we hold (08:01) | Order by `last_updated`, then file, then line, never by arrival. All three files landed together, so arrival order is meaningless | struct sequence in Auto CDC, `04`-`06` | The old row is kept as a closed past version, never current; logged STALE |
| SA999994 is sent twice with the same timestamp but different products | Later line wins; the loser stays as a zero-length version for audit; logged CONFLICT | Auto CDC sequence, `silver.change_log` | Current product is PSA02 |
| Account SA999991 points at customer C88888, who does not exist (in the baseline file) | The baseline is complete, so nobody can arrive later to claim it: reject at once | `05_silver_accounts.py` | In quarantine, never priced |
| Product PUNKNOWN; account opening after the batch date and closing before it opens | Reject: a product we do not know or dates that cannot be true | `05_silver_accounts.py` | Four account rows quarantined with reasons |
| Interest rows: a negative rate, tariff `BAD`, `not_a_rate`, tariff 7 sent twice | Reject bad rates and tariffs; identical repeats create no version | `06_silver_rates_and_rules.py` | Three rows quarantined; tariff 7 has one version |
| Tariff 1 goes from 1.0 to 1.1 on Day 2; tariff 7 (2.1) first exists on Day 2 | Rates are effective-dated: each rate version holds the dates it applied | `silver.interest_rates_scd2`, `gold.dim_tariff` | Day 1 account shows 1.0, Day 2 shows 1.1 |
| Rule R03 (age over 60, tariff 7) exists from 1 Dec but tariff 7 has no rate until Day 2 | Fall back to the next matching rule that has a rate, and record why | `09_gold_pricing.py` | 88 and 82 accounts fall back on 16 and 17 Dec; 81 use tariff 7 on 18 Dec |
| The data's eligibility table says unmarried gives tariff 1 and has a priority column; the brief says tariff 4 | Trust the data's table (it is what the bank would actually run); ask the panel | `silver.eligibility_rules` | Documented as A01, panel question |
| Rule priority: R03 age 30, R04 three products 25, R01 married 20, R02 unmarried 10 | Higher number wins. If lower won, R03 and R04 could never beat the marital rules, and tariff 7 would never be used | `09_gold_pricing.py` | 28 accounts on 18 Dec match both R03 and R04 and get tariff 7 |
| Nobody turns 61 during 16-18 Dec | Age is worked out from date of birth for every pricing date, so a birthday needs no new data. We show it with a what-if date (2027-03-17), clearly labelled PROJECTION | `as_of_dates` in `08_gold_dimensions.py` | C00196 moves to tariff 7 on the projection date |
| Nine customers are deceased; about eight still hold open accounts | No preferential tariff for them; priced at the standard rate and flagged | `09_gold_pricing.py` | 0 deceased accounts have a winning rule |
| The data has no balances | Cost uses an assumed balance (a setting), says so on the report, and rate differences do not depend on it | `10_gold_reports.py`, `assumed_balance` | Panel question; formula is the brief's |
| Some preferential rates are lower than the standard (unmarried gives tariff 1) | Apply them and report the negative amounts separately; do not hide them. A setting can floor them | `floor_at_standard`, report 5 | `saving_where_paid_less` column |
| Five closed accounts also carry a maturity date | Closure wins; keep and flag | `05_silver_accounts.py` | Five flagged, none rejected |
| Closures and corrected close dates (CA000014, LN000009) | A closure or a correction is a new version of the same account, not a new account | Auto CDC | Two versions each, correction visible |
| Customer C00012 has a blank contact | Not needed for pricing: keep and flag. Contact is personal data, so it stays out of gold | `04_silver_customers.py` | Flagged, kept |

## 3. Trade-offs, as the questions we expect
**Why triggered and not continuous?** One file arrives a day. Continuous would hold compute all day to read one file. The cost is up to about a five-minute delay after the last file; the saving is paying only for the minutes we run. Continuous would only be justified by intraday feeds or a live-quote need, which the brief does not mention.

**Do you batch?** Yes, in two ways. Each run picks up every file not yet read, in one go, and the trigger waits five minutes after the last new file so a burst becomes one run. We do not wait for all three files, because ordering is handled by the data (batch date, `last_updated`, line), not by arrival. Waiting would only delay fresh rates. The gold recompute is the one step that gains from batching.

**What if files arrive out of order?** Customer and account history is ordered by `last_updated`, so a late older file slots into history without overwriting newer data. The pricing tables recompute from history, so earlier dates are restated; whether restating is allowed is a panel question.

**What if an account arrives before its customer?** In the baseline file that is a certain orphan, rejected at once. In a later file the customer may just be late: the account is kept, priced at the standard rate, and listed in `silver.parent_wait`. If the customer arrives it resolves itself. If three batch dates pass (a setting) with no customer, it is marked expired, appears in quarantine, and a job task fails so the failure email goes out. The clock counts batch dates, not wall-clock days, so a replay gives the same answer. Trade-off: for up to three batch dates an account may be priced at the standard rate when it deserved a preferential one; the alternative, holding it unpriced, leaves a gap in interest. This path has no test data in the delivered files; it is tested only by the logic, not by a real late file.

**Why read each file whole and not line by line?** The sections can only be told apart by line order, so a single ordered pass is the simplest correct approach. It is safe at this size (885 lines) and the daily files are small. The risk is a huge baseline file sitting in one task. The scaling path is to split the file into one file per section first, or ask the sender to put the entity name on each line.

**Why is the daily pricing table recomputed and not incremental?** Pricing depends on time as well as data: a birthday or a rate change reprices accounts with no new row. The changed set is therefore customers changed, accounts changed, accounts on changed rates and anyone crossing the age line. That is doable but is a redesign. At 275 accounts it costs seconds. At millions of accounts we would cluster by date and recompute only affected dates.

**Why reject, flag, or fail?** A bad row that cannot be trusted (impossible date, unknown product) is set aside with its reason. A missing optional field (contact) is flagged and kept. A problem that makes the whole run untrustworthy (rows missing between layers, a column removed) stops the run. Dropping silently is never used.

**Why SCD Type 2, and for what?** Customers, accounts and rates change and the questions are historical ("what was the rate on Day 1?"). Products and eligibility arrive once and have no history in the data, so they are current-only. Contact changes do not open a version because contact does not affect pricing.

**Why Auto CDC and not a hand-written MERGE?** It applies changes in sequence order for us and handles out-of-order rows; writing that by hand is where bugs hide. Cost: its start and end columns are structs, so later steps read a field inside them.

**Why are keys `abs(xxhash64(...))` with a separate `row_no`?** A raw hash can be negative, which looks wrong in reports. `row_no` is only for display and changes between refreshes, so nothing joins on it. A check fails the run if a key repeats.

**Why are the rules kept as data?** If the bank adds a rule it is a new row in the eligibility table, not a code change. The condition text is read by a small parser limited to three known fields, never evaluated as code.

**Loans?** The brief leaves it open. Default: loans use the product's own tariff. One setting turns the rules on for loans.

**What does it cost, and how would we reduce it?** The job runs only when files land, on serverless in the cheaper mode. A full update takes about 2m20s, about a minute of which is start-up; a run with no new data skips unchanged tables. Billing data is readable in this workspace, so cost per run can be reported. Next steps in order: make gold incremental, stop recomputing history in the audit tables, split large files.

**What would break first at 100 times the volume?** The whole-file read of the baseline, then the daily pricing table (one row per account per date), then the audit tables that read all history. We know the fixes; we have not built them.

## 4. What we have not tested (say this out loud)
- The file-arrival trigger firing on a new file, and failure email delivery on Free Edition. The alert task's SQL was shown to fail when forced, so the job will fail on a real expired account; the email is the untested part.
- Replaying Day 1 under a new file name; a renamed or removed column.
- A real child-before-parent file (the delivered data has none).
- How gold refreshes when a new file arrives (we only saw a run with no new data).
- The dashboard's appearance (its queries were run, not viewed).
