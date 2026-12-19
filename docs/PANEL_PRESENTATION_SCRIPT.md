# Panel presentation script: three speakers, step by step

Written for: the three team members who will present to the evaluation panel. Each speaker owns one part and must be able to answer "why" for it alone.

**Split:** Speaker 1 = problem and ingest (landing and bronze). Speaker 2 = silver (cleaning, history, waiting accounts, rates and rules). Speaker 3 = gold (pricing, reports), controls, alerts, dashboard, tests, limits and close.
**Time:** about 12 minutes of talking (3 + 4 + 5), then questions. Each speaker should name one data finding and the decision it caused, every time. That pattern, "we saw X, so we did Y, and here is the proof," is what scores on design thinking.

## Opening (Speaker 1, 1 minute)
"A bank wants to give customers a better savings rate based on their whole relationship: age, marital status, and how many products they hold. The bank sends one file a day. Our job is to land it safely, clean it, keep its history, work out each account's rate for every day, and report the cost. I will cover how the data comes in, Speaker 2 covers cleaning and history, and Speaker 3 covers pricing, reports and trust."

Say these three numbers early: **3 files** (Day 0 full baseline, 885 lines; Day 1 and Day 2 small changes, 119 lines each), **7 sections per file**, **274 distinct valid customers and 669 accounts**.

---

## Part 1: Speaker 1 - Ingest (landing and bronze), about 3 minutes

### Step 1.1 What we saw in the file
- One text file per day, pipe-delimited. It holds seven sections: customers, three account types, products, interest rates, eligibility rules. Each section has a `HEADER` line, `DATA` lines and a `TRAILER` line with a row count.
- **Data lines do not name their section.** The only way to know which section a line belongs to is the header above it.
- The file name carries the batch date (`my_bank_16122026121212.csv` is 16 Dec 2026).
- Only Day 0 has products and eligibility rules. Days 1 and 2 hold only changes.

**Decision and why:** read each file as one piece, then work out the section from the header, and pick columns by header name, not position. Reading line by line would lose the section order, and picking by position would silently break if the bank reorders columns.
**Where:** `01_bronze_files.py`, `02_bronze_entities.py`.

### Step 1.2 How a file triggers the pipeline
- The file lands in the S3 bucket; a file-arrival trigger starts the job. It waits 5 minutes after the last file and allows at most one run every 10 minutes.
- **Why triggered, not continuous:** one file arrives a day. Continuous processing would keep compute running all day to read one file. The price is a delay of up to about five minutes; the saving is paying only for run minutes.
- **Why wait five minutes:** if three files land together, one run reads them all instead of three runs.
- **Why not wait for all three files:** ordering is handled by the data (batch date, `last_updated`, line number), so waiting would only delay fresh rates.
- Auto Loader remembers which files it has read, so a re-delivered file is not read twice, and a failed run can be retried without duplicates.

### Step 1.3 Bronze keeps everything as sent
- Every line is kept with its file name, batch date and line number. Nothing is changed or removed. If someone asks "where did this number come from?", we can trace it to a file and line.
- **Trailer check:** each section's trailer count is compared with the rows we received. All 17 trailers match on the delivered files. A mismatch stops the run, because it means rows are missing.
- **Schema check:** a table lists missing, unexpected or reordered columns. Extra columns are kept in `_unmapped_columns`, not lost. A required column going missing is a stop-the-line check.

### Step 1.4 Proof and honest status
- Delivered files: row counts per section equal our profile; 17 of 17 trailers match.
- **Tested:** the isolated test copy of the pipeline gives exactly the same counts as the real one (304 customer versions, 712 account versions, 1636 pricing rows, 10 quarantined).
- **Not yet proven:** whether the file-arrival trigger starts a run by itself on a new upload in the test folder (it did not in the first 3.5 minutes; see the test status page). Say so if asked. Renamed and removed column tests are written but not run.

### Likely questions for Speaker 1
- *What if a file arrives twice?* Auto Loader ignores a file it has read. A copy under a new name is read as new data, but history only changes when a value really changes, so the copy creates no new version (replay test being run).
- *What if files arrive out of order?* Ordering uses `last_updated`, then batch date, then line, never arrival time.
- *What if the bank adds a column?* It goes to `_unmapped_columns` and a warning check; nothing breaks.
- *Why not stream line by line?* Sections can only be told apart by line order, and the files are small. If a very large baseline came, we would split it into one file per section first.

**Handover line:** "Everything is now in bronze, exactly as sent. Speaker 2 will show what we found when we tried to trust that data."

---

## Part 2: Speaker 2 - Silver (clean, keep history, handle what is missing), about 4 minutes

### Step 2.1 Validate first, then pick the latest
- **Finding:** customer C00005 appears twice in Day 0, and the later row has the impossible date 1980-02-30.
- **Decision:** validate every row first, then keep the latest valid row. If we de-duplicated first we would keep the later row, which is the bad one.
- **Result:** the valid row (dob 1992-03-03) is current; the bad one is in quarantine with its reason.

### Step 2.2 Nothing is dropped silently
- **Findings:** C00998 has a blank date of birth; C00999 has deceased = UNKNOWN; account product PUNKNOWN; an account that closes before it opens; interest rows with a negative rate, tariff `BAD`, or `not_a_rate`.
- **Decision:** three outcomes. Reject and explain (cannot be trusted), keep and flag (missing but not needed, like blank contact for C00012), or stop the run (the whole run is not trustworthy). Rejects go to `silver.quarantine` with the rule name.
- **Result:** 10 quarantined rows (3 customers, 3 savings accounts, 1 loan, 3 interest rows), each with a reason.

### Step 2.3 History with SCD Type 2
- **Finding:** customers, accounts and rates change, and the brief asks historical questions ("what was the rate on Day 1?"). Tariff 1 goes from 1.0 to 1.1 on 18 Dec. Account CA000014 closes and LN000009 gets a corrected close date.
- **Decision:** keep each change as a new version with start and end dates (SCD2) for customers, accounts and interest rates. Products and eligibility arrive once, so they are current only. Contact changes do not open a version because contact does not affect pricing.
- **Why Auto CDC and not a hand-written MERGE:** it applies changes in sequence order and copes with out-of-order rows; hand-written merge logic is where bugs hide. Cost: its start and end columns are structs, so later steps read a field inside them.
- **Result:** 304 customer versions for 274 customers; 712 account versions for 669 accounts; SA000013 has three versions (PSA01, PSA03, PSA01).

### Step 2.4 Order by the data, not by arrival
- **Finding:** C00001 on Day 2 is older (07:00) than the row we already hold (08:01). SA999994 is sent twice with the same timestamp but different products.
- **Decision:** order by `last_updated`, then file, then line. The old row becomes a closed past version; for a tie the later line wins and the loser stays as a zero-length version for audit. `change_log` records each as STALE, DUPLICATE, UNCHANGED or CONFLICT.
- **Result:** current product for SA999994 is PSA02; 17 unchanged Day 2 rows created no version.

### Step 2.5 Account before customer
- **Finding:** account SA999991 points at customer C88888, who does not exist, in the Day 0 file.
- **Decision:** Day 0 is the complete baseline, so nobody can arrive later: reject immediately. In a later file the customer may simply be late: keep the account, price it at the standard rate with status `NO_CUSTOMER_VERSION`, and list it in `silver.parent_wait` (PENDING). If the customer arrives it resolves itself. After 3 batch dates with no customer it expires, goes to quarantine, and triggers an alert. An email goes out when an account first starts waiting and again at expiry. The clock counts batch dates, not wall-clock days, so a replay gives the same answer.
- **Trade-off to say out loud:** for up to three batch dates an account may earn the standard rate when it deserved a better one. The alternative, leaving it unpriced, leaves a gap. We chose the visible, self-correcting option.
- **Honest status:** the delivered files have no late-customer case; the wait, expiry and resolve runs on synthetic test files are scheduled but not yet shown to pass.

### Step 2.6 Rates and rules
- **Findings:** tariff 7 (2.1) first appears on Day 2 although rule R03 (age over 60, tariff 7) exists earlier. The data's eligibility table says unmarried gives tariff 1 with a priority, while the brief says tariff 4.
- **Decisions:** rates are effective-dated, so no past day is rewritten. We trust the data's eligibility table (it is what the bank would run) and ask the panel. Higher priority number wins (R03 30, R04 25, R01 20, R02 10): if lower won, tariff 7 could never be used.

### Likely questions for Speaker 2
- *Why quarantine, not delete?* Every rejected row needs an owner who can fix the source; deleting hides the problem.
- *Why SCD2 and not overwrite?* Overwrite loses "what was the rate on Day 1".
- *Why trust the data's priorities over the brief?* It is what the bank's system holds; the choice is one data edit, and we asked the panel (Q22).

**Handover line:** "Silver now gives us trusted history. Speaker 3 turns it into a rate for every account on every day."

---

## Part 3: Speaker 3 - Gold, trust, and close, about 5 minutes

### Step 3.1 Daily pricing
- For each account and each date, use the customer and account version valid that day, compute age in completed years on that date, find every rule the customer matches, take the highest priority that has a rate, and fall back to the next rule or the product default if not.
- **Finding and result:** tariff 7 has no rate on 16 and 17 Dec, so 88 and 82 R03 accounts fall back and are marked; on 18 Dec 81 savings accounts use tariff 7. 28 accounts on 18 Dec match both R03 and R04 and get tariff 7.
- **Why recompute from history, not incrementally:** pricing depends on time (birthdays, rate changes) as well as new rows. At 275 accounts it takes seconds. At millions we would recompute only affected dates.
- **Birthdays:** age is calculated from date of birth for every date, so no new data is needed. We show it with a labelled projection date (2027-03-17), where C00196 moves to tariff 7.

### Step 3.2 Choices the data forced
- **No balances in the data:** cost uses an assumed balance of 100000 (a setting), labelled on the reports; rate differences do not depend on it.
- **Deceased customers (9 savings accounts):** priced at the standard rate and flagged.
- **Loans:** use the product default; rules apply to savings only (setting).
- **Preferential rate below the standard one (unmarried, tariff 1):** applied and reported as `saving_where_paid_less`, not hidden; a setting can floor it.
- **Closed accounts with a maturity date (5):** closure wins; kept and flagged.

### Step 3.3 The five reports
Daily savings pricing and daily loan interest (account level), customer acquisition (with rolling 30 days), tariff distribution (distinct customers, no double counting), and preferential cost (daily cost = balance x rate / (100 x 365), extra cost, saving, rolling 30-day incremental cost). Columns follow the brief. Spot checks: on 18 Dec tariff 7 shows 81 accounts and 71 customers; rolling 30-day acquisition is 121, 130, 139 on 16, 17, 18 Dec.

### Step 3.4 Trust: controls and alerts
- 14 checks: 8 stop the run (rows missing, trailers off, required columns missing, current versions not matching valid keys, surrogate keys duplicated, history versions overlapping, more than one pricing row per date and account), 6 warn (unexpected columns, equal-priority rules, expired waits, unpriced rows, conflicting rates, accounts priced without a customer version).
- 22 known-answer acceptance checks, one per planted data problem; all 22 pass on the delivered data.
- Job: retries on the pipeline task, failure email, waiting-account alert at first detection and at expiry.
- **Say honestly:** the email path is configured but I have not confirmed an email arrived.

### Step 3.5 Dashboard and cost
- Two pages: Pricing and Data quality, reading gold only. Dashboard queries were all tested; the visual rendering has not been seen by us, so open it before the demo.
- Cost: a run takes about 2 minutes 20 seconds and about a minute of that is start-up; views with no new data are skipped. Cost per run is not recorded in the pipeline; billing usage and the pipeline event log can supply it.

### Step 3.6 Limits we state ourselves
Balances are assumed; gold recomputes from history; late files restate earlier days (panel question Q19); the account-before-customer path is tested on synthetic files only; no production target yet.

### Close (Speaker 3, 30 seconds)
"Every step has a reason from the data: validate before de-duplicate because of C00005, order by timestamp because of C00001, effective-dated rates because tariff 7 arrives late, a waiting state because accounts can arrive before customers. Every decision is in the decision log with the proof."

### Likely questions for Speaker 3
- *Why is a negative difference reported?* Hiding it would misstate cost; the brief asks for cost impact.
- *What if the bank changes a rule?* Rules are data: one row change, effective-dated, no code change.
- *How would this scale?* Triggered runs stay cheap; cluster gold by date and recompute only affected dates; split the baseline file per section.
- *What would you do next?* Prove the late-customer path, add a prod target, cost tracking, panel answers.

---

## Delivery notes
- Keep each finding to one sentence: what we saw, what we did, how we know.
- Do not claim anything on the "not yet proven" lists as done. Say "tested on the isolated test copy" or "not yet run".
- Know the other two parts at one-sentence depth, so a question that crosses over can be answered or politely handed over.
- Files to have open: `DECISIONS_EXPLAINED.md` (finding, decision, proof table), `DECISION_LOG.md`, the dashboard, `recon_checks`.
