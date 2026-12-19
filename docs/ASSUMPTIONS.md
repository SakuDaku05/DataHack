# Assumptions and priorities register

Every entry says what we decided, why, what we rejected, and how to change it. Entries marked **Ask** are also in `PANEL_QUESTIONS.md`. Evidence comes from the three data files (`DATA_PROFILE.md`) and the brief. Dated 2026-12-19, before any build.

---

## 1. Eligibility rule priority (the main one)

The eligibility table in the data gives each rule a priority number:

| Rule | Condition | Tariff | Rate | Priority |
|---|---|---|---|---|
| R03 | age > 60 | 7 | 2.1% (from Day 2) | 30 |
| R04 | distinct_active_products >= 3 | 6 | 2.0% | 25 |
| R01 | married = Y | 6 | 2.0% | 20 |
| R02 | married = N | 1 | 1.0% | 10 |

### A01. The higher priority number wins
**Decision:** when a customer matches several rules, the rule with the highest priority number is applied.

**Why**
1. **Otherwise two rules could never win.** Every valid customer is married = Y or N, so R01 or R02 always matches. If the lowest number won, R02 (10) and R01 (20) would beat R04 (25) and R03 (30) for everyone. R03 and R04 would be dead rules.
2. **Tariff 7 would be pointless.** Tariff 7 exists only for R03. The brief introduces it on Day 2 at 2.1%. That only makes sense if R03 can win.
3. **It matches the rates.** Ordered by priority, the winning tariffs have descending rates: 7 (2.1) >= 6 (2.0) = 6 (2.0) >= 1 (1.0). "Highest priority wins" and "best rate wins" give the same answer in every case, so the choice is consistent on both readings.
4. **It reads like a business policy.** Seniors first, then customers with a broad relationship (3 or more products), then married customers, then everyone else gets the base rate.

**Rejected:** lowest number wins (the convention in some rule engines), because of points 1 and 2.

**Result table (what a living customer gets, before the fallback in A05)**

| Customer | Winning rule | Tariff |
|---|---|---|
| Over 60 | R03 | 7 |
| 60 or under, 3+ distinct active products | R04 | 6 |
| 60 or under, fewer than 3 products, married | R01 | 6 |
| 60 or under, fewer than 3 products, unmarried | R02 | 1 |

R01 and R04 give the same tariff, so their relative order does not change any result. R04 changes the outcome only for unmarried customers with 3 or more products.

**Consequence worth stating:** every living customer matches R01 or R02, so "no preferential rule applies" never happens for them. The product default tariff is then used only for loans (A06), deceased customers (A07), the missing-rate fallback (A05) and as the standard baseline in the cost KPI (A09).

**Change it:** edit the priority column in the eligibility config table. No code change. **Ask** (Q1).

### A02. Ties
If two matching rules ever share a priority, the lowest rule_id wins and the tie is logged. No ties exist in the data. We define it so the result is deterministic.

### A03. The data's rules are authoritative over the brief
The brief says unmarried gives tariff 4 and holdings give tariffs 1, 2 or 3. The data file says R02 gives tariff 1 and R04 gives tariff 6.
**Why:** the file is the actual input the business sends, has priorities and effective dates, and is more specific. We note the difference openly. **Ask** (Q2).

### A04. Resolve per customer, price per account
One tariff is resolved per customer, because the conditions are customer attributes (marital status, age) or customer-level holdings. It is applied to each of that customer's savings accounts. Current accounts are not priced (the five reports cover savings and loans); they count only toward product holdings.

### A05. Missing rate for the winning tariff
**Decision:** walk down the customer's matching rules in priority order and use the first whose tariff has a valid rate on that date. If none, use the product default tariff. If that rate is missing too, quarantine the pricing row with a reason. Log which rule was skipped and why.

**Why:** tariff 7 has no rate on Day 0 and Day 1, yet 81 of 274 customers are over 60. They are genuinely eligible, so dropping them straight to a low default would understate what the bank intends. Falling to the next matching rule keeps the intent and stays traceable. On Day 2 the same customers move to tariff 7 and history shows it.

**Rejected:** quarantine all 81 (hides a third of customers from the report); default tariff directly (ignores a valid lower-priority rule). **Ask** (Q3).

### A06. Loans use the product default tariff
**Why:** the rule tariffs (6 = 2.0%, 7 = 2.1%) are deposit-style preferential rates. Applying them to a loan would raise a borrower's interest several times over (loan products sit at 0.5% to 0.6%), which is the opposite of preferential. The cost KPI is defined for savings only. The brief asks us to document the loan policy; this is it.
**Change it:** one config switch `rules_apply_to_loans`. **Ask** (Q4).

### A07. Deceased customers
**Decision:** no preferential tariff. Their accounts are priced at the product default and flagged `is_deceased`. History is kept. About 8 deceased customers still hold open accounts (rough count).
**Why:** relationship benefits based on age and marital status should not extend to a customer who has died, but the bank still owes interest on the accounts, so they must not vanish from the report. **Ask** (Q7).

### A08. Negative differences are applied and reported
**Decision:** we apply the rule result as the business defined it, even when it is below the product default, and report those cases (for example an unmarried customer on Premium Savings gets 1.0% against a 1.2% default). The cost KPI shows negative values separately instead of netting them silently. A config switch `floor_at_standard` can floor the rate at the standard.
**Why:** the brief says to "agree treatment of negative differences", so it expects them. Silently overriding the business's rules would be a decision we should not make alone, and hiding them would mislead the report. **Ask** (Q5).

### A09. Cost KPI without balances
**Decision:** report incremental cost per unit of balance (rate difference / 100 / 365), plus an illustrative absolute cost using a clearly labelled assumed balance parameter (default 100,000 per savings account). If a balance file is supplied, it replaces the parameter.
**Why:** balances are absent. Inventing numbers silently would mislead; a labelled parameter is honest and replaceable. "Standard" cost uses the product default tariff rate on that date. **Ask** (Q6).

---

## 2. Rates

### A10. Rate effective date is the batch date
The interest rows have no date. A rate takes effect on its file's batch date; the previous version ends the day before. Day 0 rates start 2026-12-16.
**Why:** the batch date is the only reliable date in the data, and it gives exactly the history the brief wants: tariff 1 was 1.0% and became 1.1% from 2026-12-18. **Ask** (Q8).

### A11. Invalid and duplicate rates
- Non-numeric rate (`not_a_rate`), negative rate (`-0.5`) or invalid tariff (`BAD`): quarantine with a reason, keep the previous rate.
- Identical duplicate rows in a batch (tariff 7 twice on Day 2): collapse to one.
- A rate equal to the current one (tariff 6 = 2.0 on Day 2): no new version.
- Two different valid rates for one tariff in one batch (not in the data): quarantine both and keep the previous rate.
**Why:** never let a bad value change a price, never lose the record, and never create a false version.

---

## 3. Customers, accounts and dates

### A12. Active account on a date D
Active when `open_date <= D` and (`close_date` is empty or `close_date > D`) and (`maturity_date` is empty or `maturity_date > D`).
**Why:** a closure recorded in the Day 1 file with close date 2026-12-17 must disappear from the report as of 2026-12-17. A matured savings account no longer earns the preferential rate.

### A13. Product count
Distinct `prod_id` across a customer's active current, savings and loan accounts on that date. The rule's own wording (`distinct_active_products`) settles this.

### A14. Age
Completed years on the as-of date, computed from dob every run. A customer turning 61 flips to tariff 7 with no source change. No customer turns 61 during 16 to 18 Dec; C00196 does on 2027-03-16, so we show it by running with a later `as_of_date`.

### A15. Order of changes
Apply changes by `last_updated`, then batch date, then line order in the file. Never by arrival order.
**Verified behaviour:** the out-of-order C00001 row (07:00) is kept as an earlier, already-closed version (07:00 to 08:01). It never overwrites the current row and is never in force on a pricing date; it is logged as STALE in `silver.change_log`.
**Why:** all three files arrived together, and Day 2 contains an older C00001 row (07:00) than the version already held (08:01). Arrival order would overwrite newer data. The practice build ordered by batch only; this data needs more.

### A16. Validate first, then deduplicate
**Why:** C00005 appears twice; the later row has the impossible date `1980-02-30`. Deduplicating first would keep the invalid row. We quarantine invalid rows, then keep the valid latest row per key.

### A17. What counts as mandatory
Hard (quarantine): `cust_id`, valid `dob`, `married` Y or N, `deceased` Y or N, valid account ids, existing customer and product, date logic (open not after the batch date, close not before open), valid tariff and positive numeric rate.
Soft (keep and flag): contact format or blank, profession.

### A18. History tracking
SCD Type 2 for customers (name, dob, deceased, married, profession), accounts (product, open, close, maturity) and interest rates. Contact is not tracked as history, since it does not drive pricing and is personal data; it stays out of gold. Only real changes create versions (17 repeated rows on Day 2 create none). To be confirmed in the build how Auto CDC treats the excluded column.

### A19. Rule effective dates
Evaluate rules where `effective_from <= D` and (`effective_to` is empty or `effective_to > D`). All four start 2026-12-01.

### A20. Acquisition date
The files have no onboarding date. A customer's onboarding date is their earliest account `open_date`. Customers with no accounts are reported as a separate count and excluded from acquisition. **Ask** (Q9).

### A22. Same key, same timestamp, different content
SA999994 appears twice on Day 1 with the same `last_updated` but a different product (PSA01 on line 91, PSA02 on line 92). The later line wins and the row is logged as CONFLICT. The losing version is kept as a zero-length history row for audit (it starts and ends at the same instant, so it is never in force).
**Why:** the data gives no better tie-break, and the file order is the only deterministic one. **Ask** the panel if the source has a rule (add to Q11).

### A23. Account before its customer
Baseline file: reject at once. Later files: keep, price at the standard rate, track in `silver.parent_wait`, expire after 3 batch dates (setting `parent_grace_days`) and alert.
**Why:** a baseline is a full snapshot, so a missing customer there can never be matched; in a delta the customer may only be late. Counting in batch dates keeps replays identical. **Ask** (Q18).

### A24. Which file is the baseline
The earliest file delivered is the baseline (the brief: "Day 0: full baseline"). **Why:** the pipeline needs to know without a hard-coded date. If a later file ever came out of order before Day 0, this rule would need revisiting.

### A25. Report definitions
Onboarding date = earliest open date of the customer's accounts. "New savings customer" = onboarded that day with a savings account opened that day. "New multi-product customer" = onboarded that day with two or more distinct products opened that day. Cost is per day with the brief's formula at an assumed balance; negative differences are reported separately. Report 4 counts each level separately so customers are never double-counted. **Why:** the brief names the outputs but not these definitions. **Ask** (Q9, Q6).

### A21. Joint accounts
The brief mentions joint holders, but every `acc_id` belongs to one customer and the data's rules have no such rule. Not implemented; we say so.

---

## 4. Build priority order

| Priority | Item | Why this order |
|---|---|---|
| **P0, must work** | Bronze parser for the multi-section files, with trailer check | Nothing else runs without it |
| | Silver validation, deduplication, quarantine, SCD2 | The brief makes SCD2 mandatory |
| | Eligibility resolution and daily pricing | The core business answer |
| | The five required reports | Explicit deliverable |
| | Replay test and point-in-time lookup | The brief's two named proofs |
| | This register and the decision log | Evaluators ask why |
| **P1, should have** | Failure alerts, retries, timeout | Agreed for the real hackathon |
| | Unit tests for the parser and rule resolver | Code quality criterion |
| | Dashboard, branch and pull request per member | Serving layer, individual ownership |
| **P2, if time** | Genie space, lineage view, column mask on contact, GitHub Actions | Nice for AI fluency and polish |
