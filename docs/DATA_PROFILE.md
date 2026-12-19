# Data profile: my_bank files (Day 0, Day 1, Day 2)

Profiled on 2026-12-19 from `ps_data_hackathon/`. Counts come from a script run over the three files, not from the brief. "Rough" marks numbers that depend on a simplified latest-state calculation.

## 1. What arrived

| File | Batch date | Lines | Sections |
|---|---|---|---|
| `my_bank_16122026121212.csv` | 2026-12-16 (Day 0, full baseline) | 886 | customers, current_accounts, savings_accounts, loan_accounts, products, interest, eligibility |
| `my_bank_17122026121212.csv` | 2026-12-17 (Day 1, deltas) | 119 | customers, current_accounts, savings_accounts, loan_accounts, interest |
| `my_bank_18122026121212.csv` | 2026-12-18 (Day 2, deltas) | 119 | customers, current_accounts, savings_accounts, loan_accounts, interest |

The brief document in `ps_data_hackathon/` is identical to the one in `ps_hackathon/`.

### The format is not a plain CSV
Each file holds several tables in one pipe-delimited file:

```
HEADER|customers|cust_id|cust_nm|dob|...      <- section name + column names
DATA|C00001|Vikram Sinha|1952-08-07|...        <- one row, belongs to the HEADER above it
TRAILER|customers|253                           <- expected row count for that section
HEADER|current_accounts|cust_id|acc_id|...
...
```

- The first field of every line is the record type: `HEADER`, `DATA` or `TRAILER`.
- A `DATA` row belongs to the nearest `HEADER` above it. Sections have different column counts (2 to 8), so one CSV reader cannot parse the file.
- The batch date is in the file name: `my_bank_DDMMYYYYhhmmss`.
- Every `TRAILER` count matches the real number of `DATA` rows in all three files. The trailers are free control totals for reconciliation.
- Reference tables (`products`, `eligibility`) appear only on Day 0. Day 1 and Day 2 carry no deltas for them.

## 2. Row counts

| Section | Day 0 | Day 1 | Day 2 |
|---|---|---|---|
| customers | 253 | 44 | 44 |
| current_accounts | 170 | 18 | 18 |
| savings_accounts | 290 | 25 | 23 |
| loan_accounts | 139 | 18 | 19 |
| products | 10 | - | - |
| interest | 6 | 4 | 5 |
| eligibility | 4 | - | - |

276 distinct customer ids across the three days.

## 3. Reference data (given in the files, not in the brief)

**Eligibility rules (Day 0).** All effective from 2026-12-01, no end date.

| Rule | Condition | Tariff | Priority |
|---|---|---|---|
| R01 | married = Y | 6 | 20 |
| R02 | married = N | 1 | 10 |
| R03 | age > 60 | 7 | 30 |
| R04 | distinct_active_products >= 3 | 6 | 25 |

Differences from the brief's rule table: R02 gives tariff 1 (brief: 4); R04 gives tariff 6 (brief: 1, 2 or 3 by holding type); there is no joint-account-holder rule. **The data is more specific than the brief, so we follow the data and say so.** The priority direction (higher number wins) is not stated and is an assumption.

**Products.** 10 products: 2 current (tariff 4, 5), 4 savings (tariff 1, 2, 3, 1), 4 loans (tariff 4, 5, 4, 5).

**Interest rates.**
- Day 0: tariff 1 to 6 = 1.0, 1.1, 1.2, 0.5, 0.6, 2.0 (matches the brief).
- Day 1: tariff 2 = 1.15, tariff 3 = 1.25, tariff 2 = -0.5, tariff `BAD` = 1.7.
- Day 2: tariff 1 = 1.1, tariff 6 = 2.0, tariff 7 = 2.1 (twice), tariff 8 = `not_a_rate`.
- No effective-date column. Assumption: a rate is effective from its batch date.

## 4. Planted data problems and proposed treatment

| # | Where | What | Proposed treatment |
|---|---|---|---|
| 1 | Day 0 customers | C00005 appears twice with different people. The later row (09:00) has dob `1980-02-30`, an impossible date. | Validate before deduplicating, otherwise "latest wins" keeps the invalid row. Quarantine the invalid row, keep the valid one. |
| 2 | Day 0 customers | C00998 has a blank dob | Quarantine with reason |
| 3 | Day 0 customers | C00999 has contact `123` and deceased = `UNKNOWN` | Quarantine with reason |
| 4 | Day 1 customers | C00009 is an exact duplicate row | Deduplicate deterministically, count it as DUPLICATE |
| 5 | Day 2 customers | C00001 row has last_updated 2026-12-16 07:00, older than the 08:01 version already held. It is a different person ("Late Arrival", dob 1970-01-01, married Y) than the real C00001 (Vikram Sinha). | Order by last_updated, not arrival. Do not overwrite newer data. Log it. Arrival order would replace the real customer's details. |
| 6 | Day 2 customers | C00012 has a blank contact | Keep, flag as incomplete (not a mandatory field) |
| 7 | Day 2 customers | 17 rows are unchanged repeats of existing customers | No new SCD version. Count as UNCHANGED. |
| 8 | Day 0 savings | One account's customer C88888 does not exist | Quarantine as orphan, never drop silently |
| 9 | Day 0 savings | SA999992 has product `PUNKNOWN`, not in products | Quarantine |
| 10 | Day 0 savings | SA999993 opens 2026-12-20 (after the batch) and closes 2026-12-10 (before it opens) | Quarantine |
| 11 | Day 1 savings | SA999994 appears twice in the file | Deduplicate |
| 12 | Day 2 loans | LN999999 opens 2026-12-19 (after the batch) and closes 2026-12-18 | Quarantine |
| 13 | Day 0 and Day 2 savings | 5 closed accounts (e.g. SA000030, SA000014) also have a maturity date | Keep, closure wins, flag as info |
| 14 | Day 1 and Day 2 accounts | Closures of earlier accounts (6 per account type per day) | Close the SCD2 version. Do not insert a new account. |
| 15 | Day 1 and Day 2 accounts | Close dates of already-closed accounts change (CA000014 12-16 to 12-18, LN000009 12-14 to 12-17, LN000015 12-14 to 12-18) | Treat as a correction, record it in the change log |
| 16 | Day 2 savings | Product changes on existing accounts (e.g. SA000013 PSA03 to PSA01) | New SCD2 version for the account |
| 17 | Day 1 interest | Tariff 2 appears twice (1.15 and -0.5); tariff `BAD` | Reject the negative rate and the invalid tariff. Keep 1.15. |
| 18 | Day 2 interest | Tariff 7 twice (identical); tariff 8 with `not_a_rate`; tariff 6 = 2.0 unchanged | Deduplicate; quarantine tariff 8; the unchanged tariff 6 creates no new rate version |
| 19 | Tariff 7 | First has a rate on Day 2, but rule R03 is effective from 2026-12-01 | Day 0 and Day 1 need the missing-rate fallback |
| 20 | Deceased customers | 9 customers are deceased in the latest state, and about 8 of them still hold open accounts (rough) | Open decision: no preferential tariff, keep history, flag |

## 5. Facts worth knowing

- **Age.** 81 of 274 customers with a valid dob are over 60, so tariff 7 affects about a third of customers once it has a rate.
- **Age boundary.** No customer turns 61 between 16 and 18 Dec. One does on 2027-03-16 (C00196, dob 1966-03-16). To show the boundary we run with an `as_of_date` on or after that date. The tariff changes with no source change.
- **Product counts.** About 92 customers hold 3 or more distinct active products (rough), so R04 matters. No customer holds more than 2 distinct savings products.
- **No joint accounts.** Every `acc_id` appears for one customer only, so the brief's joint-holder rule cannot be applied from this data.
- **No balances.** The cost KPI needs a stated assumption or a supplementary balance file.
- **No onboarding date.** Use the earliest account `open_date` per customer as a stated proxy.
- **Personal data.** Names and phone numbers are present. Keep contact out of gold tables and dashboards.

## 6. Decisions the data forces (record in the assumptions register)

1. Higher priority number wins, so R03 beats R04, R01, R02. Rejected rules are logged.
2. R02 gives unmarried customers tariff 1 (1.0%), which can be lower than a product's default tariff (for example Premium Savings has tariff 3 at 1.2%). Report these as negative differences rather than hiding them.
3. A rate is effective from its batch date because the file has no effective-date column.
4. Order changes by `last_updated`, then batch date. This differs from the practice build, which ordered by batch only.
5. Validate first, then deduplicate.
6. Loans: product default tariff, no preferential rate (to confirm).
7. Deceased customers: no preferential tariff, history kept.
8. Cost KPI: assumed balance, clearly labelled, until a balance file is provided.
