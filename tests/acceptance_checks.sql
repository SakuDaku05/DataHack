-- Acceptance checks: known facts about the three delivered files (see docs/DATA_PROFILE.md).
-- Each row is one check. Run after a pipeline update; every row must show passed = true.
-- Run:  databricks experimental aitools tools query --warehouse <id> "$(cat tests/acceptance_checks.sql)"
WITH checks AS (
  SELECT 'bronze: 3 files, batch dates 16-18 Dec' AS check_name, 3 AS expected,
         (SELECT count(*) FROM interest_pricing.bronze.bronze_bank_files) AS actual
  UNION ALL SELECT 'bronze: all 17 trailer checks match', 17,
         (SELECT count(*) FROM interest_pricing.bronze.bronze_file_control WHERE rows_match)
  UNION ALL SELECT 'silver: 274 distinct valid customers, 1 current version each', 274,
         (SELECT count(*) FROM interest_pricing.silver.customers_scd2 WHERE __END_AT IS NULL)
  UNION ALL SELECT 'silver: C00005 current row is the valid one (dob 1992-03-03), invalid 1980-02-30 row quarantined', 1,
         (SELECT count(*) FROM interest_pricing.silver.customers_scd2 c
           WHERE c.cust_id = 'C00005' AND c.__END_AT IS NULL AND c.dob = DATE'1992-03-03')
         + (SELECT count(*) FROM interest_pricing.silver.quarantine WHERE business_key = 'C00005') - 1
  UNION ALL SELECT 'silver: stale C00001 row is not the current version', 0,
         (SELECT count(*) FROM interest_pricing.silver.customers_scd2
           WHERE cust_id = 'C00001' AND __END_AT IS NULL AND dob = DATE'1970-01-01')
  UNION ALL SELECT 'silver: 17 unchanged Day 2 repeats and 1 stale are classified, none create a version', 18,
         (SELECT count(*) FROM interest_pricing.silver.change_log
           WHERE entity = 'customers' AND change_type IN ('UNCHANGED', 'STALE'))
  UNION ALL SELECT 'silver: SA999994 current product is PSA02 (later line wins)', 1,
         (SELECT count(*) FROM interest_pricing.silver.accounts_scd2
           WHERE acc_id = 'SA999994' AND __END_AT IS NULL AND prod_id = 'PSA02')
  UNION ALL SELECT 'silver: orphan, unknown-product and future-dated accounts are quarantined', 4,
         (SELECT count(*) FROM interest_pricing.silver.quarantine
           WHERE business_key IN ('SA999991', 'SA999992', 'SA999993', 'LN999999'))
  UNION ALL SELECT 'silver: three bad interest rows are quarantined', 3,
         (SELECT count(*) FROM interest_pricing.silver.quarantine WHERE entity = 'interest')
  UNION ALL SELECT 'rates: tariff 1 is 1.0 until 18 Dec, then 1.1', 2,
         (SELECT count(*) FROM interest_pricing.gold.dim_tariff
           WHERE tariff = 1 AND ((interest_rate = 1.0 AND effective_to = DATE'2026-12-18')
                              OR (interest_rate = 1.1 AND effective_to IS NULL)))
  UNION ALL SELECT 'pricing: tariff 7 is used for the first time on 18 Dec (81 savings accounts)', 81,
         (SELECT count(*) FROM interest_pricing.gold.fact_daily_pricing
           WHERE as_of_date = DATE'2026-12-18' AND account_type = 'SAVINGS' AND applied_tariff = 7)
  UNION ALL SELECT 'pricing: no tariff 7 before 18 Dec (rate does not exist yet)', 0,
         (SELECT count(*) FROM interest_pricing.gold.fact_daily_pricing
           WHERE as_of_date < DATE'2026-12-18' AND applied_tariff = 7)
  UNION ALL SELECT 'pricing: age-61 projection moves exactly one more customer to tariff 7', 1,
         (SELECT count(DISTINCT cust_id) FROM interest_pricing.gold.fact_daily_pricing WHERE as_of_type = 'PROJECTION' AND applied_tariff = 7)
         - (SELECT count(DISTINCT cust_id) FROM interest_pricing.gold.fact_daily_pricing WHERE as_of_date = DATE'2026-12-18' AND applied_tariff = 7)
  UNION ALL SELECT 'pricing: no account left unpriced', 0,
         (SELECT count(*) FROM interest_pricing.gold.fact_daily_pricing WHERE applied_rate IS NULL)
  UNION ALL SELECT 'pricing: deceased customers never get a preferential rule', 0,
         (SELECT count(*) FROM interest_pricing.gold.fact_daily_pricing WHERE is_deceased AND winning_rule_id IS NOT NULL)
  UNION ALL SELECT 'keys: surrogate keys are never negative', 0,
         (SELECT count(*) FROM interest_pricing.gold.dim_customer WHERE customer_key < 0)
         + (SELECT count(*) FROM interest_pricing.gold.dim_account WHERE account_key < 0)
  UNION ALL SELECT 'silver: C00012 blank contact is kept and flagged, not rejected', 1,
         (SELECT count(*) FROM interest_pricing.silver.customers_std
           WHERE cust_id = 'C00012' AND is_valid AND array_contains(dq_warnings, 'contact_missing_or_malformed'))
  UNION ALL SELECT 'silver: 5 closed accounts that also have a maturity date are kept and flagged', 5,
         (SELECT count(DISTINCT acc_id) FROM interest_pricing.silver.accounts_std
           WHERE is_valid AND array_contains(dq_warnings, 'closed_account_has_maturity_date'))
  UNION ALL SELECT 'silver: SA000013 has three product versions (PSA01, PSA03, PSA01)', 3,
         (SELECT count(*) FROM interest_pricing.silver.accounts_scd2 WHERE acc_id = 'SA000013')
  UNION ALL SELECT 'parent: baseline orphan SA999991 is rejected at once and never priced', 0,
         (SELECT count(*) FROM interest_pricing.gold.fact_daily_pricing WHERE acc_id = 'SA999991')
  UNION ALL SELECT 'parent: no account is waiting for a customer in the delivered data', 0,
         (SELECT count(*) FROM interest_pricing.silver.parent_wait)
  UNION ALL SELECT 'controls: every recon check passes', 0,
         (SELECT count(*) FROM interest_pricing.gold.recon_checks WHERE NOT passed)
)
SELECT check_name, expected, actual, expected = actual AS passed FROM checks ORDER BY passed, check_name;
