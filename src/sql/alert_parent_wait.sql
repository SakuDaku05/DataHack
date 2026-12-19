-- Runs after the pipeline. Fails (so the job's failure email goes out) in two cases:
--   1. FIRST DETECTION: an account entered the waiting state in the latest batch (one email, the first run it is seen).
--   2. EXPIRY: an account has waited longer than the grace period for its customer ("this is now serious").
-- The pricing results are already published by the time this task runs. :catalog is supplied by the job.
SELECT assert_true(
         count(CASE WHEN state = 'EXPIRED' THEN 1 END) = 0,
         concat('EXPIRED: ', count(CASE WHEN state = 'EXPIRED' THEN 1 END),
                ' account(s) have waited past the grace period for their customer. See silver.parent_wait.')
       ) AS no_expired,
       assert_true(
         count(CASE WHEN state = 'PENDING' AND first_seen_batch = (SELECT max(_batch_date) FROM IDENTIFIER(:catalog || '.bronze.bronze_bank_files')) THEN 1 END) = 0,
         concat('NEW WAITING ACCOUNT: ',
                count(CASE WHEN state = 'PENDING' AND first_seen_batch = (SELECT max(_batch_date) FROM IDENTIFIER(:catalog || '.bronze.bronze_bank_files')) THEN 1 END),
                ' account(s) arrived before their customer in the latest batch. Priced at the standard rate meanwhile. See silver.parent_wait.')
       ) AS no_new_waiting
FROM IDENTIFIER(:catalog || '.silver.parent_wait');
