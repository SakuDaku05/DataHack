# Live demo script (about 6 minutes of screen time)

Written for: the three presenters, to run the demo on the deployed setup.

**Rule:** demo only what has passed on the test copy. Use the test target (`interest_pricing_test`, folder `s3://hcltech-source/test/`) for anything you upload, so the real data is never touched.

## Before the panel arrives (10 minutes)
1. Open four browser tabs: the job page, the pipeline page, the dashboard, a SQL editor.
2. Have the file to upload ready on the desktop (the replay copy `my_bank_17122026121213.csv`, or any file proven in tests).
3. Do a dry run of the whole thing once. Time it: upload to trigger is about 2 minutes, then the pipeline takes about 2.5 minutes.
4. Keep screenshots of the dashboard and the finished run as a backup if the workspace is slow.

## During the demo
| Step | Who | What you do | What you say |
|---|---|---|---|
| 1 | Speaker 1 | Show the bucket: three real files in the root, the test folder | "One file per day; the date is in the name" |
| 2 | Speaker 1 | Upload the new file into the test folder, then keep talking | "A file arriving starts the job; we wait 5 minutes in production, 1 minute in test, so a burst becomes one run" |
| 3 | Speaker 1 | Open the job page, show the trigger and the two tasks | "Task 1 runs the pipeline, task 2 is the waiting-account alert" |
| 4 | Speaker 2 | While the run goes, open the pipeline graph: bronze, silver, gold | "Each box is one table; the graph is how data flows" |
| 5 | Speaker 2 | SQL: `silver.quarantine`, `silver.change_log`, SA999994 in `accounts_scd2` | "Every rejected row has a reason; nothing dropped silently; C00005, C00001 and SA999994 are the proof" |
| 6 | Speaker 3 | SQL: `gold.recon_checks` (14 rows, 0 failed), then the run's row counts | "Controls compare layers; a failed FAIL check stops the run" |
| 7 | Speaker 3 | Open the dashboard, change the date, show tariff 7 appearing on 18 Dec | "81 accounts move to tariff 7 on 18 Dec; 88 and 82 fell back on 16 and 17" |
| 8 | Speaker 3 | Show that the replayed file created no new versions (version counts unchanged) | "Same file under a new name: no duplicate history" |

## Do not demo live
- The email alert (receipt not confirmed), the late-customer wait and expiry runs, the renamed and removed column runs, Genie (not built), unless each has passed in your dry run.
- Full refreshes or anything on the real catalog's pipeline.

## If something breaks
Say what happened, switch to the backup screenshots, and carry on; evaluators score how you explain a failure as much as the success.
