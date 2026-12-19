# Questions to ask the panel

How to use this: ask the **Must ask** questions in one message, each with our default, so the answer is only "yes" or a correction. Anything unanswered, we proceed on the default and record it in `ASSUMPTIONS.md`. Good phrasing: "Unless you advise otherwise, we will do X because Y."

## Must ask (they change the numbers)

**Q1. Rule priority.** "In the eligibility file, when a customer matches several rules, does the higher priority number win, so age over 60 at priority 30 beats the others?"
*Default: higher wins.* Otherwise the age and product-count rules could never apply, and tariff 7 on Day 2 would be unused. (A01)

**Q2. File or brief.** "The eligibility file gives unmarried customers tariff 1 and three-or-more products tariff 6, while the brief says tariff 4 and tariffs 1 to 3. Is the file the authority?"
*Default: the file.* (A03)

**Q3. Tariff 7 before it has a rate.** "Tariff 7 has no interest rate on Day 0 and Day 1, but 81 customers are over 60. Should they take the next eligible rule that has a rate, then the product default, or should those rows be rejected?"
*Default: next eligible rule with a rate, then product default.* (A05)

**Q4. Loans.** "Do the preferential tariffs apply to loan accounts, or do loans stay on the product default tariff?"
*Default: loans keep the product default.* A 2.0% preferential rate on a 0.5% loan would raise the borrower's interest. (A06)

**Q5. Rates below standard.** "Unmarried customers get tariff 1 (1.0%), which is below some product defaults such as Premium Savings at 1.2%. Should we apply it and report the negative difference, or never go below the product default?"
*Default: apply as defined, report negatives separately.* (A08)

**Q6. Balances.** "There are no account balances, so the preferential cost KPI cannot be calculated in money. Will a balance file be provided? If not, may we use a clearly labelled assumed balance?"
*Default: per-unit cost plus a labelled assumed balance of 100,000.* (A09)

## Should ask (confirm an assumption)

**Q7. Deceased customers.** "Some deceased customers still hold open accounts. Should they be priced at the product default and flagged, or excluded from the reports?"
*Default: priced at default, flagged.* (A07)

**Q8. Rate dates.** "The interest rows have no effective date. May we treat a rate as effective from its batch date, so the 1.0% to 1.1% change for tariff 1 takes effect on 2026-12-18?"
*Default: yes.* (A10)

**Q9. Onboarding date.** "The customer file has no onboarding date. May we use the earliest account open date as the onboarding date for the acquisition report?"
*Default: yes.* (A20)

**Q10. Bad rate rows.** "Day 1 and Day 2 contain a negative rate, an invalid tariff and a non-numeric rate. We plan to reject them with a reason and keep the previous rate. Is that right?"
*Default: yes.* (A11)

**Q11. Late and out-of-order data.** "Day 2 includes an older version of customer C00001 than the one we already hold. We order by last_updated, so the older row never overwrites the current one; we keep it as a closed past version and log it as STALE. Also, SA999994 appears twice with the same timestamp but a different product; we take the later line. Is that the intended behaviour?"
*Default: yes.* (A15)

**Q12. Reporting dates.** "Should the daily pricing be produced for each batch date only (16 to 18 December), or for every calendar day? And may we demonstrate the age-61 rule with a later as-of date, since nobody turns 61 within these three days?"
*Default: each batch date, plus a demo run with a later as-of date.* (A14)

## Process questions (about the event, not the data)

**Q13. AI tools.** "Are AI coding assistants allowed during the build, and do you want us to log how we used them?"
*Why:* AI fluency is scored; we want to show it openly.

**Q14. Repository.** "Should our code be in a private repo shared with you, or is a public repo fine? Do you want a branch and pull request per member?"
*Why:* code quality in Git and individual ownership are scored.

**Q15. Demo and presentation.** "How long is the final presentation and demo, and do you want a live run, a dashboard, or SQL outputs? Will you ask questions during the build as well?"
*Why:* it shapes how we prepare the replay and point-in-time demonstrations.

**Q16. Environment.** "Is our Databricks workspace and S3 bucket acceptable for the final demo, or do you need it in a specific environment?"

## Do not ask (we can settle these ourselves, with a reason)
- Technical design: bronze parser approach, SCD2 columns, key generation, file layout.
- Joint accounts: not in the data, so we state it is out of scope.
- Anything already given in the files (product count semantics, rule conditions).

## Added 2026-12-19 (arrival order, freshness, scale)
**Q17. Freshness.** "By what time each day must prices be ready?" We batch bursts of files with a short wait; this number tells us how long we may wait.
**Q18. Accounts that arrive before their customer.** "If an account arrives in a delta before its customer, we keep it at the standard rate and alert after three batch dates. Is three right, and should such an account earn interest meanwhile?"
**Q19. Late files.** "If an older day's file arrives late, may earlier prices be restated, or must published history stay frozen?"
**Q20. Volume.** "Roughly how many customers and accounts in production, and are files ever sent more than once a day?" This decides whether the whole-file read and the full daily recompute need replacing.
**Q21. File format.** "Can the sender put the entity name on every data line, or send one file per entity?" It would make reading in parallel simple.
**Q22. Priority of broader relationships.** "R03 (age over 60) outranks R04 (three or more products). On 18 Dec 28 savings accounts match both and get tariff 7 (2.1%) instead of tariff 6 (2.0%). Is that intended?"
