# Insurance Policy Warehouse: Step-by-Step Explanation and Q&A

How to use this: read each step, then cover the answers and try the questions out loud.
The panel scores you individually, so you should be able to explain **what** each step does,
**why** it was done that way, and **what the alternative was**.

Numbers quoted are from the real run (day-0 files + day-1 incremental file).

---

## The big picture in one minute

ABC Insurance gets customer and policy files from several regions. They are messy. We built a pipeline
that lands the files untouched, cleans them, keeps history, and produces a star schema with the KPIs the
reporting team asked for, plus reconciliation to prove nothing was lost.

```
Source CSVs -> S3 (raw) -> BRONZE (raw copy) -> SILVER (clean + history) -> GOLD (star schema + KPIs) -> Dashboard
                                         \_______ reconciliation + data-quality audit ______/
```

Where things live:

| What | File |
|---|---|
| Bronze | `src/pipelines/insurance/transformations/01_bronze.py` |
| Silver | `.../02_silver.py` |
| Gold | `.../03_gold.py` |
| Reconciliation | `.../04_reconciliation.py` |
| Bundle config | `databricks.yml`, `resources/*.yml` |
| Dashboard | `src/dashboards/insurance.lvdash.json` |

**Q: Why a medallion (bronze / silver / gold) design?**
A: Each layer has one job. Bronze keeps the raw truth so we can replay. Silver is the cleaned, trusted
version. Gold is shaped for reporting. If a business rule changes we rebuild silver or gold from bronze
without asking the source again.

**Q: Why Databricks?**
A: It was the platform provided for the task, and it covers the whole chain in one place: storage
governance (Unity Catalog), incremental file ingestion (Auto Loader), declarative pipelines with data-quality
rules, scheduling, and dashboards.

---

## Step 0. Setup and connectivity

**What we did**
- Installed the Databricks CLI and logged in with OAuth (no password or token stored in code).
- Created an S3 bucket `practice-set-1` (region ap-south-1) and put the files in `day0/` and `day1/`.
- Connected Databricks to the bucket with a **Unity Catalog external location**. Databricks assumes an
  **IAM role** in our AWS account to read the bucket. The external location has **file events** on, which
  gives Auto Loader a managed SQS queue.

**Why this way**
- IAM role instead of access keys: no secrets in code, access is governed and audited in one place.
- Folders `day0/` and `day1/`: a new day's file is just a new object in a new folder; nothing is overwritten.

**Questions**
- **Q: How does Databricks get permission to read your S3 bucket?**
  A: Through a storage credential that wraps an IAM role. Databricks assumes that role; the role's policy
  allows read access to the bucket. We then created an external location that binds the S3 path to that
  credential, and grant users access on it.
- **Q: Why not just put the AWS keys in the notebook?**
  A: Keys leak, are hard to rotate and are not governed. A role is temporary, scoped and auditable.
- **Q: What is the SQS queue for?**
  A: With file events, S3 tells a queue when a new file arrives, so Auto Loader does not have to list the
  whole bucket every run. It scales to many files and reacts faster.
- **Q: What is the limit of Free Edition?**
  A: Serverless compute only, small quotas. Everything here runs on serverless.

---

## Step 1. Understanding the problem

**What we did**: read the brief and turned it into a checklist.

| Brief says | We built |
|---|---|
| Facts and dimensions | Star schema in gold |
| Data analysis and quality | Profiling, standardisation, quarantine |
| Incremental ingestion | Auto Loader + Auto CDC |
| Schema evolution handling | Auto Loader `addNewColumns` + rescued data column |
| Reconciliation, day-over-day | `gold_recon_daily`, `gold_recon_checks` |
| Core KPIs | Columns in `fact_policy_premium` and `gold_customer_summary` |
| Runs top to bottom, no manual edits | One bundle + one job |

**Questions**
- **Q: What was unclear in the spec and what did you assume?**
  A: Three things. (1) What "Lapsed" means; we defined it as a missed payment more than 90 days overdue.
  (2) What counts as a missed payment; empty paid date after the due date has passed. (3) What "today" is;
  a parameter `as_of_date`. We wrote these in the README. Also the policy-type names and `Policy_Name` are not
  in the files, so policy-type names are an assumed seed.
- **Q: How did you decide scope with limited time?**
  A: Built the full chain first (ingest to KPIs to reconciliation), then the dashboard, then polish.

---

## Step 2. Data profiling (data analysis)

**What we did**: loaded the three CSVs and looked for problems before designing anything.

| Problem found | Example |
|---|---|
| Country spelled 6 ways | US, USA, U.S, U.S.A, United States, United States Of America |
| Mixed date formats | `6-Feb-90` in day 0, `2/5/1997` in day 1 |
| Random casing and titles | `aDAM`, `Doctor.`, `Prof.`, `Professor` |
| Typos and padding | `Marrid`, `Single ` |
| Blank region | 10 South rows (9 blank, 1 null) |
| Exact duplicate rows | 12 in South, 10 in West |
| Missing keys | 1 row without Customer ID, 1 without Policy_Id |
| Bad amounts | Premium of 0 and -2500 |
| Impossible dates | `4/31/1994`, `Feb 29-1982` |
| `Policy_Id` is not unique | The same Policy_Id belongs to several different customers |
| Same Customer ID, different people | Customer 522 and 1155 appear with different cities and marital status in one batch |
| Lost leading zero | Policy type `2468` vs policy id prefix `02468` |

**Questions**
- **Q: What is the primary key?**
  A: Not `Policy_Id` alone, since several customers share one. A policy account is `(customer_id, policy_id)`.
- **Q: Customer 522 appears with three different cities. What did you do?**
  A: We did not guess. It looks like one ID reused for different people. We report it in
  `gold_dq_customer_conflicts` for a business decision. The SCD2 logic treats them as versions, which is a known limitation.
- **Q: Why profile first?**
  A: Because the design depends on it. The duplicate rule, the key choice and the date parser all came from what the data showed.

---

## Step 3. Architecture

See `docs/architecture.html`.

**Choices and trade-offs**

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Pipeline tool | Lakeflow Declarative Pipelines | Plain notebooks with MERGE | Dependency order, expectations and Auto CDC built in; less code to defend |
| Ingestion | Auto Loader | Batch read of the whole folder | Processes only new files; handles new columns |
| History | SCD Type 2 | Overwrite (Type 1) | Reporting needs "as it was then" and audit |
| Bad rows | Quarantine table | Drop them | Counts reconcile and someone can fix the source |
| Compute | Serverless | Classic cluster | Nothing to manage; only option on Free Edition |
| Deployment | Bundle (DABs) | Click in the UI | Repeatable, reviewable, one command |

**Questions**
- **Q: Why not just use Spark notebooks?**
  A: They work, but you hand-write ordering, retries, change tracking and quality metrics. The declarative pipeline gives those for free.
- **Q: What would change on AWS-native tools?**
  A: Glue or EMR for transform, Step Functions or MWAA for orchestration, Redshift or Athena for serving. The layer design stays the same.
- **Q: Where does SQS fit if the question asks for queues?**
  A: S3 sends an object-created event to an SQS queue; Auto Loader reads file events from it. In our workspace this queue is managed for us by the external location's file events. For message-level data (not files) we would add Kinesis or Kafka, or Lambda writing into S3.

---

## Step 4. Bronze layer (`01_bronze.py`)

**What it does**
1. Auto Loader reads CSVs from `s3://practice-set-1/day*` (only files it has not seen).
2. Every column stays a **string**. Nothing is cleaned here.
3. Adds audit columns: `_source_file`, `_file_modified_ts`, `_ingest_ts`, `_batch_day` (`day0`, `day1`).
4. Renames columns to safe names (`Customer ID` becomes `customer_id`) with a small function that also works for columns that appear later.
5. `cloudFiles.schemaEvolutionMode = addNewColumns`: a new column is added automatically; values that do not fit go to `_rescued_data`.

**Why strings**: a bad value must never stop ingestion. Typing and cleaning happen in silver, where we can
flag and quarantine instead of failing.

**Questions**
- **Q: How is ingestion incremental?**
  A: Auto Loader remembers which files it has read (checkpoint). On the next run it reads only new files. Day 1 added exactly 10 rows to bronze; day 0 was not reread.
- **Q: What happens if the source adds a column?**
  A: Auto Loader records the new schema and the table gets the new column. The first run that sees it restarts once. In silver we select columns explicitly, so a new column does not break anything downstream.
- **Q: What is `_rescued_data`?**
  A: A JSON column that captures values that did not match the schema, so no data is silently lost.
- **Q: Why add `_source_file` and `_batch_day`?**
  A: Lineage and reconciliation. We can count rows per file and prove which file each row came from.
- **Q: What if the same file is uploaded again?**
  A: Auto Loader tracks files by path, so the same path is not reprocessed. A copy under a new name would be, and the silver dedupe and change log would classify it as unchanged or duplicate.

---

## Step 5. Silver: standardisation (`02_silver.py`, `silver_standardized`)

**What it does**: turns every bronze row into a typed, clean row and adds flags. All rows are kept here, valid or not.

| Field | Fix |
|---|---|
| Dates | Tries `M/d/yyyy`, `d-MMM-yy`, `d-MMM-yyyy`, `yyyy-MM-dd`; rejects years before 1900; impossible dates become NULL |
| Birth date | Two-digit years parse as 20xx; if that lands in the future it is shifted to 19xx (so `90` is 1990) |
| Name | Title split into `title` (Dr, Prof, Mr, Mrs, Miss); name proper-cased, keeping McNamara, O'Connor, Smith-Jones |
| Country | All six spellings become `United States` |
| Region | If blank, taken from the file name (for example `..._South_...`) |
| Marital status | Trimmed, exact match, then fuzzy match within 1 edit (so `Marrid` becomes Married) |
| Gender | Male or Female, else Unknown |
| Postal code | Digits only, padded to 5 |
| Money | `try_cast` to decimal; bad text becomes NULL, not an error |
| Policy type id | Padded to 5 digits so it matches the Policy_Id prefix |

It also computes fingerprints (hashes) used later: `master_hash`, `payment_hash`, `customer_hash`, `policy_hash`, `record_hash`.

**Questions**
- **Q: Why `try_cast` and `try_to_date`?**
  A: They return NULL instead of raising an error, so one bad value cannot crash the pipeline; the NULL is caught by a rule.
- **Q: How do you handle 2-digit years?**
  A: Spark reads `90` as 2090. For birth dates, a date in the future is shifted back 100 years. The rule is stated in code and README.
- **Q: Why split the title from the name?**
  A: The same person appeared as "Prof. Aaron Riggs" and "Mr. AARON Riggs". Without splitting, they look like different customers.
- **Q: Is fuzzy matching risky?**
  A: A little. We limit it to distance 1 and only to a small allowed list, and we count each correction (`marital_status_corrected`) so it is visible.
- **Q: Why fill region from the file name?**
  A: The source file is a reliable indicator of region when the column is blank. It is flagged `region_imputed_from_filename`.

---

## Step 6. Silver: data-quality rules and quarantine

**Two kinds of rules**

| Hard rule (row is quarantined) | Soft rule (row kept, flagged) |
|---|---|
| missing customer id | birth date invalid or missing |
| missing policy id | region imputed from file name |
| invalid policy start or end date | country standardised |
| policy end before start | marital status corrected |
| premium not positive | policy end year after 2100 |
| total policy amount not positive | premium paid greater than total |
| paid-to-date negative | payment date missing |
| | policy type does not match Policy_Id prefix |
| | postal code invalid |

- `is_valid` is true when no hard rule fails.
- `silver_quarantine` holds the rejected rows with the reasons and the **original raw record** as JSON.
- Six `expect_all` expectations also record pass/fail metrics in the pipeline event log.

Result on day 0: 4 rows quarantined (missing customer id, missing policy id, and two with non-positive premium).

**Questions**
- **Q: Why quarantine instead of dropping?**
  A: Dropped rows vanish from the counts, so you cannot reconcile and nobody can fix the source. Quarantine keeps them with the reason.
- **Q: Why are the expectations "warn" and not "drop"?**
  A: We already decide validity ourselves and keep rows for audit. The expectations add metrics to the event log without changing which rows flow.
- **Q: Why is a missing birth date not a hard failure?**
  A: The policy and payments are still valid and useful. Only the age KPI is affected, so we keep the row and flag it.
- **Q: Why not guess the missing customer id from the Policy_Id suffix?**
  A: In this data the suffix is often, but not always, the customer id. A wrong guess attaches a policy to the wrong person, which is worse than quarantining. It is listed as an improvement to confirm with the business.

---

## Step 7. Silver: history with SCD Type 2 (Auto CDC)

**What it does**: two flows turn valid rows into history tables.

| Table | Key | History kept for |
|---|---|---|
| `silver_customer_scd2` | `customer_id` | segment, marital status, country, region, state, city, postal code, offboarding date |
| `silver_policy_scd2` | `customer_id`, `policy_id` | all policy and payment fields |

- Ordering column `_seq = struct(batch_day_num, hash)`: first the batch day, then a hash as a deterministic tie-breaker.
- `__START_AT` / `__END_AT` are added automatically; the current version has `__END_AT` NULL.
- Other customer fields (name, title, gender, DOB) are overwritten in place (Type 1) so cosmetic changes do not create history.
- Exact duplicate rows have the same key and same sequence, so they collapse into one.

Verified: policy `(522, 19182_697)` had a day-0 version that closed on day 1, and a new current version opened with the later payment date.

**Questions**
- **Q: What is the difference between SCD Type 1 and Type 2?**
  A: Type 1 overwrites; Type 2 keeps old versions with validity columns. We use Type 2 where the business may need "as it was then".
- **Q: Why track history only for some customer columns?**
  A: Otherwise a title or casing change would create a new version for nothing. We track the attributes that matter for reporting.
- **Q: How does it deal with out-of-order or duplicate events?**
  A: It orders by the sequence column per key and keeps the latest as current. Identical duplicates collapse.
- **Q: Why a struct as the sequence?**
  A: One column cannot hold both the batch day and a tie-breaker. A struct orders by its fields in turn. We read the batch day back with `__START_AT.batch_day_num`.
- **Q: What is a weakness here?**
  A: The batch day is derived from the folder name (`day0`, `day1`), so ordering relies on that naming. With a real source we would use a source timestamp.

---

## Step 8. Gold: star schema (`03_gold.py`)

| Table | Grain | Notes |
|---|---|---|
| `dim_customer` | customer version (SCD2) | has `is_current`, `customer_status`, `customer_tenure_years` |
| `dim_policy` | policy account (current) | terms: type, dates, premium, total, term years |
| `dim_policy_type` | policy type | **assumed seed names**; replace with the real lookup |
| `dim_location` | distinct location | country, region, state, city, postal code |
| `dim_date` | day | 1985 to 2060 |
| `fact_policy_premium` | policy account version | all KPIs; `is_current` for latest |
| `gold_customer_summary` | customer | missed payments, late counts, totals |

Key technical points:
- **Surrogate keys** are hashes. `customer_key` combines the customer id, the version's start day and the tracked attributes, so two conflicting versions loaded in the same batch (customer 522) never collide. Verified: 517 rows, 517 distinct keys.
- **Point-in-time join**: each policy version is joined to the customer version that was current when that policy version arrived.
- **`as_of_date`** is a pipeline parameter used by every "as of" KPI.

**Questions**
- **Q: What is a star schema and why use it?**
  A: One fact table of measures surrounded by dimensions you slice by. It is simple to query and fast for BI tools.
- **Q: What is the grain of the fact table?**
  A: One row per policy account version, which is `(customer_id, policy_id)` per version in time.
- **Q: Why a hash for surrogate keys?**
  A: It is deterministic and needs no sequence generator, so every run gives the same key for the same data.
- **Q: What is a point-in-time join?**
  A: Joining each fact to the dimension row that was valid at that moment, so history is respected.
- **Q: Why are the policy-type names made up?**
  A: The files only have an ID. The names are a placeholder, marked `is_assumed_seed = true`, to be swapped for the real lookup.

---

## Step 9. The KPIs, exactly as defined

| KPI | Definition |
|---|---|
| Age at policy issuance | whole years between birth date and policy start |
| Customer tenure | years between onboarding date and offboarding date (or the as-of date), 1 decimal |
| Days late / Last premium paid gap | actual premium paid date minus next premium date, in days |
| Late payment category | **Slightly Late** 1 to 30 days, **Moderately Late** 31 to 90, **Severely Late** 91+; plus On Time (0 or earlier), **Missed** (no payment and the due date has passed), Not Yet Due |
| Missed payment | no paid date and the next premium date is before the as-of date |
| Missed payments count | per policy 0 or 1; per customer the sum across their policies |
| Policy status | **Expired** if the end date has passed; else **Lapsed** if a payment was missed and is more than 90 days overdue; else **Active** |
| Policy active flag | status equals Active |
| Policy duration | years from start to the earlier of end date and as-of date |
| Policy term years | years from start to end date |
| Total premium paid % | premium paid to date divided by total policy amount, times 100 |
| Policy type name | join to `dim_policy_type` |

**Questions**
- **Q: Why can a policy be both missed and Expired?**
  A: Expired takes priority: once the term ended it is Expired regardless of payment history.
- **Q: Why does everything look late?**
  A: The data is from years ago (payments in 2010 to 2021). Late is measured against each row's own due date, not against today, so it still makes sense. Status uses the as-of date, which is why most are Active or Lapsed depending on the date.
- **Q: How would you change the "Lapsed" threshold?**
  A: It is 90 days in the `lapsed` expression in `03_gold.py`. Change that one number.
- **Q: What does a "Missed" count in the late-payment chart mean?**
  A: Rows where there is no payment date at all and the due date has passed.

---

## Step 10. Reconciliation (`04_reconciliation.py`)

Three pieces:

1. **`silver_change_log`**: each valid row is classified.

| Class | Meaning |
|---|---|
| NEW | first time this `(customer_id, policy_id)` is seen |
| CORRECTED | seen before and master data changed (name, DOB, address, amounts, dates) |
| UPDATED | seen before, master data same, payment fields changed |
| UNCHANGED | seen in an earlier batch and identical |
| DUPLICATE | identical row repeated inside the same batch |

2. **`gold_recon_daily`**: per batch day and file: rows read, valid, quarantined, cleansed, and counts for each class above, plus `master_data_changes` and `payment_changes` (overlapping view) and `accounted_for` (valid + quarantined = read).
3. **`gold_recon_checks`**: six control totals; if any is FAIL the pipeline update fails.

| # | Check |
|---|---|
| 1 | bronze rows = silver_standardized rows |
| 2 | silver_standardized rows = valid + quarantined |
| 3 | distinct valid policy keys = current policy versions |
| 4 | distinct valid customers = current customer versions |
| 5 | current policy versions = current fact rows |
| 6 | premium paid-to-date: silver = fact |

Real results: day 0 South 274 read, 272 valid, 2 quarantined, 12 duplicates, 260 new. West 260 read, 258 valid, 2 quarantined, 10 duplicates, 248 new. Day 1: 10 read, 8 new, 2 corrected.

**Questions**
- **Q: What is reconciliation and why do it?**
  A: Proving that what went in equals what came out plus what was rejected. It catches lost rows, double counts and silent changes.
- **Q: How do you show new, updated and corrected records day over day?**
  A: `gold_recon_daily`, one row per file per day, built from the change log.
- **Q: How is "corrected" different from "updated"?**
  A: Corrected means master data of an existing policy changed; updated means only payment fields changed. If both changed, it counts as corrected and also shows in both overlap columns.
- **Q: What happens when a check fails?**
  A: `expect_or_fail` stops that update, so bad numbers do not quietly reach the dashboard.
- **Q: Does the reconciliation compare against the source system?**
  A: It compares layer to layer starting from the files in S3 (bronze counts rows per file). A true source-system check would need control totals from the sender, which we list as an improvement.

---

## Step 11. Incremental ingestion and schema evolution: how to demonstrate

**Incremental (already proven)**
1. Run with only `day0/` in S3. Bronze has 534 rows.
2. Add `day1/Customer_Insurance_details_incrementalfile_day1.csv`.
3. Run again without a full refresh. Bronze gains exactly 10 rows; `gold_recon_daily` shows a `day1` row with 8 new and 2 corrected.

**Schema evolution (not yet run, here is the plan)**
1. Create a file with an extra column (for example `Preferred_Channel`) and upload it to `day2/`.
2. Run the pipeline. It restarts once; the bronze table gains the column; silver and gold are unaffected because they select columns explicitly.

**Questions**
- **Q: What is the difference between a full refresh and an incremental run?**
  A: A full refresh clears and rebuilds everything from the raw files. An incremental run processes only what is new. Full refresh is for logic changes, never routine.
- **Q: What if a column changes type?**
  A: Values that cannot fit go to `_rescued_data`; numeric widening is possible with a different evolution mode.
- **Q: What if a column is removed?**
  A: It arrives as NULL for new rows; existing data stays.

---

## Step 12. Deployment and orchestration

- **Bundle (`databricks.yml`)**: defines variables (`catalog`, `schema`, `source_path`, `as_of_date`, `warehouse_id`) and two targets: `dev` (schema `ins_dev`) and `prod` (schema `ins`).
- **Resources**: schema, pipeline (serverless, triggered), job, dashboard.
- **Job**: runs the pipeline as one task, `performance_target: STANDARD` (cheaper, no deadline), with a **file-arrival trigger** on the S3 bucket that is **paused by default**.
- Commands:
```
databricks bundle validate --strict --target dev
databricks bundle deploy   --target dev
databricks bundle run insurance_dwh_refresh --target dev
```
- The job ran end to end successfully (about 4 minutes).

**Questions**
- **Q: What is a bundle?**
  A: A folder of config and code that describes Databricks resources, so the same project deploys the same way every time.
- **Q: Why dev and prod targets?**
  A: Safe testing in a separate schema, then deploy the same code to production by changing one flag.
- **Q: Why is the trigger paused?**
  A: We do not want accidental runs while testing. For production we would unpause it or add a schedule.
- **Q: How would you make it near-real-time?**
  A: Set the pipeline to continuous, or keep the file-arrival trigger. For true streaming data we would add Kinesis or Kafka.
- **Q: What if the run fails?**
  A: The job keeps run history and the pipeline event log shows which flow failed and why. We would add alerting as an improvement.

---

## Step 13. Dashboard

Draft AI/BI dashboard, 2 pages plus a filter page.

| Page | Content |
|---|---|
| Policy and payment insights | KPIs (policies, active share, missed payments, premium paid), policy status, payment timeliness, policy type by status, top customers with missed payments, region by status |
| Reconciliation and data quality | Day-over-day table, control totals (PASS in green), quarantined rows |
| Filters | region, policy type, segment, policy status |

All five dataset queries were tested against the real tables. **The charts have not been checked visually yet; open the draft and confirm.** It is not published.

**Questions**
- **Q: Why a dashboard on gold only?**
  A: Gold is the trusted, modelled layer; dashboards never read raw or half-cleaned data.
- **Q: What does publishing change?**
  A: Others can view it. A published dashboard may run queries with the publisher's credentials so viewers need no table access; that is a security decision to make deliberately.
- **Q: Why show reconciliation on the dashboard?**
  A: So the reporting team can see data health next to the numbers they trust.

---

## Step 14. What we would improve (be honest, panels like this)

- Real policy-type lookup and `Policy_Name`; the spec mentions both but the files do not have them.
- Resolve customer-id collisions (522, 1155) with the business.
- Turn on archiving of processed files and unpause the trigger for production.
- Alert on a failed reconciliation check; show expectation metrics on the dashboard.
- Genie space for plain-English questions; unit tests for the standardisation functions.
- Confirm business definitions of Lapsed and Missed.

---

## Rapid-fire questions (mixed)

1. **What is Auto Loader?** Incremental file ingestion that remembers what it has read and evolves the schema.
2. **What is Unity Catalog?** Databricks' governance layer: catalogs, schemas, access control, lineage.
3. **What is an external location?** A governed link between a cloud storage path and a credential.
4. **Why all-strings bronze?** So bad data never stops ingestion.
5. **What is an expectation?** A data-quality rule on a table with a warn, drop or fail action.
6. **Materialized view vs streaming table?** A streaming table appends from a growing source; a materialized view is recomputed from batch logic. We use streaming tables for ingest and SCD2, materialized views for gold.
7. **Why not delete duplicates in bronze?** Bronze is the immutable record; dedupe belongs in silver.
8. **What is idempotency?** Running twice gives the same result; Auto Loader file tracking and Auto CDC keys give that.
9. **How do you test the pipeline?** Compare counts and sums between layers (the six checks) and spot-check known rows.
10. **What would you do differently with a week?** The improvement list above.

## 20-minute demo outline

1. 2 min: problem and architecture diagram.
2. 3 min: the data problems found (profiling table).
3. 5 min: walk bronze, silver, gold code (one person per layer).
4. 4 min: run the job; show quarantine and the reconciliation tables.
5. 3 min: drop the day-1 file, re-run, show new and corrected records.
6. 2 min: dashboard and the improvement list.
7. 1 min: Q&A.
