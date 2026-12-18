# Insurance Policy Warehouse (Databricks)

Incremental bronze / silver / gold pipeline that turns messy regional insurance files into a
star schema with customer, payment and policy KPIs, plus built-in reconciliation.
Everything is deployed from this repo as one Declarative Automation Bundle.

- Problem statement: [docs/Sample_problem_cloud.pdf](docs/Sample_problem_cloud.pdf)
- Architecture diagram: [docs/architecture.html](docs/architecture.html)

## Stack and why

| Choice | Why |
|---|---|
| **AWS S3** as the landing zone | The Databricks workspace runs on AWS; raw files stay immutable so any run can be replayed |
| **Unity Catalog external location** (IAM role, no keys in code) | Governed access, audit and lineage; file events give Auto Loader a managed SQS queue |
| **Auto Loader** for ingestion | Reads only new files (incremental) and evolves the schema when new columns appear |
| **Lakeflow Spark Declarative Pipelines** | Declarative layers, built-in expectations, Auto CDC for SCD2, dependency ordering for free |
| **Serverless compute** | No cluster management; the only option on Free Edition |
| **Bundle (DABs)** | One command deploys schema, pipeline, job and dashboard; dev and prod targets |

## Layers

```
s3://practice-set-1/day0|day1/*.csv
   -> bronze_customer_insurance      raw, all STRING, audit columns, _rescued_data
   -> silver_standardized            typed + cleansed + DQ flags (every row)
        -> silver_quarantine         rows failing a hard rule, with reason + raw record
        -> silver_customer_scd2      customer history (Auto CDC, SCD Type 2)
        -> silver_policy_scd2        policy-account history (Auto CDC, SCD Type 2)
   -> gold: dim_customer, dim_policy, dim_policy_type, dim_location, dim_date,
            fact_policy_premium (KPIs), gold_customer_summary
   -> audit: silver_change_log, gold_recon_daily, gold_recon_checks, gold_dq_customer_conflicts
   -> dashboard (2 pages + filters)
```

Code: [src/pipelines/insurance/transformations/](src/pipelines/insurance/transformations/)
(`01_bronze.py`, `02_silver.py`, `03_gold.py`, `04_reconciliation.py`).

## Run it

```bash
databricks auth login --host https://<workspace>.cloud.databricks.com
databricks bundle validate --strict --target dev
databricks bundle deploy   --target dev
databricks bundle run insurance_dwh_refresh --target dev     # the job (runs the pipeline)
# or:  databricks bundle run insurance_dwh --target dev
```

Variables (`databricks.yml`): `catalog`, `schema` (dev `ins_dev`, prod `ins`), `source_path`
(default `s3://practice-set-1/day*`), `as_of_date` (`current` or `YYYY-MM-DD`), `warehouse_id`.

Incremental demo: put a new file under `day2/` in the bucket and re-run; only that file is read, and
`gold_recon_daily` gets a new row. (A `day*` glob is used so a `_hold/` folder can stage test files.)

## KPIs (all in `fact_policy_premium` unless noted)

| KPI | Column |
|---|---|
| Age at policy issuance | `age_at_policy_issuance` |
| Customer tenure | `dim_customer.customer_tenure_years` |
| Late payment category (1-30 / 31-90 / 91+ days) | `late_payment_category` (adds On Time, Missed, Not Yet Due) |
| Missed payments count | `missed_payment_flag` per policy; `gold_customer_summary.missed_payments_count` per customer |
| Last premium paid gap (days) | `last_premium_paid_gap_days` |
| Policy active flag / status | `policy_active_flag`, `policy_status` (Active / Expired / Lapsed) |
| Policy duration / term years | `policy_duration_years`, `policy_term_years` |
| Total premium paid percentage | `total_premium_paid_pct` |
| Policy type name | `dim_policy_type.policy_type` |
| Day-over-day reconciliation | `gold_recon_daily` (new, updated, corrected, unchanged, duplicates, quarantined) |

## Data-quality issues found and how they are handled

| Issue in the source | Handling |
|---|---|
| Country spelled 6 ways (US, USA, U.S, U.S.A, ...) | Standardised to `United States` |
| Mixed date formats (`6-Feb-90`, `2/5/1997`), 2-digit years | Multi-format parser; future birth dates shifted to 19xx; impossible dates (`4/31/1994`) become NULL and are flagged |
| Names with random casing and titles (`aDAM`, `Doctor.`, `Prof.`) | Title split into its own column, name proper-cased (McNamara, O'Connor kept) |
| Typos / padding (`Marrid`, `Single `) | Trimmed and fuzzy-matched to the allowed values |
| Blank region | Filled from the source file name, flagged |
| Exact duplicate rows | Collapsed by the SCD2 flow; counted as `DUPLICATE` in the change log |
| Missing customer id / policy id, premium <= 0 | Quarantined with the reason and original raw record |
| Leading zero lost on policy type id | Padded to 5 digits so it matches the `Policy_Id` prefix |
| Same Customer ID used for different people in one batch (522, 1155) | Reported in `gold_dq_customer_conflicts`; needs a business decision |
| `Policy_Id` is not unique on its own (shared by several customers) | A policy account is `(customer_id, policy_id)` |
| Policy end date in 2112 | Kept, flagged as `policy_end_unrealistic` |

## Assumptions (change in code if the business says otherwise)

1. Business date is the `as_of_date` parameter (default: today). Pin it for repeatable results.
2. Late days = `Actual_Premium_Paid_Dt` - `Next_Premium_Dt`. A payment is **missed** when `Actual_Premium_Paid_Dt` is empty and `Next_Premium_Dt` has passed.
3. **Lapsed** = a missed payment more than 90 days overdue. **Expired** = policy end date has passed. Everything else is **Active**. Expired takes priority.
4. **Corrected** = a re-sent policy whose master data changed; **Updated** = only payment fields changed. `payment_changes` and `master_data_changes` also show the overlapping view.
5. Policy type **names are an assumed seed** (`dim_policy_type.is_assumed_seed`): the files only carry the id. Replace with the real lookup.
6. Rows with a missing customer id are quarantined, not guessed from the policy id suffix.

## What I would improve with more time

- Real policy-type lookup and a `Policy_Name` source; the spec lists both but the files do not carry them.
- Resolve the customer-id collisions with the business (they currently create same-day history rows).
- Turn on `cleanSource` archiving and unpause the file-arrival trigger for production.
- Alerting on a failed reconciliation check; expectation metrics from the pipeline event log on the dashboard.
- Genie space over the gold tables; unit tests for the standardisation functions.
- Row-level security on customer attributes if regions have separate owners.
