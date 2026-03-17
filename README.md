# Funding Circle Lending Analytics POC

A Python POC simulating Funding Circle-style analytics engineering: dbt dimensional models for SME loan origination and repayment data, AWS S3/Athena/Glue pipeline patterns, Airflow orchestration, and a data governance framework.

## What This Demonstrates

- **dbt transformation patterns** — staging→intermediate→mart layer for SME loan origination and repayment data
- **AWS S3/Athena/Glue simulation** — S3-sourced raw records, Glue schema inference quality gate, Athena-style partition-based reads
- **Airflow DAG orchestration** — task dependency graph with SLA monitoring, upstream success checks, and failure detection
- **Data governance framework** — column-level lineage, PII/sensitivity tagging, RBAC table contracts, audit-safe access patterns
- **Dimensional modelling** — `FactLoanRepayment`, `DimBorrower`, `DimRiskBand` with surrogate keys
- **dbt schema tests** — `not_null`, `unique`, `accepted_range`, `referential_integrity` across all three layers

## Project Structure

```
funding-circle-lending-analytics-poc/
├── src/
│   ├── __init__.py
│   └── lending_pipeline.py    # Full SME lending analytics pipeline
└── tests/
    ├── __init__.py
    └── test_lending_pipeline.py # 89 tests
```

## Architecture

```
S3 / Glue Ingest
    │
    ├── RawLoanRecord           ← origination data from S3 data lake
    └── RawRepaymentRecord      ← repayment data from S3 data lake
         │
         ▼  run_glue_quality_gate()
    Schema Inference            ← Glue-style column validation and null checks
         │
         ▼  stage_loans_batch() / stage_repayments_batch()
    StagingLoan / StagingRepayment  ← clean, normalise, enforce types
         │
         ▼  enrich_loan() / aggregate_repayments()
    IntermediateLoan / IntermediateLoanRepayment  ← risk banding, payment metrics
         │
         ├──► DimBorrower       ← borrower and sector dimension
         ├──► DimRiskBand       ← risk tier dimension (A–E)
         └──► FactLoanRepayment ← self-serve analytics target
                   │
                   ▼  compute_portfolio_metrics()
              LendingPortfolioMetrics  ← SME portfolio KPIs (single source of truth)
                   │
                   ▼  run_quality_contracts()
              DataQualityReport       ← 13 schema tests across all layers
```

## Airflow DAG Pattern

```
glue_ingest_loans ──┐
                    ├──► athena_validate_schemas ──► dbt_staging_models
glue_ingest_repayments ─┘                              │
                                              dbt_intermediate_models
                                                       │
                                              dbt_mart_models ──► dbt_quality_tests ──► notify_stakeholders
```

Each task has an SLA in minutes. `dag.sla_breaches()` returns tasks that exceeded their SLA — triggers Airflow alerting.

## Governance Framework

```python
FACT_LOAN_REPAYMENT_CONTRACT = TableContract(
    table_name="fact_loan_repayment",
    layer="mart",
    columns=[
        ColumnLineage("borrower_key", "stg_borrowers", "borrower_id", "surrogate_key()",
                      DataClassification.SENSITIVE, pii=True),
        ColumnLineage("loan_amount_gbp", ..., DataClassification.CONFIDENTIAL),
        ...
    ],
    required_roles={"analyst", "risk_manager", "data_engineer"},
)
```

Column-level lineage maps every mart column back to its source table and transformation. PII columns are flagged for RBAC enforcement.

## Risk Band Classification

| Risk Score | Band | Label |
|---|---|---|
| 0–20 | A | Very Low Risk |
| 21–40 | B | Low Risk |
| 41–60 | C | Medium Risk |
| 61–80 | D | High Risk |
| 81–100 | E | Very High Risk |

## Sample Data

8 SME loans across sectors (retail, hospitality, technology, construction, manufacturing), including an active default (LOAN-004) and overdue loans (LOAN-007) — demonstrating portfolio risk distribution and repayment health metrics.

## Running Tests

```bash
python -m pytest tests/ -v
```

**89 tests — all passing.**

## Skills Demonstrated (Funding Circle JD alignment)

| Funding Circle Requirement | POC Pattern |
|---|---|
| dbt modular models (staging→mart) | Three-layer pipeline with `stage_loans_batch()` → `enrich_loan()` → `build_fact_loan_repayment()` |
| AWS S3, Athena, Glue | S3 source paths, `run_glue_quality_gate()` schema inference, Athena-style query patterns |
| Apache Airflow orchestration | `LendingAnalyticsDag` with task dependencies, SLA monitoring, `get_runnable_tasks()` |
| Data governance and quality | Column lineage, PII tagging, RBAC table contracts, `run_quality_contracts()` |
| Dimensional modelling | `FactLoanRepayment` + `DimBorrower` + `DimRiskBand` with surrogate keys |
| Self-serve analytics | `LendingPortfolioMetrics` as single source of truth for SME portfolio KPIs |
