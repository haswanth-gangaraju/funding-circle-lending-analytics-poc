"""
Tests for Funding Circle Lending Analytics POC — lending_pipeline.py
Covers staging, intermediate, mart, governance, Glue quality gates, Airflow DAG, and full pipeline.
"""

import pytest
from datetime import date

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from lending_pipeline import (
    # Enums
    LoanStatus, RiskBand, DataClassification, TaskStatus, TestResult,
    # Raw
    RawLoanRecord, RawRepaymentRecord,
    # Staging
    StagingLoan, StagingRepayment, stage_loan, stage_repayment,
    stage_loans_batch, stage_repayments_batch,
    # Intermediate
    IntermediateLoan, IntermediateLoanRepayment,
    enrich_loan, aggregate_repayments,
    _classify_risk_band, _normalise_status,
    # Mart dims
    DimBorrower, DimRiskBand, build_dim_borrower, build_dim_risk_band,
    # Mart fact
    FactLoanRepayment, build_fact_loan_repayment,
    # Governance
    FACT_LOAN_REPAYMENT_CONTRACT, TableContract, ColumnLineage,
    # Glue quality gate
    GlueSchemaInferenceResult, run_glue_quality_gate,
    REQUIRED_LOAN_COLUMNS, REQUIRED_REPAYMENT_COLUMNS,
    # Airflow
    DagTask, LendingAnalyticsDag, build_lending_analytics_dag,
    # Quality contracts
    DataQualityReport, run_quality_contracts,
    # Portfolio metrics
    LendingPortfolioMetrics, compute_portfolio_metrics,
    # Full pipeline
    LendingPipelineResult, build_lending_platform,
    # Sample data
    build_sample_loans, build_sample_repayments,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def raw_loan():
    return RawLoanRecord(
        "loan-001", "brw-001", " Patel's Grocery Ltd ", "retail",
        50000.0, 8.5, 36, "2023-06-01", "active", 25.0, 680,
    )


@pytest.fixture
def staged_loan(raw_loan):
    return stage_loan(raw_loan)


@pytest.fixture
def int_loan(staged_loan):
    return enrich_loan(staged_loan)


@pytest.fixture
def sample_loans():
    return build_sample_loans()


@pytest.fixture
def sample_repayments():
    return build_sample_repayments()


@pytest.fixture
def pipeline(sample_loans, sample_repayments):
    return build_lending_platform(sample_loans, sample_repayments)


# ---------------------------------------------------------------------------
# STAGING TESTS
# ---------------------------------------------------------------------------

class TestStagingLoans:
    def test_loan_id_uppercased_and_stripped(self, staged_loan):
        assert staged_loan.loan_id == "LOAN-001"

    def test_borrower_id_uppercased_and_stripped(self, staged_loan):
        assert staged_loan.borrower_id == "BRW-001"

    def test_business_name_stripped(self, staged_loan):
        assert staged_loan.business_name == "Patel's Grocery Ltd"

    def test_sector_lowercased(self, staged_loan):
        assert staged_loan.sector == "retail"

    def test_loan_amount_rounded(self, staged_loan):
        assert staged_loan.loan_amount_gbp == 50000.0

    def test_origination_date_parsed(self, staged_loan):
        assert staged_loan.origination_date == date(2023, 6, 1)

    def test_origination_date_none_on_missing(self):
        raw = RawLoanRecord("L1", "B1", "BizName", "retail", 10000.0, 5.0, 12, None, "active", 30.0, 650)
        staged = stage_loan(raw)
        assert staged.origination_date is None

    def test_stage_loans_batch_count(self, sample_loans):
        staged = stage_loans_batch(sample_loans)
        assert len(staged) == len(sample_loans)

    def test_source_file_s3_path(self, staged_loan):
        assert "s3://" in staged_loan._source_file


class TestStagingRepayments:
    def test_repayment_id_uppercased(self):
        raw = RawRepaymentRecord("rep-001", "loan-001", "2025-10-01", 1500.0, 1500.0, 30000.0, 0)
        staged = stage_repayment(raw)
        assert staged.repayment_id == "REP-001"

    def test_loan_id_uppercased(self):
        raw = RawRepaymentRecord("rep-001", "loan-001", "2025-10-01", 1500.0, 1500.0, 30000.0, 0)
        staged = stage_repayment(raw)
        assert staged.loan_id == "LOAN-001"

    def test_period_date_parsed(self):
        raw = RawRepaymentRecord("rep-001", "loan-001", "2025-10-01", 1500.0, 1500.0, 30000.0, 0)
        staged = stage_repayment(raw)
        assert staged.period_date == date(2025, 10, 1)

    def test_period_date_none_on_missing(self):
        raw = RawRepaymentRecord("rep-001", "loan-001", None, 1500.0, 1500.0, 30000.0, 0)
        staged = stage_repayment(raw)
        assert staged.period_date is None


# ---------------------------------------------------------------------------
# INTERMEDIATE — RISK BAND CLASSIFICATION
# ---------------------------------------------------------------------------

class TestRiskBandClassification:
    def test_score_0_is_band_a(self):
        assert _classify_risk_band(0) == RiskBand.A

    def test_score_20_is_band_a(self):
        assert _classify_risk_band(20) == RiskBand.A

    def test_score_21_is_band_b(self):
        assert _classify_risk_band(21) == RiskBand.B

    def test_score_40_is_band_b(self):
        assert _classify_risk_band(40) == RiskBand.B

    def test_score_41_is_band_c(self):
        assert _classify_risk_band(41) == RiskBand.C

    def test_score_60_is_band_c(self):
        assert _classify_risk_band(60) == RiskBand.C

    def test_score_61_is_band_d(self):
        assert _classify_risk_band(61) == RiskBand.D

    def test_score_80_is_band_d(self):
        assert _classify_risk_band(80) == RiskBand.D

    def test_score_81_is_band_e(self):
        assert _classify_risk_band(81) == RiskBand.E

    def test_score_100_is_band_e(self):
        assert _classify_risk_band(100) == RiskBand.E


# ---------------------------------------------------------------------------
# INTERMEDIATE — STATUS NORMALISATION
# ---------------------------------------------------------------------------

class TestStatusNormalisation:
    def test_active(self):
        assert _normalise_status("active") == LoanStatus.ACTIVE

    def test_originated(self):
        assert _normalise_status("originated") == LoanStatus.ORIGINATED

    def test_repaid(self):
        assert _normalise_status("repaid") == LoanStatus.REPAID

    def test_default(self):
        assert _normalise_status("default") == LoanStatus.DEFAULT

    def test_charged_off(self):
        assert _normalise_status("charged_off") == LoanStatus.CHARGED_OFF

    def test_unknown_defaults_to_active(self):
        assert _normalise_status("unknown_status") == LoanStatus.ACTIVE

    def test_case_insensitive(self):
        assert _normalise_status("ACTIVE") == LoanStatus.ACTIVE


# ---------------------------------------------------------------------------
# INTERMEDIATE — LOAN ENRICHMENT
# ---------------------------------------------------------------------------

class TestLoanEnrichment:
    def test_risk_band_set(self, int_loan):
        assert int_loan.risk_band == RiskBand.B   # score=25

    def test_loan_status_set(self, int_loan):
        assert int_loan.loan_status == LoanStatus.ACTIVE

    def test_monthly_payment_computed(self, int_loan):
        # 50000 / 36 = 1388.89
        assert int_loan.monthly_payment_gbp == pytest.approx(50000 / 36, abs=0.01)

    def test_total_scheduled_consistent(self, int_loan):
        assert int_loan.total_scheduled_repayment_gbp == pytest.approx(
            int_loan.monthly_payment_gbp * int_loan.term_months, abs=0.1
        )

    def test_zero_term_months_does_not_raise(self):
        raw = RawLoanRecord("L1", "B1", "Biz", "retail", 10000.0, 5.0, 0, "2023-01-01", "active", 30.0, 650)
        staged = stage_loan(raw)
        int_l = enrich_loan(staged)
        assert int_l.monthly_payment_gbp == 0.0


# ---------------------------------------------------------------------------
# INTERMEDIATE — REPAYMENT AGGREGATION
# ---------------------------------------------------------------------------

class TestRepaymentAggregation:
    def test_aggregate_repayments_for_known_loan(self):
        repayments = [
            StagingRepayment("R1", "LOAN-A", date(2025, 10, 1), 1000.0, 1000.0, 3000.0, 0),
            StagingRepayment("R2", "LOAN-A", date(2025, 11, 1), 1000.0, 1000.0, 2000.0, 0),
            StagingRepayment("R3", "LOAN-A", date(2025, 12, 1), 1000.0, 1000.0, 1000.0, 0),
        ]
        agg = aggregate_repayments("LOAN-A", repayments)
        assert agg.loan_id == "LOAN-A"
        assert agg.total_scheduled_gbp == pytest.approx(3000.0)
        assert agg.total_actual_gbp == pytest.approx(3000.0)
        assert agg.repayment_rate_pct == pytest.approx(100.0)
        assert agg.latest_balance_gbp == 1000.0
        assert agg.payment_count == 3
        assert agg.missed_payments == 0

    def test_aggregate_missed_payments(self):
        repayments = [
            StagingRepayment("R1", "LOAN-B", date(2025, 10, 1), 1000.0, 500.0, 5000.0, 15),
            StagingRepayment("R2", "LOAN-B", date(2025, 11, 1), 1000.0, 400.0, 4600.0, 30),
        ]
        agg = aggregate_repayments("LOAN-B", repayments)
        assert agg.missed_payments == 2
        assert agg.max_days_overdue == 30

    def test_aggregate_no_repayments_returns_zeros(self):
        agg = aggregate_repayments("LOAN-NONE", [])
        assert agg.total_scheduled_gbp == 0.0
        assert agg.total_actual_gbp == 0.0
        assert agg.payment_count == 0

    def test_partial_repayment_rate_below_100(self):
        repayments = [
            StagingRepayment("R1", "LOAN-C", date(2025, 10, 1), 1000.0, 600.0, 4400.0, 20),
        ]
        agg = aggregate_repayments("LOAN-C", repayments)
        assert agg.repayment_rate_pct == pytest.approx(60.0)


# ---------------------------------------------------------------------------
# DIMENSION TABLE TESTS
# ---------------------------------------------------------------------------

class TestDimensions:
    def test_dim_borrower_surrogate_key_deterministic(self, int_loan):
        d1 = build_dim_borrower(int_loan)
        d2 = build_dim_borrower(int_loan)
        assert d1.borrower_key == d2.borrower_key

    def test_dim_borrower_fields(self, int_loan):
        dim = build_dim_borrower(int_loan)
        assert dim.borrower_id == int_loan.borrower_id
        assert dim.business_name == int_loan.business_name

    def test_dim_risk_band_a_not_high_risk(self):
        dim = build_dim_risk_band(RiskBand.A)
        assert dim.is_high_risk is False

    def test_dim_risk_band_d_is_high_risk(self):
        dim = build_dim_risk_band(RiskBand.D)
        assert dim.is_high_risk is True

    def test_dim_risk_band_e_is_high_risk(self):
        dim = build_dim_risk_band(RiskBand.E)
        assert dim.is_high_risk is True

    def test_dim_risk_band_label_populated(self):
        dim = build_dim_risk_band(RiskBand.B)
        assert "Low Risk" in dim.band_label


# ---------------------------------------------------------------------------
# GOVERNANCE / CONTRACT TESTS
# ---------------------------------------------------------------------------

class TestGovernanceContracts:
    def test_contract_sensitive_columns_identified(self):
        sensitive = FACT_LOAN_REPAYMENT_CONTRACT.sensitive_columns()
        assert "borrower_key" in sensitive

    def test_contract_pii_columns_identified(self):
        pii_cols = FACT_LOAN_REPAYMENT_CONTRACT.pii_columns()
        assert "borrower_key" in pii_cols

    def test_contract_required_roles_include_analyst(self):
        assert "analyst" in FACT_LOAN_REPAYMENT_CONTRACT.required_roles

    def test_contract_table_name(self):
        assert FACT_LOAN_REPAYMENT_CONTRACT.table_name == "fact_loan_repayment"

    def test_contract_layer_is_mart(self):
        assert FACT_LOAN_REPAYMENT_CONTRACT.layer == "mart"


# ---------------------------------------------------------------------------
# GLUE QUALITY GATE TESTS
# ---------------------------------------------------------------------------

class TestGlueQualityGate:
    def test_passes_when_all_required_columns_present(self):
        result = run_glue_quality_gate(
            "loans", "s3://fc/loans/",
            list(REQUIRED_LOAN_COLUMNS) + ["extra_col"],
            1000,
            {col: 0 for col in REQUIRED_LOAN_COLUMNS},
            REQUIRED_LOAN_COLUMNS,
        )
        assert result.passed_quality_gate is True
        assert result.failure_reasons == []

    def test_fails_on_missing_required_column(self):
        incomplete = list(REQUIRED_LOAN_COLUMNS - {"loan_id"})
        result = run_glue_quality_gate(
            "loans", "s3://fc/loans/",
            incomplete, 1000, {}, REQUIRED_LOAN_COLUMNS,
        )
        assert result.passed_quality_gate is False
        assert any("Missing" in r for r in result.failure_reasons)

    def test_fails_on_zero_row_count(self):
        result = run_glue_quality_gate(
            "loans", "s3://fc/loans/",
            list(REQUIRED_LOAN_COLUMNS), 0, {}, REQUIRED_LOAN_COLUMNS,
        )
        assert result.passed_quality_gate is False
        assert any("0 rows" in r for r in result.failure_reasons)

    def test_fails_on_high_null_pct_in_required_column(self):
        result = run_glue_quality_gate(
            "loans", "s3://fc/loans/",
            list(REQUIRED_LOAN_COLUMNS),
            row_count=100,
            null_counts={"loan_id": 20},   # 20% nulls on required col
            required_columns=REQUIRED_LOAN_COLUMNS,
            max_null_pct=5.0,
        )
        assert result.passed_quality_gate is False

    def test_passes_with_nulls_below_threshold(self):
        result = run_glue_quality_gate(
            "loans", "s3://fc/loans/",
            list(REQUIRED_LOAN_COLUMNS),
            row_count=100,
            null_counts={"loan_id": 3},   # 3% — below 5% threshold
            required_columns=REQUIRED_LOAN_COLUMNS,
            max_null_pct=5.0,
        )
        assert result.passed_quality_gate is True


# ---------------------------------------------------------------------------
# AIRFLOW DAG TESTS
# ---------------------------------------------------------------------------

class TestAirflowDag:
    def test_dag_has_expected_tasks(self):
        dag = build_lending_analytics_dag()
        expected_tasks = {
            "glue_ingest_loans", "glue_ingest_repayments",
            "athena_validate_schemas", "dbt_staging_models",
            "dbt_intermediate_models", "dbt_mart_models",
            "dbt_quality_tests", "notify_stakeholders",
        }
        assert set(dag.tasks.keys()) == expected_tasks

    def test_initial_runnable_tasks_are_source_tasks(self):
        dag = build_lending_analytics_dag()
        runnable = set(dag.get_runnable_tasks())
        assert "glue_ingest_loans" in runnable
        assert "glue_ingest_repayments" in runnable

    def test_downstream_not_runnable_before_upstream_success(self):
        dag = build_lending_analytics_dag()
        runnable = dag.get_runnable_tasks()
        assert "dbt_staging_models" not in runnable

    def test_downstream_becomes_runnable_after_upstreams_succeed(self):
        dag = build_lending_analytics_dag()
        dag.tasks["glue_ingest_loans"].mark_success(300)
        dag.tasks["glue_ingest_repayments"].mark_success(280)
        runnable = dag.get_runnable_tasks()
        assert "athena_validate_schemas" in runnable

    def test_dag_not_complete_initially(self):
        dag = build_lending_analytics_dag()
        assert dag.all_complete() is False

    def test_dag_complete_when_all_succeed(self):
        dag = build_lending_analytics_dag()
        for task in dag.tasks.values():
            task.mark_success(60)
        assert dag.all_complete() is True

    def test_has_failures_after_task_failure(self):
        dag = build_lending_analytics_dag()
        dag.tasks["glue_ingest_loans"].mark_failed()
        assert dag.has_failures() is True

    def test_sla_breach_detected(self):
        dag = build_lending_analytics_dag()
        # SLA is 15 minutes = 900 seconds; breach if execution > SLA
        dag.tasks["glue_ingest_loans"].mark_success(execution_seconds=1000)
        assert "glue_ingest_loans" in dag.sla_breaches()

    def test_no_sla_breach_within_limit(self):
        dag = build_lending_analytics_dag()
        dag.tasks["glue_ingest_loans"].mark_success(execution_seconds=60)
        assert "glue_ingest_loans" not in dag.sla_breaches()

    def test_dag_has_no_failures_initially(self):
        dag = build_lending_analytics_dag()
        assert dag.has_failures() is False


# ---------------------------------------------------------------------------
# DATA QUALITY CONTRACT TESTS
# ---------------------------------------------------------------------------

class TestDataQualityContracts:
    def test_all_pass_on_clean_pipeline(self, pipeline):
        assert pipeline.quality_report.all_pass, \
            f"Failed: {[(t.test_name, t.column, t.message) for t in pipeline.quality_report.failures()]}"

    def test_failure_count_zero_on_clean_data(self, pipeline):
        assert pipeline.quality_report.failure_count == 0

    def test_not_null_detects_null(self):
        from lending_pipeline import _test_not_null
        rows = [type('r', (), {'loan_id': None})()]
        result = _test_not_null(rows, lambda r: r.loan_id, "loan_id", "staging")
        assert result.result == TestResult.FAIL

    def test_unique_detects_duplicate(self):
        from lending_pipeline import _test_unique
        rows = [
            type('r', (), {'loan_id': 'X'})(),
            type('r', (), {'loan_id': 'X'})(),
        ]
        result = _test_unique(rows, lambda r: r.loan_id, "loan_id", "staging")
        assert result.result == TestResult.FAIL

    def test_range_detects_out_of_range(self):
        from lending_pipeline import _test_range
        rows = [type('r', (), {'risk_score': 150.0})()]
        result = _test_range(rows, lambda r: r.risk_score, "risk_score", "staging", 0, 100)
        assert result.result == TestResult.FAIL

    def test_referential_integrity_detects_orphan(self):
        from lending_pipeline import _test_referential_integrity
        fact = type('f', (), {'borrower_key': 'deadbeef', 'risk_band_key': 'xxx'})()
        result = _test_referential_integrity([fact], {'other_key'}, lambda f: f.borrower_key, "borrower_key")
        assert result.result == TestResult.FAIL

    def test_report_all_pass(self):
        from lending_pipeline import QualityTestResult, DataQualityReport
        report = DataQualityReport(tests=[
            QualityTestResult("not_null", "staging", "col", TestResult.PASS, 0, "OK"),
        ])
        assert report.all_pass is True


# ---------------------------------------------------------------------------
# PORTFOLIO METRICS TESTS
# ---------------------------------------------------------------------------

class TestPortfolioMetrics:
    def test_empty_facts_returns_zero_metrics(self):
        metrics = compute_portfolio_metrics([], {})
        assert metrics.total_loans == 0

    def test_total_loans_matches_fact_count(self, pipeline):
        assert pipeline.portfolio_metrics.total_loans == len(pipeline.facts)

    def test_total_origination_positive(self, pipeline):
        assert pipeline.portfolio_metrics.total_origination_gbp > 0

    def test_default_count_correct(self, pipeline):
        expected_defaults = sum(1 for f in pipeline.facts if f.loan_status == LoanStatus.DEFAULT)
        assert pipeline.portfolio_metrics.default_count == expected_defaults

    def test_default_rate_pct_consistent(self, pipeline):
        m = pipeline.portfolio_metrics
        if m.total_loans > 0:
            expected = round(m.default_count / m.total_loans * 100, 2)
            assert m.default_rate_pct == pytest.approx(expected, abs=0.01)

    def test_risk_band_breakdown_covers_all_facts(self, pipeline):
        total_in_bands = sum(pipeline.portfolio_metrics.risk_band_breakdown.values())
        assert total_in_bands == pipeline.portfolio_metrics.total_loans

    def test_overdue_30_plus_count(self, pipeline):
        expected = sum(1 for f in pipeline.facts if f.max_days_overdue >= 30)
        assert pipeline.portfolio_metrics.overdue_30_plus_count == expected


# ---------------------------------------------------------------------------
# FULL PIPELINE TESTS
# ---------------------------------------------------------------------------

class TestFullPipeline:
    def test_staged_loans_count_matches_input(self, pipeline, sample_loans):
        assert len(pipeline.staged_loans) == len(sample_loans)

    def test_staged_repayments_count_matches_input(self, pipeline, sample_repayments):
        assert len(pipeline.staged_repayments) == len(sample_repayments)

    def test_int_loans_count_matches_input(self, pipeline, sample_loans):
        assert len(pipeline.int_loans) == len(sample_loans)

    def test_facts_count_matches_loans(self, pipeline, sample_loans):
        assert len(pipeline.facts) == len(sample_loans)

    def test_all_fact_borrower_keys_in_dim(self, pipeline):
        bk = set(pipeline.dim_borrowers.keys())
        for f in pipeline.facts:
            assert f.borrower_key in bk

    def test_all_fact_risk_band_keys_in_dim(self, pipeline):
        rk = set(pipeline.dim_risk_bands.keys())
        for f in pipeline.facts:
            assert f.risk_band_key in rk

    def test_sample_data_has_defaults(self, pipeline):
        # LOAN-004 has status='default' in sample data
        assert pipeline.portfolio_metrics.default_count >= 1

    def test_sample_data_has_overdue_loans(self, pipeline):
        # LOAN-004 and LOAN-007 have overdue > 30 in sample data
        assert pipeline.portfolio_metrics.overdue_30_plus_count >= 1

    def test_empty_pipeline_produces_zero_metrics(self):
        result = build_lending_platform([], [])
        assert result.portfolio_metrics.total_loans == 0
        assert result.quality_report.all_pass

    def test_pipeline_quality_report_tests_positive_count(self, pipeline):
        assert len(pipeline.quality_report.tests) > 0
