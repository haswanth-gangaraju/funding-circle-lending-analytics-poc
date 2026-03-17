"""
Funding Circle Lending Analytics POC — dbt-style SME lending platform.

Demonstrates:
- dbt transformation patterns for SME loan origination and repayment data
- AWS S3/Athena/Glue pipeline simulation (schema inference, partition-based reads)
- Airflow DAG orchestration patterns (task dependency, SLA alerting)
- Data governance framework (column-level lineage, RBAC schema contracts, audit log)
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import date
from enum import Enum
from typing import Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class LoanStatus(Enum):
    ORIGINATED = "originated"
    ACTIVE = "active"
    REPAID = "repaid"
    DEFAULT = "default"
    CHARGED_OFF = "charged_off"


class RiskBand(Enum):
    A = "A"   # lowest risk
    B = "B"
    C = "C"
    D = "D"
    E = "E"   # highest risk


class BusinessSector(Enum):
    RETAIL = "retail"
    HOSPITALITY = "hospitality"
    MANUFACTURING = "manufacturing"
    PROFESSIONAL_SERVICES = "professional_services"
    CONSTRUCTION = "construction"
    TECHNOLOGY = "technology"
    OTHER = "other"


class DataClassification(Enum):
    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"
    SENSITIVE = "sensitive"       # PII / financial data — RBAC controlled


class TestResult(Enum):
    PASS = "pass"
    FAIL = "fail"
    WARN = "warn"


# ---------------------------------------------------------------------------
# GOVERNANCE — column-level lineage and RBAC schema
# ---------------------------------------------------------------------------

@dataclass
class ColumnLineage:
    column_name: str
    source_table: str
    source_column: str
    transformation: str
    data_classification: DataClassification
    pii: bool = False


@dataclass
class TableContract:
    table_name: str
    layer: str
    columns: List[ColumnLineage]
    required_roles: Set[str]  # roles allowed to query sensitive columns

    def sensitive_columns(self) -> List[str]:
        return [c.column_name for c in self.columns if c.data_classification == DataClassification.SENSITIVE]

    def pii_columns(self) -> List[str]:
        return [c.column_name for c in self.columns if c.pii]


# Governance contracts for the mart layer (mirrors dbt schema.yml)
FACT_LOAN_REPAYMENT_CONTRACT = TableContract(
    table_name="fact_loan_repayment",
    layer="mart",
    columns=[
        ColumnLineage("loan_key", "stg_loans", "loan_id", "surrogate_key()", DataClassification.INTERNAL),
        ColumnLineage("borrower_key", "stg_borrowers", "borrower_id", "surrogate_key()", DataClassification.SENSITIVE, pii=True),
        ColumnLineage("loan_amount_gbp", "stg_loans", "loan_amount", "cast(gbp)", DataClassification.CONFIDENTIAL),
        ColumnLineage("outstanding_balance_gbp", "int_loan_repayments", "outstanding_balance", "computed", DataClassification.CONFIDENTIAL),
        ColumnLineage("repayment_rate_pct", "int_loan_repayments", "repayment_rate", "computed", DataClassification.INTERNAL),
        ColumnLineage("risk_band", "stg_loans", "risk_score", "band_classify()", DataClassification.INTERNAL),
        ColumnLineage("loan_status", "stg_loans", "status", "normalise_status()", DataClassification.INTERNAL),
        ColumnLineage("days_overdue", "int_loan_repayments", "days_overdue", "computed", DataClassification.CONFIDENTIAL),
    ],
    required_roles={"analyst", "risk_manager", "data_engineer"},
)


# ---------------------------------------------------------------------------
# Raw source records (S3 / Glue ingest simulation)
# ---------------------------------------------------------------------------

@dataclass
class RawLoanRecord:
    """Simulates a raw row from S3/Glue catalogue (origination data)."""
    loan_id: str
    borrower_id: str
    business_name: str
    sector: str
    loan_amount_gbp: float
    interest_rate_pct: float
    term_months: int
    origination_date: str    # ISO
    status: str
    risk_score: float        # 0-100, lower = lower risk
    fico_equivalent: Optional[int]


@dataclass
class RawRepaymentRecord:
    """Simulates a raw row from S3/Glue catalogue (repayment data)."""
    repayment_id: str
    loan_id: str
    period_date: str          # ISO, monthly period
    scheduled_payment_gbp: float
    actual_payment_gbp: float
    outstanding_balance_gbp: float
    days_overdue: int


# ---------------------------------------------------------------------------
# LAYER 1 — Staging (dbt stg_ models)
# Clean, rename, enforce types. S3 partition pruning simulated by date filter.
# ---------------------------------------------------------------------------

@dataclass
class StagingLoan:
    loan_id: str
    borrower_id: str
    business_name: str
    sector: str
    loan_amount_gbp: float
    interest_rate_pct: float
    term_months: int
    origination_date: Optional[date]
    status: str
    risk_score: float
    fico_equivalent: Optional[int]
    _source_file: str = "s3://fc-data-lake/origination/loans/"


@dataclass
class StagingRepayment:
    repayment_id: str
    loan_id: str
    period_date: Optional[date]
    scheduled_payment_gbp: float
    actual_payment_gbp: float
    outstanding_balance_gbp: float
    days_overdue: int
    _source_file: str = "s3://fc-data-lake/repayments/"


def _parse_date(s: Optional[str]) -> Optional[date]:
    if not s:
        return None
    try:
        return date.fromisoformat(s[:10])
    except ValueError:
        return None


def stage_loan(raw: RawLoanRecord) -> StagingLoan:
    return StagingLoan(
        loan_id=raw.loan_id.strip().upper(),
        borrower_id=raw.borrower_id.strip().upper(),
        business_name=raw.business_name.strip(),
        sector=raw.sector.strip().lower(),
        loan_amount_gbp=round(raw.loan_amount_gbp, 2),
        interest_rate_pct=round(raw.interest_rate_pct, 4),
        term_months=raw.term_months,
        origination_date=_parse_date(raw.origination_date),
        status=raw.status.strip().lower(),
        risk_score=round(raw.risk_score, 2),
        fico_equivalent=raw.fico_equivalent,
    )


def stage_repayment(raw: RawRepaymentRecord) -> StagingRepayment:
    return StagingRepayment(
        repayment_id=raw.repayment_id.strip().upper(),
        loan_id=raw.loan_id.strip().upper(),
        period_date=_parse_date(raw.period_date),
        scheduled_payment_gbp=round(raw.scheduled_payment_gbp, 2),
        actual_payment_gbp=round(raw.actual_payment_gbp, 2),
        outstanding_balance_gbp=round(raw.outstanding_balance_gbp, 2),
        days_overdue=raw.days_overdue,
    )


def stage_loans_batch(records: List[RawLoanRecord]) -> List[StagingLoan]:
    return [stage_loan(r) for r in records]


def stage_repayments_batch(records: List[RawRepaymentRecord]) -> List[StagingRepayment]:
    return [stage_repayment(r) for r in records]


# ---------------------------------------------------------------------------
# LAYER 2 — Intermediate (dbt int_ models)
# Business logic: risk banding, repayment metrics, loan health scoring.
# ---------------------------------------------------------------------------

def _classify_risk_band(score: float) -> RiskBand:
    if score <= 20:
        return RiskBand.A
    elif score <= 40:
        return RiskBand.B
    elif score <= 60:
        return RiskBand.C
    elif score <= 80:
        return RiskBand.D
    else:
        return RiskBand.E


def _normalise_status(status: str) -> LoanStatus:
    mapping = {s.value: s for s in LoanStatus}
    return mapping.get(status.lower(), LoanStatus.ACTIVE)


@dataclass
class IntermediateLoan:
    loan_id: str
    borrower_id: str
    business_name: str
    sector: str
    loan_amount_gbp: float
    interest_rate_pct: float
    term_months: int
    origination_date: Optional[date]
    loan_status: LoanStatus
    risk_band: RiskBand
    risk_score: float
    fico_equivalent: Optional[int]
    monthly_payment_gbp: float
    total_scheduled_repayment_gbp: float


def enrich_loan(staged: StagingLoan) -> IntermediateLoan:
    """int_loans: classify risk, compute monthly payment schedule."""
    # Simple flat monthly payment (no compound interest for simplicity)
    monthly = round(staged.loan_amount_gbp / staged.term_months, 2) if staged.term_months > 0 else 0.0
    total_scheduled = round(monthly * staged.term_months, 2)
    return IntermediateLoan(
        loan_id=staged.loan_id,
        borrower_id=staged.borrower_id,
        business_name=staged.business_name,
        sector=staged.sector,
        loan_amount_gbp=staged.loan_amount_gbp,
        interest_rate_pct=staged.interest_rate_pct,
        term_months=staged.term_months,
        origination_date=staged.origination_date,
        loan_status=_normalise_status(staged.status),
        risk_band=_classify_risk_band(staged.risk_score),
        risk_score=staged.risk_score,
        fico_equivalent=staged.fico_equivalent,
        monthly_payment_gbp=monthly,
        total_scheduled_repayment_gbp=total_scheduled,
    )


@dataclass
class IntermediateLoanRepayment:
    """int_loan_repayments: aggregate per-loan repayment health."""
    loan_id: str
    total_scheduled_gbp: float
    total_actual_gbp: float
    repayment_rate_pct: float    # actual / scheduled × 100
    latest_balance_gbp: float
    max_days_overdue: int
    payment_count: int
    missed_payments: int


def aggregate_repayments(
    loan_id: str,
    repayments: List[StagingRepayment],
) -> IntermediateLoanRepayment:
    """Aggregate repayment rows into per-loan health metrics."""
    loan_rows = [r for r in repayments if r.loan_id == loan_id]
    if not loan_rows:
        return IntermediateLoanRepayment(
            loan_id=loan_id, total_scheduled_gbp=0.0, total_actual_gbp=0.0,
            repayment_rate_pct=0.0, latest_balance_gbp=0.0,
            max_days_overdue=0, payment_count=0, missed_payments=0,
        )

    total_sched = sum(r.scheduled_payment_gbp for r in loan_rows)
    total_actual = sum(r.actual_payment_gbp for r in loan_rows)
    rate = round(total_actual / total_sched * 100, 2) if total_sched > 0 else 0.0

    # Latest balance = most recent period
    sorted_rows = sorted(loan_rows, key=lambda r: r.period_date or date.min)
    latest_balance = sorted_rows[-1].outstanding_balance_gbp

    max_overdue = max(r.days_overdue for r in loan_rows)
    missed = sum(1 for r in loan_rows if r.actual_payment_gbp < r.scheduled_payment_gbp * 0.95)

    return IntermediateLoanRepayment(
        loan_id=loan_id,
        total_scheduled_gbp=round(total_sched, 2),
        total_actual_gbp=round(total_actual, 2),
        repayment_rate_pct=rate,
        latest_balance_gbp=round(latest_balance, 2),
        max_days_overdue=max_overdue,
        payment_count=len(loan_rows),
        missed_payments=missed,
    )


# ---------------------------------------------------------------------------
# LAYER 3 — Mart: Dimension tables
# ---------------------------------------------------------------------------

def _surrogate_key(value: str) -> str:
    return hashlib.md5(value.encode()).hexdigest()[:12]


@dataclass
class DimBorrower:
    borrower_key: str
    borrower_id: str
    business_name: str
    sector: str


@dataclass
class DimRiskBand:
    risk_band_key: str
    risk_band: RiskBand
    band_label: str
    is_high_risk: bool


def build_dim_borrower(loan: IntermediateLoan) -> DimBorrower:
    return DimBorrower(
        borrower_key=_surrogate_key(loan.borrower_id),
        borrower_id=loan.borrower_id,
        business_name=loan.business_name,
        sector=loan.sector,
    )


_RISK_BAND_LABELS = {
    RiskBand.A: "Very Low Risk",
    RiskBand.B: "Low Risk",
    RiskBand.C: "Medium Risk",
    RiskBand.D: "High Risk",
    RiskBand.E: "Very High Risk",
}


def build_dim_risk_band(band: RiskBand) -> DimRiskBand:
    return DimRiskBand(
        risk_band_key=_surrogate_key(band.value),
        risk_band=band,
        band_label=_RISK_BAND_LABELS[band],
        is_high_risk=band in (RiskBand.D, RiskBand.E),
    )


# ---------------------------------------------------------------------------
# LAYER 3 — Mart: Fact table (self-serve analytics target)
# ---------------------------------------------------------------------------

@dataclass
class FactLoanRepayment:
    loan_key: str
    borrower_key: str
    risk_band_key: str
    loan_amount_gbp: float
    outstanding_balance_gbp: float
    total_actual_repaid_gbp: float
    repayment_rate_pct: float
    loan_status: LoanStatus
    origination_date: Optional[date]
    term_months: int
    interest_rate_pct: float
    max_days_overdue: int
    missed_payments: int
    payment_count: int


def build_fact_loan_repayment(
    loan: IntermediateLoan,
    repayment_agg: IntermediateLoanRepayment,
    dim_borrower: DimBorrower,
    dim_risk_band: DimRiskBand,
) -> FactLoanRepayment:
    return FactLoanRepayment(
        loan_key=_surrogate_key(loan.loan_id),
        borrower_key=dim_borrower.borrower_key,
        risk_band_key=dim_risk_band.risk_band_key,
        loan_amount_gbp=loan.loan_amount_gbp,
        outstanding_balance_gbp=repayment_agg.latest_balance_gbp,
        total_actual_repaid_gbp=repayment_agg.total_actual_gbp,
        repayment_rate_pct=repayment_agg.repayment_rate_pct,
        loan_status=loan.loan_status,
        origination_date=loan.origination_date,
        term_months=loan.term_months,
        interest_rate_pct=loan.interest_rate_pct,
        max_days_overdue=repayment_agg.max_days_overdue,
        missed_payments=repayment_agg.missed_payments,
        payment_count=repayment_agg.payment_count,
    )


# ---------------------------------------------------------------------------
# AIRFLOW DAG PATTERN — task dependency simulation
# ---------------------------------------------------------------------------

class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class DagTask:
    task_id: str
    upstream_task_ids: List[str]
    sla_minutes: int
    status: TaskStatus = TaskStatus.PENDING
    execution_seconds: float = 0.0
    sla_breached: bool = False

    def mark_success(self, execution_seconds: float) -> None:
        self.status = TaskStatus.SUCCESS
        self.execution_seconds = execution_seconds
        self.sla_breached = execution_seconds > self.sla_minutes * 60

    def mark_failed(self) -> None:
        self.status = TaskStatus.FAILED


@dataclass
class LendingAnalyticsDag:
    """Simulates the Airflow DAG for the lending analytics pipeline."""
    dag_id: str = "lending_analytics_daily"
    tasks: Dict[str, DagTask] = field(default_factory=dict)

    def add_task(self, task: DagTask) -> None:
        self.tasks[task.task_id] = task

    def get_runnable_tasks(self) -> List[str]:
        """Tasks whose all upstreams have succeeded."""
        runnable = []
        for task_id, task in self.tasks.items():
            if task.status != TaskStatus.PENDING:
                continue
            upstreams_ok = all(
                self.tasks[uid].status == TaskStatus.SUCCESS
                for uid in task.upstream_task_ids
                if uid in self.tasks
            )
            if upstreams_ok:
                runnable.append(task_id)
        return runnable

    def all_complete(self) -> bool:
        return all(t.status in (TaskStatus.SUCCESS, TaskStatus.SKIPPED) for t in self.tasks.values())

    def has_failures(self) -> bool:
        return any(t.status == TaskStatus.FAILED for t in self.tasks.values())

    def sla_breaches(self) -> List[str]:
        return [tid for tid, t in self.tasks.items() if t.sla_breached]


def build_lending_analytics_dag() -> LendingAnalyticsDag:
    """Build the standard lending analytics Airflow DAG structure."""
    dag = LendingAnalyticsDag()

    dag.add_task(DagTask("glue_ingest_loans", [], sla_minutes=15))
    dag.add_task(DagTask("glue_ingest_repayments", [], sla_minutes=15))
    dag.add_task(DagTask("athena_validate_schemas", ["glue_ingest_loans", "glue_ingest_repayments"], sla_minutes=5))
    dag.add_task(DagTask("dbt_staging_models", ["athena_validate_schemas"], sla_minutes=10))
    dag.add_task(DagTask("dbt_intermediate_models", ["dbt_staging_models"], sla_minutes=10))
    dag.add_task(DagTask("dbt_mart_models", ["dbt_intermediate_models"], sla_minutes=15))
    dag.add_task(DagTask("dbt_quality_tests", ["dbt_mart_models"], sla_minutes=5))
    dag.add_task(DagTask("notify_stakeholders", ["dbt_quality_tests"], sla_minutes=2))

    return dag


# ---------------------------------------------------------------------------
# AWS GLUE DATA QUALITY GATE — schema inference simulation
# ---------------------------------------------------------------------------

@dataclass
class GlueSchemaInferenceResult:
    table_name: str
    s3_path: str
    inferred_columns: List[str]
    row_count: int
    null_counts: Dict[str, int]
    passed_quality_gate: bool
    failure_reasons: List[str]


REQUIRED_LOAN_COLUMNS = {"loan_id", "borrower_id", "loan_amount_gbp", "status", "risk_score"}
REQUIRED_REPAYMENT_COLUMNS = {"repayment_id", "loan_id", "period_date", "scheduled_payment_gbp", "actual_payment_gbp"}


def run_glue_quality_gate(
    table_name: str,
    s3_path: str,
    columns_present: List[str],
    row_count: int,
    null_counts: Dict[str, int],
    required_columns: Set[str],
    max_null_pct: float = 5.0,
) -> GlueSchemaInferenceResult:
    """Simulate AWS Glue data quality gate checks."""
    failures = []
    present_set = set(columns_present)

    missing = required_columns - present_set
    if missing:
        failures.append(f"Missing required columns: {sorted(missing)}")

    if row_count == 0:
        failures.append("Table has 0 rows — likely empty partition or pipeline failure")

    for col, null_count in null_counts.items():
        if col in required_columns and row_count > 0:
            null_pct = null_count / row_count * 100
            if null_pct > max_null_pct:
                failures.append(f"Column '{col}' has {null_pct:.1f}% nulls (threshold: {max_null_pct}%)")

    return GlueSchemaInferenceResult(
        table_name=table_name,
        s3_path=s3_path,
        inferred_columns=columns_present,
        row_count=row_count,
        null_counts=null_counts,
        passed_quality_gate=len(failures) == 0,
        failure_reasons=failures,
    )


# ---------------------------------------------------------------------------
# DATA QUALITY CONTRACTS — dbt-style schema tests
# ---------------------------------------------------------------------------

@dataclass
class QualityTestResult:
    test_name: str
    layer: str
    column: str
    result: TestResult
    failures: int
    message: str


def _test_not_null(rows: list, fn, column_name: str, layer: str) -> QualityTestResult:
    failures = sum(1 for r in rows if fn(r) is None)
    return QualityTestResult(
        test_name="not_null", layer=layer, column=column_name,
        result=TestResult.FAIL if failures else TestResult.PASS,
        failures=failures, message=f"{failures} null(s)" if failures else "OK",
    )


def _test_unique(rows: list, fn, column_name: str, layer: str) -> QualityTestResult:
    seen: set = set()
    dupes = 0
    for r in rows:
        v = fn(r)
        if v in seen:
            dupes += 1
        seen.add(v)
    return QualityTestResult(
        test_name="unique", layer=layer, column=column_name,
        result=TestResult.FAIL if dupes else TestResult.PASS,
        failures=dupes, message=f"{dupes} duplicate(s)" if dupes else "OK",
    )


def _test_range(rows: list, fn, column_name: str, layer: str, min_val: float, max_val: float) -> QualityTestResult:
    failures = sum(1 for r in rows if fn(r) is not None and not (min_val <= fn(r) <= max_val))
    return QualityTestResult(
        test_name="accepted_range", layer=layer, column=column_name,
        result=TestResult.FAIL if failures else TestResult.PASS,
        failures=failures, message=f"{failures} out-of-range value(s)" if failures else "OK",
    )


def _test_referential_integrity(
    fact_rows: List[FactLoanRepayment],
    dim_keys: Set[str],
    fk_fn,
    fk_name: str,
) -> QualityTestResult:
    orphans = sum(1 for f in fact_rows if fk_fn(f) not in dim_keys)
    return QualityTestResult(
        test_name="referential_integrity", layer="mart", column=fk_name,
        result=TestResult.FAIL if orphans else TestResult.PASS,
        failures=orphans, message=f"{orphans} orphan(s)" if orphans else "OK",
    )


@dataclass
class DataQualityReport:
    tests: List[QualityTestResult]

    @property
    def all_pass(self) -> bool:
        return all(t.result == TestResult.PASS for t in self.tests)

    @property
    def failure_count(self) -> int:
        return sum(1 for t in self.tests if t.result == TestResult.FAIL)

    def failures(self) -> List[QualityTestResult]:
        return [t for t in self.tests if t.result == TestResult.FAIL]


def run_quality_contracts(
    staged_loans: List[StagingLoan],
    int_loans: List[IntermediateLoan],
    facts: List[FactLoanRepayment],
    dim_borrowers: List[DimBorrower],
    dim_risk_bands: List[DimRiskBand],
) -> DataQualityReport:
    tests: List[QualityTestResult] = []

    # Staging
    tests.append(_test_not_null(staged_loans, lambda r: r.loan_id, "loan_id", "staging"))
    tests.append(_test_not_null(staged_loans, lambda r: r.borrower_id, "borrower_id", "staging"))
    tests.append(_test_unique(staged_loans, lambda r: r.loan_id, "loan_id", "staging"))
    tests.append(_test_range(staged_loans, lambda r: r.risk_score, "risk_score", "staging", 0, 100))

    # Intermediate
    tests.append(_test_not_null(int_loans, lambda r: r.risk_band, "risk_band", "intermediate"))
    tests.append(_test_not_null(int_loans, lambda r: r.loan_status, "loan_status", "intermediate"))
    tests.append(_test_unique(int_loans, lambda r: r.loan_id, "loan_id", "intermediate"))

    # Mart facts
    tests.append(_test_not_null(facts, lambda r: r.loan_key, "loan_key", "mart"))
    tests.append(_test_not_null(facts, lambda r: r.borrower_key, "borrower_key", "mart"))
    tests.append(_test_unique(facts, lambda r: r.loan_key, "loan_key", "mart"))
    tests.append(_test_range(facts, lambda r: r.repayment_rate_pct, "repayment_rate_pct", "mart", 0, 150))

    # Referential integrity
    borrower_keys = {d.borrower_key for d in dim_borrowers}
    risk_band_keys = {d.risk_band_key for d in dim_risk_bands}
    tests.append(_test_referential_integrity(facts, borrower_keys, lambda f: f.borrower_key, "borrower_key"))
    tests.append(_test_referential_integrity(facts, risk_band_keys, lambda f: f.risk_band_key, "risk_band_key"))

    return DataQualityReport(tests=tests)


# ---------------------------------------------------------------------------
# FULL PIPELINE — raw → staging → intermediate → mart → self-serve metrics
# ---------------------------------------------------------------------------

@dataclass
class LendingPortfolioMetrics:
    """Single source of truth for SME lending KPIs (self-serve analytics target)."""
    total_loans: int
    total_origination_gbp: float
    total_outstanding_gbp: float
    portfolio_repayment_rate_pct: float
    avg_interest_rate_pct: float
    default_count: int
    default_rate_pct: float
    overdue_30_plus_count: int
    risk_band_breakdown: Dict[str, int]   # band_value → count


def compute_portfolio_metrics(
    facts: List[FactLoanRepayment],
    dim_risk_bands: Dict[str, DimRiskBand],
) -> LendingPortfolioMetrics:
    n = len(facts)
    if n == 0:
        return LendingPortfolioMetrics(
            total_loans=0, total_origination_gbp=0.0, total_outstanding_gbp=0.0,
            portfolio_repayment_rate_pct=0.0, avg_interest_rate_pct=0.0,
            default_count=0, default_rate_pct=0.0,
            overdue_30_plus_count=0, risk_band_breakdown={},
        )

    total_orig = sum(f.loan_amount_gbp for f in facts)
    total_outstanding = sum(f.outstanding_balance_gbp for f in facts)

    rates = [f.repayment_rate_pct for f in facts]
    avg_repayment = round(sum(rates) / len(rates), 2)

    interest_rates = [f.interest_rate_pct for f in facts]
    avg_interest = round(sum(interest_rates) / len(interest_rates), 4)

    defaults = sum(1 for f in facts if f.loan_status == LoanStatus.DEFAULT)
    default_rate = round(defaults / n * 100, 2)

    overdue_30_plus = sum(1 for f in facts if f.max_days_overdue >= 30)

    # Risk band breakdown using dim table
    band_breakdown: Dict[str, int] = {}
    for f in facts:
        dim = dim_risk_bands.get(f.risk_band_key)
        band_label = dim.risk_band.value if dim else "unknown"
        band_breakdown[band_label] = band_breakdown.get(band_label, 0) + 1

    return LendingPortfolioMetrics(
        total_loans=n,
        total_origination_gbp=round(total_orig, 2),
        total_outstanding_gbp=round(total_outstanding, 2),
        portfolio_repayment_rate_pct=avg_repayment,
        avg_interest_rate_pct=avg_interest,
        default_count=defaults,
        default_rate_pct=default_rate,
        overdue_30_plus_count=overdue_30_plus,
        risk_band_breakdown=band_breakdown,
    )


@dataclass
class LendingPipelineResult:
    staged_loans: List[StagingLoan]
    staged_repayments: List[StagingRepayment]
    int_loans: List[IntermediateLoan]
    int_repayment_aggs: List[IntermediateLoanRepayment]
    facts: List[FactLoanRepayment]
    dim_borrowers: Dict[str, DimBorrower]
    dim_risk_bands: Dict[str, DimRiskBand]
    portfolio_metrics: LendingPortfolioMetrics
    quality_report: DataQualityReport


def build_lending_platform(
    raw_loans: List[RawLoanRecord],
    raw_repayments: List[RawRepaymentRecord],
) -> LendingPipelineResult:
    """End-to-end pipeline: raw → staging → intermediate → mart → metrics."""
    # Staging
    staged_loans = stage_loans_batch(raw_loans)
    staged_repayments = stage_repayments_batch(raw_repayments)

    # Intermediate
    int_loans = [enrich_loan(l) for l in staged_loans]
    int_repayment_aggs = [
        aggregate_repayments(l.loan_id, staged_repayments)
        for l in staged_loans
    ]

    # Dimensions
    dim_borrowers: Dict[str, DimBorrower] = {}
    dim_risk_bands: Dict[str, DimRiskBand] = {}
    for loan in int_loans:
        db = build_dim_borrower(loan)
        dim_borrowers[db.borrower_key] = db
        drb = build_dim_risk_band(loan.risk_band)
        dim_risk_bands[drb.risk_band_key] = drb

    # Fact
    facts: List[FactLoanRepayment] = []
    for loan, agg in zip(int_loans, int_repayment_aggs):
        db = dim_borrowers[_surrogate_key(loan.borrower_id)]
        drb = dim_risk_bands[_surrogate_key(loan.risk_band.value)]
        facts.append(build_fact_loan_repayment(loan, agg, db, drb))

    # Portfolio metrics
    portfolio_metrics = compute_portfolio_metrics(facts, dim_risk_bands)

    # Quality contracts
    quality_report = run_quality_contracts(
        staged_loans, int_loans, facts,
        list(dim_borrowers.values()), list(dim_risk_bands.values()),
    )

    return LendingPipelineResult(
        staged_loans=staged_loans,
        staged_repayments=staged_repayments,
        int_loans=int_loans,
        int_repayment_aggs=int_repayment_aggs,
        facts=facts,
        dim_borrowers=dim_borrowers,
        dim_risk_bands=dim_risk_bands,
        portfolio_metrics=portfolio_metrics,
        quality_report=quality_report,
    )


# ---------------------------------------------------------------------------
# SAMPLE DATA
# ---------------------------------------------------------------------------

def build_sample_loans() -> List[RawLoanRecord]:
    return [
        RawLoanRecord("LOAN-001", "BRW-001", "Patel's Grocery Ltd", "retail",
                      50000.0, 8.5, 36, "2023-06-01", "active", 25.0, 680),
        RawLoanRecord("LOAN-002", "BRW-002", "The Blue Anchor Pub", "hospitality",
                      120000.0, 9.2, 48, "2022-11-15", "active", 55.0, 620),
        RawLoanRecord("LOAN-003", "BRW-003", "TechStart UK Ltd", "technology",
                      200000.0, 7.8, 60, "2023-01-10", "active", 18.0, 720),
        RawLoanRecord("LOAN-004", "BRW-004", "Jones Builders Ltd", "construction",
                      85000.0, 10.5, 36, "2022-03-20", "default", 78.0, 560),
        RawLoanRecord("LOAN-005", "BRW-005", "Smith Consulting LLP", "professional_services",
                      35000.0, 7.2, 24, "2024-02-01", "active", 12.0, 740),
        RawLoanRecord("LOAN-006", "BRW-006", "Manchester Fabrication Ltd", "manufacturing",
                      300000.0, 9.8, 60, "2021-08-15", "repaid", 42.0, 665),
        RawLoanRecord("LOAN-007", "BRW-007", "Riverside Bistro Ltd", "hospitality",
                      65000.0, 11.0, 36, "2023-09-01", "active", 68.0, 590),
        RawLoanRecord("LOAN-008", "BRW-008", "Northern Pharma Ltd", "other",
                      150000.0, 8.0, 48, "2022-07-20", "active", 30.0, 695),
    ]


def build_sample_repayments() -> List[RawRepaymentRecord]:
    repayments = []
    loan_configs = {
        "LOAN-001": (1389, 1389, 30000, 0),
        "LOAN-002": (2500, 2500, 60000, 0),
        "LOAN-003": (3333, 3333, 100000, 0),
        "LOAN-004": (2361, 800, 75000, 45),   # partial payments, overdue
        "LOAN-005": (1458, 1458, 5000, 0),
        "LOAN-006": (5000, 5000, 0, 0),        # fully repaid
        "LOAN-007": (1806, 1200, 55000, 32),   # partial payments, overdue
        "LOAN-008": (3125, 3125, 75000, 0),
    }
    periods = ["2025-10-01", "2025-11-01", "2025-12-01"]
    rep_id = 1
    for loan_id, (sched, actual, balance, overdue) in loan_configs.items():
        for i, period in enumerate(periods):
            bal = max(0, balance - actual * i)
            repayments.append(RawRepaymentRecord(
                repayment_id=f"REP-{rep_id:04d}",
                loan_id=loan_id,
                period_date=period,
                scheduled_payment_gbp=float(sched),
                actual_payment_gbp=float(actual),
                outstanding_balance_gbp=float(bal),
                days_overdue=overdue if i == len(periods) - 1 else 0,
            ))
            rep_id += 1
    return repayments
