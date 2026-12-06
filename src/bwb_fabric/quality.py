"""Declarative row-level data quality rules.

Legacy procs used ad-hoc ``WHERE`` filters and silently dropped bad rows. Here
every rule is named, rejected rows are kept in a quarantine table with the
reasons, and a summary is written to ``ops_dq_results`` for monitoring.
"""

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    kind: str  # not_null | accepted_values | range | expression
    column: str | None = None
    values: tuple = ()
    min_value: float | None = None
    max_value: float | None = None
    expression: str | None = None
    severity: str = "error"  # error -> row is quarantined, warn -> row kept, flagged

    def failing_condition(self):
        """Column expression that is TRUE when the row FAILS the rule."""
        if self.kind == "not_null":
            return F.col(self.column).isNull() | (F.trim(F.col(self.column).cast("string")) == "")
        if self.kind == "accepted_values":
            return F.col(self.column).isNull() | ~F.col(self.column).isin(*self.values)
        if self.kind == "range":
            cond = F.col(self.column).isNull()
            if self.min_value is not None:
                cond = cond | (F.col(self.column) < F.lit(self.min_value))
            if self.max_value is not None:
                cond = cond | (F.col(self.column) > F.lit(self.max_value))
            return cond
        if self.kind == "expression":
            # coalesce: a NULL result counts as a failure (T-SQL WHERE semantics)
            return ~F.coalesce(F.expr(self.expression), F.lit(False))
        raise ValueError(f"Unknown rule kind: {self.kind}")


def apply_rules(df: DataFrame, rules: list) -> tuple:
    """Split ``df`` into (valid, quarantined).

    Both outputs carry ``_dq_errors`` / ``_dq_warnings`` arrays of failed rule names.
    """
    errors = [F.when(r.failing_condition(), F.lit(r.name)) for r in rules if r.severity == "error"]
    warns = [F.when(r.failing_condition(), F.lit(r.name)) for r in rules if r.severity == "warn"]
    empty = F.array().cast("array<string>")
    flagged = df.withColumn(
        "_dq_errors", F.filter(F.array(*errors), lambda x: x.isNotNull()) if errors else empty
    ).withColumn("_dq_warnings", F.filter(F.array(*warns), lambda x: x.isNotNull()) if warns else empty)
    valid = flagged.where(F.size("_dq_errors") == 0)
    quarantined = flagged.where(F.size("_dq_errors") > 0)
    return valid, quarantined


def summarise_rules(df: DataFrame, rules: list, dataset: str, run_id: str) -> DataFrame:
    """One row per rule with failing row counts (single pass over the data)."""
    aggs = [F.sum(F.when(r.failing_condition(), 1).otherwise(0)).alias(r.name) for r in rules]
    aggs.append(F.count(F.lit(1)).alias("__total"))
    counts = df.agg(*aggs).first().asDict()
    total = counts.pop("__total")
    spark = df.sparkSession
    rows = [(run_id, dataset, r.name, r.severity, int(counts[r.name] or 0), int(total)) for r in rules]
    return spark.createDataFrame(
        rows,
        "run_id string, dataset string, rule_name string, severity string, failed_rows long, total_rows long",
    ).withColumn("checked_at", F.current_timestamp())


SALES_LINE_RULES = [
    Rule("order_id_not_null", "not_null", column="order_id"),
    Rule("customer_code_not_null", "not_null", column="customer_code"),
    Rule("product_sku_not_null", "not_null", column="product_sku"),
    Rule("order_date_not_null", "not_null", column="order_date"),
    Rule("quantity_positive", "range", column="quantity_cases", min_value=1, max_value=100000),
    Rule("price_non_negative", "range", column="unit_price_gbp", min_value=0),
    Rule("discount_0_to_100", "range", column="discount_pct", min_value=0, max_value=100),
    Rule(
        "status_valid",
        "accepted_values",
        column="status",
        values=("OPEN", "INVOICED", "SHIPPED", "CANCELLED"),
    ),
    Rule(
        "order_date_not_future",
        "expression",
        expression="order_date <= current_date()",
        severity="warn",
    ),
]
