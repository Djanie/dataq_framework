import great_expectations as gx
import pandas as pd
import json
from datetime import datetime

# ── 1. LOAD DATA ─────────────────────────────────────────────────────────────
# In a real pipeline this would be: df = fetch_from_api() or read_from_s3()
# We use a relative path so it works on any machine
df = pd.read_csv("data/orders_raw.csv")

print("=" * 55)
print("  GREAT EXPECTATIONS — Orders Validation")
print("=" * 55)
print(f"\nData loaded: {df.shape[0]} rows x {df.shape[1]} columns")


# ── 2. CREATE THE GX CONTEXT ─────────────────────────────────────────────────
# The context is GX's central object - everything flows through it.
# get_context() with no arguments = runs in memory, no config files needed.
# Perfect for pipelines where you don't need to persist GX config to disk.
context = gx.get_context()
print("GX context created")


# ── 3. CONNECT DATA TO GX ────────────────────────────────────────────────────
# GX uses a 3-layer system to connect to data:
#
#   DataSource  → WHERE does data come from? (pandas, postgres, S3, spark...)
#   DataAsset   → WHAT specific data? (a table, a file, a query result)
#   BatchDef    → WHICH chunk? (full load, a date partition, a specific file)
#
# This feels like extra steps for a CSV but the same pattern works for
# any data source - that's why GX is built this way.

data_source = context.data_sources.add_pandas("orders_pipeline")
data_asset  = data_source.add_dataframe_asset(name="orders_raw")
batch_def   = data_asset.add_batch_definition_whole_dataframe("full_load")
batch       = batch_def.get_batch(batch_parameters={"dataframe": df})

print("Data connected to GX")


# ── 4. BUILD THE EXPECTATION SUITE ───────────────────────────────────────────
# This is your rulebook. Each expectation = one rule about your data.
# The suite is separate from the data - you write it once, run it forever.

suite = context.suites.add(gx.ExpectationSuite(name="orders_suite"))
print("\nBuilding expectation suite...")


# TABLE-LEVEL EXPECTATIONS
# These check the overall structure of the table, not a specific column

suite.add_expectation(gx.expectations.ExpectTableColumnsToMatchOrderedList(
    column_list=[
        "order_id", "customer_id", "customer_email", "product_id",
        "product_name", "quantity", "unit_price", "total_amount",
        "order_date", "status", "country", "region"
    ]
))
# WHY: If a column is missing or renamed upstream, everything downstream breaks.
# This catches schema drift before it causes silent failures.
print("  + Table has correct columns")

suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(
    min_value=100,
    max_value=1_000_000
))
# WHY: If your API returns 0 rows (outage) or 10 million rows (bug),
# you want to know before loading bad data into your warehouse.
print("  + Row count is within expected range")


# NULL CHECKS
# These check that required fields always have a value

for col in ["order_id", "customer_id", "product_id", "total_amount", "status"]:
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=col))
print("  + Critical columns have no nulls")

suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(
    column="customer_email",
    mostly=0.95
))
# WHY: mostly=0.95 means "95% of rows must pass this rule"
# We allow 5% null emails because guest checkouts don't require an email.
# In GX, mostly lets you set a tolerance - not everything needs to be 100%.
print("  + customer_email at least 95% non-null (guest checkouts allowed)")


# UNIQUENESS CHECK
suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(
    column="order_id"
))
# WHY: Duplicate order IDs would cause double-counting in revenue reports.
# This is one of the most damaging data quality issues in practice.
print("  + order_id is unique")


# VALUE RANGE CHECKS
# These enforce your business logic - what values are actually valid?

suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(
    column="unit_price",
    min_value=0.01,
    max_value=100_000.0
))
print("  + unit_price is positive")

suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(
    column="quantity",
    min_value=1,
    max_value=10_000
))
print("  + quantity is at least 1")


# CATEGORICAL CHECKS
# These ensure columns only contain values from a known set

suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(
    column="status",
    value_set=["pending", "processing", "shipped", "delivered", "cancelled"]
))
# WHY: Any value outside this set means something is wrong upstream.
# A status of "UNKNOWN" or "refunded" would corrupt status-based reporting.
print("  + status is a valid value")

suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(
    column="region",
    value_set=["EMEA", "AMER", "APAC"]
))
print("  + region is a valid value")


# FORMAT CHECKS
# These use regex to validate that IDs follow the expected pattern

suite.add_expectation(gx.expectations.ExpectColumnValuesToMatchRegex(
    column="order_id",
    regex=r"^ORD-\d+$"
))
# WHY: If order IDs suddenly look like "ORDER_12345" or "12345" instead of
# "ORD-12345", something changed upstream. Catch it before it breaks joins.
print("  + order_id matches ORD-{number} format")


# ── 5. RUN VALIDATION ────────────────────────────────────────────────────────
print("\n" + "=" * 55)
print("  Running validation...")
print("=" * 55)

validation_def = context.validation_definitions.add(
    gx.ValidationDefinition(
        name="orders_validation",
        data=batch_def,
        suite=suite
    )
)

results = validation_def.run(batch_parameters={"dataframe": df})


# ── 6. READ AND DISPLAY RESULTS ──────────────────────────────────────────────
passed = 0
failed = 0
summary = []

print(f"\n{'RESULT':<8} {'COLUMN':<20} {'EXPECTATION'}")
print("-" * 75)

for result in results.results:
    exp_type = result.expectation_config.type
    success  = result.success
    col      = result.expectation_config.kwargs.get("column", "TABLE")
    icon     = "PASS" if success else "FAIL"

    extra = ""
    if hasattr(result, "result") and result.result:
        r = result.result
        if "unexpected_count" in r and r["unexpected_count"] > 0:
            extra = f"  ← {r['unexpected_count']} bad rows ({r.get('unexpected_percent', 0):.1f}%)"

    print(f"{icon:<8} {col:<20} {exp_type}{extra}")

    if success:
        passed += 1
    else:
        failed += 1

    summary.append({
        "expectation": exp_type,
        "column": col,
        "passed": success,
        "extra": extra.strip()
    })

print("-" * 75)
print(f"\nPASSED: {passed}  |  FAILED: {failed}  |  TOTAL: {passed + failed}")

if failed == 0:
    print("\nRESULT: ALL CHECKS PASSED - pipeline can proceed")
else:
    print(f"\nRESULT: {failed} CHECKS FAILED - pipeline should NOT proceed")


# ── 7. SAVE RESULTS TO JSON ──────────────────────────────────────────────────
# We save results so the dashboard can read them later
# and alerting can trigger notifications on failures

output = {
    "run_time":     datetime.now().isoformat(),
    "total_checks": passed + failed,
    "passed":       passed,
    "failed":       failed,
    "overall_pass": failed == 0,
    "results":      summary
}

with open("reports/gx_results.json", "w") as f:
    json.dump(output, f, indent=2)

print(f"\nResults saved to: reports/gx_results.json")