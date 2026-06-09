import pandas as pd
import sys
import os

# Add the project root to path so we can import our modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from custom_dq.engine import DQEngine
from custom_dq import rules

# ── 1. LOAD DATA ──────────────────────────────────────────────────────────────
df = pd.read_csv("data/orders_raw.csv")
print(f"Data loaded: {df.shape[0]} rows x {df.shape[1]} columns\n")

# ── 2. CREATE THE ENGINE ──────────────────────────────────────────────────────
# Give it a name so we know which pipeline this belongs to
engine = DQEngine(name="Orders Pipeline")

# ── 3. REGISTER RULES ─────────────────────────────────────────────────────────
# This is where you decide:
#   - Which rules to run
#   - Which column they check
#   - Whether failure is CRITICAL (stop pipeline) or WARNING (alert but continue)

# CRITICAL rules - pipeline stops if any of these fail
engine.register("No null order IDs",          rules.no_null_order_ids,              column="order_id",       severity="CRITICAL")
engine.register("No null customer IDs",       rules.no_null_customer_ids,           column="customer_id",    severity="CRITICAL")
engine.register("Order IDs are unique",       rules.order_ids_are_unique,           column="order_id",       severity="CRITICAL")
engine.register("No negative prices",         rules.no_negative_prices,             column="unit_price",     severity="CRITICAL")
engine.register("Quantity is valid",          rules.quantity_is_valid,              column="quantity",       severity="CRITICAL")
engine.register("Total amount is positive",   rules.total_amount_is_positive,       column="total_amount",   severity="CRITICAL")
engine.register("Total matches calculation",  rules.total_amount_matches_calculation, column="TABLE",        severity="CRITICAL")
engine.register("Status values are valid",    rules.status_values_are_valid,        column="status",         severity="CRITICAL")
engine.register("Region values are valid",    rules.region_values_are_valid,        column="region",         severity="CRITICAL")
engine.register("No future order dates",      rules.no_future_order_dates,          column="order_date",     severity="CRITICAL")
engine.register("Order ID format is valid",   rules.order_id_format_is_valid,       column="order_id",       severity="CRITICAL")

# WARNING rules - pipeline continues but team gets alerted
engine.register("Email null rate acceptable", rules.email_null_rate_acceptable,     column="customer_email", severity="WARNING")

# ── 4. RUN THE ENGINE ─────────────────────────────────────────────────────────
report = engine.run(df)

# ── 5. SAVE RESULTS ───────────────────────────────────────────────────────────
engine.save_results(report)

# ── 6. DECIDE WHETHER PIPELINE PROCEEDS ───────────────────────────────────────
# In a real pipeline this would trigger the next step or halt execution
print("\n" + "=" * 60)
if report["can_proceed"]:
    print("  Pipeline status: PROCEEDING to next step")
else:
    print("  Pipeline status: HALTED - fix critical issues before proceeding")
print("=" * 60)