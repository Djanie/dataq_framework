# Data Quality Framework — Personal Notes & Project Reference

> Built from scratch to understand DQ deeply, not just use a library.
> Every concept explained. Every decision justified. Read this before any interview.

---

## What This Project Is

A production-style Data Quality framework for an orders pipeline. It validates data,
coming from an API before it flows into a warehouse or downstream system.

When data is bad and you don't catch it:
- Revenue reports are wrong (duplicate orders counted twice)
- Dashboards show negative numbers (negative prices)
- ML models train on garbage (null values, invalid categories)
- You find out months later when business makes a wrong decision

This framework catches those problems at the pipeline level — automatically, every run.

---

## Project Structure

```
dq_framework/
│
├── data/
│   ├── generate_data.py        — generates fake orders data with real problems baked in
│   ├── orders_raw.csv          — the dataset (1005 rows, 12 columns)
│   └── orders_meta.json        — metadata about the dataset
│
├── expectations/
│   └── run_gx_suite.py         — Phase 1: Great Expectations validation
│
├── custom_dq/
│   ├── engine.py               — Phase 2: the custom DQ engine (the machinery)
│   ├── rules.py                — Phase 2: the actual rule functions
│   ├── run_custom_dq.py        — Phase 2: wires engine + rules together and runs them
│   └── anomaly_detection.py    — Phase 3: Z-score and IQR anomaly detection
│
└── reports/
    ├── gx_results.json         — GX validation output
    ├── custom_dq_results.json  — Custom engine output
    └── anomaly_results.json    — Anomaly detection output
```

---

## How To Run It

Make sure you are inside the `dq_framework` folder, then run each phase:

```bash
# Step 1 — Generate the dataset
python data/generate_data.py

# Step 2 — Run Great Expectations validation
python expectations/run_gx_suite.py

# Step 3 — Run the custom DQ engine
python custom_dq/run_custom_dq.py

# Step 4 — Run anomaly detection
python custom_dq/anomaly_detection.py
```

---

## The Dataset

We simulate fetching orders data from an API. In real life this would be
`fetch_from_api()` or `read_from_s3()`. The dataset has 12 columns:

| Column | Type | Description |
|---|---|---|
| order_id | string | Unique order identifier — format ORD-{number} |
| customer_id | string | Customer identifier — format CUST-{number} |
| customer_email | string | Can be null for guest checkouts |
| product_id | string | Product identifier |
| product_name | string | Name of the product |
| quantity | integer | Must be >= 1 |
| unit_price | float | Must be > 0 |
| total_amount | float | Must equal quantity * unit_price |
| order_date | datetime | Must not be in the future |
| status | string | One of: pending, processing, shipped, delivered, cancelled |
| country | string | 2-letter country code |
| region | string | One of: EMEA, AMER, APAC |

**The problems we inject** (simulating real API data quality issues):

| Problem | Volume | Real-world cause |
|---|---|---|
| Null emails | 2% of rows | Guest checkouts |
| Negative prices | 1% of rows | Bug in source system |
| Future order dates | 0.5% of rows | Pipeline timestamp bug |
| Duplicate order IDs | 5 rows | API pagination overlap |
| Invalid status values | 0.5% of rows | Source system inconsistency |
| Zero quantity orders | 0.3% of rows | Data entry bug |

---

## Phase 1 — Great Expectations

### What is Great Expectations?

Great Expectations (GX) is a Python library that lets you write rules about
what your data should look like. You write the rules once. You run them every
time new data arrives. GX tells you exactly what passed and what failed.

Think of it like unit tests for data. A developer writes tests for code.
A data engineer writes expectations for data.

### The 4 Core GX Concepts

**1. DataContext**
GX's central object. Everything flows through it. You create it with
`gx.get_context()`. It holds your configuration and knows where everything lives.
Think of it as GX's brain.

**2. DataSource**
Tells GX WHERE your data comes from. In our case, pandas (a DataFrame).
But it could be PostgreSQL, S3, Spark, Snowflake — the same pattern works for all.
This is why GX feels like extra steps for a simple CSV: it's designed to work
with any data source using the same API.

**3. ExpectationSuite**
Your rulebook. A collection of expectations (rules) that define what good data
looks like. Written once, reused every pipeline run. It lives SEPARATELY from
the data — this is intentional. If the suite was tied to the data, you'd have
to rewrite your rules every day when new data arrives.

**4. ValidationResult**
The report you get after running the suite against a batch of data. Pass/fail
for every rule, with counts and percentages of bad rows.

**The relationship:**
```
ExpectationSuite  +  Batch of Data  →  run()  →  ValidationResult
  (your rules)       (today's data)              (the report)
```

### The Connection Flow (3-Layer System)

```python
data_source = context.data_sources.add_pandas("orders_pipeline")  # WHERE: pandas
data_asset  = data_source.add_dataframe_asset(name="orders_raw")   # WHAT: this dataframe
batch_def   = data_asset.add_batch_definition_whole_dataframe(...)  # WHICH: full load
batch       = batch_def.get_batch(batch_parameters={"dataframe": df})
```

This 3-layer system (DataSource → DataAsset → BatchDefinition) exists so GX can
handle any data source using the same pattern. A database table, an S3 file,
a streaming batch — all connect the same way.

### Types of Expectations We Used

**Table-level** — checks the whole table structure:
- `ExpectTableColumnsToMatchOrderedList` — catches schema drift (columns added/removed/renamed upstream)
- `ExpectTableRowCountToBeBetween` — catches API outages (0 rows) or runaway bugs (millions of rows)

**Null checks** — checks for missing values:
- `ExpectColumnValuesToNotBeNull` — for required fields
- `mostly=0.95` parameter — allows up to 5% nulls (guest checkouts). Not everything needs to be 100%.

**Uniqueness** — `ExpectColumnValuesToBeUnique` — duplicate order IDs would cause
double-counting in every downstream revenue report.

**Value ranges** — `ExpectColumnValuesToBeBetween` — negative prices, zero quantities.
Enforces business logic as data rules.

**Categorical** — `ExpectColumnValuesToBeInSet` — status and region must only be
known valid values. Anything else means something changed upstream.

**Format** — `ExpectColumnValuesToMatchRegex` — order IDs must match `ORD-{number}`.
Catches upstream naming convention changes before they break joins.

### The `mostly` Parameter

One of GX's most useful features. Instead of "this rule must pass 100% of the time"
you can say "this rule must pass X% of the time."

```python
# 95% of emails must be non-null. Up to 5% can be null (guest checkouts).
suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(
    column="customer_email",
    mostly=0.95
))
```

Real-world data is never perfect. `mostly` lets you encode tolerances
as formal rules, not just comments.

### What GX Caught

When we ran the suite against our injected dataset:

| Result | Column | Problem Found |
|---|---|---|
| FAIL | order_id | 10 duplicate IDs (API pagination overlap) |
| FAIL | status | 5 invalid values ("UNKNOWN", "error", "refunded") |
| FAIL | unit_price | 10 negative prices (source system bug) |
| FAIL | quantity | 3 zero-quantity orders (data entry bug) |

**Pipeline decision: HALT. Do not proceed.**

### What Happens After Validation

```
Checks PASS  →  continue to transformations  →  load to warehouse
Checks FAIL  →  halt pipeline  →  quarantine bad data  →  send alert  →  investigate
```

You never want bad data silently flowing into your warehouse. That's the whole
point of this layer.

---

## Phase 2 — Custom DQ Engine

### Why Build a Custom Engine When GX Exists?

Three reasons:

**1. GX can't do cross-column checks.**
For example: does `total_amount == quantity * unit_price`? That requires looking
at three columns together. GX has no built-in expectation for this.

**2. Third-party dependency risk.**
GX is maintained by an external team. Between version 0.x and 1.x they completely
changed the API — pipelines built on the old API broke. A custom engine is yours.
Nobody can change it.

**3. Control.**
You control exactly how checks run inside your pipeline, how results are formatted,
what triggers an alert, and what severity means.

**Use both:** GX for standard checks quickly. Custom engine for business-specific
logic that GX can't handle.

### How The Custom Engine Works

The core idea is simple: **every DQ rule is just a Python function that takes a
DataFrame and returns True or False.**

```python
def no_negative_prices(df):
    return (df["unit_price"] > 0).all()
```

True = rule passes. False = rule fails. That's the whole contract.

The engine:
1. Stores a list of registered rules
2. Calls each function with the DataFrame
3. Collects True/False results
4. Decides whether the pipeline can proceed

### The Two Files

**engine.py** — the machinery. The `DQEngine` class that:
- Stores registered rules in a list
- Loops through them and calls each function
- Catches errors so one bad rule doesn't crash everything
- Returns a full report
- Decides pipeline status based on severity

**rules.py** — the rules themselves. Plain Python functions, one per check.
No GX dependency. No special imports. Just functions.

They are separate because engine logic and rule logic are different concerns.
You change the engine when you want different behavior (new output format, new
severity levels). You change rules when business requirements change.

### CRITICAL vs WARNING Severity

Not every failure should stop the pipeline. This is a design decision you make
as the engineer based on business impact.

**CRITICAL** — data is broken enough to corrupt downstream systems. Pipeline halts.
Examples:
- Negative prices → revenue calculations wrong
- Duplicate order IDs → every aggregation double-counts
- Invalid status values → status-based reporting breaks

**WARNING** — something is off but the pipeline can still deliver value. Pipeline
continues but the alert fires so the team can investigate.
Examples:
- Null email rate slightly above threshold → guest checkouts, not catastrophic
- Unexpected column appears → worth knowing but data is still usable

```python
# Register a CRITICAL rule — pipeline stops if this fails
engine.register("No negative prices", rules.no_negative_prices,
                column="unit_price", severity="CRITICAL")

# Register a WARNING rule — pipeline continues but alert fires
engine.register("Email null rate acceptable", rules.email_null_rate_acceptable,
                column="customer_email", severity="WARNING")
```

### The Cross-Column Check (What GX Can't Do)

```python
def total_amount_matches_calculation(df):
    expected   = (df["quantity"] * df["unit_price"]).round(2)
    actual     = df["total_amount"].round(2)
    mismatches = (expected != actual).sum()
    return mismatches == 0
```

This checks that `total_amount == quantity × unit_price` for every row.
If the source system has a calculation bug, this catches it.
GX has no built-in expectation for cross-column math. Custom engine does.

### The Numpy Bool Problem

Rule functions use pandas/numpy operations like `.all()` and `.sum() == 0`.
These return numpy booleans (`numpy.bool_`), not Python booleans.
JSON cannot serialize numpy booleans. Fix: wrap with `bool()`.

```python
success = bool(rule["fn"](df))  # converts numpy bool → Python bool
```

You will hit this in production. Now you know why and how to fix it.

### A Useful Pandas Pattern

`.mean()` on a boolean column gives you the proportion of True values.
This works because True = 1 and False = 0 in Python.

```python
null_rate = df["customer_email"].isnull().mean()
# = sum of nulls / total rows = proportion of null values
```

---

## Phase 3 — Anomaly Detection

### Why Rules Alone Are Not Enough

GX and custom rules check absolute conditions — price must be positive,
status must be in this set. These work when you know what "wrong" looks like upfront.

But some problems are invisible to fixed rules:
- Usually 10,000 rows per day. Today: 150 rows. Rule `row_count > 100` passes.
  But something is clearly wrong.
- Average order value is usually $130. Today it's $2,646. No fixed rule catches this.
- Null rate on emails is usually 2%. Today it's 40%. Source system changed.

Anomaly detection solves this by asking: **does today's data look unusual compared
to what we normally see?** It requires historical data to work.

### Z-Score

Measures how many standard deviations today's value is from the historical mean.

```
z = abs(current_value - historical_mean) / historical_std_deviation
```

If z > 3.0 (the "3-sigma rule"):
- The value is more than 3 standard deviations from normal
- This happens by random chance only 0.3% of the time
- So we flag it as anomalous

Why `abs()`? Because we don't care which direction the anomaly is (too high or
too low). We just care how far it is from normal.

You can adjust the threshold:
- Lower (2.0) = more sensitive, more false positives
- Higher (4.0) = less sensitive, fewer false positives

### IQR (Interquartile Range)

Defines the "normal" middle 50% of historical values. Anything far outside
that range is an outlier.

```
Q1 = 25th percentile
Q3 = 75th percentile
IQR = Q3 - Q1

Lower fence = Q1 - (1.5 * IQR)   ← anything below this is anomalous
Upper fence = Q3 + (1.5 * IQR)   ← anything above this is anomalous
```

This is the same method used in box plots.

**Z-score vs IQR:**
- Z-score is faster and simpler but sensitive to extreme outliers in history
- IQR is more robust because it uses percentiles, not mean/std
- In production you'd pick one per metric based on your data's characteristics

### What We Check

```
row_count          — did the pipeline fetch the expected number of rows?
avg_order_value    — is the average order value within normal range?
null_email_rate    — did the null rate spike suddenly?
avg_quantity       — did average order quantity change unusually?
```

### Production Reality

In this project, historical stats are simulated. In production:
- Every pipeline run saves its metrics to PostgreSQL
- The anomaly detector queries the last 30 days of metrics
- It builds the historical baseline from real data
- Comparisons become more accurate over time as history grows

This is why we save results to JSON in every phase — that's the foundation
for the historical store.

---

## Key Concepts For Interviews

**What is a Data Quality framework?**
A layer in your pipeline that validates data before it flows downstream.
It checks that data meets your rules and expectations, catches problems
automatically, and either halts the pipeline or alerts the team.

**What is an Expectation Suite?**
A collection of rules that define what good data looks like. Written once,
reused every pipeline run. Separate from the data so you don't rewrite
rules every time new data arrives.

**Why separate the suite from the data?**
The suite is the rulebook. The data changes every day. If they were tied together
you'd rewrite rules every day. Separating them means: write once, run forever.

**What is the difference between GX and a custom DQ engine?**
GX gives you pre-built expectations for standard checks. A custom engine lets you
write any rule your business needs — especially cross-column checks that GX
can't do — and removes the third-party dependency risk.

**What is CRITICAL vs WARNING severity?**
CRITICAL failures stop the pipeline — the data is too broken to proceed.
WARNING failures let the pipeline continue but fire an alert. You decide
which is which based on business impact, not technical preference.

**What is anomaly detection and why do you need it?**
Rules check absolute conditions. Anomaly detection checks relative conditions —
does today's data look unusual compared to history? A row count of 150 passes
the rule `row_count > 100` but fails if history shows 10,000 rows per day.

**What is a Z-score?**
A measure of how many standard deviations a value is from the historical mean.
If z > 3, the value is anomalous. Formula: `z = abs(current - mean) / std`.

**What is the numpy bool problem?**
Pandas/numpy operations return numpy booleans that JSON can't serialize.
Fix by wrapping with `bool()`. You'll hit this in production.

---

## What This Project Demonstrates

- You can design and build a DQ layer from scratch, not just configure a tool
- You understand when to use a library (GX) and when to build your own
- You think about pipeline reliability, not just pipeline functionality
- You make engineering decisions (CRITICAL vs WARNING) based on business impact
- You can apply data science concepts (Z-score, IQR) inside a data pipeline
