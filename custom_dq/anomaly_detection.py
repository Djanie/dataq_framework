import pandas as pd
import numpy as np
import json
from datetime import datetime


# ─────────────────────────────────────────────────────────────────────────────
# HOW ANOMALY DETECTION WORKS IN A PIPELINE
#
# Every time your pipeline runs, it processes a new batch of data.
# Anomaly detection compares TODAY's batch against HISTORICAL stats.
#
# The flow:
#   1. First few runs - we build up a history of normal metrics
#   2. Every subsequent run - we compare today against that history
#   3. If today looks too different - we flag it as anomalous
#
# In production, history would come from a database.
# Here we simulate it so you understand the concept.
# ─────────────────────────────────────────────────────────────────────────────


def compute_batch_metrics(df):
    """
    Computes key metrics for the current batch.
    These are the numbers we'll compare against historical averages.
    """
    return {
        "row_count":          len(df),
        "avg_order_value":    round(df["total_amount"].mean(), 2),
        "null_email_rate":    round(df["customer_email"].isnull().mean(), 4),
        "avg_quantity":       round(df["quantity"].mean(), 2),
        "unique_customers":   df["customer_id"].nunique(),
        "negative_price_count": int((df["unit_price"] < 0).sum())
    }


def get_historical_stats():
    """
    Simulates historical stats from previous pipeline runs.
    In production this would query your PostgreSQL results table.

    We simulate 30 days of history so the anomaly detection has
    something meaningful to compare against.
    """
    np.random.seed(42)
    n_days = 30

    # Simulate 30 days of normal pipeline runs
    history = {
        "row_count":        np.random.normal(1005, 30, n_days).tolist(),
        "avg_order_value":  np.random.normal(130, 10, n_days).tolist(),
        "null_email_rate":  np.random.normal(0.02, 0.005, n_days).tolist(),
        "avg_quantity":     np.random.normal(10, 1, n_days).tolist(),
        "unique_customers": np.random.normal(800, 40, n_days).tolist(),
    }

    return history


def zscore_check(metric_name, current_value, historical_values, threshold=3.0):
    """
    Z-Score anomaly check.

    The Z-score tells you how many standard deviations the current value
    is from the historical mean.

    Formula: z = (current - mean) / std_deviation

    If z > threshold (usually 3.0):
      - The value is more than 3 standard deviations from normal
      - That only happens by chance 0.3% of the time
      - So we flag it as anomalous

    threshold=3.0 is the standard in statistics (the "3-sigma rule")
    You can lower it to 2.0 to be more sensitive, raise it to be less sensitive.
    """
    mean   = np.mean(historical_values)
    std    = np.std(historical_values)

    # Avoid division by zero if all historical values are identical
    if std == 0:
        return {"metric": metric_name, "anomaly": False, "reason": "No variance in history"}

    z_score = abs((current_value - mean) / std)
    is_anomaly = z_score > threshold

    return {
        "metric":        metric_name,
        "current":       round(current_value, 4),
        "historical_mean": round(mean, 4),
        "historical_std":  round(std, 4),
        "z_score":       round(z_score, 4),
        "threshold":     threshold,
        "anomaly":       bool(is_anomaly),  # convert numpy bool to Python bool
        "reason":        f"Z-score {z_score:.2f} exceeds threshold {threshold}" if is_anomaly else "Within normal range"
    }


def iqr_check(metric_name, current_value, historical_values):
    """
    IQR (Interquartile Range) anomaly check.

    IQR defines the middle 50% of your historical data.
    Anything outside 1.5 * IQR from the quartiles is considered an outlier.

    This is the same method used in box plots.
    It's more robust than Z-score when your data has extreme outliers
    because it's based on percentiles, not mean/std.

    Q1 = 25th percentile (bottom of middle 50%)
    Q3 = 75th percentile (top of middle 50%)
    IQR = Q3 - Q1

    Lower fence = Q1 - 1.5 * IQR  (anything below this is anomalous)
    Upper fence = Q3 + 1.5 * IQR  (anything above this is anomalous)
    """
    q1  = np.percentile(historical_values, 25)
    q3  = np.percentile(historical_values, 75)
    iqr = q3 - q1

    lower_fence = q1 - (1.5 * iqr)
    upper_fence = q3 + (1.5 * iqr)

    is_anomaly = current_value < lower_fence or current_value > upper_fence

    return {
        "metric":        metric_name,
        "current":       round(current_value, 4),
        "q1":            round(q1, 4),
        "q3":            round(q3, 4),
        "iqr":           round(iqr, 4),
        "lower_fence":   round(lower_fence, 4),
        "upper_fence":   round(upper_fence, 4),
        "anomaly":       bool(is_anomaly),
        "reason":        f"Value {current_value:.2f} outside fences [{lower_fence:.2f}, {upper_fence:.2f}]" if is_anomaly else "Within normal range"
    }


def run_anomaly_detection(df):
    """
    Runs all anomaly checks on the current batch.
    Compares today's metrics against simulated historical stats.
    """
    print("=" * 60)
    print("  ANOMALY DETECTION")
    print("=" * 60)

    # Step 1 - compute today's metrics
    metrics = compute_batch_metrics(df)
    history = get_historical_stats()

    print(f"\nToday's batch metrics:")
    for k, v in metrics.items():
        print(f"  {k:<25} {v}")

    print(f"\nRunning anomaly checks...\n")
    print(f"{'RESULT':<10} {'METHOD':<8} {'METRIC':<25} DETAIL")
    print("-" * 75)

    results  = []
    anomalies = 0

    # Z-score checks
    for metric in ["row_count", "avg_order_value", "null_email_rate", "avg_quantity"]:
        result = zscore_check(metric, metrics[metric], history[metric])
        icon   = "ANOMALY" if result["anomaly"] else "NORMAL"
        print(f"{icon:<10} {'Z-SCORE':<8} {metric:<25} {result['reason']}")
        results.append(result)
        if result["anomaly"]:
            anomalies += 1

    # IQR checks - same metrics, different method
    # In production you'd pick one per metric, we run both here to learn
    for metric in ["row_count", "avg_order_value"]:
        result = iqr_check(metric, metrics[metric], history[metric])
        icon   = "ANOMALY" if result["anomaly"] else "NORMAL"
        print(f"{icon:<10} {'IQR':<8} {metric:<25} {result['reason']}")
        results.append(result)
        if result["anomaly"]:
            anomalies += 1

    print("-" * 75)
    print(f"\nAnomalies detected: {anomalies} / {len(results)} checks")

    if anomalies == 0:
        print("RESULT: No anomalies detected - data looks normal")
    else:
        print(f"RESULT: {anomalies} anomalies detected - investigate before proceeding")

    # Save results
    output = {
        "run_time":         datetime.now().isoformat(),
        "batch_metrics":    metrics,
        "anomalies_found":  anomalies,
        "checks":           results
    }

    with open("reports/anomaly_results.json", "w") as f:
        json.dump(output, f, indent=2)

    print(f"\nResults saved to: reports/anomaly_results.json")
    return output


if __name__ == "__main__":
    df = pd.read_csv("data/orders_raw.csv")
    run_anomaly_detection(df)