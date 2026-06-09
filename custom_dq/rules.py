import pandas as pd
from datetime import datetime


# ─────────────────────────────────────────────────────────────────────────────
# HOW RULES WORK
#
# Every rule is a plain Python function that:
#   - Takes a DataFrame as its only argument
#   - Returns True  (rule passes - data is good)
#   - Returns False (rule fails  - data has a problem)
#
# That's it. No GX dependency. No special classes.
# The engine calls each function and records the result.
# ─────────────────────────────────────────────────────────────────────────────


# ── NULL CHECKS ───────────────────────────────────────────────────────────────

def no_null_order_ids(df):
    """order_id must never be null - we can't track anything without it"""
    return df["order_id"].isnull().sum() == 0


def no_null_customer_ids(df):
    """customer_id must never be null"""
    return df["customer_id"].isnull().sum() == 0


def email_null_rate_acceptable(df):
    """
    At most 10% of emails can be null.
    We allow some nulls for guest checkouts but 10% is our hard limit.
    This is a WARNING not CRITICAL - pipeline can continue but team must know.
    """
    null_rate = df["customer_email"].isnull().mean()  # .mean() on booleans = percentage
    return null_rate <= 0.10


# ── UNIQUENESS CHECKS ─────────────────────────────────────────────────────────

def order_ids_are_unique(df):
    """
    No duplicate order IDs allowed.
    Duplicates cause double-counting in revenue reports - always CRITICAL.
    """
    return df["order_id"].duplicated().sum() == 0


# ── VALUE RANGE CHECKS ────────────────────────────────────────────────────────

def no_negative_prices(df):
    """
    unit_price must always be positive.
    Negative prices would corrupt all revenue calculations - always CRITICAL.
    """
    return (df["unit_price"] > 0).all()


def quantity_is_valid(df):
    """quantity must be at least 1 - you can't order zero or negative items"""
    return (df["quantity"] >= 1).all()


def total_amount_is_positive(df):
    """total_amount must be positive"""
    return (df["total_amount"] > 0).all()


# ── CROSS-COLUMN CHECK ────────────────────────────────────────────────────────
# This is the check GX CANNOT do out of the box.
# We verify that total_amount actually equals quantity * unit_price.
# If these don't match, something went wrong in the source system calculation.

def total_amount_matches_calculation(df):
    """
    total_amount must equal quantity * unit_price (within 1 cent tolerance).
    GX has no built-in expectation for this - this is why we need a custom engine.
    """
    expected    = (df["quantity"] * df["unit_price"]).round(2)
    actual      = df["total_amount"].round(2)
    mismatches  = (expected != actual).sum()
    return mismatches == 0


# ── CATEGORICAL CHECKS ────────────────────────────────────────────────────────

def status_values_are_valid(df):
    """status must only contain known values from our system"""
    valid_statuses = {"pending", "processing", "shipped", "delivered", "cancelled"}
    invalid        = ~df["status"].isin(valid_statuses)
    return invalid.sum() == 0


def region_values_are_valid(df):
    """region must be one of our three known regions"""
    valid_regions = {"EMEA", "AMER", "APAC"}
    invalid       = ~df["region"].isin(valid_regions)
    return invalid.sum() == 0


# ── FRESHNESS CHECK ───────────────────────────────────────────────────────────
# GX has limited freshness support. This custom check is more flexible.

def no_future_order_dates(df):
    """
    order_date must not be in the future.
    Future dates mean a timestamp bug in the source system.
    """
    now          = datetime.now()
    order_dates  = pd.to_datetime(df["order_date"])
    future_count = (order_dates > now).sum()
    return future_count == 0


# ── FORMAT CHECKS ─────────────────────────────────────────────────────────────

def order_id_format_is_valid(df):
    """order_id must match ORD-{number} format"""
    pattern = r"^ORD-\d+$"
    valid   = df["order_id"].str.match(pattern)
    return valid.all()