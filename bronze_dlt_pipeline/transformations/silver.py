import dlt
 
from pyspark.sql.functions import (
    col, coalesce, when, first, current_timestamp, current_date,
    to_date, to_timestamp, datediff, regexp_replace, trim,
)
 
 
# =========================================================
# 1. CUSTOMERS
# =========================================================
#
# DESIGN PRINCIPLE:
#
#   customers_cleaned  — pure raw read from bronze. ZERO transformations.
#                        Just selects the required columns. Raw values
#                        (terto, admin., bad marital, bad job etc.) are
#                        all preserved exactly as stored in bronze.
#
#   silver_customers   — ALL cleaning/validation happens here:
#                          • coalesce CustomerID
#                          • validate Region / Education / Marital / Job
#                          • strip trailing "." from Job (admin. → admin)
#                          • groupBy + first(ignorenulls) to merge dupes
#
#   silver_customers_quarantine — raw bronze EXCEPT ALL silver:
#                          customers_cleaned (3604, raw)
#                              EXCEPT ALL
#                          silver_customers  (1604, cleaned)
#                          = 2000 rows with 100% original bronze values
#
# This guarantees quarantine rows have NO transformations applied —
# terto stays terto, admin. stays admin., bad marital stays as-is.
 
CUSTOMER_COLS = [
    "CustomerID",
    "Region",
    "State",
    "City",
    "Marital",
    "Education",
    "Default",
    "Balance",
    "HHInsurance",
    "CarLoan",
    "Job",
]
 
VALID_REGIONS    = ("East", "West", "Central", "South")
VALID_EDUCATIONS = ("tertiary", "secondary", "primary", "NA")
VALID_MARITALS   = ("divorced", "married", "single", "NA")
VALID_JOBS       = (
    "admin", "blue-collar", "entrepreneur", "housemaid",
    "management", "retired", "self-employed", "services",
    "student", "technician", "unemployed", "NA",
)
 
 
@dlt.view
def customers_cleaned():
    """
    Pure raw read — ZERO transformations, ZERO validation.
    Selects only the columns that exist in silver so exceptAll schemas align.
    The CustomerID column name is standardised only if the source uses
    Customer_ID instead (simple rename, not a value change).
    """
    df = dlt.read("customers_bronze")
 
    # Handle sources that name the column Customer_ID instead of CustomerID
    # This is a column RENAME only — no value is changed.
    if "CustomerID" not in df.columns and "Customer_ID" in df.columns:
        df = df.withColumnRenamed("Customer_ID", "CustomerID")
    elif "CustomerID" not in df.columns:
        df = df.withColumn("CustomerID", coalesce(col("CustomerID"), col("Customer_ID")))
 
    return df.select(*CUSTOMER_COLS)
 
 
@dlt.table(name="silver_customers")
def silver_customers():
    """
    ALL transformations live here and ONLY here:
      1. Validate Region    — invalid values → NULL
      2. Validate Education — invalid values → NULL  (e.g. terto → NULL)
      3. Validate Marital   — invalid values → NULL
      4. Validate + clean Job:
           • strip trailing "." (admin. → admin)
           • then validate against allowed list; invalid → NULL
      5. groupBy CustomerID + first(ignorenulls=True) to produce one
         clean merged row per CustomerID.
    """
    df = dlt.read("customers_cleaned")
 
    df_validated = (
        df
        # ── CustomerID normalisation (value-level, only needed in silver) ─
        .withColumn("CustomerID", coalesce(col("CustomerID"), col("CustomerID")))
 
        # ── Region ────────────────────────────────────────────────────────
        .withColumn(
            "Region",
            when(col("Region").isin(*VALID_REGIONS), col("Region"))
        )
 
        # ── Education ─────────────────────────────────────────────────────
        .withColumn(
            "Education",
            when(col("Education").isin(*VALID_EDUCATIONS), col("Education"))
        )
 
        # ── Marital ───────────────────────────────────────────────────────
        .withColumn(
            "Marital",
            when(col("Marital").isin(*VALID_MARITALS), col("Marital"))
        )
 
        # ── Job: strip trailing "." first, then validate ──────────────────
        # regexp_replace removes any trailing period(s) so "admin." → "admin"
        .withColumn(
            "Job",
            when(
                trim(regexp_replace(col("Job"), r"\.$", "")).isin(*VALID_JOBS),
                trim(regexp_replace(col("Job"), r"\.$", ""))
            )
        )
    )
 
    return df_validated.groupBy("CustomerID").agg(
        first("Region",      ignorenulls=True).alias("Region"),
        first("State",       ignorenulls=True).alias("State"),
        first("City",        ignorenulls=True).alias("City"),
        first("Marital",     ignorenulls=True).alias("Marital"),
        first("Education",   ignorenulls=True).alias("Education"),
        first("Default",     ignorenulls=True).alias("Default"),
        first("Balance",     ignorenulls=True).alias("Balance"),
        first("HHInsurance", ignorenulls=True).alias("HHInsurance"),
        first("CarLoan",     ignorenulls=True).alias("CarLoan"),
        first("Job",         ignorenulls=True).alias("Job"),
        current_timestamp().alias("silver_timestamp"),
    )
 
 
@dlt.table(name="silver_customers_quarantine")
def silver_customers_quarantine():
    """
    RAW bronze rows that did not make it into silver.
 
        customers_cleaned  (3604 — raw bronze values, zero transforms)
            EXCEPT ALL
        silver_customers   (1604 — cleaned, one row per CustomerID)
        ═══════════════════════════════════════════════════════════════
        quarantine         (2000 — 100% original bronze values)
 
    Because customers_cleaned has ZERO transforms, every value here is
    exactly what was in bronze — terto, admin., bad marital, all intact.
    """
    cleaned = dlt.read("customers_cleaned").select(*CUSTOMER_COLS)
 
    silver = (
        dlt.read("silver_customers")
        .drop("silver_timestamp")
        .select(*CUSTOMER_COLS)
    )
 
    return (
        cleaned
        .exceptAll(silver)
        .withColumn("quarantine_timestamp", current_timestamp())
    )
 
 
# =========================================================
# 2. CLAIMS
# =========================================================
 
@dlt.view
def claims_cleaned():
    df = dlt.read("claims_bronze")
    return df.withColumn("incident_date", to_date(col("incident_date")))
 
 
@dlt.table(name="silver_claims")
def silver_claims():
    df = dlt.read("claims_cleaned")

    return (
        df
        .drop("incident_date") 
        .filter(col("ClaimID").isNotNull() & col("PolicyID").isNotNull())
        .dropDuplicates(["ClaimID"])
        .withColumn("silver_timestamp", current_timestamp())
    )

 
 
@dlt.table(name="silver_claims_quarantine")
def silver_claims_quarantine():
    df = dlt.read("claims_cleaned")
    return (
        df
        .filter(col("ClaimID").isNull() | col("PolicyID").isNull())
        .withColumn("quarantine_timestamp", current_timestamp())
    )
 
 
# =========================================================
# 3. POLICY
# =========================================================
 
@dlt.view
def policy_cleaned():
    df = dlt.read("policy_bronze")
    return df.withColumn("policy_bind_date", to_date(col("policy_bind_date")))
 
 
@dlt.table(name="silver_policy")
def silver_policy():
    df = dlt.read("policy_cleaned")
    return (
        df
        .filter(
            col("policy_number").isNotNull() &
            col("customer_id").isNotNull() &
            col("car_id").isNotNull()
        )
        .dropDuplicates(["policy_number"])
        .withColumn("silver_timestamp", current_timestamp())
    )
 
 
@dlt.table(name="silver_policy_quarantine")
def silver_policy_quarantine():
    df = dlt.read("policy_cleaned")
    return (
        df
        .filter(
            col("policy_number").isNull() |
            col("customer_id").isNull() |
            col("car_id").isNull()
        )
        .withColumn("quarantine_timestamp", current_timestamp())
    )
 
 
# =========================================================
# 4. SALES
# =========================================================
 
@dlt.view
def sales_cleaned():
    sales_cols = [
        "sales_id", "ad_placed_on", "sold_on", "original_selling_price",
        "Region", "State", "City", "seller_type", "owner", "car_id",
    ]
    df = dlt.read("sales_bronze").select(*sales_cols)
    return df.withColumn(
        "ad_date",
        to_timestamp(col("ad_placed_on"), "dd-MM-yyyy HH:mm"),
    )
 
 
@dlt.table(name="silver_sales")
def silver_sales():
    df = dlt.read("sales_cleaned")
    return (
        df
        .filter(col("ad_date").isNotNull())
        .withColumn("sold_date", to_timestamp(col("sold_on"), "dd-MM-yyyy HH:mm"))
        .withColumn(
            "status",
            when(col("sold_on").isNull(), "Unsold").otherwise("Sold"),
        )
        .withColumn(
            "days_unsold",
            when(
                col("sold_on").isNull(),
                datediff(current_date(), col("ad_date")),
            ).otherwise(
                datediff(col("sold_date"), col("ad_date")),
            ),
        )
        .withColumn(
            "risk_flag",
            when(
                col("status") == "Unsold",
                when(col("days_unsold") > 90, "HIGH")
                .when(col("days_unsold") > 30, "MEDIUM")
                .otherwise("LOW"),
            ).otherwise("NA"),
        )
        .dropDuplicates(["sales_id"])
        .withColumn("silver_timestamp", current_timestamp())
    )
 
 

@dlt.table(name="silver_sales_quarantine")
def silver_sales_quarantine():

    df = dlt.read("sales_cleaned")

    # ✅ Select only columns that truly exist
    base_cols = [
        c for c in [
            "sales_id",
            "ad_placed_on",
            "sold_on",
            "original_selling_price",
            "Region",
            "State",
            "City",
            "seller_type",
            "owner",
            "car_id",
            "ad_date",
        ]
        if c in df.columns
    ]

    cleaned = df.select(*base_cols)

    silver = (
        dlt.read("silver_sales")
        .drop(
            "sold_date",
            "status",
            "days_unsold",
            "risk_flag",
            "silver_timestamp",
        )
        .select(*base_cols)
    )

    return (
        cleaned
        .exceptAll(silver)
        .withColumn("quarantine_timestamp", current_timestamp())
    )
 
 
# =========================================================
# 5. CARS
# =========================================================
 
@dlt.view
def cars_cleaned():
    cars_cols = [
        "car_id", "name", "km_driven", "fuel", "transmission",
        "mileage", "engine", "max_power", "torque", "seats", "model",
    ]
    return dlt.read("cars_bronze").select(*cars_cols)
 
 
@dlt.table(name="silver_cars")
def silver_cars():
    df = dlt.read("cars_cleaned")
    return (
        df
        .filter(col("car_id").isNotNull())
        .dropDuplicates(["car_id"])
        .withColumn("silver_timestamp", current_timestamp())
    )
 
 
@dlt.table(name="silver_cars_quarantine")
def silver_cars_quarantine():
    df = dlt.read("cars_cleaned")
    return (
        df
        .filter(col("car_id").isNull())
        .withColumn("quarantine_timestamp", current_timestamp())
    )