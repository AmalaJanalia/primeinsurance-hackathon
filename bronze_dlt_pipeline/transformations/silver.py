import dlt
from pyspark.sql.functions import *
 
# =========================================================
# 1. CUSTOMERS
# =========================================================
 
# STEP 1: Normalize + Clean
@dlt.view
def customers_cleaned():
    df = dlt.read("customers_bronze")
 
    return df \
        .withColumn("CustomerID", coalesce(col("CustomerID"), col("Customer_ID"))) \
        .withColumn("Region",
            when(col("Region").isin("East","West","Central","South"), col("Region"))
        ) \
        .withColumn("Education",
            when(col("Education").isin("tertiary","secondary","primary","NA"), col("Education"))
        )
 
# STEP 2: SILVER (Merge duplicate rows into ONE customer)
@dlt.table(name="silver_customers")
def silver_customers():
 
    df = dlt.read("customers_cleaned")
 
    return df.groupBy("CustomerID").agg(
        first("Region", ignorenulls=True).alias("Region"),
        first("State", ignorenulls=True).alias("State"),
        first("City", ignorenulls=True).alias("City"),
        first("Marital", ignorenulls=True).alias("Marital"),
        first("Education", ignorenulls=True).alias("Education"),
        first("Default", ignorenulls=True).alias("Default"),
        first("Balance", ignorenulls=True).alias("Balance"),
        first("HHInsurance", ignorenulls=True).alias("HHInsurance"),
        first("CarLoan", ignorenulls=True).alias("CarLoan"),
        first("Job", ignorenulls=True).alias("Job"),
        current_timestamp().alias("silver_timestamp")
    )
 
# STEP 3: QUARANTINE (ONLY TRUE BAD DATA)
@dlt.table(name="silver_customers_quarantine")
def silver_customers_quarantine():
 
    df = dlt.read("customers_cleaned")
 
    return df.filter(
        col("CustomerID").isNull() |
        col("Region").isNull() |
        col("Education").isNull()
    ).withColumn("quarantine_timestamp", current_timestamp())
 
 
# =========================================================
# 2. CLAIMS
# =========================================================
 
@dlt.view
def claims_cleaned():
    df = dlt.read("claims_bronze")
 
    return df.withColumn(
        "incident_date",
        to_date(col("incident_date"))
    )
 
@dlt.table(name="silver_claims")
def silver_claims():
    df = dlt.read("claims_cleaned")
 
    return df.filter(
        col("ClaimID").isNotNull() &
        col("PolicyID").isNotNull()
    ).dropDuplicates(["ClaimID"]) \
     .withColumn("silver_timestamp", current_timestamp())
 
@dlt.table(name="silver_claims_quarantine")
def silver_claims_quarantine():
    df = dlt.read("claims_cleaned")
 
    return df.filter(
        col("ClaimID").isNull() |
        col("PolicyID").isNull()
    ).withColumn("quarantine_timestamp", current_timestamp())
 
 
# =========================================================
# 3. POLICY
# =========================================================
 
@dlt.view
def policy_cleaned():
    df = dlt.read("policy_bronze")
 
    return df.withColumn(
        "policy_bind_date",
        to_date(col("policy_bind_date"))
    )
 
@dlt.table(name="silver_policy")
def silver_policy():
    df = dlt.read("policy_cleaned")
 
    return df.filter(
        col("policy_number").isNotNull() &
        col("customer_id").isNotNull() &
        col("car_id").isNotNull()
    ).dropDuplicates(["policy_number"]) \
     .withColumn("silver_timestamp", current_timestamp())
 
@dlt.table(name="silver_policy_quarantine")
def silver_policy_quarantine():
    df = dlt.read("policy_cleaned")
 
    return df.filter(
        col("policy_number").isNull() |
        col("customer_id").isNull() |
        col("car_id").isNull()
    ).withColumn("quarantine_timestamp", current_timestamp())