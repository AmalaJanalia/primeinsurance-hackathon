import dlt
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    coalesce,
    trim
)
 
base_path = "/Volumes/hackathon_insurance/raw/insurance_files"
 
# =========================
# CUSTOMERS BRONZE (FINAL FIX)
# =========================
@dlt.table(
    name="customers_bronze",
    comment="Raw customers data with normalized customer_id (schema-safe)"
)
def customers_bronze():
 
    def read_customers(path_pattern: str, source_label: str):
        return (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(path_pattern)
            .withColumn("source_file", lit(source_label))
        )
 
    customers_from_folders = read_customers(
        f"{base_path}/Insurance*/customers*.csv",
        f"{base_path}/Insurance*/customers*.csv"
    )
 
    customers_from_root = read_customers(
        f"{base_path}/customers*.csv",
        f"{base_path}/customers*.csv"
    )
 
    unified = customers_from_folders.unionByName(
        customers_from_root,
        allowMissingColumns=True
    )
 
    # ✅ Ensure all possible ID columns exist (schema-safe)
    for c in ["customerID", "Customer_ID", "cust_id"]:
        if c not in unified.columns:
            unified = unified.withColumn(c, lit(None))
 
    return (
        unified
        .withColumn(
            "customer_id",
            trim(
                coalesce(
                    col("customerID"),
                    col("Customer_ID"),
                    col("cust_id")
                )
            )
        )
        # ✅ Drop raw ID variants after normalization
        .drop("customerID", "Customer_ID", "cust_id")
        .withColumn("ingested_at", current_timestamp())
    )
 
 
# =================
# CLAIMS BRONZE
# =================
@dlt.table(
    name="claims_bronze",
    comment="Raw claims data loaded exactly as received from all source folders/files"
)
def claims_bronze():
    claims_from_folders = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/claims*.json")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/claims*.json"))
    )
 
    claims_from_root = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/claims*.json")
        .withColumn("source_file", lit(f"{base_path}/claims*.json"))
    )
 
    return (
        claims_from_folders
        .unionByName(claims_from_root, allowMissingColumns=True)
        .withColumn("ingested_at", current_timestamp())
    )
 
 
# =================
# POLICY BRONZE
# =================
@dlt.table(
    name="policy_bronze",
    comment="Raw policy data loaded exactly as received"
)
def policy_bronze():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option(
            "cloudFiles.schemaHints",
            "policy_id STRING, customer_id STRING, start_date STRING, "
            "end_date STRING, policy_type STRING, premium STRING"
        )
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/*polic*.csv")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/*polic*.csv"))
        .withColumn("ingested_at", current_timestamp())
    )
 
 
# =================
# SALES BRONZE
# =================
@dlt.table(
    name="sales_bronze",
    comment="Raw sales data loaded exactly as received"
)
def sales_bronze():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/*ales*.csv")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/*ales*.csv"))
        .withColumn("ingested_at", current_timestamp())
    )
 
 
# =================
# CARS BRONZE
# =================
@dlt.table(
    name="cars_bronze",
    comment="Raw cars data loaded exactly as received"
)
def cars_bronze():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option(
            "cloudFiles.schemaHints",
            "car_id STRING, make STRING, model STRING, "
            "year STRING, vin STRING, owner_id STRING"
        )
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/*car*.csv")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/*car*.csv"))
        .withColumn("ingested_at", current_timestamp())
    )