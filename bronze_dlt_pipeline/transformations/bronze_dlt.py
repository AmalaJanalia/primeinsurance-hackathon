import dlt
from pyspark.sql.functions import col, current_timestamp, lit

base_path = "/Volumes/prime_insurance/raw/insurance_files"

@dlt.table(
    name="customers_bronze",
    comment="Raw customers data loaded exactly as received from all source folders/files"
)
def customers_bronze():
    customers_from_folders = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/customers*.csv")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/customers*.csv"))
    )

    customers_from_root = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/customers*.csv")
        .withColumn("source_file", lit(f"{base_path}/customers*.csv"))
    )

    return (
        customers_from_folders
        .unionByName(customers_from_root, allowMissingColumns=True)
        .withColumn("ingested_at", current_timestamp())
    )


@dlt.table(
    name="claims_bronze",
    comment="Raw claims data loaded exactly as received from all source folders/files"
)
def claims_bronze():
    claims_from_folders = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/claims*.json")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/claims*.json"))
    )

    claims_from_root = (
        spark.readStream.format("cloudFiles")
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


@dlt.table(
    name="policy_bronze",
    comment="Raw policy data loaded exactly as received"
)
def policy_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaHints", "policy_id STRING, customer_id STRING, start_date STRING, end_date STRING, policy_type STRING, premium STRING")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/*polic*.csv")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/*polic*.csv"))
        .withColumn("ingested_at", current_timestamp())
    )


@dlt.table(
    name="sales_bronze",
    comment="Raw sales data loaded exactly as received"
)
def sales_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/*ales*.csv")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/*ales*.csv"))
        .withColumn("ingested_at", current_timestamp())
    )


@dlt.table(
    name="cars_bronze",
    comment="Raw cars data loaded exactly as received"
)
def cars_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaHints", "car_id STRING, make STRING, model STRING, year STRING, vin STRING, owner_id STRING")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{base_path}/Insurance*/*car*.csv")
        .withColumn("source_file", lit(f"{base_path}/Insurance*/*car*.csv"))
        .withColumn("ingested_at", current_timestamp())
    )
