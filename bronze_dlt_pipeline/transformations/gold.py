import dlt
from pyspark.sql.functions import col, when, current_date, datediff
from pyspark.sql import Row

# ================================
# 🔷 DIMENSION TABLES
# ================================

# 👤 dim_customer
@dlt.table(name="dim_customer")
def dim_customer():
    return (
        dlt.read("silver_customers")
        .select(
            col("CustomerID").alias("customer_id"),
            col("Region"),
            col("State"),
            col("City"),
            col("Marital").alias("marital_status"),
            col("Education"),
            col("Job")
        )
        .dropDuplicates(["customer_id"])
    )


# 🚗 dim_car
@dlt.table(name="dim_car")
def dim_car():
    return (
        dlt.read("silver_cars")
        .select(
            col("car_id"),
            col("model"),
            col("fuel"),
            col("transmission"),
            col("seats"),
            col("km_driven")
        )
        .dropDuplicates(["car_id"])
    )


# 📄 dim_policy (policy_number → policy_id)
@dlt.table(name="dim_policy")
def dim_policy():
    return (
        dlt.read("silver_policy")
        .select(
            col("policy_number").alias("policy_id"),
            col("policy_state"),
            col("policy_csl"),
            col("policy_deductable"),
            col("policy_annual_premium"),
            col("umbrella_limit"),
            col("customer_id")
        )
        .dropDuplicates(["policy_id"])
    )


# 🌍 dim_region (STATIC)
@dlt.table(name="dim_region")
def dim_region():
    data = [
        Row(region_id=1, region_name="East"),
        Row(region_id=2, region_name="West"),
        Row(region_id=3, region_name="South"),
        Row(region_id=4, region_name="Central")
    ]
    return spark.createDataFrame(data)


# ================================
# 🔶 FACT TABLES
# ================================

# 🚨 fact_claims
@dlt.table(name="fact_claims")
def fact_claims():

    claims = dlt.read("silver_claims")
    policy = dlt.read("dim_policy")
    customer = dlt.read("dim_customer")
    region = dlt.read("dim_region")

    df = (
        claims
        # join with policy using PolicyID to get policy details and customer_id
        .join(policy, claims["PolicyID"] == policy["policy_id"], "left")
        
        # join with customer to get Region
        .join(customer, policy["customer_id"] == customer["customer_id"], "left")

        # join with region dimension
        .join(region, customer["Region"] == region["region_name"], "left")
    )

    return df.select(
        col("ClaimID").alias("claim_id"),
        policy["policy_id"].alias("policy_id"),
        customer["customer_id"].alias("customer_id"),
        col("region_id"),

        
        col("Claim_Processed_On").alias("claim_processed_on"),

        col("incident_severity"),
        col("Claim_Rejected").alias("claim_rejected"),

    )


# 💰 fact_sales
@dlt.table(name="fact_sales")
def fact_sales():

    sales = dlt.read("silver_sales")
    car = dlt.read("dim_car")
    region = dlt.read("dim_region")

    df = (
        sales
        .join(car, "car_id", "left")
        .join(region, sales["Region"] == region["region_name"], "left")
    )

    return df.select(
        col("sales_id"),
        col("car_id"),
        col("region_id"),

        col("ad_date"),
        col("sold_date"),
        col("original_selling_price").alias("selling_price"),

        datediff(
            when(col("sold_date").isNull(), current_date()).otherwise(col("sold_date")),
            col("ad_date")
        ).alias("days_to_sell"),

        when(col("sold_date").isNull(), "Unsold").otherwise("Sold").alias("status")
    )


# 📦 OPTIONAL: fact_inventory_snapshot
@dlt.table(name="fact_inventory_snapshot")
def fact_inventory_snapshot():

    sales = dlt.read("fact_sales")

    return sales.select(
        col("car_id"),
        col("region_id"),
        col("days_to_sell").alias("days_unsold"),

        when(col("days_to_sell") > 90, "HIGH")
        .when(col("days_to_sell") > 30, "MEDIUM")
        .otherwise("LOW").alias("risk_flag")
    )
