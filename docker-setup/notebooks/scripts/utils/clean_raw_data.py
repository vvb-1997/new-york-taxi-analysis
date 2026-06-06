import uuid
from pyspark.sql import functions as f
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType
import pandas as pd

'''
Ignore rows with below values
    total_amount > 0
    passenger_count > 0
    trip_distance > 0
    fare_amount > 0
    extra > 0
    mta_tax > 0
    tip_amount > 0
    tolls_amount > 0
    improvement_surcharge > 0
    congestion_surcharge > 0
    Airport_fee > 0
    cbd_congestion_fee > 0
    
    trip_id (hash of VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, total_amount, passenger_count, trip_distance), total_amount --> Unique
    If not unique keep only one row
'''

def get_non_zero_count(df, great_than_zero_cols):
    count_expressions = [
        f.sum(f.when(f.col(c) < 0, 1).otherwise(0)).alias(f"neg_count_{c}") 
        for c in great_than_zero_cols
    ]
    
    # Aggregate the results
    result_df = df.agg(*count_expressions)
    
    counts_dict = result_df.first().asDict()
    print(f"Total Rows in dataframe: {df.count()}\n")
    
    print("Non zero rows in each columns: \n")
    for col_name, count in counts_dict.items():
        print(f"{col_name.replace('neg_count_', '')}: {count}")
    print()

def filter_out_negative_values(df: DataFrame, columns_to_check: list = None) -> DataFrame:
    """
    Removes rows from a DataFrame if any specified column has a value less than 0.

    Args:
        df: The input PySpark DataFrame.
        columns_to_check: A list of column names to check for negative values. 
                          If None, all numeric columns are checked.

    Returns:
        A new DataFrame with rows containing negative values removed.
    """
    if columns_to_check is None:
        # Automatically select all numeric columns if none are specified
        columns_to_check = [col_name for col_name, dtype in df.dtypes if isinstance(df.schema[col_name].dataType, NumericType)]

    if not columns_to_check:
        print("No numeric columns found or specified to filter.")
        return df

    get_non_zero_count(df, columns_to_check)

    # Build the combined filter condition using a loop
    # Start with a condition that is always true (or an initial valid condition)
    # The final condition uses '&' (AND) logic, keeping only rows that satisfy *all* conditions
    combined_condition = f.lit(True) 
    for col_name in columns_to_check:
        combined_condition = combined_condition & (f.col(col_name) >= 0)

    # Apply the filter
    filtered_df = df.filter(combined_condition)

    print(f"Count change before vs after: {df.count()} --> {filtered_df.count()}")
    return filtered_df    

def read_raw_file(file_path, spark):
    return spark.read.parquet(file_path)

def add_columns(df, column_config):
    for new_col_name, col_func in column_config.items():
        df = df.withColumn(new_col_name, col_func)
    return df

def create_deterministic_uuid(columns_to_hash):
    # Concatenate column values into a single string
    full_string = ":".join(str(c) for c in columns_to_hash)
    # Use a fixed namespace (e.g., NAMESPACE_DNS) for consistency
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, full_string))

def check_duplicate_records(df, col_names):
    return df.groupBy(*col_names).count().filter(f.col('count') > 1)

def return_dedup_df(df, duplicates_df, col_names):
    return df.join(duplicates_df, on=col_names, how="anti")

def main(file_path, spark, column_config, pk_col_name, columns_to_hash):
    raw_df = read_raw_file(file_path, spark)
    
    # create_random_id = f.udf(create_deterministic_uuid, StringType())
    # column_config[pk_col_name] = create_random_id(columns_to_hash)

    clean_df = add_columns(raw_df, column_config)

    return clean_df