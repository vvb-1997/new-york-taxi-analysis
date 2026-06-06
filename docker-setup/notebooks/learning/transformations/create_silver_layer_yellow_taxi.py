import sys
import os
import uuid

import pandas as pd

from pyspark.sql import functions as f
from pyspark.sql.types import StringType

script_dir = os.path.abspath('/home/spark/notebooks')

if script_dir not in sys.path:
    sys.path.append(script_dir)

from scripts.utils import spark_init, setup_db_tables, clean_raw_data
from scripts.create_table import create_silver_yellow_taxi

def init_args(input_config):
    config = {}
    
    config['CATALOG_NAME'] = input_config.get('CATALOG_NAME', 'local')
    config['DATABASE_NAME'] = input_config.get('DATABASE_NAME', 'nyc_taxi_data')
    config['SILVER_TABLE_NAME'] = input_config.get('SILVER_TABLE_NAME', 'silver_yellow_taxi_trip_data')
    config['TAXI_TYPE'] = input_config.get('TAXI_TYPE', 'yellow')
    config['YEAR'] = input_config.get('YEAR', '2025')
    config['MONTH'] = input_config.get('MONTH', '01')
    config['PK_COL_NAME'] = input_config.get('PK_COL_NAME', 'yellow_taxi_trip_id')
    config['STAGED_TABLE_NAME'] = input_config.get('STAGED_TABLE_NAME', "staged_yellow_taxi_source")
    
    config['DEDUP_COLS'] = [config['PK_COL_NAME'], 'total_amount']
    
    config['FULL_STG_TABLE_NAME'] = f"{config['CATALOG_NAME']}.{config['DATABASE_NAME']}.{config['STAGED_TABLE_NAME']}"
    
    # config['S3_TABLE_PATH'] = f"s3a://lakehouse/warehouse/{config['DATABASE_NAME']}/{config['STAGED_TABLE_NAME']}"
    
    config['TARGET_PATH'] = f"s3a://raw/NYC_DATA_ANALYSIS/trip-data/{config['TAXI_TYPE'].upper()}/{config['TAXI_TYPE']}_tripdata_{config['YEAR']}-{config['MONTH']}.parquet"

    return config

def create_deterministic_uuid(columns_to_hash):
    # Concatenate column values into a single string
    full_string = ":".join(str(c) for c in columns_to_hash)
    # Use a fixed namespace (e.g., NAMESPACE_DNS) for consistency
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, full_string))

def raw_remove_duplicates(yellow_taxi_df, cols_to_check, DEDUP_COLS):
    try:
        yellow_taxi_clean_df = clean_raw_data.filter_out_negative_values(
            yellow_taxi_df, cols_to_check
        )
    
        duplicates_df = clean_raw_data.check_duplicate_records(yellow_taxi_clean_df, DEDUP_COLS)
        
        duplicates_count = duplicates_df.count()
        print(f"Number of duplicates present in raw dataframe {duplicates_count}")
    
        if duplicates_count > 0:
            duplicates_df.show(truncate=False)
        
            yellow_taxi_clean_dedup_df = yellow_taxi_clean_df.dropDuplicates(DEDUP_COLS)
        else:
            yellow_taxi_clean_dedup_df = yellow_taxi_clean_df
        
        print(
            f"Count change before vs after: {yellow_taxi_clean_df.count()} --> {yellow_taxi_clean_dedup_df.count()}"
        )
    
        return yellow_taxi_clean_dedup_df, 1
    except Exception as e:
        print(f"Error while removing duplicates from raw dataframe: {e}")
        return None, 0

def save_staged_dataframe(
        yellow_taxi_clean_dedup_df, FULL_STG_TABLE_NAME, PK_COL_NAME, spark
    ):
    try:
        print(f"Dropping table metadata: {FULL_STG_TABLE_NAME}")
        spark.sql(f"DROP TABLE IF EXISTS {FULL_STG_TABLE_NAME} PURGE")
        
        # Write to disk with Partitioning, Bucketing, and Sorting
        (
            yellow_taxi_clean_dedup_df
            .repartition(500, PK_COL_NAME)     # Distribute data by ID (Mimics Bucketing) to prevent Skew/Spill
            .sortWithinPartitions(PK_COL_NAME) # Sort data inside the files (Mimics Sorting) to speed up the Join
            .writeTo(FULL_STG_TABLE_NAME)      # Registers in 'local' catalog
            .partitionedBy("year_month")       # Iceberg Hidden Partitioning
            .using("iceberg")                  # Explicitly use Iceberg format
            .create()                          # Explicitly calls CREATE, ensuring no version conflict logic runs
        )
        
        print(f"Staging complete. Table created at: {FULL_STG_TABLE_NAME}")
        return 1
    except Exception as e:
        print(f"Error while saving data in staging table: {e}")
        return 0

def setup_raw_dataframe(config, spark):
    try:
        column_config = {
            'year_month': f.date_format(f.col('tpep_pickup_datetime'), 'yyyy-MM'),
            'created_timestamp': f.current_timestamp(),
            'updated_timestamp': f.current_timestamp(),
            'file_name': f.lit(config['TARGET_PATH'])
        }
        
        columns_to_hash = f.array(
            f.col("VendorID").cast(StringType()),
            f.col("tpep_pickup_datetime").cast(StringType()),
            f.col("tpep_dropoff_datetime").cast(StringType()),
            f.col("PULocationID").cast(StringType()),
            f.col("DOLocationID").cast(StringType()),
            f.abs(f.col("total_amount")).cast(StringType()),
            f.col('passenger_count').cast(StringType()),
            f.col('trip_distance').cast(StringType())
        )
    
        cols_to_check = [
            'total_amount', 'passenger_count', 'trip_distance', 'fare_amount', 
            'extra', 'mta_tax', 'tip_amount', 'tolls_amount', 'improvement_surcharge', 
            'congestion_surcharge', 'Airport_fee', 'cbd_congestion_fee'
        ]

        print("\n=====READING RAW DATA===== \n")
        yellow_taxi_df = clean_raw_data.main(
            config['TARGET_PATH'], spark, column_config, config['PK_COL_NAME'], columns_to_hash
        )

        print(f"\n=====CREATING PRIMARY KEY {config['PK_COL_NAME']}===== \n")
        create_random_id = f.udf(create_deterministic_uuid, StringType())
        yellow_taxi_df = (
            yellow_taxi_df.withColumn(config['PK_COL_NAME'], create_random_id(columns_to_hash))
        )
        
        print("\n=====REMOVE DUPLICATES ROWS===== \n")
        yellow_taxi_clean_dedup_df, return_status = raw_remove_duplicates(yellow_taxi_df, cols_to_check, config['DEDUP_COLS'])
        if return_status == 0:
            return 0

        print("\n=====SAVE TO STAGE TABLE===== \n")
        return_status = save_staged_dataframe(
            yellow_taxi_clean_dedup_df, config['FULL_STG_TABLE_NAME'], config['PK_COL_NAME'], spark
        )
        if return_status == 0:
            return 0

        return 1
    except Exception as e:
        print(f"Error while setting raw dataframe: {e}")
        return 0

def create_silver_table(
        CATALOG_NAME, DATABASE_NAME, SILVER_TABLE_NAME, spark, fresh_table = False
    ):
    try:
        if fresh_table:
            spark.sql(f'DROP TABLE IF EXISTS {CATALOG_NAME}.{DATABASE_NAME}.{SILVER_TABLE_NAME}')
        
        create_table_sql = create_silver_yellow_taxi.main(CATALOG_NAME, DATABASE_NAME, SILVER_TABLE_NAME)
        spark.sql(create_table_sql)

        print(f"Silver Table created successfully {CATALOG_NAME}.{DATABASE_NAME}.{SILVER_TABLE_NAME}")
        return 1
    except Exception as e:
        print(f"Error while creating silver table {CATALOG_NAME}.{DATABASE_NAME}.{SILVER_TABLE_NAME}")
        return 0

def merge_stg_silver_tables(
    CATALOG_NAME, DATABASE_NAME, SILVER_TABLE_NAME, 
    FULL_STG_TABLE_NAME, PK_COL_NAME, spark
):
    try:
        merge_sql = f'''
            MERGE INTO {CATALOG_NAME}.{DATABASE_NAME}.{SILVER_TABLE_NAME} t
            USING {FULL_STG_TABLE_NAME} s
            ON t.{PK_COL_NAME} = s.{PK_COL_NAME} AND t.pickup_year_month = s.year_month
            AND ((t.total_amount > 0 AND s.total_amount > 0) OR (t.total_amount < 0 AND s.total_amount < 0))
            WHEN MATCHED THEN UPDATE SET t.updated_timestamp = s.updated_timestamp -- Update matched rows
            WHEN NOT MATCHED THEN -- Insert all unmatched source rows
                INSERT (
                    yellow_taxi_trip_id, vendor_id, pickup_year_month, pickup_datetime, dropoff_datetime, passenger_count, trip_distance, rate_code_id, store_and_fwd_flag, pickup_location_id, dropoff_location_id, payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount, improvement_surcharge, total_amount, congestion_surcharge, airport_fee, cbd_congestion_fee, created_timestamp, updated_timestamp, file_name
                ) 
                VALUES (
                    s.yellow_taxi_trip_id, s.VendorID, s.year_month, s.tpep_pickup_datetime, s.tpep_dropoff_datetime, s.passenger_count, trip_distance, s.RatecodeID, s.store_and_fwd_flag, s.PULocationID, s.DOLocationID, s.payment_type, fare_amount, s.extra, s.mta_tax, s.tip_amount, s.tolls_amount, s.improvement_surcharge, s.total_amount, congestion_surcharge, s.Airport_fee, s.cbd_congestion_fee, s.created_timestamp, s.updated_timestamp, s.file_name
                ) 
        '''
        
        spark.sql(merge_sql)
        return 1
    except Exception as e:
        print(f"Error while merging staged and silver tables: {e}")
        return 0

def main(input_config = {}):
    config = {}
    try:
        config = init_args(input_config)
        print(f"=====WORKING FOR RAW FILE {config['TARGET_PATH']}===== \n")

        print("\n=====INTIALIZING SPARK OBJECT===== \n")
        spark = spark_init.main(app_name='create_silver_layer')

        print("\n=====SETTING UP TABLES===== \n")
        return_setup_status, retry_count = 0, 0
        while return_setup_status == 0 and retry_count < 3:
            return_setup_status = setup_db_tables.main(config['CATALOG_NAME'], config['DATABASE_NAME'], spark)
            retry_count += 1

        print("\n=====SETTING UP CATALOG===== \n")
        if return_setup_status == 0 and retry_count < 3:
            print(f"Error while setting up catalog {config['CATALOG_NAME']} and database {config['DATABASE_NAME']}")
            return 0
        print(f"Successfully setup catalog {config['CATALOG_NAME']} and database {config['DATABASE_NAME']}")

        print("\n=====SETTING UP RAW DATAFRAME===== \n")
        return_status = setup_raw_dataframe(config, spark)
        if return_status == 0:
            return 0

        print("\n=====CREATING SILVER TABLE===== \n")
        return_status = create_silver_table(config['CATALOG_NAME'], config['DATABASE_NAME'], config['SILVER_TABLE_NAME'], spark)
        if return_status == 0:
            return 0

        print(f"\n=====MERGING STAGE {config['FULL_STG_TABLE_NAME']} AND SILVER TABLE {config['SILVER_TABLE_NAME']}===== \n")
        return_status = merge_stg_silver_tables(
            config['CATALOG_NAME'], config['DATABASE_NAME'], config['SILVER_TABLE_NAME'], 
            config['FULL_STG_TABLE_NAME'], config['PK_COL_NAME'], spark
        )
        if return_status == 0:
            return 0

        print(f"Successfully processed and merged data for {config['TARGET_PATH']}")

        print(f"Dropping table metadata: {config['FULL_STG_TABLE_NAME']}")
        spark.sql(f"DROP TABLE IF EXISTS {config['FULL_STG_TABLE_NAME']} PURGE")
        
        return 1
    except Exception as e:
        print(f"Error while processing for {config.get('TARGET_PATH')}: {e}")
        return 0

if __name__ == '__main__':
    input_config = {
        'CATALOG_NAME': 'local',
        'DATABASE_NAME': 'nyc_taxi_data',
        'SILVER_TABLE_NAME': 'silver_yellow_taxi_trip_data',
        'TAXI_TYPE': 'yellow',
        'YEAR': '2025',
        'MONTH': '10',
        'PK_COL_NAME': 'yellow_taxi_trip_id',
        'STAGED_TABLE_NAME': 'staged_yellow_taxi_source'
    }
    main(input_config)