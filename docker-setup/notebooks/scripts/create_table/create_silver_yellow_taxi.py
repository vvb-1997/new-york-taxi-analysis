def main(CATALOG_NAME, DATABASE_NAME, SILVER_TABLE_NAME):

    return f'''
        CREATE TABLE IF NOT EXISTS {CATALOG_NAME}.{DATABASE_NAME}.{SILVER_TABLE_NAME} (
            yellow_taxi_trip_id STRING,
            vendor_id INTEGER,
            pickup_year_month STRING,
            pickup_datetime TIMESTAMP_NTZ,
            dropoff_datetime TIMESTAMP_NTZ,
            passenger_count INTEGER,
            trip_distance DOUBLE,
            rate_code_id INTEGER,
            store_and_fwd_flag CHAR(1),
            pickup_location_id INTEGER,
            dropoff_location_id INTEGER,
            payment_type INTEGER,
            fare_amount DOUBLE,
            extra DOUBLE,
            mta_tax DOUBLE,
            tip_amount DOUBLE,
            tolls_amount DOUBLE,
            improvement_surcharge DOUBLE,
            total_amount DOUBLE,
            congestion_surcharge DOUBLE,
            airport_fee DOUBLE,
            cbd_congestion_fee DOUBLE,
            created_timestamp TIMESTAMP_NTZ,
            updated_timestamp TIMESTAMP_NTZ,
            file_name VARCHAR(200)
        )
        USING ICEBERG
        PARTITIONED BY (pickup_year_month, vendor_id)
        TBLPROPERTIES (
            'write.merge.mode' = 'merge-on-read',
            'write.update.mode' = 'merge-on-read',
            'write.delete.mode' = 'merge-on-read'
        )
    '''