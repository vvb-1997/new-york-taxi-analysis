'''
Flow of data [Yellow taxi]

Create or update rows in Dim tables. 
    - As the data is static, will do this activity one time
    - If any row from silver table is not present after the activity in Dim table, map those rows to NULL values

Insert rows in Fact table with data from both silver table and SK from Dim table

DIM TABLES
- Table Names:
    - vendor_dim
    - rate_code_dim
    - date_dim
    - time_dim
    - taxi_zone_dim
    - payment_type_dim
- Fix Dims (Rate Code, Payment Type, Taxi Zone, Vendor)
- Periodic Dims (Date, Time)
- Add row in each dim for NULL values

FACT TABLE
- Table Name: trip_fact
'''

