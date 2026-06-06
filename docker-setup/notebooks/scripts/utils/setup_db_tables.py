app_name = 'setup_tables'

def main(catalog_name, db_name, spark):
    try:
        catalogs_list = [c.name for c in spark.catalog.listCatalogs()]
        if catalog_name not in catalogs_list:
            print(f"Catalog '{catalog_name}' does not exist in {catalogs_list}.")
            return 0
    
        # Set the current catalog to a different one (e.g., "my_catalog")
        spark.catalog.setCurrentCatalog(catalog_name)
        
        # Verify the change
        new_catalog = spark.catalog.currentCatalog()
        print(f"Current catalog: {new_catalog}")
    
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog_name}.{db_name}")
    
        database_list = [d.name for d in spark.catalog.listDatabases()]
        if db_name not in database_list:
            print(f"Database '{db_name}' has not be created.")
            return 0
    
        # Set the current database
        spark.catalog.setCurrentDatabase(db_name)
        
        # Verify the change
        current_db = spark.catalog.currentDatabase()
        print(f"Current database: {current_db}")
    
        return 1
    except Exception as e:
        print(f"Error while setting up database and tables: {e}")
        return 0