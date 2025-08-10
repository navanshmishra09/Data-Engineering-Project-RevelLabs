import sqlalchemy as sa
import pandas as pd
import numpy as np # Import numpy to generate NaN values

# -------------------------------------------------------------
# 1. Connection variables for the Cloud SQL Auth Proxy
# -------------------------------------------------------------
# The script now connects to the proxy, which runs on your local machine
server = '127.0.0.1' 
username = 'sqlserver'
password = 'sqlserver'
database = 'etl_data' 

# -------------------------------------------------------------
# 2. Build the connection string
# -------------------------------------------------------------
connection_string = f'mssql+pyodbc://{username}:{password}@{server}/{database}?driver=ODBC+Driver+17+for+SQL+Server'

try:
    engine = sa.create_engine(connection_string)
    
    # -------------------------------------------------------------
    # 3. Create a sample DataFrame with redundancy and NaN values
    # -------------------------------------------------------------
    data = {
        'order_id': [101, 102, 103, 104, 105, 101, 106, 107, 108, 109],
        'product_name': ['Laptop', 'Mouse', 'Keyboard', 'Monitor', 'Laptop', 'Laptop', 'Printer', 'Mouse', 'Webcam', 'Router'],
        'customer_id': [1, 2, 3, 4, 1, 1, 5, 2, 6, 7],
        'quantity': [1, 2, 1, 1, 1, 1, 2, np.nan, 1, 1], # Introducing a NaN value
        'price': [1200, 25, 75, 200, 1200, 1200, 300, 25, 50, 80],
        'city': ['New York', 'Los Angeles', 'Chicago', 'Houston', 'New York', 'New York', 'Phoenix', 'Los Angeles', 'Dallas', 'Austin']
    }
    df = pd.DataFrame(data)
    
    print("Generated DataFrame with sample data:")
    print(df)
    
    # -------------------------------------------------------------
    # 4. Load the DataFrame into a new table in your database
    # -------------------------------------------------------------
    table_name = 'sales_data_from_script' 
    df.to_sql(table_name, engine, if_exists='replace', index=False)
    
    print(f"\nSuccessfully loaded generated data into table '{table_name}'!")
    
    # Optional: Verify the data was loaded by reading it back
    df_from_sql = pd.read_sql_query(f'SELECT * FROM {table_name}', engine)
    print("\nData retrieved from the database:")
    print(df_from_sql.head(10))

except Exception as e:
    print(f"Error occurred: {e}")