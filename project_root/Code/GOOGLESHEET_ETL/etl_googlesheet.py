import gspread
import polars as pl
import os
from google.cloud import bigquery
from google.oauth2 import service_account
import pandas_gbq # Used for convenient DataFrame to BigQuery loading
import numpy as np # Import numpy to use np.nan
import pandas as pd # Import pandas for type checking
import itertools # For cyclic iteration over fill lists

# --- Configuration ---
# IMPORTANT: Replace this with the actual path to your service account JSON key file.
# It's recommended to store this file securely and not hardcode it directly in production.
# Using a raw string (r'...') or forward slashes for Windows paths is recommended.
SERVICE_ACCOUNT_KEY_PATH = r'D:\Revel Labs\Data Engineering\project_root\GOOGLESHEET_ETL\service-account-key.json'

# Google Sheets Configuration
SPREADSHEET_NAME = "Sheet1"
SOURCE_WORKSHEET_NAME = "Sheet1"
# We'll still load to a Google Sheet for demonstration, but the primary target is BigQuery
TARGET_WORKSHEET_NAME = "Transformed Data (Sheet)"

# BigQuery Configuration
# IMPORTANT: Replace with your actual Google Cloud Project ID
GCP_PROJECT_ID = 'eminent-glider-445516-v4'
BIGQUERY_DATASET_NAME = 'GoogleSheet_Dataset' # Corrected dataset name
BIGQUERY_TABLE_NAME = 'transformed_data'

# --- Data for Imputation ---
PRODUCT_CODE_FILLS = [
    "PROD201", "PROD202", "PROD203", "PROD204",
    "PROD205", "PROD206", "PROD207", "PROD208"
]

CUSTOMER_NAME_FILLS = [
    "Aarav Sharma", "Diya Patel", "Rohan Mehta", "Kavya Reddy", "Aryan Verma",
    "Isha Kapoor", "Vivaan Joshi", "Anaya Deshmukh", "Aditya Nair", "Meera Singh",
    "Siddharth Choudhary", "Nisha Malhotra", "Kunal Bansal", "Sneha Rao",
    "Harsh Thakur", "Pooja Das", "Tanishq Saxena", "Aisha Pillai", "Manav Sinha",
    "Riya Kulkarni", "Ishaan Jain", "Priya Bhatt", "Veer Agarwal", "Anjali Tiwari",
    "Arnav Ghosh", "Sanjana Iyer", "Krish Menon", "Neha Dubey", "Yash Chauhan",
    "Simran Jha", "Dhruv Tripathi", "Tanya Rathi", "Parth Khanna", "Avni Srivastava",
    "Karan Khatri", "Aditi Vyas", "Rahul Rawat", "Nandini Sehgal", "Rajat Mishra",
    "Shruti Mahajan"
]

LOCATION_FILLS = [
    "Beijing", "Shanghai", "Guangzhou", "Shenzhen", "Chengdu",
    "Hangzhou", "Wuhan", "Xi'an", "Chongqing", "Nanjing", "Tianjin"
]

def run_etl_google_sheets_to_bigquery():
    """
    Performs an ETL process:
    1. Extracts data from a Google Sheet using gspread.
    2. Transforms data using polars based on the specified schema and cleaning rules.
    3. Loads transformed data to Google BigQuery.
    4. (Optional) Loads transformed data back to a Google Sheet for verification.
    """
    print("Starting ETL process for Google Sheets to BigQuery...")

    try:
        # --- Authentication for Google Sheets and BigQuery ---
        print(f"1. Authenticating using service account: {SERVICE_ACCOUNT_KEY_PATH}")
        if not os.path.exists(SERVICE_ACCOUNT_KEY_PATH):
            print(f"Error: Service account key file not found at {SERVICE_ACCOUNT_KEY_PATH}")
            print("Please update SERVICE_ACCOUNT_KEY_PATH with the correct path to your JSON key file.")
            return

        # gspread client for Google Sheets
        gc = gspread.service_account(filename=SERVICE_ACCOUNT_KEY_PATH)
        print("   gspread authenticated.")

        # BigQuery client for BigQuery
        credentials = service_account.Credentials.from_service_account_file(SERVICE_ACCOUNT_KEY_PATH)
        bq_client = bigquery.Client(credentials=credentials, project=GCP_PROJECT_ID)
        print("   BigQuery client authenticated.")

        # --- E: Extract Data from Google Sheets ---
        print(f"\n2. Extracting data from Google Sheet '{SPREADSHEET_NAME}' -> '{SOURCE_WORKSHEET_NAME}'")
        spreadsheet = gc.open(SPREADSHEET_NAME)
        source_worksheet = spreadsheet.worksheet(SOURCE_WORKSHEET_NAME)
        all_values = source_worksheet.get_all_values()

        if not all_values:
            print(f"No data found in '{SOURCE_WORKSHEET_NAME}'. Exiting.")
            return

        header = all_values[0]
        data_rows = all_values[1:]
        print(f"   Extracted {len(data_rows)} rows with {len(header)} columns.")

        # --- T: Transform Data with Polars ---
        print("\n3. Transforming data with Polars (Enhanced Cleaning)...")

        # Create Polars DataFrame with explicit schema for better control
        df = pl.DataFrame(data_rows, schema=header)

        print("\n   Original DataFrame Schema:")
        print(df.schema)
        print("\n   Original DataFrame Head:")
        print(df.head())

        # --- Cleaning and Transformation Steps ---

        # 1. Handle empty strings by converting them to None (null) first
        # This ensures that subsequent fill_null operations correctly identify them.
        df = df.with_columns([
            pl.col("Product_Code").replace("", None).alias("Product_Code"),
            pl.col("Customer_Name").replace("", None).alias("Customer_Name"),
            pl.col("Location").replace("", None).alias("Location")
        ])

        # New step: Map string numbers in 'Qty' to actual integers
        # This needs to happen before casting to Int64 to ensure correct numeric conversion
        df = df.with_columns(
            pl.col("Qty").str.to_lowercase().replace({
                "one": "1", "two": "2", "three": "3", "four": "4", "five": "5",
                "six": "6", "seven": "7", "eight": "8", "nine": "9", "ten": "10"
                # Add more as needed based on your data
            }, default=pl.col("Qty").str.to_lowercase()).alias("Qty_Cleaned_String")
        )

        # 2. Qty: Convert to Int64, fill NaN/empty strings with 0, then replace 0s with mode
        # Calculate mode *before* replacing 0s, but after initial casting
        cleaned_qty_series = df.get_column("Qty_Cleaned_String").cast(pl.Int64, strict=False).fill_null(0)
        qty_mode = cleaned_qty_series.mode().to_list()[0] # .mode() returns a Series, take the first element

        df = df.with_columns([
            # Use Qty_Cleaned_String, cast to Int64, fill nulls (from non-numeric or original empty) with 0
            pl.col("Qty_Cleaned_String").cast(pl.Int64, strict=False).fill_null(0).alias("Qty_Temp")
        ]).with_columns([
            # Now, replace 0s in Qty_Temp with the calculated mode
            pl.when(pl.col("Qty_Temp") == 0)
            .then(pl.lit(qty_mode))
            .otherwise(pl.col("Qty_Temp"))
            .alias("Qty")
        ]).drop("Qty_Cleaned_String", "Qty_Temp") # Drop temporary columns


        # 3. Price_Per_Unit: Convert to Float64, fill nulls with mean
        # Calculate mean *before* filling nulls
        cleaned_price_series = df.get_column("Price_Per_Unit").cast(pl.Float64, strict=False)
        price_mean = cleaned_price_series.mean()

        df = df.with_columns([
            pl.col("Price_Per_Unit").cast(pl.Float64, strict=False).fill_null(price_mean).alias("Price_Per_Unit")
        ])

        # 4. Sale_Date: Convert string to Date type
        df = df.with_columns(
            pl.col("Sale_Date").str.strptime(pl.Date, format="%Y-%m-%d", strict=False).alias("Sale_Date")
        )

        # 5. Customer_Name: Convert to Title Case, then fill nulls with cyclic list
        customer_name_iter = itertools.cycle(CUSTOMER_NAME_FILLS)
        df = df.with_columns([
            pl.col("Customer_Name").str.to_titlecase().alias("Customer_Name_Temp") # Apply title case first
        ]).with_columns([
            pl.when(pl.col("Customer_Name_Temp").is_null())
            .then(pl.Series(list(itertools.islice(customer_name_iter, df.height))).alias("Customer_Name_Fill")) # Create a series of fill values
            .otherwise(pl.col("Customer_Name_Temp"))
            .alias("Customer_Name")
        ]).drop("Customer_Name_Temp") # Drop the temporary column

        # 6. Location: Convert to Title Case, then fill nulls with cyclic list
        location_iter = itertools.cycle(LOCATION_FILLS)
        df = df.with_columns([
            pl.col("Location").str.to_titlecase().alias("Location_Temp") # Apply title case first
        ]).with_columns([
            pl.when(pl.col("Location_Temp").is_null())
            .then(pl.Series(list(itertools.islice(location_iter, df.height))).alias("Location_Fill")) # Create a series of fill values
            .otherwise(pl.col("Location_Temp"))
            .alias("Location")
        ]).drop("Location_Temp") # Drop the temporary column

        # 7. Product_Code: Fill nulls with cyclic list (after empty strings to None)
        product_code_iter = itertools.cycle(PRODUCT_CODE_FILLS)
        df = df.with_columns([
            pl.when(pl.col("Product_Code").is_null())
            .then(pl.Series(list(itertools.islice(product_code_iter, df.height))).alias("Product_Code_Fill")) # Create a series of fill values
            .otherwise(pl.col("Product_Code"))
            .alias("Product_Code")
        ])


        # Ensure all columns are in the desired order and no extra columns remain
        df = df.select([
            "Order_ID",
            "Product_Code",
            "Qty",
            "Price_Per_Unit",
            "Sale_Date",
            "Customer_Name",
            "Location",
            "Order_Status"
        ])

        print("\n   Transformed DataFrame Schema:")
        print(df.schema)
        print("\n   Transformed DataFrame Head:")
        print(df.head())
        print(f"   Transformed data has {df.height} rows and {df.width} columns.")

        # --- L: Load Transformed Data to BigQuery ---
        print(f"\n4. Loading transformed data to BigQuery: {GCP_PROJECT_ID}.{BIGQUERY_DATASET_NAME}.{BIGQUERY_TABLE_NAME}")

        # Define BigQuery Dataset and Table references
        dataset_ref = bq_client.dataset(BIGQUERY_DATASET_NAME)
        table_ref = dataset_ref.table(BIGQUERY_TABLE_NAME)

        # Check if dataset exists, create if not
        try:
            bq_client.get_dataset(dataset_ref)
            print(f"   BigQuery dataset '{BIGQUERY_DATASET_NAME}' already exists.")
        except Exception:
            print(f"   BigQuery dataset '{BIGQUERY_DATASET_NAME}' not found. Creating it...")
            bq_client.create_dataset(bigquery.Dataset(dataset_ref))
            print(f"   Dataset '{BIGQUERY_DATASET_NAME}' created.")

        # Convert Polars DataFrame to Pandas DataFrame, which pandas_gbq can directly upload
        pandas_df = df.to_pandas()

        # BigQuery Schema (REQUIRED format for pandas_gbq's table_schema argument)
        bq_schema = [
            {"name": "Order_ID", "type": "STRING", "mode": "NULLABLE"},
            {"name": "Product_Code", "type": "STRING", "mode": "NULLABLE"},
            {"name": "Qty", "type": "INTEGER", "mode": "NULLABLE"},
            {"name": "Price_Per_Unit", "type": "FLOAT", "mode": "NULLABLE"},
            {"name": "Sale_Date", "type": "DATE", "mode": "NULLABLE"},
            {"name": "Customer_Name", "type": "STRING", "mode": "NULLABLE"},
            {"name": "Location", "type": "STRING", "mode": "NULLABLE"},
            {"name": "Order_Status", "type": "STRING", "mode": "NULLABLE"},
        ]

        # Load data to BigQuery
        pandas_gbq.to_gbq(
            pandas_df,
            destination_table=f"{BIGQUERY_DATASET_NAME}.{BIGQUERY_TABLE_NAME}",
            project_id=GCP_PROJECT_ID,
            if_exists='replace', # 'replace' (overwrite), 'append', or 'fail'
            table_schema=bq_schema,
            credentials=credentials
        )
        print(f"   Successfully loaded data to BigQuery table: {BIGQUERY_DATASET_NAME}.{BIGQUERY_TABLE_NAME}")

        # --- L: Load Transformed Data to Google Sheets (Optional for verification) ---
        print(f"\n5. Loading transformed data to Google Sheets worksheet: '{TARGET_WORKSHEET_NAME}' (for verification)")

        # Convert Polars DataFrame to a Pandas DataFrame for easier handling of NaNs and Timestamps
        df_to_load_sheet_pandas = df.to_pandas()

        # Explicitly handle date and float columns for Google Sheets compatibility
        for col in df_to_load_sheet_pandas.columns:
            # Convert datetime/Timestamp columns to string format
            if pd.api.types.is_datetime64_any_dtype(df_to_load_sheet_pandas[col]):
                df_to_load_sheet_pandas[col] = df_to_load_sheet_pandas[col].dt.strftime("%Y-%m-%d").replace({np.nan: None})
            # Convert float NaNs to None
            elif pd.api.types.is_float_dtype(df_to_load_sheet_pandas[col]):
                df_to_load_sheet_pandas[col] = df_to_load_sheet_pandas[col].replace({np.nan: None})
            # Convert integer NaNs (if any, though Polars fill_null(0) should prevent this)
            elif pd.api.types.is_integer_dtype(df_to_load_sheet_pandas[col]):
                df_to_load_sheet_pandas[col] = df_to_load_sheet_pandas[col].replace({np.nan: None})


        # Convert the Pandas DataFrame to a list of lists, including headers
        output_data_sheet = [list(df_to_load_sheet_pandas.columns)] + df_to_load_sheet_pandas.values.tolist()


        try:
            target_sheet_worksheet = spreadsheet.worksheet(TARGET_WORKSHEET_NAME)
            print(f"   Worksheet '{TARGET_WORKSHEET_NAME}' already exists. Clearing its content...")
            target_sheet_worksheet.clear()
        except gspread.exceptions.WorksheetNotFound:
            print(f"   Worksheet '{TARGET_WORKSHEET_NAME}' not found. Creating a new one...")
            target_sheet_worksheet = spreadsheet.add_worksheet(
                title=TARGET_WORKSHEET_NAME,
                rows=len(output_data_sheet) + 100,
                cols=len(df_to_load_sheet_pandas.columns)
            )

        target_sheet_worksheet.update(output_data_sheet)
        print(f"   Successfully loaded {len(output_data_sheet) - 1} rows to '{TARGET_WORKSHEET_NAME}' in Google Sheets.")

        print("\nETL process completed successfully!")

    except gspread.exceptions.APIError as e:
        print(f"Google Sheets API Error: {e}")
        print("Please check your service account permissions for Google Sheets and ensure the spreadsheet/worksheet names are correct.")
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        print("Please review the error message, your code, and your Google Cloud/BigQuery setup.")

if __name__ == "__main__":
    run_etl_google_sheets_to_bigquery()