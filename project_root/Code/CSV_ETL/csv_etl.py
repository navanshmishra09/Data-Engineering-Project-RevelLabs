import pandas as pd
from google.cloud import bigquery, storage
from google.oauth2 import service_account
import os
from datetime import datetime
import numpy as np # Import numpy for NaN values
import io # Added: Import the io module

# --- Configuration (UPDATE THESE VALUES) ---
# IMPORTANT: GCP_PROJECT_ID must be the actual Project ID (e.g., "my-data-project-12345"), NOT the Project Name (e.g., "My Project 12345").
# Project IDs do not contain spaces. Find it in Google Cloud Console project selector.
GCP_PROJECT_ID = "calm-collective-466809-v7" # Your Google Cloud Project ID
BQ_ANALYTICAL_DATASET_ID = "CSV_dataset" # Your BigQuery Dataset ID (e.g., "sales_analytics")
# UPDATED: Changed table name to reflect non-aggregated data
BQ_FINAL_TABLE_ID = "cleaned_sales_data_full" # Name of the final transformed table in BigQuery

# GCS Source Configuration
GCS_BUCKET_NAME = "data_engineering_data" # Your GCS bucket name where the raw CSV is stored
# UPDATED: Include the folder path in the blob name
GCS_SOURCE_BLOB_NAME = "CSV File/sales_data_with_redundancy_and_nan.csv" 

# Service Account Key Path
# Place your service account key JSON file in the same directory as this script,
# or provide the full path to it.
SERVICE_ACCOUNT_KEY_PATH = r"D:\Revel Labs\Data Engineering\project_root\CSV_ETL\service-account-key.json" # Corrected path for Windows

# --- ETL Function Definitions ---

def extract_data_from_gcs(bucket_name, blob_name, project_id, credentials):
    """
    Extracts raw data from a CSV file in a GCS bucket into a Pandas DataFrame.
    """
    print(f"--- EXTRACT PHASE ---")
    print(f"Attempting to extract data from gs://{bucket_name}/{blob_name}")
    try:
        storage_client = storage.Client(project=project_id, credentials=credentials)
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)

        # Download the file content from GCS as a string
        csv_content = blob.download_as_string()
        
        # Read the content into a pandas DataFrame
        df_raw = pd.read_csv(io.StringIO(csv_content.decode('utf-8')))
        
        print(f"Successfully extracted {len(df_raw)} rows from GCS.")
        print("Raw DataFrame head:")
        print(df_raw.head())
        print("\nRaw DataFrame info:")
        df_raw.info()
        return df_raw
    except Exception as e:
        print(f"An error occurred during GCS extraction: {e}")
        return pd.DataFrame()

def transform_csv_data(df_raw):
    """
    Transforms the raw Pandas DataFrame from the CSV file.
    This includes data cleaning, standardization, and duplicate removal.
    This function will now return the full cleaned dataset, not an aggregated one.
    """
    print(f"\n--- TRANSFORM PHASE ---")
    if df_raw.empty:
        print("No raw data to transform. Skipping transformation.")
        return pd.DataFrame()

    df_transformed = df_raw.copy() # Work on a copy to preserve the original raw data

    # 1. Column Renaming: Standardize to snake_case and align with target schema
    print("1. Renaming columns to snake_case...")
    column_mapping = {
        'InvoiceID': 'invoice_id',
        'Date': 'transaction_date',
        'Product': 'product_name',
        'Category': 'product_category',
        'UnitPrice': 'unit_price',
        'Quantity': 'quantity',
        'TotalPrice': 'total_price'
    }
    df_transformed.rename(columns=column_mapping, inplace=True)
    print(f"Columns after renaming: {df_transformed.columns.tolist()}")

    # 2. Data Type Conversion and Error Handling
    print("2. Converting data types and handling errors...")
    
    # Convert 'transaction_date' to datetime.date object
    df_transformed['transaction_date'] = pd.to_datetime(df_transformed['transaction_date'], errors='coerce').dt.date
    
    # Convert numeric columns, coercing errors to NaN
    # Then fill NaNs in numeric columns with 0 before converting to int for quantity
    numeric_cols = ['unit_price', 'quantity', 'total_price']
    for col in numeric_cols:
        if col in df_transformed.columns:
            df_transformed[col] = pd.to_numeric(df_transformed[col], errors='coerce')

    # 3. Handle Missing Values
    print("3. Handling missing values...")
    
    # Fill string/object NaNs with 'Unknown' for 'product_name' and 'product_category'
    df_transformed['product_name'] = df_transformed['product_name'].fillna('Unknown')
    df_transformed['product_category'] = df_transformed['product_category'].fillna('Unknown')

    # Drop rows where critical numerical values (unit_price, quantity) are missing after conversion
    initial_rows_before_drop_na = len(df_transformed)
    df_transformed.dropna(subset=['unit_price', 'quantity'], inplace=True)
    if len(df_transformed) < initial_rows_before_drop_na:
        print(f"Dropped {initial_rows_before_drop_na - len(df_transformed)} rows due to missing critical numeric values.")

    # Drop rows where 'transaction_date' is NaT (invalid date)
    initial_rows_before_date_drop = len(df_transformed)
    df_transformed.dropna(subset=['transaction_date'], inplace=True)
    if len(df_transformed) < initial_rows_before_date_drop:
        print(f"Dropped {initial_rows_before_date_drop - len(df_transformed)} rows due to invalid 'transaction_date'.")

    # Convert 'quantity' to integer type after handling NaNs
    df_transformed['quantity'] = df_transformed['quantity'].astype(int)

    # 4. Remove Duplicates
    print("4. Removing duplicate records...")
    initial_rows_before_dedupe = len(df_transformed)
    # Using all columns to identify duplicates for a full row deduplication
    df_transformed.drop_duplicates(keep='first', inplace=True)
    if len(df_transformed) < initial_rows_before_dedupe:
        print(f"Removed {initial_rows_before_dedupe - len(df_transformed)} duplicate rows.")

    # 5. Standardization: Trim whitespace and lowercase string columns
    print("5. Standardizing text fields (trimming, lowercasing)...")
    for col in ['product_name', 'product_category']:
        if col in df_transformed.columns:
            df_transformed[col] = df_transformed[col].astype(str).str.strip().str.lower()

    # Add source system and processed timestamp for audit to the non-aggregated data
    df_transformed['source_system'] = 'csv_file'
    df_transformed['processed_at'] = datetime.now()

    print("Transformation complete. Transformed DataFrame head:")
    print(df_transformed.head())
    print("\nTransformed DataFrame info:")
    df_transformed.info()

    # This function now returns the full cleaned DataFrame, not an aggregated one.
    return df_transformed

def load_data_to_bigquery(df_transformed, project_id, dataset_id, table_id, credentials):
    """
    Loads the transformed Pandas DataFrame into a BigQuery table.
    """
    print(f"\n--- LOAD PHASE ---")
    if df_transformed.empty:
        print("No transformed data to load. Skipping load.")
        return False

    print(f"Attempting to load {len(df_transformed)} rows into BigQuery table: {project_id}.{dataset_id}.{table_id}...")
    try:
        bq_client = bigquery.Client(project=project_id, credentials=credentials)

        # Ensure the dataset exists
        dataset_ref = bq_client.dataset(dataset_id)
        try:
            bq_client.get_dataset(dataset_ref)
            print(f"BigQuery Dataset '{dataset_id}' already exists.")
        except Exception:
            dataset = bigquery.Dataset(dataset_ref)
            dataset.location = "US" # Set your desired location (e.g., "US", "EU", "asia-south1")
            bq_client.create_dataset(dataset, timeout=30)
            print(f"BigQuery Dataset '{dataset_id}' created.")

        full_table_id = f"{project_id}.{dataset_id}.{table_id}"

        # Define schema explicitly for the final non-aggregated table.
        # This MUST match the output of your transform_csv_data function.
        schema = [
            bigquery.SchemaField("invoice_id", "INTEGER", mode="NULLABLE"),
            bigquery.SchemaField("transaction_date", "DATE", mode="NULLABLE"),
            bigquery.SchemaField("product_name", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("product_category", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("unit_price", "FLOAT", mode="NULLABLE"),
            bigquery.SchemaField("quantity", "INTEGER", mode="NULLABLE"),
            bigquery.SchemaField("total_price", "FLOAT", mode="NULLABLE"),
            bigquery.SchemaField("source_system", "STRING", mode="NULLABLE"),
            bigquery.SchemaField("processed_at", "TIMESTAMP", mode="NULLABLE"),
        ]

        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE, # Overwrite the final table each run
        )

        load_job = bq_client.load_table_from_dataframe(
            df_transformed, full_table_id, job_config=job_config
        )

        load_job.result()  # Waits for the job to complete
        print(f"Successfully loaded {load_job.output_rows} rows into BigQuery table: {full_table_id}")
        return True
    except Exception as e:
        print(f"Error loading transformed data to BigQuery: {e}")
        return False

# --- Main ETL Pipeline Execution ---
if __name__ == "__main__":
    # Validate service account key path
    if not os.path.exists(SERVICE_ACCOUNT_KEY_PATH):
        print(f"Error: Service account key file not found at {SERVICE_ACCOUNT_KEY_PATH}.")
        print("Please ensure 'service-account-key.json' is in the same directory as this script, or update the path.")
        exit(1)

    # Authenticate with Google Cloud
    try:
        credentials = service_account.Credentials.from_service_account_file(SERVICE_ACCOUNT_KEY_PATH)
        print("Google Cloud credentials loaded successfully.")
    except Exception as e:
        print(f"Error loading Google Cloud credentials: {e}")
        exit(1)

    print("\n--- Starting CSV ETL Pipeline (Extract -> Transform -> Load) ---")

    # 1. Extract Phase: Read data directly from GCS
    raw_df = extract_data_from_gcs(GCS_BUCKET_NAME, GCS_SOURCE_BLOB_NAME, GCP_PROJECT_ID, credentials)

    # 2. Transform Phase: Process the extracted data
    transformed_df = transform_csv_data(raw_df)

    # 3. Load Phase: Load the transformed data into BigQuery
    if not transformed_df.empty:
        load_success = load_data_to_bigquery(
            transformed_df,
            GCP_PROJECT_ID,
            BQ_ANALYTICAL_DATASET_ID,
            BQ_FINAL_TABLE_ID,
            credentials
        )
        if load_success:
            print("\nCSV ETL pipeline completed successfully!")
        else:
            print("\nCSV ETL pipeline failed during Load phase.")
    else:
        print("\nNo data was transformed, so nothing was loaded to BigQuery.")

    print("\n--- CSV ETL Pipeline Finished ---")

