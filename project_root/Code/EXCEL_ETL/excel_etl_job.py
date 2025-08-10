from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date
from pyspark.sql.types import DoubleType

def create_spark_session(app_name="ExcelETLJob"):
    """
    Creates and returns a SparkSession.
    """
    return SparkSession.builder \
        .appName(app_name) \
        .getOrCreate()

def read_data_from_gcs(spark, gcs_file_path, excel_sheet_name):
    """
    Reads data from an Excel file in GCS using the spark-excel library.
    """
    print(f"Extracting data from GCS: {gcs_file_path}, Sheet: {excel_sheet_name}")
    try:
        df = spark.read \
            .format("com.crealytics.spark.excel") \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("dataAddress", f"'{excel_sheet_name}'!A1") \
            .load(gcs_file_path)
        return df
    except Exception as e:
        print(f"Error reading Excel file from GCS: {e}")
        return None

def transform_and_clean(df):
    """
    Performs data cleaning, transformation, and deduplication.
    """
    print("Performing transformations and data cleaning...")

    # Drop duplicate rows based on all columns
    df_no_duplicates = df.dropDuplicates()
    print(f"Removed {df.count() - df_no_duplicates.count()} duplicate rows.")

    # Fill NaN values in 'Product' and 'Category' columns with a placeholder
    df_filled = df_no_duplicates.fillna({
        "Product": "Unknown",
        "Category": "Unknown"
    })
    print("Filled missing values in 'Product' and 'Category' columns.")

    # Drop rows where 'Quantity' or 'TotalPrice' are missing
    df_cleaned = df_filled.na.drop(subset=["Quantity", "TotalPrice"])
    print("Removed rows with missing 'Quantity' or 'TotalPrice'.")

    # Clean the UnitPrice column
    # The UnitPrice column might be read as a string. Let's cast it to DoubleType.
    # First, replace any non-numeric characters (like '$' or commas)
    # df_cleaned = df_cleaned.withColumn("UnitPrice", regexp_replace(col("UnitPrice"), "[^0-9.]", "").cast(DoubleType()))
    
    # Inferred schema seems to already handle this, so let's stick to a simpler cast
    df_cleaned = df_cleaned.withColumn("UnitPrice", col("UnitPrice").cast(DoubleType()))
    print("Cleaned and cast 'UnitPrice' column to DoubleType.")

    # Convert 'Date' column to a proper date format
    # Assuming the date format is 'yyyy-MM-dd'
    df_final = df_cleaned.withColumn("Date", to_date(col("Date"), "yyyy-MM-dd"))
    print("Converted 'Date' column to date format.")

    print("Data cleaning and transformations complete.")
    return df_final

def write_to_bigquery(df, bq_dataset, bq_table):
    """
    Writes the final DataFrame to a BigQuery table.
    """
    full_table_name = f"{bq_dataset}.{bq_table}"
    print(f"Writing data to BigQuery table: {full_table_name}")
    try:
        df.write \
            .format("bigquery") \
            .option("table", full_table_name) \
            .option("temporaryGcsBucket", "dataproc-temp-us-central1-972135020909-uw90ie0z") \
            .mode("overwrite") \
            .save()
        print(f"Successfully wrote {df.count()} rows to BigQuery.")
    except Exception as e:
        print(f"Error writing to BigQuery: {e}")

def main():
    """
    Main ETL job function.
    """
    gcs_file_path = "gs://data_engineering_raw_data/Excel_File/Excel_File_sales_data_with_redundancy_and_nan.xlsx"
    excel_sheet_name = "Sheet1"
    bq_dataset_name = "sales_data"
    bq_table_name = "sales_transactions"

    spark = create_spark_session()
    
    initial_df = read_data_from_gcs(spark, gcs_file_path, excel_sheet_name)
    if initial_df is None:
        print("Initial DataFrame is empty. Exiting job.")
        spark.stop()
        return

    print(f"Successfully read {initial_df.count()} rows from Excel sheet '{excel_sheet_name}'.")

    final_output_df = transform_and_clean(initial_df)

    write_to_bigquery(final_output_df, bq_dataset_name, bq_table_name)

    spark.stop()

if __name__ == "__main__":
    main()
