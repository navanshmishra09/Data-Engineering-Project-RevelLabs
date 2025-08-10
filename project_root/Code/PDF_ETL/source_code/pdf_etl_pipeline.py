import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import pandas as pd
import tabula
import os
import tempfile
# Corrected import: 'FileSystems' to 'filesystems'
from apache_beam.io.fileio import filesystems 

class ParsePDFTable(beam.DoFn):
    """
    DoFn to parse a PDF file from GCS and extract tabular data using tabula-py.
    This explicitly downloads the file to local worker storage first.
    """
    def process(self, element, gcs_file_path):
        """
        Takes the GCS path to a PDF file, downloads it, and returns a list of dictionaries.
        """
        local_pdf_path = None
        try:
            # Create a temporary local file path on the worker
            # The 'delete=False' allows us to manually clean up later
            with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as temp_file:
                local_pdf_path = temp_file.name
            
            print(f"Attempting to download {gcs_file_path} to {local_pdf_path} on worker.")

            # Download the PDF from GCS to the local temporary file
            # Use the corrected 'filesystems' to open the GCS file
            with filesystems.FileSystems.open(gcs_file_path, 'rb') as gcs_file:
                with open(local_pdf_path, 'wb') as local_file:
                    local_file.write(gcs_file.read())
            
            print(f"Successfully downloaded {gcs_file_path} to {local_pdf_path}.")

            # Use tabula to read the table(s) from the local PDF file
            dfs = tabula.read_pdf(local_pdf_path, pages='all', multiple_tables=True)
            
            if not dfs:
                print(f"No tables found in PDF: {gcs_file_path}")
                return # Yield nothing if no tables are found

            # The provided PDF contains a single logical table split across pages.
            # Concatenate the DataFrames if multiple are returned.
            combined_df = pd.concat(dfs, ignore_index=True)
            
            # Use the first row as headers, which might be duplicated.
            # Drop rows with all NaN values, which can be an artifact of parsing.
            combined_df = combined_df.dropna(how='all')

            # Set column names from the first row after dropping NaN rows
            # Ensure there's at least one row left for headers
            if not combined_df.empty and len(combined_df) > 0:
                combined_df.columns = combined_df.iloc[0]
                combined_df = combined_df[1:].reset_index(drop=True)
            else:
                print(f"No valid data rows after dropping NaNs in {gcs_file_path}.")
                return

            # Convert column names to be BigQuery-friendly
            combined_df.columns = [
                str(col).replace(' ', '_').replace('.', '').lower() 
                for col in combined_df.columns
            ]

            # Convert the DataFrame to a list of dictionaries (rows)
            yield from combined_df.to_dict('records')
        
        except Exception as e:
            print(f"Error processing PDF {gcs_file_path}: {e}")
            # Re-raise the exception to fail the Dataflow task if parsing fails
            raise e
        finally:
            # Clean up the local temporary file
            if local_pdf_path and os.path.exists(local_pdf_path):
                os.remove(local_pdf_path)
                print(f"Cleaned up local file: {local_pdf_path}")


def run_pipeline(input_pdf_gcs_path, output_bq_table):
    """
    Sets up and runs the Dataflow pipeline.
    """
    options = PipelineOptions(
        runner='DataflowRunner',
        project='eminent-glider-445516-v4',
        job_name='pdf-etl-sales-data',
        staging_location='gs://data_engineering_raw_data/staging',
        temp_location='gs://data_engineering_raw_data/temp',
        # Using us-east1 region and worker_zone
        region='us-east1',
        worker_zone='us-east1-b' 
    )

    # Define the BigQuery schema as a list of dictionaries
    bigquery_schema = [
        {'name': 'order_id', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'product_code', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'qty', 'type': 'INTEGER', 'mode': 'NULLABLE'},
        {'name': 'price_per_unit', 'type': 'FLOAT', 'mode': 'NULLABLE'},
        {'name': 'sale_date', 'type': 'DATE', 'mode': 'NULLABLE'},
        {'name': 'customer_name', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'location', 'type': 'STRING', 'mode': 'NULLABLE'},
        {'name': 'order_status', 'type': 'STRING', 'mode': 'NULLABLE'}
    ]

    with beam.Pipeline(options=options) as p:
        # Step 1: Create a PCollection with the single PDF file path.
        pdf_file = p | 'CreatePDFPath' >> beam.Create([input_pdf_gcs_path])

        # Step 2: Parse the PDF using the custom DoFn.
        parsed_data = (
            pdf_file
            | 'ParsePDFTable' >> beam.ParDo(ParsePDFTable(), input_pdf_gcs_path)
        )

        # Step 3: Perform Transformations
        transformed_data = (
            parsed_data
            | 'TransformData' >> beam.Map(
                lambda row: {
                    # Handle 'nan' values in Qty by converting to integer
                    'order_id': row.get('order_id'),
                    'product_code': row.get('product_code'),
                    # The PDF has 'nan' string values for Qty 
                    'qty': int(str(row.get('qty'))) if str(row.get('qty')).lower() not in ['nan', ''] and row.get('qty') is not None else None,
                    # Convert Price to float
                    'price_per_unit': float(row['price_per_unit']) if row.get('price_per_unit') else None,
                    # Ensure Date is a string
                    'sale_date': str(row.get('sale_date')),
                    'customer_name': row.get('customer_name'),
                    'location': row.get('location'),
                    # Standardize 'Order_Status' (e.g., 'compleeted' to 'Completed')
                    'order_status': 'Completed' if str(row.get('order_status')).lower() == 'compleeted' else row.get('order_status')
                }
            )
            # Optional: Filter out invalid data, e.g., negative prices 
            | 'FilterInvalidPrices' >> beam.Filter(lambda row: row['price_per_unit'] is None or row['price_per_unit'] >= 0)
        )

        # Step 4: Write the final data to BigQuery.
        transformed_data | 'WriteToBigQuery' >> beam.io.WriteToBigQuery(
            table=output_bq_table,
            schema={'fields': bigquery_schema},
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
        )

if __name__ == '__main__':
    # Define your input and output details
    GCS_PDF_PATH = 'gs://data_engineering_raw_data/sales_data_nan_pdf.pdf'
    BIGQUERY_TABLE = 'eminent-glider-445516-v4:PDF_Dataset.clean_pdf_data'
    
    run_pipeline(GCS_PDF_PATH, BIGQUERY_TABLE)
