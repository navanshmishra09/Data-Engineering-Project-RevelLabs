-- Remove Duplicate Records
CREATE OR REPLACE TABLE dataset.SalesData AS
SELECT *
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY Order_ID, Product_Code, Sale_Date ORDER BY Sale_Date) AS rn
  FROM dataset.SalesData
)
WHERE rn = 1;

-- Standardize Case (Proper Case for Names, Uppercase Locations)
CREATE OR REPLACE TABLE dataset.SalesData AS
SELECT 
  Order_ID,
  Product_Code,
  Qty,
  Price_Per_Unit,
  Sale_Date,
  INITCAP(Customer_Name) AS Customer_Name,
  UPPER(Location) AS Location,
  UPPER(Order_Status) AS Order_Status
FROM dataset.SalesData;

-- Handle Missing (NULL) Values
CREATE OR REPLACE TABLE dataset.SalesData AS
SELECT 
  *,
  IFNULL(Customer_Name, 'Unknown') AS Customer_Name,
  IFNULL(Location, 'UNKNOWN') AS Location
FROM dataset.SalesData;

-- Add New Column: Total Price
ALTER TABLE dataset.SalesData
ADD COLUMN Total_Price FLOAT64;

UPDATE dataset.SalesData
SET Total_Price = Qty * Price_Per_Unit;

-- Filter Specific Statuses
SELECT *
FROM dataset.SalesData
WHERE Order_Status IN ('COMPLETED', 'SHIPPED');

-- Create an Aggregated Table (e.g., Total Sales by Location)
CREATE OR REPLACE TABLE dataset.sales_summary_by_location AS
SELECT 
  Location,
  COUNT(*) AS Total_Orders,
  SUM(Qty) AS Total_Units,
  SUM(Total_Price) AS Total_Revenue
FROM dataset.SalesData
GROUP BY Location;


