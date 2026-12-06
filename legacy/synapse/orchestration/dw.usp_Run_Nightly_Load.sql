/* LEGACY - nightly orchestration, triggered at 02:00 by an ADF pipeline (Stored Procedure activity)
   Replaced by: Fabric Data Pipeline pl_10_nightly_medallion                                     */
CREATE PROC dw.usp_Run_Nightly_Load AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @RunId UNIQUEIDENTIFIER = NEWID();
    DECLARE @LoadDate DATE = CAST(GETDATE() AS DATE);

    BEGIN TRY
        TRUNCATE TABLE stg.Customer;
        TRUNCATE TABLE stg.Product;
        TRUNCATE TABLE stg.SalesOrderLine;

        COPY INTO stg.Customer FROM 'https://bwbdatalakeprod.dfs.core.windows.net/landing/erp/customers/*.csv'
        WITH (FILE_TYPE = 'CSV', FIRSTROW = 2, CREDENTIAL = (IDENTITY = 'Managed Identity'));
        COPY INTO stg.Product FROM 'https://bwbdatalakeprod.dfs.core.windows.net/landing/erp/products/*.csv'
        WITH (FILE_TYPE = 'CSV', FIRSTROW = 2, CREDENTIAL = (IDENTITY = 'Managed Identity'));
        COPY INTO stg.SalesOrderLine FROM 'https://bwbdatalakeprod.dfs.core.windows.net/landing/erp/sales_order_lines/*.csv'
        WITH (FILE_TYPE = 'CSV', FIRSTROW = 2, CREDENTIAL = (IDENTITY = 'Managed Identity'));

        EXEC dw.usp_Load_DimCustomer @RunId, @LoadDate;
        EXEC dw.usp_Load_DimProduct  @RunId;
        EXEC dw.usp_Load_FactSales   @RunId;
        EXEC dw.usp_Build_SalesSummaryWeekly;

        UPDATE STATISTICS dw.FactSales;
    END TRY
    BEGIN CATCH
        INSERT INTO dw.EtlLog (RunId, StepName, Status, Message, LoggedAt)
        VALUES (@RunId, 'usp_Run_Nightly_Load', 'FAILED', ERROR_MESSAGE(), GETDATE());
        THROW;
    END CATCH
END
