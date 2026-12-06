/* LEGACY - incremental load of dw.FactSales
   Converted to: bwb_fabric.silver.conform_sales_lines + quality.SALES_LINE_RULES
                 + facts.build_fact_sales + storage.merge_upsert (nb_20, nb_40)

   Synapse-isms worth noting for the conversion:
   * CTAS into a HASH-distributed temp table so the DELETE/INSERT is distribution-aligned
   * DELETE ... WHERE EXISTS + INSERT instead of MERGE (MERGE was not GA on dedicated pools
     when this was written)
   * Bad rows are silently dropped by the WHERE clause - no quarantine, no counts            */
CREATE PROC dw.usp_Load_FactSales @RunId UNIQUEIDENTIFIER AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @Watermark DATETIME2(0) =
        ISNULL((SELECT WatermarkValue FROM dw.EtlWatermark WHERE TableName = 'FactSales'), '1900-01-01');

    /* 1. Stage: clean + dedupe + validate ---------------------------------------------- */
    IF OBJECT_ID('tempdb..#lines') IS NOT NULL DROP TABLE #lines;
    CREATE TABLE #lines WITH (DISTRIBUTION = HASH(OrderId), HEAP) AS
    SELECT *
    FROM (
        SELECT  UPPER(LTRIM(RTRIM(OrderId)))      AS OrderId,
                LineNo,
                OrderDate,
                UPPER(LTRIM(RTRIM(CustomerCode))) AS CustomerCode,
                UPPER(LTRIM(RTRIM(ProductSku)))   AS ProductSku,
                QuantityCases,
                UnitPrice,
                ISNULL(DiscountPct, 0)            AS DiscountPct,
                UPPER(LTRIM(RTRIM(OrderStatus)))  AS OrderStatus,
                LastModified,
                ROW_NUMBER() OVER (PARTITION BY UPPER(LTRIM(RTRIM(OrderId))), LineNo
                                   ORDER BY LastModified DESC) AS rn
        FROM    stg.SalesOrderLine
        WHERE   LastModified > @Watermark
    ) x
    WHERE   rn = 1
      AND   OrderId IS NOT NULL
      AND   NULLIF(CustomerCode, '') IS NOT NULL
      AND   ProductSku IS NOT NULL
      AND   OrderDate IS NOT NULL
      AND   QuantityCases BETWEEN 1 AND 100000
      AND   UnitPrice >= 0
      AND   DiscountPct BETWEEN 0 AND 100
      AND   OrderStatus IN ('OPEN','INVOICED','SHIPPED','CANCELLED');

    /* 2. Resolve keys + measures --------------------------------------------------------- */
    IF OBJECT_ID('tempdb..#fact') IS NOT NULL DROP TABLE #fact;
    CREATE TABLE #fact WITH (DISTRIBUTION = HASH(OrderId), HEAP) AS
    SELECT  s.OrderId,
            s.LineNo                                                   AS LineNumber,
            CONVERT(INT, CONVERT(CHAR(8), s.OrderDate, 112))           AS OrderDateKey,
            ISNULL(c.CustomerKey, -1)                                  AS CustomerKey,
            ISNULL(p.ProductKey, -1)                                   AS ProductKey,
            s.OrderStatus,
            s.QuantityCases,
            s.UnitPrice,
            CAST(s.QuantityCases * s.UnitPrice AS DECIMAL(18,2))       AS GrossSalesAmount,
            CAST(ROUND(s.QuantityCases * s.UnitPrice * s.DiscountPct / 100.0, 2) AS DECIMAL(18,2)) AS DiscountAmount,
            CAST(ROUND(s.QuantityCases * ISNULL(p.StandardCost, 0), 2) AS DECIMAL(18,2))          AS StandardCostAmount,
            s.LastModified                                             AS SourceModified
    FROM    #lines s
    LEFT JOIN dw.DimCustomer c
           ON c.CustomerCode = s.CustomerCode
          AND s.OrderDate BETWEEN c.EffectiveFrom AND c.EffectiveTo
    LEFT JOIN dw.DimProduct p
           ON p.ProductSku = s.ProductSku;

    BEGIN TRAN;

    /* 3. Upsert: delete every line we have a newer version of (incl. cancellations) ------ */
    DELETE  f
    FROM    dw.FactSales f
    WHERE   EXISTS (SELECT 1 FROM #fact s WHERE s.OrderId = f.OrderId AND s.LineNumber = f.LineNumber);

    INSERT INTO dw.FactSales
    SELECT  OrderId, LineNumber, OrderDateKey, CustomerKey, ProductKey, OrderStatus, QuantityCases, UnitPrice,
            GrossSalesAmount, DiscountAmount,
            GrossSalesAmount - DiscountAmount                       AS NetSalesAmount,
            StandardCostAmount,
            GrossSalesAmount - DiscountAmount - StandardCostAmount  AS GrossMarginAmount,
            SourceModified,
            GETDATE()
    FROM    #fact
    WHERE   OrderStatus <> 'CANCELLED';

    /* 4. Watermark ------------------------------------------------------------------------ */
    UPDATE dw.EtlWatermark
    SET    WatermarkValue = (SELECT MAX(SourceModified) FROM #fact), UpdatedAt = GETDATE()
    WHERE  TableName = 'FactSales' AND EXISTS (SELECT 1 FROM #fact);

    COMMIT;

    INSERT INTO dw.EtlLog (RunId, StepName, Status, RowsAffected, LoggedAt)
    SELECT @RunId, 'usp_Load_FactSales', 'SUCCEEDED', COUNT(*), GETDATE() FROM #fact;
END
