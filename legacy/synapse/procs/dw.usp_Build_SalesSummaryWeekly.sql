/* LEGACY - weekly summary table rebuilt nightly via CTAS + RENAME
   Converted to: bwb_fabric.aggregates.weekly_sales_summary (nb_50_gold_sales_summary)        */
CREATE PROC dw.usp_Build_SalesSummaryWeekly AS
BEGIN
    SET NOCOUNT ON;
    SET DATEFIRST 1;   -- Monday. Forgetting this in another session shifted every week by a day (INC-2291)

    IF OBJECT_ID('dw.SalesSummaryWeekly_new') IS NOT NULL DROP TABLE dw.SalesSummaryWeekly_new;

    CREATE TABLE dw.SalesSummaryWeekly_new
    WITH (DISTRIBUTION = ROUND_ROBIN, CLUSTERED COLUMNSTORE INDEX)
    AS
    WITH weekly AS
    (
        SELECT  DATEADD(DAY, 1 - DATEPART(WEEKDAY, d.[Date]), d.[Date]) AS WeekStartDate,
                d.FiscalYear,
                ISNULL(c.Channel, 'Unknown')    AS Channel,
                ISNULL(p.Category, 'Unknown')   AS Category,
                SUM(f.NetSalesAmount)           AS NetSalesAmount,
                SUM(f.GrossMarginAmount)        AS GrossMarginAmount,
                SUM(CAST(f.QuantityCases AS BIGINT)) AS QuantityCases,
                COUNT(DISTINCT f.OrderId)       AS OrderCount
        FROM    dw.FactSales f
        JOIN    dw.DimDate d      ON d.DateKey = f.OrderDateKey
        LEFT JOIN dw.DimCustomer c ON c.CustomerKey = f.CustomerKey
        LEFT JOIN dw.DimProduct  p ON p.ProductKey  = f.ProductKey
        WHERE   f.OrderStatus <> 'CANCELLED'
        GROUP BY DATEADD(DAY, 1 - DATEPART(WEEKDAY, d.[Date]), d.[Date]), d.FiscalYear,
                 ISNULL(c.Channel, 'Unknown'), ISNULL(p.Category, 'Unknown')
    )
    SELECT  WeekStartDate, FiscalYear, Channel, Category,
            NetSalesAmount, GrossMarginAmount, QuantityCases, OrderCount,
            CAST(AVG(NetSalesAmount) OVER (PARTITION BY Channel, Category ORDER BY WeekStartDate
                                           ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS DECIMAL(18,2)) AS Rolling4WkAvgNetSales,
            LAG(NetSalesAmount, 1) OVER (PARTITION BY Channel, Category ORDER BY WeekStartDate)         AS PrevWeekNetSales,
            CAST(ROUND((NetSalesAmount - LAG(NetSalesAmount, 1) OVER (PARTITION BY Channel, Category ORDER BY WeekStartDate)) * 100.0
                 / NULLIF(LAG(NetSalesAmount, 1) OVER (PARTITION BY Channel, Category ORDER BY WeekStartDate), 0), 2) AS DECIMAL(9,2)) AS WoWChangePct,
            CAST(ROUND(GrossMarginAmount * 100.0 / NULLIF(NetSalesAmount, 0), 2) AS DECIMAL(9,2))            AS GrossMarginPct,
            DENSE_RANK() OVER (PARTITION BY WeekStartDate, Channel ORDER BY NetSalesAmount DESC)           AS CategoryRankInChannel
    FROM    weekly;

    -- swap
    IF OBJECT_ID('dw.SalesSummaryWeekly_old') IS NOT NULL DROP TABLE dw.SalesSummaryWeekly_old;
    RENAME OBJECT dw.SalesSummaryWeekly     TO SalesSummaryWeekly_old;
    RENAME OBJECT dw.SalesSummaryWeekly_new TO SalesSummaryWeekly;
    DROP TABLE dw.SalesSummaryWeekly_old;
END
