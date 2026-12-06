/* LEGACY - reporting view used by the 'Retailer Performance' Power BI report (DirectQuery)
   Replaced by: LH_Gold.agg_sales_weekly + Direct Lake semantic model measures.
   CROSS APPLY used to pick each customer's latest order; in Spark this becomes a window
   (see playbook section 'CROSS APPLY / OUTER APPLY').                                         */
CREATE VIEW dw.vw_RetailerSalesPerformance AS
SELECT  c.CustomerCode,
        c.CustomerName,
        c.Channel,
        c.Region,
        SUM(f.NetSalesAmount)                                  AS NetSalesYTD,
        SUM(f.GrossMarginAmount)                               AS GrossMarginYTD,
        lo.LastOrderDate,
        DATEDIFF(DAY, lo.LastOrderDate, CAST(GETDATE() AS DATE)) AS DaysSinceLastOrder
FROM    dw.FactSales f
JOIN    dw.DimCustomer c ON c.CustomerKey = f.CustomerKey
JOIN    dw.DimDate d     ON d.DateKey = f.OrderDateKey
CROSS APPLY (
        SELECT TOP 1 d2.[Date] AS LastOrderDate
        FROM   dw.FactSales f2
        JOIN   dw.DimDate d2 ON d2.DateKey = f2.OrderDateKey
        JOIN   dw.DimCustomer c2 ON c2.CustomerKey = f2.CustomerKey
        WHERE  c2.CustomerCode = c.CustomerCode
        ORDER BY d2.[Date] DESC
) lo
WHERE   d.FiscalYear = (SELECT FiscalYear FROM dw.DimDate WHERE [Date] = CAST(GETDATE() AS DATE))
  AND   f.OrderStatus <> 'CANCELLED'
GROUP BY c.CustomerCode, c.CustomerName, c.Channel, c.Region, lo.LastOrderDate;
