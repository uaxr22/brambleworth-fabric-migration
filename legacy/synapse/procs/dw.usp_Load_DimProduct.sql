/* LEGACY - SCD type 1 load of dw.DimProduct
   Converted to: bwb_fabric.silver.conform_products + bwb_fabric.dimensions.scd1_dimension     */
CREATE PROC dw.usp_Load_DimProduct @RunId UNIQUEIDENTIFIER AS
BEGIN
    SET NOCOUNT ON;

    IF OBJECT_ID('tempdb..#prod') IS NOT NULL DROP TABLE #prod;
    CREATE TABLE #prod WITH (DISTRIBUTION = ROUND_ROBIN, HEAP) AS
    SELECT  ProductSku, ProductName, Brand, Category, PackSize, StandardCost, IsActive
    FROM (
        SELECT  UPPER(LTRIM(RTRIM(ProductSku)))                AS ProductSku,
                LTRIM(RTRIM(ProductName))                      AS ProductName,
                LTRIM(RTRIM(Brand))                            AS Brand,
                ISNULL(LTRIM(RTRIM(Category)), 'Uncategorised') AS Category,
                PackSize,
                ISNULL(StandardCost, 0)                        AS StandardCost,
                CASE WHEN UPPER(LTRIM(RTRIM(IsActive))) IN ('Y','1','TRUE') THEN 1 ELSE 0 END AS IsActive,
                ROW_NUMBER() OVER (PARTITION BY UPPER(LTRIM(RTRIM(ProductSku))) ORDER BY LastModified DESC) AS rn
        FROM    stg.Product
        WHERE   ProductSku IS NOT NULL
    ) x
    WHERE rn = 1;

    -- Type 1: overwrite in place
    UPDATE  d
    SET     ProductName  = s.ProductName,
            Brand        = s.Brand,
            Category     = s.Category,
            PackSize     = s.PackSize,
            StandardCost = s.StandardCost,
            IsActive     = s.IsActive
    FROM    dw.DimProduct d
    JOIN    #prod s ON s.ProductSku = d.ProductSku;

    INSERT INTO dw.DimProduct (ProductSku, ProductName, Brand, Category, PackSize, StandardCost, IsActive)
    SELECT  s.ProductSku, s.ProductName, s.Brand, s.Category, s.PackSize, s.StandardCost, s.IsActive
    FROM    #prod s
    WHERE   NOT EXISTS (SELECT 1 FROM dw.DimProduct d WHERE d.ProductSku = s.ProductSku);

    -- Unknown member (created once at go-live)
    IF NOT EXISTS (SELECT 1 FROM dw.DimProduct WHERE ProductKey = -1)
    BEGIN
        SET IDENTITY_INSERT dw.DimProduct ON;
        INSERT INTO dw.DimProduct (ProductKey, ProductSku, ProductName, Brand, Category, PackSize, StandardCost, IsActive)
        VALUES (-1, 'UNKNOWN', 'Unknown', 'Unknown', 'Unknown', 'Unknown', 0, 0);
        SET IDENTITY_INSERT dw.DimProduct OFF;
    END
END
