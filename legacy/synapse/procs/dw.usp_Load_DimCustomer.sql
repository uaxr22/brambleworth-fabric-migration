/* LEGACY - SCD type 2 load of dw.DimCustomer
   Converted to: bwb_fabric.silver.conform_customers + bwb_fabric.dimensions.scd2_dimension
                 (notebooks nb_20_silver_conform, nb_30_gold_dimensions)                       */
CREATE PROC dw.usp_Load_DimCustomer @RunId UNIQUEIDENTIFIER, @LoadDate DATE AS
BEGIN
    SET NOCOUNT ON;

    -- 1. Clean + dedupe staging (stg.vw_Customer_Clean was inlined here for Synapse CTAS)
    IF OBJECT_ID('tempdb..#cust') IS NOT NULL DROP TABLE #cust;

    CREATE TABLE #cust WITH (DISTRIBUTION = ROUND_ROBIN, HEAP) AS
    WITH c AS
    (
        SELECT  UPPER(LTRIM(RTRIM(CustomerCode)))                         AS CustomerCode,
                -- no INITCAP in T-SQL: legacy used dbo.fn_ProperCase (scalar UDF, slow)
                dbo.fn_ProperCase(LTRIM(RTRIM(CustomerName)))             AS CustomerName,
                CASE UPPER(LTRIM(RTRIM(ChannelCode)))
                     WHEN 'GRC' THEN 'Grocery'     WHEN 'CNV' THEN 'Convenience'
                     WHEN 'WHL' THEN 'Wholesale'   WHEN 'ONL' THEN 'Online'
                     WHEN 'DIS' THEN 'Discounter'  ELSE 'Other' END        AS Channel,
                ISNULL(NULLIF(LTRIM(RTRIM(Region)), ''), 'Unknown')       AS Region,
                ISNULL(LTRIM(RTRIM(AccountManager)), 'Unassigned')        AS AccountManager,
                ISNULL(UPPER(LTRIM(RTRIM(CreditTier))), 'C')              AS CreditTier,
                LastModified,
                ROW_NUMBER() OVER (PARTITION BY UPPER(LTRIM(RTRIM(CustomerCode)))
                                   ORDER BY LastModified DESC)            AS rn
        FROM    stg.Customer
        WHERE   NULLIF(LTRIM(RTRIM(CustomerCode)), '') IS NOT NULL
    )
    SELECT  CustomerCode, CustomerName, Channel, Region, AccountManager, CreditTier,
            HASHBYTES('SHA2_256', CONCAT_WS('|', CustomerName, Channel, Region, AccountManager, CreditTier)) AS RowHash
    FROM    c
    WHERE   rn = 1;

    BEGIN TRAN;

    -- 2. Expire current rows whose tracked attributes changed
    UPDATE  d
    SET     EffectiveTo = DATEADD(DAY, -1, @LoadDate),
            IsCurrent   = 0
    FROM    dw.DimCustomer d
    JOIN    #cust s ON s.CustomerCode = d.CustomerCode
    WHERE   d.IsCurrent = 1
      AND   d.RowHash <> s.RowHash;

    -- 3. Insert new versions (changed) and new members. First version opens at 1900-01-01
    INSERT INTO dw.DimCustomer (CustomerCode, CustomerName, Channel, Region, AccountManager, CreditTier,
                                RowHash, EffectiveFrom, EffectiveTo, IsCurrent)
    SELECT  s.CustomerCode, s.CustomerName, s.Channel, s.Region, s.AccountManager, s.CreditTier, s.RowHash,
            CASE WHEN EXISTS (SELECT 1 FROM dw.DimCustomer x WHERE x.CustomerCode = s.CustomerCode)
                 THEN @LoadDate ELSE '1900-01-01' END,
            '9999-12-31', 1
    FROM    #cust s
    WHERE   NOT EXISTS (SELECT 1 FROM dw.DimCustomer d
                        WHERE d.CustomerCode = s.CustomerCode AND d.IsCurrent = 1);

    COMMIT;

    INSERT INTO dw.EtlLog (RunId, StepName, Status, RowsAffected, LoggedAt)
    SELECT @RunId, 'usp_Load_DimCustomer', 'SUCCEEDED', COUNT(*), GETDATE() FROM #cust;
END
