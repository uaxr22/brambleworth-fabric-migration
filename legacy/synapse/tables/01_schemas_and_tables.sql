/* =====================================================================================
   Brambleworth Brands Ltd (fictitious) - LEGACY Azure Synapse Dedicated SQL Pool
   Pool: bwb-syn-prod / sqlpool: BWB_DW   (DW1000c)
   This is the estate being migrated to Microsoft Fabric. Kept in the repo as the
   reference for every conversion and for reconciliation.
   ===================================================================================== */

CREATE SCHEMA stg;
GO
CREATE SCHEMA dw;
GO

/* ---------------------------------- staging --------------------------------------- */
-- Loaded nightly by COPY INTO from ADLS Gen2 (ERP extract CSVs). Truncated every run.
CREATE TABLE stg.Customer
(
    CustomerCode     NVARCHAR(20)  NULL,
    CustomerName     NVARCHAR(200) NULL,
    ChannelCode      NVARCHAR(10)  NULL,
    Region           NVARCHAR(50)  NULL,
    AccountManager   NVARCHAR(100) NULL,
    CreditTier       NVARCHAR(5)   NULL,
    LastModified     DATETIME2(0)  NULL
)
WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);

CREATE TABLE stg.Product
(
    ProductSku       NVARCHAR(20)  NULL,
    ProductName      NVARCHAR(200) NULL,
    Brand            NVARCHAR(100) NULL,
    Category         NVARCHAR(100) NULL,
    PackSize         NVARCHAR(50)  NULL,
    StandardCost     DECIMAL(18,4) NULL,
    IsActive         NVARCHAR(5)   NULL,
    LastModified     DATETIME2(0)  NULL
)
WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);

CREATE TABLE stg.SalesOrderLine
(
    OrderId          NVARCHAR(20)  NULL,
    LineNo           INT           NULL,
    OrderDate        DATE          NULL,
    CustomerCode     NVARCHAR(20)  NULL,
    ProductSku       NVARCHAR(20)  NULL,
    QuantityCases    INT           NULL,
    UnitPrice        DECIMAL(18,4) NULL,
    DiscountPct      DECIMAL(5,2)  NULL,
    OrderStatus      NVARCHAR(20)  NULL,
    LastModified     DATETIME2(0)  NULL
)
WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);

/* ---------------------------------- warehouse ------------------------------------- */
CREATE TABLE dw.DimDate
(
    DateKey          INT          NOT NULL,
    [Date]           DATE         NOT NULL,
    [Year]           SMALLINT     NOT NULL,
    [Quarter]        TINYINT      NOT NULL,
    [Month]          TINYINT      NOT NULL,
    MonthName        NVARCHAR(10) NOT NULL,
    DayOfWeek        TINYINT      NOT NULL,   -- depends on @@DATEFIRST (!)
    WeekStartDate    DATE         NOT NULL,
    FiscalYear       SMALLINT     NOT NULL,   -- UK FY starts 1 April
    FiscalPeriod     TINYINT      NOT NULL
)
WITH (DISTRIBUTION = REPLICATE, CLUSTERED INDEX (DateKey));

CREATE TABLE dw.DimCustomer   -- SCD type 2
(
    CustomerKey      INT IDENTITY(1,1) NOT NULL,
    CustomerCode     NVARCHAR(20)  NOT NULL,
    CustomerName     NVARCHAR(200) NULL,
    Channel          NVARCHAR(30)  NULL,
    Region           NVARCHAR(50)  NULL,
    AccountManager   NVARCHAR(100) NULL,
    CreditTier       NVARCHAR(5)   NULL,
    RowHash          VARBINARY(32) NULL,
    EffectiveFrom    DATE          NOT NULL,
    EffectiveTo      DATE          NOT NULL,
    IsCurrent        BIT           NOT NULL
)
WITH (DISTRIBUTION = REPLICATE, CLUSTERED COLUMNSTORE INDEX);

CREATE TABLE dw.DimProduct    -- SCD type 1
(
    ProductKey       INT IDENTITY(1,1) NOT NULL,
    ProductSku       NVARCHAR(20)  NOT NULL,
    ProductName      NVARCHAR(200) NULL,
    Brand            NVARCHAR(100) NULL,
    Category         NVARCHAR(100) NULL,
    PackSize         NVARCHAR(50)  NULL,
    StandardCost     DECIMAL(18,4) NULL,
    IsActive         BIT           NOT NULL
)
WITH (DISTRIBUTION = REPLICATE, CLUSTERED COLUMNSTORE INDEX);

CREATE TABLE dw.FactSales
(
    OrderId            NVARCHAR(20)  NOT NULL,
    LineNumber         INT           NOT NULL,
    OrderDateKey       INT           NOT NULL,
    CustomerKey        INT           NOT NULL,
    ProductKey         INT           NOT NULL,
    OrderStatus        NVARCHAR(20)  NOT NULL,
    QuantityCases      INT           NOT NULL,
    UnitPrice          DECIMAL(18,4) NOT NULL,
    GrossSalesAmount   DECIMAL(18,2) NOT NULL,
    DiscountAmount     DECIMAL(18,2) NOT NULL,
    NetSalesAmount     DECIMAL(18,2) NOT NULL,
    StandardCostAmount DECIMAL(18,2) NOT NULL,
    GrossMarginAmount  DECIMAL(18,2) NOT NULL,
    SourceModified     DATETIME2(0)  NULL,
    LoadedAt           DATETIME2(0)  NOT NULL
)
WITH (DISTRIBUTION = HASH(OrderId), CLUSTERED COLUMNSTORE INDEX,
      PARTITION (OrderDateKey RANGE RIGHT FOR VALUES (20240101, 20250101, 20260101)));

CREATE TABLE dw.SalesSummaryWeekly
(
    WeekStartDate          DATE          NOT NULL,
    FiscalYear             SMALLINT      NOT NULL,
    Channel                NVARCHAR(30)  NOT NULL,
    Category               NVARCHAR(100) NOT NULL,
    NetSalesAmount         DECIMAL(18,2) NULL,
    GrossMarginAmount      DECIMAL(18,2) NULL,
    QuantityCases          BIGINT        NULL,
    OrderCount             INT           NULL,
    Rolling4WkAvgNetSales  DECIMAL(18,2) NULL,
    PrevWeekNetSales       DECIMAL(18,2) NULL,
    WoWChangePct           DECIMAL(9,2)  NULL,
    GrossMarginPct         DECIMAL(9,2)  NULL,
    CategoryRankInChannel  INT           NULL
)
WITH (DISTRIBUTION = ROUND_ROBIN, CLUSTERED COLUMNSTORE INDEX);

/* ---------------------------------- control --------------------------------------- */
CREATE TABLE dw.EtlWatermark
(
    TableName      NVARCHAR(100) NOT NULL,
    WatermarkValue DATETIME2(0)  NULL,
    UpdatedAt      DATETIME2(0)  NOT NULL
)
WITH (DISTRIBUTION = REPLICATE, HEAP);

CREATE TABLE dw.EtlLog
(
    LogId        BIGINT IDENTITY(1,1) NOT NULL,
    RunId        UNIQUEIDENTIFIER NOT NULL,
    StepName     NVARCHAR(100) NOT NULL,
    Status       NVARCHAR(20)  NOT NULL,
    RowsAffected BIGINT        NULL,
    Message      NVARCHAR(4000) NULL,
    LoggedAt     DATETIME2(0)  NOT NULL
)
WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
