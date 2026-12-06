/* LEGACY - date dimension populated row by row
   Converted to: bwb_fabric.dimensions.build_dim_date (set-based sequence/explode)             */
CREATE PROC dw.usp_Load_DimDate @StartDate DATE, @EndDate DATE AS
BEGIN
    SET NOCOUNT ON;
    SET DATEFIRST 1;
    DECLARE @d DATE = @StartDate;

    WHILE @d <= @EndDate      -- ~4,000 single-row INSERTs; 20+ minutes on a dedicated pool
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM dw.DimDate WHERE [Date] = @d)
            INSERT INTO dw.DimDate
            SELECT  CONVERT(INT, CONVERT(CHAR(8), @d, 112)),
                    @d,
                    YEAR(@d), DATEPART(QUARTER, @d), MONTH(@d), DATENAME(MONTH, @d),
                    DATEPART(WEEKDAY, @d),
                    DATEADD(DAY, 1 - DATEPART(WEEKDAY, @d), @d),
                    CASE WHEN MONTH(@d) >= 4 THEN YEAR(@d) + 1 ELSE YEAR(@d) END,
                    ((MONTH(@d) - 4 + 12) % 12) + 1;
        SET @d = DATEADD(DAY, 1, @d);
    END
END
