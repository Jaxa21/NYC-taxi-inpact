IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'etl') EXEC('CREATE SCHEMA etl');
IF OBJECT_ID('etl.load_control') IS NULL
    CREATE TABLE etl.load_control (
        table_name   varchar(100) NOT NULL,
        version      int          NOT NULL,
        watermark    varchar(50)  NULL,
        last_run_id  varchar(36)  NULL,
        updated_at   datetime2(6) NULL
    );
IF NOT EXISTS (SELECT 1 FROM etl.load_control WHERE table_name = 'bronze.nyc_taxi')
    INSERT INTO etl.load_control (table_name, version) VALUES ('bronze.nyc_taxi', 0);
IF NOT EXISTS (SELECT 1 FROM etl.load_control WHERE table_name = 'gold.star_schema')
    INSERT INTO etl.load_control (table_name, version) VALUES ('gold.star_schema', 0);
SELECT * FROM etl.load_control;

CREATE OR ALTER PROCEDURE etl.usp_get_state @table_name varchar(100)
AS
BEGIN
    SELECT table_name, version, watermark FROM etl.load_control WHERE table_name = @table_name;
END;

CREATE OR ALTER PROCEDURE etl.usp_commit_load
    @table_name varchar(100), @expected_version int, @new_watermark varchar(50), @run_id varchar(36)
AS
BEGIN
    UPDATE etl.load_control
       SET version = version + 1, watermark = @new_watermark, last_run_id = @run_id, updated_at = SYSUTCDATETIME()
     WHERE table_name = @table_name AND version = @expected_version;

    IF @@ROWCOUNT = 0
        THROW 50409, 'CONFLICT: another run changed this state. Stopped without overwriting.', 1;
END;

CREATE OR ALTER PROCEDURE etl.usp_load_star_schema @run_id varchar(36), @expected_version int
AS
BEGIN
    BEGIN TRY
        DECLARE @differences varchar(8000);
        WITH pairs AS (
            SELECT lakehouse_table, warehouse_table
            FROM (VALUES ('dim_date', 'DimDate'), ('dim_borough', 'DimBorough'), ('dim_zone', 'DimZone'),
                         ('dim_fx', 'DimFX'), ('dim_gdp', 'DimGDP'), ('fact_taxi_daily', 'FactTaxiDaily'),
                         ('fact_taxi_hourly', 'FactTaxiHourly'), ('fact_taxi_trip_class', 'FactTaxiTripClass'),
                         ('fact_air_quality_daily', 'FactAirQualityDaily'),
                         ('fact_air_quality_city_daily', 'FactAirQualityCityDaily'),
                         ('fact_air_quality_area', 'FactAirQualityArea')) AS p (lakehouse_table, warehouse_table)
        ),
        lakehouse_columns AS (
            SELECT p.warehouse_table, c.COLUMN_NAME AS column_name
            FROM Lakehouse_NYC.INFORMATION_SCHEMA.COLUMNS AS c JOIN pairs AS p ON p.lakehouse_table = c.TABLE_NAME
            WHERE c.TABLE_SCHEMA = 'gold' AND c.COLUMN_NAME <> '_run_id'
              AND LEFT(c.COLUMN_NAME, 5) <> '__mlv'
        ),
        warehouse_columns AS (
            SELECT p.warehouse_table, c.COLUMN_NAME AS column_name
            FROM INFORMATION_SCHEMA.COLUMNS AS c JOIN pairs AS p ON p.warehouse_table = c.TABLE_NAME
            WHERE c.TABLE_SCHEMA = 'dbo' AND c.COLUMN_NAME <> '_run_id'
        )
        SELECT @differences = STRING_AGG(
                   CONCAT(COALESCE(l.warehouse_table, w.warehouse_table), '.', COALESCE(l.column_name, w.column_name),
                          CASE WHEN w.column_name IS NULL THEN ' (only in Lakehouse gold)' ELSE ' (only in Warehouse dbo)' END),
                   ', ')
        FROM lakehouse_columns AS l
        FULL JOIN warehouse_columns AS w ON w.warehouse_table = l.warehouse_table AND w.column_name = l.column_name
        WHERE l.column_name IS NULL OR w.column_name IS NULL;

        IF @differences IS NOT NULL
        BEGIN
            DECLARE @message nvarchar(2048) = LEFT(CONCAT('COLUMNS: Lakehouse gold and Warehouse dbo differ: ', @differences), 2048);
            THROW 50422, @message, 1;
        END;

        BEGIN TRANSACTION;

        EXEC etl.usp_commit_load 'gold.star_schema', @expected_version, NULL, @run_id;

        IF EXISTS (SELECT 1 FROM (SELECT _run_id FROM Lakehouse_NYC.gold.dim_date                    UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.dim_zone                    UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.dim_borough                 UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.dim_fx                      UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.dim_gdp                     UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.fact_taxi_daily             UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.fact_taxi_hourly            UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.fact_taxi_trip_class        UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.fact_air_quality_daily      UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.fact_air_quality_city_daily UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.fact_air_quality_area       UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.gold.checks                      UNION ALL
                                  SELECT _run_id FROM Lakehouse_NYC.silver.checks) AS gold
                   WHERE _run_id <> @run_id)
            THROW 50425, 'STALE: the Warehouse does not see the lake views of this run yet. Retry in a moment.', 1;

        IF EXISTS (SELECT 1 FROM Lakehouse_NYC.gold.checks WHERE passed = 0
                   UNION ALL SELECT 1 FROM Lakehouse_NYC.silver.checks WHERE passed = 0)
            THROW 50424, 'CHECKS: a check of silver.checks or gold.checks failed. Nothing was loaded.', 1;

        DELETE FROM dbo.DimDate;
        INSERT INTO dbo.DimDate (date_key, [date], [year], [quarter], [month], year_month, day_of_week, day_name,
                                 is_weekend, is_covid_period, period_label, is_taxi_data_incomplete)
            SELECT date_key, [date], [year], [quarter], [month], year_month, day_of_week, day_name,
                   is_weekend, is_covid_period, period_label, is_taxi_data_incomplete
            FROM Lakehouse_NYC.gold.dim_date;

        DELETE FROM dbo.DimBorough;
        INSERT INTO dbo.DimBorough (borough)
            SELECT borough FROM Lakehouse_NYC.gold.dim_borough;

        DELETE FROM dbo.DimZone;
        INSERT INTO dbo.DimZone (zone_key, borough, zone, service_zone)
            SELECT zone_key, borough, zone, service_zone FROM Lakehouse_NYC.gold.dim_zone;

        DELETE FROM dbo.DimFX;
        INSERT INTO dbo.DimFX (date_key, [date], usd_per_eur, is_observed)
            SELECT date_key, [date], CAST(usd_per_eur AS decimal(18, 6)), is_observed FROM Lakehouse_NYC.gold.dim_fx;

        DELETE FROM dbo.DimGDP;
        INSERT INTO dbo.DimGDP ([year], gdp_usd, gdp_yoy_pct)
            SELECT [year], gdp_usd, gdp_yoy_pct FROM Lakehouse_NYC.gold.dim_gdp;

        DELETE FROM dbo.FactTaxiDaily;
        INSERT INTO dbo.FactTaxiDaily (date_key, zone_key, trips, paid_trips, revenue_usd, revenue_eur, fare_usd,
                                       distance_mi, duration_min, _run_id)
            SELECT date_key, zone_key, trips, paid_trips,
                   CAST(revenue_usd AS decimal(18, 2)), CAST(revenue_eur AS decimal(18, 2)), CAST(fare_usd AS decimal(18, 2)),
                   distance_mi, duration_min, _run_id
            FROM Lakehouse_NYC.gold.fact_taxi_daily;

        DELETE FROM dbo.FactTaxiHourly;
        INSERT INTO dbo.FactTaxiHourly (date_key, [hour], trips, _run_id)
            SELECT date_key, [hour], trips, _run_id FROM Lakehouse_NYC.gold.fact_taxi_hourly;

        DELETE FROM dbo.FactTaxiTripClass;
        INSERT INTO dbo.FactTaxiTripClass (date_key, trip_class, is_regular, trips, paid_trips, revenue_usd, fare_usd,
                                           distance_mi, duration_min, _run_id)
            SELECT date_key, trip_class, is_regular, trips, paid_trips,
                   CAST(revenue_usd AS decimal(18, 2)), CAST(fare_usd AS decimal(18, 2)),
                   distance_mi, duration_min, _run_id
            FROM Lakehouse_NYC.gold.fact_taxi_trip_class;

        DELETE FROM dbo.FactAirQualityDaily;
        INSERT INTO dbo.FactAirQualityDaily (date_key, borough, pollutant, unit, site_type, source, daily_mean, daily_max_1h,
                                             daily_max_hour, n_sites, above_epa_level, _run_id)
            SELECT date_key, borough, pollutant, unit, site_type, source, daily_mean, daily_max_1h,
                   daily_max_hour, n_sites, above_epa_level, _run_id
            FROM Lakehouse_NYC.gold.fact_air_quality_daily;

        DELETE FROM dbo.FactAirQualityCityDaily;
        INSERT INTO dbo.FactAirQualityCityDaily (date_key, pollutant, unit, site_type, source, daily_mean, daily_max_1h,
                                                 daily_max_hour, n_sites, above_epa_level, _run_id)
            SELECT date_key, pollutant, unit, site_type, source, daily_mean, daily_max_1h,
                   daily_max_hour, n_sites, above_epa_level, _run_id
            FROM Lakehouse_NYC.gold.fact_air_quality_city_daily;

        DELETE FROM dbo.FactAirQualityArea;
        INSERT INTO dbo.FactAirQualityArea (pollutant, unit, geo_type, geo_id, geo_name, period_type, period_year,
                                            period_start, period_label, value, _run_id)
            SELECT pollutant, unit, geo_type, geo_id, geo_name, period_type, period_year,
                   period_start, period_label, value, _run_id
            FROM Lakehouse_NYC.gold.fact_air_quality_area;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

DECLARE @run_id varchar(36) = (SELECT MAX(_run_id) FROM Lakehouse_NYC.gold.dim_date);
DECLARE @version int = (SELECT version FROM etl.load_control WHERE table_name = 'gold.star_schema');
EXEC etl.usp_load_star_schema @run_id, @version;

SELECT 'DimDate' AS table_name, COUNT(*) AS row_count FROM dbo.DimDate UNION ALL
SELECT 'DimZone', COUNT(*) FROM dbo.DimZone UNION ALL
SELECT 'DimBorough', COUNT(*) FROM dbo.DimBorough UNION ALL
SELECT 'DimFX', COUNT(*) FROM dbo.DimFX UNION ALL
SELECT 'DimGDP', COUNT(*) FROM dbo.DimGDP UNION ALL
SELECT 'FactTaxiDaily', COUNT(*) FROM dbo.FactTaxiDaily UNION ALL
SELECT 'FactTaxiHourly', COUNT(*) FROM dbo.FactTaxiHourly UNION ALL
SELECT 'FactTaxiTripClass', COUNT(*) FROM dbo.FactTaxiTripClass UNION ALL
SELECT 'FactAirQualityDaily', COUNT(*) FROM dbo.FactAirQualityDaily UNION ALL
SELECT 'FactAirQualityCityDaily', COUNT(*) FROM dbo.FactAirQualityCityDaily UNION ALL
SELECT 'FactAirQualityArea', COUNT(*) FROM dbo.FactAirQualityArea;

SELECT 'FactTaxiDaily: duplicated key' AS check_name, COUNT(*) AS row_count
FROM (SELECT date_key, zone_key FROM dbo.FactTaxiDaily GROUP BY date_key, zone_key HAVING COUNT(*) > 1) AS d
UNION ALL
SELECT 'FactAirQualityDaily: duplicated key', COUNT(*)
FROM (SELECT date_key, borough, pollutant, site_type FROM dbo.FactAirQualityDaily
      GROUP BY date_key, borough, pollutant, site_type HAVING COUNT(*) > 1) AS d
UNION ALL
SELECT 'FactAirQualityCityDaily: duplicated key', COUNT(*)
FROM (SELECT date_key, pollutant, site_type FROM dbo.FactAirQualityCityDaily
      GROUP BY date_key, pollutant, site_type HAVING COUNT(*) > 1) AS d
UNION ALL
SELECT 'FactAirQualityArea: duplicated key', COUNT(*)
FROM (SELECT pollutant, geo_type, geo_id, period_label FROM dbo.FactAirQualityArea
      GROUP BY pollutant, geo_type, geo_id, period_label HAVING COUNT(*) > 1) AS d
UNION ALL
SELECT 'FactTaxiDaily without DimDate', COUNT(*)
FROM dbo.FactTaxiDaily f LEFT JOIN dbo.DimDate d ON d.date_key = f.date_key WHERE d.date_key IS NULL
UNION ALL
SELECT 'FactTaxiDaily without DimZone', COUNT(*)
FROM dbo.FactTaxiDaily f LEFT JOIN dbo.DimZone z ON z.zone_key = f.zone_key WHERE z.zone_key IS NULL
UNION ALL
SELECT 'FactAirQualityDaily without DimBorough', COUNT(*)
FROM dbo.FactAirQualityDaily f LEFT JOIN dbo.DimBorough b ON b.borough = f.borough WHERE b.borough IS NULL
UNION ALL
SELECT 'FactAirQualityCityDaily without DimDate', COUNT(*)
FROM dbo.FactAirQualityCityDaily f LEFT JOIN dbo.DimDate d ON d.date_key = f.date_key WHERE d.date_key IS NULL
UNION ALL
SELECT 'DimZone without DimBorough', COUNT(*)
FROM dbo.DimZone z LEFT JOIN dbo.DimBorough b ON b.borough = z.borough WHERE b.borough IS NULL;

DECLARE @run_id varchar(36) = (SELECT MAX(_run_id) FROM Lakehouse_NYC.gold.dim_date);
DECLARE @stale_version int = (SELECT version - 1 FROM etl.load_control WHERE table_name = 'gold.star_schema');
EXEC etl.usp_load_star_schema @run_id, @stale_version;

SELECT * FROM etl.load_control WHERE table_name = 'gold.star_schema';
SELECT MAX(_run_id) AS run_in_facts, COUNT(*) AS row_count FROM dbo.FactTaxiDaily;
