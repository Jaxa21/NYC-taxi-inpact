DROP TABLE IF EXISTS dbo.FactTaxiDaily;
DROP TABLE IF EXISTS dbo.FactTaxiHourly;
DROP TABLE IF EXISTS dbo.FactTaxiTripClass;
DROP TABLE IF EXISTS dbo.FactAirQualityDaily;
DROP TABLE IF EXISTS dbo.FactAirQualityCityDaily;
DROP TABLE IF EXISTS dbo.FactAirQualityArea;
DROP TABLE IF EXISTS dbo.DimFX;
DROP TABLE IF EXISTS dbo.DimZone;
DROP TABLE IF EXISTS dbo.DimGDP;
DROP TABLE IF EXISTS dbo.DimBorough;
DROP TABLE IF EXISTS dbo.DimDate;

CREATE TABLE dbo.DimDate (
    date_key                 int          NOT NULL,
    [date]                   date         NOT NULL,
    [year]                   int          NOT NULL,
    [quarter]                int          NULL,
    [month]                  int          NULL,
    year_month               varchar(7)   NULL,
    day_of_week              int          NULL,
    day_name                 varchar(10)  NULL,
    is_weekend               bit          NULL,
    is_covid_period          bit          NULL,
    period_label             varchar(20)  NULL,
    is_taxi_data_incomplete  bit          NULL
);
CREATE TABLE dbo.DimBorough (
    borough        varchar(50)  NOT NULL
);
CREATE TABLE dbo.DimZone (
    zone_key      int           NOT NULL,
    borough       varchar(50)   NULL,
    zone          varchar(100)  NULL,
    service_zone  varchar(50)   NULL
);
CREATE TABLE dbo.DimFX (
    date_key     int    NOT NULL,
    [date]       date   NULL,
    usd_per_eur  decimal(18, 6)  NULL,
    is_observed  bit    NULL
);
CREATE TABLE dbo.DimGDP (
    [year]       int    NOT NULL,
    gdp_usd      float  NULL,
    gdp_yoy_pct  float  NULL
);
CREATE TABLE dbo.FactTaxiDaily (
    date_key      int          NOT NULL,
    zone_key      int          NOT NULL,
    trips         bigint       NULL,
    paid_trips    bigint       NULL,
    revenue_usd   decimal(18, 2) NULL,
    revenue_eur   decimal(18, 2) NULL,
    fare_usd      decimal(18, 2) NULL,
    distance_mi   float        NULL,
    duration_min  float        NULL,
    _run_id       varchar(50)  NULL
);
CREATE TABLE dbo.FactTaxiHourly (
    date_key   int          NOT NULL,
    [hour]     int          NOT NULL,
    trips      bigint       NULL,
    _run_id    varchar(50)  NULL
);
CREATE TABLE dbo.FactTaxiTripClass (
    date_key      int          NOT NULL,
    trip_class    varchar(30)  NOT NULL,
    is_regular    bit          NULL,
    trips         bigint       NULL,
    paid_trips    bigint       NULL,
    revenue_usd   decimal(18, 2) NULL,
    fare_usd      decimal(18, 2) NULL,
    distance_mi   float        NULL,
    duration_min  float        NULL,
    _run_id       varchar(50)  NULL
);
CREATE TABLE dbo.FactAirQualityDaily (
    date_key         int          NOT NULL,
    borough          varchar(50)  NOT NULL,
    pollutant        varchar(10)  NOT NULL,
    unit             varchar(10)  NULL,
    site_type        varchar(20)  NOT NULL,
    source           varchar(20)  NULL,
    daily_mean       float        NULL,
    daily_max_1h     float        NULL,
    daily_max_hour   int          NULL,
    n_sites          bigint       NULL,
    above_epa_level  bit          NULL,
    _run_id          varchar(50)  NULL
);
CREATE TABLE dbo.FactAirQualityCityDaily (
    date_key         int          NOT NULL,
    pollutant        varchar(10)  NOT NULL,
    unit             varchar(10)  NULL,
    site_type        varchar(20)  NOT NULL,
    source           varchar(20)  NULL,
    daily_mean       float        NULL,
    daily_max_1h     float        NULL,
    daily_max_hour   int          NULL,
    n_sites          bigint       NULL,
    above_epa_level  bit          NULL,
    _run_id          varchar(50)  NULL
);
CREATE TABLE dbo.FactAirQualityArea (
    pollutant      varchar(10)   NOT NULL,
    unit           varchar(20)   NULL,
    geo_type       varchar(20)   NOT NULL,
    geo_id         varchar(20)   NOT NULL,
    geo_name       varchar(100)  NULL,
    period_type    varchar(10)   NULL,
    period_year    int           NULL,
    period_start   date          NULL,
    period_label   varchar(50)   NOT NULL,
    value          float         NULL,
    _run_id        varchar(50)   NULL
);

ALTER TABLE dbo.DimDate                 ADD CONSTRAINT PK_DimDate                 PRIMARY KEY NONCLUSTERED (date_key) NOT ENFORCED;
ALTER TABLE dbo.DimBorough              ADD CONSTRAINT PK_DimBorough              PRIMARY KEY NONCLUSTERED (borough) NOT ENFORCED;
ALTER TABLE dbo.DimZone                 ADD CONSTRAINT PK_DimZone                 PRIMARY KEY NONCLUSTERED (zone_key) NOT ENFORCED;
ALTER TABLE dbo.DimFX                   ADD CONSTRAINT PK_DimFX                   PRIMARY KEY NONCLUSTERED (date_key) NOT ENFORCED;
ALTER TABLE dbo.DimGDP                  ADD CONSTRAINT PK_DimGDP                  PRIMARY KEY NONCLUSTERED ([year]) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiDaily           ADD CONSTRAINT PK_FactTaxiDaily           PRIMARY KEY NONCLUSTERED (date_key, zone_key) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiHourly          ADD CONSTRAINT PK_FactTaxiHourly          PRIMARY KEY NONCLUSTERED (date_key, [hour]) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiTripClass       ADD CONSTRAINT PK_FactTaxiTripClass       PRIMARY KEY NONCLUSTERED (date_key, trip_class) NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityDaily     ADD CONSTRAINT PK_FactAirQualityDaily     PRIMARY KEY NONCLUSTERED (date_key, borough, pollutant, site_type) NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityCityDaily ADD CONSTRAINT PK_FactAirQualityCityDaily PRIMARY KEY NONCLUSTERED (date_key, pollutant, site_type) NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityArea      ADD CONSTRAINT PK_FactAirQualityArea      PRIMARY KEY NONCLUSTERED (pollutant, geo_type, geo_id, period_label) NOT ENFORCED;

ALTER TABLE dbo.DimZone                 ADD CONSTRAINT FK_DimZone_DimBorough                 FOREIGN KEY (borough)  REFERENCES dbo.DimBorough (borough) NOT ENFORCED;
ALTER TABLE dbo.DimFX                   ADD CONSTRAINT FK_DimFX_DimDate                      FOREIGN KEY (date_key) REFERENCES dbo.DimDate (date_key) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiDaily           ADD CONSTRAINT FK_FactTaxiDaily_DimDate              FOREIGN KEY (date_key) REFERENCES dbo.DimDate (date_key) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiDaily           ADD CONSTRAINT FK_FactTaxiDaily_DimZone              FOREIGN KEY (zone_key) REFERENCES dbo.DimZone (zone_key) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiHourly          ADD CONSTRAINT FK_FactTaxiHourly_DimDate             FOREIGN KEY (date_key) REFERENCES dbo.DimDate (date_key) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiTripClass       ADD CONSTRAINT FK_FactTaxiTripClass_DimDate          FOREIGN KEY (date_key) REFERENCES dbo.DimDate (date_key) NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityDaily     ADD CONSTRAINT FK_FactAirQualityDaily_DimDate        FOREIGN KEY (date_key) REFERENCES dbo.DimDate (date_key) NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityDaily     ADD CONSTRAINT FK_FactAirQualityDaily_DimBorough     FOREIGN KEY (borough)  REFERENCES dbo.DimBorough (borough) NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityCityDaily ADD CONSTRAINT FK_FactAirQualityCityDaily_DimDate    FOREIGN KEY (date_key) REFERENCES dbo.DimDate (date_key) NOT ENFORCED;

SELECT TABLE_NAME, COUNT(*) AS column_count FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'dbo' GROUP BY TABLE_NAME ORDER BY TABLE_NAME;
