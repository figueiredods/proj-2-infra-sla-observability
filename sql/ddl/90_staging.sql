/* Tabelas de staging (schema stg).
   Espelham as colunas das tabelas Gold, sem chaves nem CHECK: a validação é
   feita na promoção, dentro da transação, para que um lote inválido faça
   rollback em vez de deixar gold parcialmente atualizado. As tabelas são
   truncadas a cada carga. Script reexecutável. */

USE infra_sla;
GO

IF OBJECT_ID(N'stg.dim_date', N'U') IS NULL
BEGIN
    CREATE TABLE stg.dim_date (
        date_key         date NULL,
        [year]           int  NULL,
        [month]          int  NULL,
        is_partial_month bit  NULL
    );
END
GO

IF OBJECT_ID(N'stg.dim_site', N'U') IS NULL
BEGIN
    CREATE TABLE stg.dim_site (
        site_id      varchar(20)   NULL,
        site_name    nvarchar(200) NULL,
        city         nvarchar(100) NULL,
        region       nvarchar(100) NULL,
        criticality  varchar(10)   NULL
    );
END
GO

IF OBJECT_ID(N'stg.dim_device', N'U') IS NULL
BEGIN
    CREATE TABLE stg.dim_device (
        device_id    varchar(20)  NULL,
        site_id      varchar(20)  NULL,
        device_type  nvarchar(50) NULL,
        vendor       nvarchar(50) NULL,
        is_critical  bit          NULL
    );
END
GO

IF OBJECT_ID(N'stg.dim_sla_contract', N'U') IS NULL
BEGIN
    CREATE TABLE stg.dim_sla_contract (
        site_id          varchar(20)    NULL,
        target_pct       decimal(5, 2)  NULL,
        monthly_fee_eur  decimal(12, 2) NULL
    );
END
GO

IF OBJECT_ID(N'stg.dim_penalty_tier', N'U') IS NULL
BEGIN
    CREATE TABLE stg.dim_penalty_tier (
        tier_id      int           NULL,
        min_pct      decimal(5, 2) NULL,
        max_pct      decimal(5, 2) NULL,
        penalty_pct  decimal(5, 2) NULL
    );
END
GO

IF OBJECT_ID(N'stg.fact_incident', N'U') IS NULL
BEGIN
    CREATE TABLE stg.fact_incident (
        incident_id         varchar(32)  NULL,
        device_id           varchar(20)  NULL,
        site_id             varchar(20)  NULL,
        start_ts            datetime2(0) NULL,
        end_ts              datetime2(0) NULL,
        duration_min        int          NULL,
        availability_class  varchar(20)  NULL,
        severity            varchar(10)  NULL
    );
END
GO

IF OBJECT_ID(N'stg.fact_outage_episode', N'U') IS NULL
BEGIN
    CREATE TABLE stg.fact_outage_episode (
        device_id     varchar(20)  NULL,
        start_ts      datetime2(0) NULL,
        end_ts        datetime2(0) NULL,
        duration_min  int          NULL,
        is_censored   bit          NULL
    );
END
GO

IF OBJECT_ID(N'stg.fact_sla_device_daily', N'U') IS NULL
BEGIN
    CREATE TABLE stg.fact_sla_device_daily (
        device_id        varchar(20) NULL,
        date_key         date        NULL,
        eligible_min     int         NULL,
        downtime_min     int         NULL,
        maintenance_min  int         NULL,
        degraded_hours   int         NULL,
        ok_hours         int         NULL
    );
END
GO

IF OBJECT_ID(N'stg.fact_sla_site_monthly', N'U') IS NULL
BEGIN
    CREATE TABLE stg.fact_sla_site_monthly (
        site_id           varchar(20)    NULL,
        month_start       date           NULL,
        eligible_min      int            NULL,
        downtime_min      int            NULL,
        availability_pct  decimal(9, 6)  NULL,
        penalty_pct       decimal(5, 2)  NULL,
        penalty_eur       decimal(12, 2) NULL
    );
END
GO
