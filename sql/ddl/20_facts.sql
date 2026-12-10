/* Factos do modelo Gold.
   Regras invariantes verificadas por CHECK: fim posterior ao início, minutos
   não negativos, indisponibilidade nunca superior aos minutos elegíveis e
   elegível + manutenção = 1440 por equipamento/dia. Script reexecutável. */

USE infra_sla;
GO

-- Guard IF ... IS NULL: o script pode correr várias vezes sem erro.
IF OBJECT_ID(N'gold.fact_incident', N'U') IS NULL
BEGIN
    CREATE TABLE gold.fact_incident (
        incident_id         varchar(32)  NOT NULL
            CONSTRAINT pk_fact_incident PRIMARY KEY,
        device_id           varchar(20)  NOT NULL
            CONSTRAINT fk_fact_incident_device REFERENCES gold.dim_device (device_id),
        site_id             varchar(20)  NOT NULL
            CONSTRAINT fk_fact_incident_site REFERENCES gold.dim_site (site_id),
        start_ts            datetime2(0) NOT NULL,
        end_ts              datetime2(0) NOT NULL,
        duration_min        int          NOT NULL
            CONSTRAINT ck_incident_duration CHECK (duration_min >= 0),
        availability_class  varchar(20)  NOT NULL
            CONSTRAINT ck_incident_class
                CHECK (availability_class IN ('unplanned_outage', 'degraded', 'planned_maintenance')),
        severity            varchar(10)  NOT NULL
            CONSTRAINT ck_incident_severity
                CHECK (severity IN ('sev1', 'sev2', 'sev3', 'sev4')),
        CONSTRAINT ck_incident_window CHECK (end_ts > start_ts)
    );
END
GO

IF OBJECT_ID(N'gold.fact_outage_episode', N'U') IS NULL
BEGIN
    CREATE TABLE gold.fact_outage_episode (
        device_id     varchar(20)  NOT NULL
            CONSTRAINT fk_episode_device REFERENCES gold.dim_device (device_id),
        start_ts      datetime2(0) NOT NULL,
        end_ts        datetime2(0) NOT NULL,
        duration_min  int          NOT NULL
            CONSTRAINT ck_episode_duration CHECK (duration_min >= 0),
        is_censored   bit          NOT NULL
            CONSTRAINT ck_episode_censored CHECK (is_censored IN (0, 1)),
        -- Episódios já fundidos na Gold: um equipamento não tem dois a
        -- começar no mesmo instante.
        CONSTRAINT pk_fact_outage_episode PRIMARY KEY (device_id, start_ts),
        CONSTRAINT ck_episode_window CHECK (end_ts > start_ts)
    );
END
GO

IF OBJECT_ID(N'gold.fact_sla_device_daily', N'U') IS NULL
BEGIN
    CREATE TABLE gold.fact_sla_device_daily (
        device_id        varchar(20) NOT NULL
            CONSTRAINT fk_daily_device REFERENCES gold.dim_device (device_id),
        date_key         date        NOT NULL
            CONSTRAINT fk_daily_date REFERENCES gold.dim_date (date_key),
        eligible_min     int         NOT NULL
            CONSTRAINT ck_daily_eligible CHECK (eligible_min BETWEEN 0 AND 1440),
        downtime_min     int         NOT NULL
            CONSTRAINT ck_daily_downtime CHECK (downtime_min >= 0),
        maintenance_min  int         NOT NULL
            CONSTRAINT ck_daily_maintenance CHECK (maintenance_min BETWEEN 0 AND 1440),
        degraded_hours   int         NOT NULL
            CONSTRAINT ck_daily_degraded CHECK (degraded_hours BETWEEN 0 AND 24),
        ok_hours         int         NOT NULL
            CONSTRAINT ck_daily_ok CHECK (ok_hours BETWEEN 0 AND 24),
        CONSTRAINT pk_fact_sla_device_daily PRIMARY KEY (device_id, date_key),
        CONSTRAINT ck_daily_downtime_le_eligible CHECK (downtime_min <= eligible_min),
        -- Invariante central do projeto: cada equipamento/dia fecha 1440 min.
        CONSTRAINT ck_daily_minutes_reconcile CHECK (eligible_min + maintenance_min = 1440)
    );
END
GO

IF OBJECT_ID(N'gold.fact_sla_site_monthly', N'U') IS NULL
BEGIN
    CREATE TABLE gold.fact_sla_site_monthly (
        site_id           varchar(20)    NOT NULL
            CONSTRAINT fk_monthly_site REFERENCES gold.dim_site (site_id),
        month_start       date           NOT NULL,
        eligible_min      int            NOT NULL
            CONSTRAINT ck_monthly_eligible CHECK (eligible_min >= 0),
        downtime_min      int            NOT NULL
            CONSTRAINT ck_monthly_downtime CHECK (downtime_min >= 0),
        availability_pct  decimal(9, 6)  NULL
            CONSTRAINT ck_monthly_availability
                CHECK (availability_pct IS NULL OR availability_pct BETWEEN 0 AND 100),
        penalty_pct       decimal(5, 2)  NOT NULL
            CONSTRAINT ck_monthly_penalty_pct CHECK (penalty_pct BETWEEN 0 AND 100),
        penalty_eur       decimal(12, 2) NOT NULL
            CONSTRAINT ck_monthly_penalty_eur CHECK (penalty_eur >= 0),
        CONSTRAINT pk_fact_sla_site_monthly PRIMARY KEY (site_id, month_start),
        CONSTRAINT ck_monthly_downtime_le_eligible CHECK (downtime_min <= eligible_min)
    );
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'ix_fact_incident_device_start'
      AND object_id = OBJECT_ID(N'gold.fact_incident')
)
    CREATE INDEX ix_fact_incident_device_start
        ON gold.fact_incident (device_id, start_ts)
        INCLUDE (duration_min, availability_class);
GO
