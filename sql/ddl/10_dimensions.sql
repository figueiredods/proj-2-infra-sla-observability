/* Dimensões do modelo Gold.
   Timestamps de negócio em DATETIME2(0) UTC; chaves primárias e CHECK
   explícitos. Script reexecutável. */

USE infra_sla;
GO

IF OBJECT_ID(N'gold.dim_date', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_date (
        date_key          date    NOT NULL
            CONSTRAINT pk_dim_date PRIMARY KEY,
        [year]            int     NOT NULL,
        [month]           int     NOT NULL
            CONSTRAINT ck_dim_date_month CHECK ([month] BETWEEN 1 AND 12),
        is_partial_month  bit     NOT NULL
            CONSTRAINT ck_dim_date_partial CHECK (is_partial_month IN (0, 1))
    );
END
GO

IF OBJECT_ID(N'gold.dim_site', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_site (
        site_id       varchar(20)   NOT NULL
            CONSTRAINT pk_dim_site PRIMARY KEY,
        site_name     nvarchar(200) NOT NULL,
        city          nvarchar(100) NOT NULL,
        region        nvarchar(100) NOT NULL,
        criticality   varchar(10)   NOT NULL
            CONSTRAINT ck_dim_site_criticality
                CHECK (criticality IN ('tier1', 'tier2', 'tier3'))
    );
END
GO

IF OBJECT_ID(N'gold.dim_device', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_device (
        device_id    varchar(20)  NOT NULL
            CONSTRAINT pk_dim_device PRIMARY KEY,
        site_id      varchar(20)  NOT NULL
            CONSTRAINT fk_dim_device_site REFERENCES gold.dim_site (site_id),
        device_type  nvarchar(50) NOT NULL,
        vendor       nvarchar(50) NOT NULL,
        is_critical  bit          NOT NULL
            CONSTRAINT ck_dim_device_critical CHECK (is_critical IN (0, 1))
    );
END
GO

IF OBJECT_ID(N'gold.dim_sla_contract', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_sla_contract (
        site_id          varchar(20)    NOT NULL,
        target_pct       decimal(5, 2)  NOT NULL
            CONSTRAINT ck_contract_target CHECK (target_pct BETWEEN 0 AND 100),
        monthly_fee_eur  decimal(12, 2) NOT NULL
            CONSTRAINT ck_contract_fee CHECK (monthly_fee_eur >= 0),
        CONSTRAINT pk_dim_sla_contract PRIMARY KEY (site_id),
        CONSTRAINT fk_dim_sla_contract_site
            FOREIGN KEY (site_id) REFERENCES gold.dim_site (site_id)
    );
END
GO

IF OBJECT_ID(N'gold.dim_penalty_tier', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_penalty_tier (
        tier_id      int           NOT NULL
            CONSTRAINT pk_dim_penalty_tier PRIMARY KEY,
        min_pct      decimal(5, 2) NULL,
        max_pct      decimal(5, 2) NULL,
        penalty_pct  decimal(5, 2) NOT NULL
            CONSTRAINT ck_penalty_pct CHECK (penalty_pct BETWEEN 0 AND 100),
        CONSTRAINT ck_penalty_min
            CHECK (min_pct IS NULL OR min_pct BETWEEN 0 AND 100),
        CONSTRAINT ck_penalty_max
            CHECK (max_pct IS NULL OR max_pct BETWEEN 0 AND 100),
        CONSTRAINT ck_penalty_limits
            CHECK (min_pct IS NULL OR max_pct IS NULL OR min_pct < max_pct)
    );
END
GO
