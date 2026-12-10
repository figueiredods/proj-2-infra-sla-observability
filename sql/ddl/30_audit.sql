/* Auditoria de cada carga promovida para gold.
   `run_id` é o identificador do run Silver de origem; uma linha por tabela
   carregada e uma linha final `status = 'success'`/`'failed'`. */

USE infra_sla;
GO

IF OBJECT_ID(N'gold.load_audit', N'U') IS NULL
BEGIN
    CREATE TABLE gold.load_audit (
        audit_id      int IDENTITY(1, 1) NOT NULL
            CONSTRAINT pk_load_audit PRIMARY KEY,
        run_id        varchar(64)   NOT NULL,
        table_name    varchar(64)   NOT NULL,
        row_count     bigint        NOT NULL
            CONSTRAINT ck_load_audit_rows CHECK (row_count >= 0),
        status        varchar(16)   NOT NULL
            CONSTRAINT ck_load_audit_status CHECK (status IN ('success', 'failed')),
        loaded_at     datetime2(0)  NOT NULL
            CONSTRAINT df_load_audit_loaded_at DEFAULT SYSUTCDATETIME(),
        error_message nvarchar(4000) NULL
    );
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'ix_load_audit_run'
      AND object_id = OBJECT_ID(N'gold.load_audit')
)
    CREATE INDEX ix_load_audit_run
        ON gold.load_audit (run_id, loaded_at DESC);
GO
