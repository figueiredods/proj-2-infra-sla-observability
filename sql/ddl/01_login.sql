/* Login de aplicação, sem privilégios de `sa`.
   Variáveis substituídas pelo carregador (`src/load`):
     $(AppLogin)    nome do login (ex.: infra_sla_app)
     $(AppPassword) password literal já escapada ('' para uma aspa)
   O login recebe apenas leitura/escrita nos schemas stg e gold. */

USE master;
GO

IF NOT EXISTS (SELECT 1 FROM sys.sql_logins WHERE name = N'$(AppLogin)')
BEGIN
    CREATE LOGIN [$(AppLogin)]
        WITH PASSWORD = N'$(AppPassword)',
             CHECK_POLICY = ON,
             CHECK_EXPIRATION = OFF,
             DEFAULT_DATABASE = infra_sla;
END
ELSE
BEGIN
    ALTER LOGIN [$(AppLogin)] WITH PASSWORD = N'$(AppPassword)';
END
GO

USE infra_sla;
GO

IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = N'$(AppLogin)')
    CREATE USER [$(AppLogin)] FOR LOGIN [$(AppLogin)];
GO

IF IS_ROLEMEMBER(N'db_datareader', N'$(AppLogin)') = 0
    ALTER ROLE db_datareader ADD MEMBER [$(AppLogin)];
IF IS_ROLEMEMBER(N'db_datawriter', N'$(AppLogin)') = 0
    ALTER ROLE db_datawriter ADD MEMBER [$(AppLogin)];
GO

/* TRUNCATE TABLE exige ALTER na tabela; o login de carga prepara o staging. */
GRANT ALTER ON SCHEMA::stg TO [$(AppLogin)];
GO
