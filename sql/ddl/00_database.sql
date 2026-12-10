/* Base de dados e schemas do armazém.
   Script reexecutável: pode ser aplicado sobre uma instância vazia ou já
   existente sem perder dados. É executado com o login administrador
   (apenas criação de objetos); a carga corre com o login de aplicação. */

SET NOCOUNT ON;
GO

IF DB_ID(N'infra_sla') IS NULL
BEGIN
    CREATE DATABASE infra_sla;
END
GO

ALTER DATABASE infra_sla SET RECOVERY SIMPLE;
GO

USE infra_sla;
GO

IF SCHEMA_ID(N'stg') IS NULL
    EXEC(N'CREATE SCHEMA stg AUTHORIZATION dbo;');
IF SCHEMA_ID(N'gold') IS NULL
    EXEC(N'CREATE SCHEMA gold AUTHORIZATION dbo;');
GO
