-- =============================================
-- Script para habilitar CDC no SQL Server
-- =============================================

-- Verificar se o banco de dados existe, se não, criar
IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'debezium_test')
BEGIN
    CREATE DATABASE debezium_test;
END
GO

USE debezium_test;
GO

-- Habilitar Snapshot Isolation (requerido pelo Debezium)
IF (SELECT snapshot_isolation_state FROM sys.databases WHERE name = 'debezium_test') = 0
BEGIN
    ALTER DATABASE debezium_test SET ALLOW_SNAPSHOT_ISOLATION ON;
    PRINT 'Snapshot Isolation habilitado no banco de dados debezium_test';
END
ELSE
BEGIN
    PRINT 'Snapshot Isolation já está habilitado no banco de dados debezium_test';
END
GO

-- Habilitar CDC no banco de dados
IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'debezium_test' AND is_cdc_enabled = 1)
BEGIN
    EXEC sys.sp_cdc_enable_db;
    PRINT 'CDC habilitado no banco de dados debezium_test';
END
ELSE
BEGIN
    PRINT 'CDC já está habilitado no banco de dados debezium_test';
END
GO

-- Verificar status do CDC
SELECT 
    name AS DatabaseName,
    is_cdc_enabled AS IsCDCEnabled
FROM sys.databases
WHERE name = 'debezium_test';
GO

PRINT 'Script de habilitação de CDC concluído!';
GO
ript de habilitação de CDC concluído!';
GOO
ript de habilitação de CDC concluído!';
GO
