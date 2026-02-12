-- =============================================
-- Conceder acesso ao CDC para o Debezium
-- O connector verifica com: EXEC sys.sp_cdc_help_change_data_capture
-- que só retorna linhas se o usuário tiver permissão nas capture instances.
-- Como não é possível adicionar 'dbo' a uma role, criamos um usuário
-- 'debezium_user' e o Engine deve usar esse usuário para conectar.
-- =============================================

-- 1. Criar login no servidor (executar em master)
USE master;
GO
IF NOT EXISTS (SELECT * FROM sys.server_principals WHERE name = 'debezium_user')
BEGIN
    CREATE LOGIN debezium_user WITH PASSWORD = 'Debezium123!';
    PRINT 'Login debezium_user criado.';
END
GO

USE debezium_test;
GO

-- 2. Criar usuário no banco
IF NOT EXISTS (SELECT * FROM sys.database_principals WHERE name = 'debezium_user' AND type = 'S')
BEGIN
    CREATE USER debezium_user FOR LOGIN debezium_user;
    PRINT 'Usuário debezium_user criado em debezium_test.';
END
GO

-- 3. Criar role para leitura CDC
IF NOT EXISTS (SELECT * FROM sys.database_principals WHERE name = 'cdc_reader' AND type = 'R')
BEGIN
    CREATE ROLE cdc_reader;
    PRINT 'Role cdc_reader criada.';
END
GO

-- 4. Conceder SELECT no schema cdc à role
GRANT SELECT ON SCHEMA::cdc TO cdc_reader;
PRINT 'SELECT no schema cdc concedido à role cdc_reader.';
GO

-- 5. Incluir debezium_user na role (dbo não pode ser adicionado a role)
ALTER ROLE cdc_reader ADD MEMBER debezium_user;
PRINT 'debezium_user adicionado à role cdc_reader.';
GO

-- 6. Permissão para ler tabelas (snapshot e streaming) e escrever na destino
GRANT SELECT ON SCHEMA::dbo TO debezium_user;
IF OBJECT_ID('dbo.customers_dest', 'U') IS NOT NULL
BEGIN
    GRANT INSERT, UPDATE, DELETE ON dbo.customers_dest TO debezium_user;
    PRINT 'Permissões de escrita em customers_dest concedidas a debezium_user.';
END
PRINT 'SELECT no schema dbo concedido a debezium_user.';
GO

-- 7. Desabilitar CDC na tabela (todas as capture instances)
EXEC sys.sp_cdc_disable_table
    @source_schema     = N'dbo',
    @source_name       = N'customers',
    @capture_instance  = N'all';
PRINT 'CDC desabilitado na tabela customers.';
GO

-- 8. Reabilitar CDC com a role (assim sp_cdc_help_change_data_capture retorna linhas para cdc_reader)
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'customers',
    @role_name     = N'cdc_reader',
    @supports_net_changes = 1;
PRINT 'CDC reabilitado na tabela customers com role cdc_reader.';
GO

-- 9. Conferir (conectar como debezium_user para testar; aqui como sa deve listar também)
EXEC sys.sp_cdc_help_change_data_capture;
GO

PRINT '';
PRINT 'Concluído. Use no Engine Sink:';
PRINT '  DB_USER=debezium_user  DB_PASSWORD=Debezium123!';
PRINT 'Apague engine-sink/data e rode o Engine novamente.';
GO
