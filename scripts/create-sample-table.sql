-- =============================================
-- Script para criar tabela de exemplo e habilitar CDC
-- =============================================

USE debezium_test;
GO

-- Criar schema se não existir
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'dbo')
BEGIN
    EXEC('CREATE SCHEMA dbo');
END
GO

-- Remover tabela se já existir (para testes)
IF OBJECT_ID('dbo.customers', 'U') IS NOT NULL
BEGIN
    DROP TABLE dbo.customers;
    PRINT 'Tabela customers removida';
END
GO

-- Criar tabela de exemplo
CREATE TABLE dbo.customers (
    id INT IDENTITY(1,1) PRIMARY KEY,
    first_name NVARCHAR(50) NOT NULL,
    last_name NVARCHAR(50) NOT NULL,
    email NVARCHAR(100) UNIQUE NOT NULL,
    created_at DATETIME2 DEFAULT GETDATE(),
    updated_at DATETIME2 DEFAULT GETDATE()
);
GO

PRINT 'Tabela customers criada com sucesso!';
GO

-- Habilitar CDC na tabela customers
IF NOT EXISTS (
    SELECT * FROM sys.tables t
    INNER JOIN cdc.change_tables ct ON t.object_id = ct.source_object_id
    WHERE t.name = 'customers' AND t.schema_id = SCHEMA_ID('dbo')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name = N'customers',
        @role_name = NULL,  -- Permite acesso sem role específica (apenas para POC)
        @supports_net_changes = 1;  -- Habilita suporte a net changes
    
    PRINT 'CDC habilitado na tabela customers';
END
ELSE
BEGIN
    PRINT 'CDC já está habilitado na tabela customers';
END
GO

-- Verificar se CDC está habilitado na tabela
SELECT 
    t.name AS TableName,
    s.name AS SchemaName,
    t.is_tracked_by_cdc AS IsTrackedByCDC
FROM sys.tables t
INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
WHERE t.name = 'customers' AND s.name = 'dbo';
GO

-- Verificar tabelas CDC criadas
SELECT 
    ct.capture_instance AS CaptureInstance,
    ct.source_schema AS SourceSchema,
    ct.source_table AS SourceTable
FROM cdc.change_tables ct
WHERE ct.source_schema = 'dbo' AND ct.source_table = 'customers';
GO

PRINT 'Script de criação de tabela concluído!';
GO
