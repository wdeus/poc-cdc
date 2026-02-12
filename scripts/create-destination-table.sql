-- =============================================
-- Tabela de DESTINO: réplica da origem para normalização
-- Estrutura espelhada da origem; pode ser alterada depois (normalização)
-- =============================================

USE debezium_test;
GO

-- Tabela de destino (mesma estrutura da origem por enquanto)
IF OBJECT_ID('dbo.customers_dest', 'U') IS NOT NULL
BEGIN
    DROP TABLE dbo.customers_dest;
    PRINT 'Tabela customers_dest removida';
END
GO

CREATE TABLE dbo.customers_dest (
    id INT NOT NULL PRIMARY KEY,
    first_name NVARCHAR(50) NOT NULL,
    last_name NVARCHAR(50) NOT NULL,
    email NVARCHAR(100) NOT NULL,
    created_at DATETIME2 NULL,
    updated_at DATETIME2 NULL,
    -- Metadados úteis para auditoria/normalização (opcional)
    _cdc_synced_at DATETIME2 DEFAULT GETDATE(),
    _cdc_op NVARCHAR(10) NULL  -- 'c', 'u', 'd', 'r'
);
GO

-- Índice para buscas por email (útil para normalização)
CREATE UNIQUE NONCLUSTERED INDEX IX_customers_dest_email ON dbo.customers_dest (email);
GO

PRINT 'Tabela de destino customers_dest criada com sucesso!';
GO
