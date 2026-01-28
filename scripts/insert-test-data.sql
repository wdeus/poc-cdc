-- =============================================
-- Script para inserir dados de teste
-- =============================================

USE debezium_test;
GO

-- Inserir alguns registros de exemplo
INSERT INTO dbo.customers (first_name, last_name, email) VALUES
    ('João', 'Silva', 'joao.silva@example.com'),
    ('Maria', 'Santos', 'maria.santos@example.com'),
    ('Pedro', 'Costa', 'pedro.costa@example.com'),
    ('Ana', 'Lima', 'ana.lima@example.com'),
    ('Carlos', 'Oliveira', 'carlos.oliveira@example.com');
GO

PRINT 'Dados de teste inseridos!';
GO

-- Verificar dados inseridos
SELECT * FROM dbo.customers;
GO
