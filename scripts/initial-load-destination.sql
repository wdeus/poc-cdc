-- =============================================
-- Carga inicial: copia os dados atuais da origem para a destino
-- Execute depois de criar a tabela de destino e antes (ou depois) de subir o sink
-- =============================================

USE debezium_test;
GO

-- Copia todos os registros de customers para customers_dest
-- (ignora conflitos por id; use MERGE ou verificação se precisar)
INSERT INTO dbo.customers_dest (id, first_name, last_name, email, created_at, updated_at, _cdc_op)
SELECT id, first_name, last_name, email, created_at, updated_at, 'initial'
FROM dbo.customers
WHERE NOT EXISTS (SELECT 1 FROM dbo.customers_dest d WHERE d.id = customers.id);
GO

PRINT 'Carga inicial concluída.';
GO
