# POC: Debezium SQL Server Connector

Esta é uma Prova de conceito completa demonstrando como implementar o Debezium SQL Server Connector para capturar mudanças de dados (CDC) do SQL Server e enviá-las para Apache Kafka.

## 📋 Pré-requisitos

- Docker e Docker Compose instalados
- SQL Server 2016 SP1+ (Standard ou Enterprise) ou usar a imagem Docker fornecida
- Acesso à internet para baixar imagens Docker

## 🏗️ Arquitetura

```
SQL Server (CDC habilitado)
    ↓
Debezium Connector (Kafka Connect)
    ↓
Apache Kafka
    ↓
Consumidor de Eventos
```

## 🚀 Início Rápido

### 1. Iniciar o ambiente completo

**Para Docker:**
```powershell
docker-compose up -d
```

**Para Podman:**
```powershell
podman compose up -d
# ou
podman-compose up -d
```

Isso iniciará:
- SQL Server 2019
- Zookeeper
- Apache Kafka
- Kafka Connect com Debezium SQL Server Connector
- Schema Registry (opcional)

**⚠️ IMPORTANTE:** Aguarde alguns segundos após subir os containers para que o Kafka Connect esteja completamente inicializado antes de registrar o connector.

**⚠️ IMPORTANTE:** Aguarde o SQL Server estar completamente pronto antes de continuar (pode levar 1-2 minutos). 

**O sqlcmd está localizado em:** `/opt/mssql-tools18/bin/sqlcmd`

Para verificar:
```powershell
# Docker
docker exec sqlserver find /opt -name sqlcmd

# Podman
podman exec sqlserver find /opt -name sqlcmd
```

**Teste a conexão:**
```powershell
# Docker
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -Q "SELECT 1"

# Podman
podman exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -Q "SELECT 1"
```

**Ou use o arquivo de script diretamente (recomendado):**
```powershell
# Docker
Get-Content scripts/enable-cdc.sql | docker exec -i sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P "Debezium123!"

# Podman
Get-Content scripts/enable-cdc.sql | podman exec -i sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P "Debezium123!"
```

Quando o comando retornar com sucesso, o SQL Server está pronto.

### 2. Habilitar CDC no SQL Server

Execute o script SQL para habilitar CDC:

**Método 1: Usando pipe (recomendado no PowerShell):**
```powershell
# Docker
Get-Content scripts/enable-cdc.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C

# Podman
Get-Content scripts/enable-cdc.sql | podman exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

**Método 2: Usando bash (alternativa):**
```powershell
# Docker
docker exec -i sqlserver bash -c "/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Debezium123!' -C -i /scripts/enable-cdc.sql"

# Podman
podman exec -i sqlserver bash -c "/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Debezium123!' -C -i /scripts/enable-cdc.sql"
```

Ou execute manualmente:

```powershell
# Docker
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -d master -Q "EXEC sys.sp_cdc_enable_db"

# Podman
podman exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -d master -Q "EXEC sys.sp_cdc_enable_db"
```

### 3. Criar tabela de exemplo e habilitar CDC

**Método 1: Usando pipe (recomendado no PowerShell):**
```powershell
# Docker
Get-Content scripts/create-sample-table.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C

# Podman
Get-Content scripts/create-sample-table.sql | podman exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

**Método 2: Usando bash (alternativa):**
```powershell
# Docker
docker exec -i sqlserver bash -c "/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Debezium123!' -C -i /scripts/create-sample-table.sql"

# Podman
podman exec -i sqlserver bash -c "/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Debezium123!' -C -i /scripts/create-sample-table.sql"
```

### 4. Verificar se o Kafka Connect está rodando

**IMPORTANTE:** Antes de registrar o connector, verifique se o Kafka Connect está acessível:

```powershell
# Verificar se o container está rodando
# Docker
docker ps | Select-String connect

# Podman
podman ps | Select-String connect

# Testar se a API está respondendo (aguarde alguns segundos após subir os containers)
try {
    $response = Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Get
    Write-Host "✅ Kafka Connect está pronto!" -ForegroundColor Green
    Write-Host "Connectors existentes: $($response -join ', ')" -ForegroundColor Cyan
} catch {
    Write-Host "❌ Kafka Connect ainda não está pronto. Aguarde alguns segundos e tente novamente." -ForegroundColor Yellow
    Write-Host "Erro: $($_.Exception.Message)" -ForegroundColor Red
}
```

Se o comando acima retornar uma lista (mesmo que vazia `[]`), o Kafka Connect está pronto.

### 5. Registrar o Debezium Connector

**No PowerShell, use Invoke-RestMethod:**

```powershell
$connectorConfig = Get-Content connector-config/sqlserver-connector.json -Raw
Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -ContentType "application/json" -Body $connectorConfig
```

**Ou usando Invoke-WebRequest (alternativa):**

```powershell
$connectorConfig = Get-Content connector-config/sqlserver-connector.json -Raw
Invoke-WebRequest -Uri "http://localhost:8083/connectors" -Method Post -ContentType "application/json" -Body $connectorConfig
```

**Se você tiver curl instalado (não o alias do PowerShell):**

```powershell
# Use curl.exe explicitamente
curl.exe -i -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d "@connector-config/sqlserver-connector.json"
```

### 6. Verificar status do connector

```powershell
# PowerShell
Invoke-RestMethod -Uri "http://localhost:8083/connectors/sqlserver-connector/status" | ConvertTo-Json

# Ou com curl.exe (se instalado)
curl.exe http://localhost:8083/connectors/sqlserver-connector/status
```

## 📝 Testando a POC

### Inserir dados de teste

```powershell
# Docker
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -d debezium_test -Q "INSERT INTO customers (first_name, last_name, email) VALUES ('João', 'Silva', 'joao@example.com')"

# Podman
podman exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -d debezium_test -Q "INSERT INTO customers (first_name, last_name, email) VALUES ('João', 'Silva', 'joao@example.com')"
```

### Consumir eventos do Kafka

**Nota sobre o formato do tópico:** Quando `database.names` é usado na configuração do connector, o Debezium inclui o nome do banco de dados no formato do tópico:
- Formato: `{topic.prefix}.{database.name}.{schema}.{table}`
- Exemplo: `debezium-test.debezium_test.dbo.customers`

```powershell
# Docker
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic debezium-test.debezium_test.dbo.customers --from-beginning

# Podman
podman exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic debezium-test.debezium_test.dbo.customers --from-beginning
```

### Usar o consumidor Python

```bash
cd consumers
pip install -r requirements.txt
python consumer.py
```

## 📁 Estrutura do Projeto

```
debezium-poc/
├── README.md                          # Documentação completa
├── docker-compose.yml                 # Ambiente Docker completo
├── setup.ps1                          # Script de setup automatizado (PowerShell)
├── .gitignore                         # Arquivos a ignorar no Git
├── connector-config/
│   └── sqlserver-connector.json      # Configuração do Debezium Connector
├── scripts/
│   ├── enable-cdc.sql                 # Habilitar CDC no banco
│   ├── create-sample-table.sql        # Criar tabela de exemplo
│   └── insert-test-data.sql           # Dados de teste
└── consumers/
    ├── consumer.py                    # Consumidor Python
    └── requirements.txt               # Dependências Python
```

## 🔧 Configuração Detalhada

### Configuração do Connector

O arquivo `connector-config/sqlserver-connector.json` contém todas as configurações necessárias:

- **Database host**: `sqlserver:1433`
- **Database name**: `debezium_test`
- **Username**: `sa`
- **Password**: `Debezium123!`
- **Topic prefix**: `debezium-test`

### Personalizar Configuração

Edite `connector-config/sqlserver-connector.json` para ajustar:
- Nomes de tabelas (usando `table.include.list`)
- Prefixo dos tópicos Kafka
- Modo de snapshot
- Filtros de schema

## 📊 Monitoramento

### Verificar métricas do connector

```powershell
# Status do connector
Invoke-RestMethod -Uri "http://localhost:8083/connectors/sqlserver-connector/status" | ConvertTo-Json

# Configuração do connector
Invoke-RestMethod -Uri "http://localhost:8083/connectors/sqlserver-connector/config" | ConvertTo-Json

# Listar todos os connectors
Invoke-RestMethod -Uri "http://localhost:8083/connectors" | ConvertTo-Json

# Ou usando curl.exe (se instalado)
curl.exe http://localhost:8083/connectors/sqlserver-connector/status
curl.exe http://localhost:8083/connectors/sqlserver-connector/config
curl.exe http://localhost:8083/connectors
```

### Ver logs do Kafka Connect

```powershell
# Docker
docker logs connect -f

# Podman
podman logs connect -f
```

### Ver logs do SQL Server

```powershell
# Docker
docker logs sqlserver -f

# Podman
podman logs sqlserver -f
```

## 🧪 Cenários de Teste

### 1. Teste de INSERT

```sql
INSERT INTO customers (first_name, last_name, email) 
VALUES ('Maria', 'Santos', 'maria@example.com');
```

### 2. Teste de UPDATE

```sql
UPDATE customers 
SET email = 'maria.nova@example.com' 
WHERE first_name = 'Maria';
```

### 3. Teste de DELETE

```sql
DELETE FROM customers 
WHERE first_name = 'Maria';
```

### 4. Teste de múltiplas transações

```sql
BEGIN TRANSACTION;
INSERT INTO customers (first_name, last_name, email) VALUES ('Pedro', 'Costa', 'pedro@example.com');
INSERT INTO customers (first_name, last_name, email) VALUES ('Ana', 'Lima', 'ana@example.com');
COMMIT;
```

## 🔍 Estrutura dos Eventos

Os eventos gerados pelo Debezium seguem este formato:

```json
{
  "before": null,
  "after": {
    "id": 1,
    "first_name": "João",
    "last_name": "Silva",
    "email": "joao@example.com"
  },
  "source": {
    "version": "2.5.0.Final",
    "connector": "sqlserver",
    "name": "debezium-test",
    "ts_ms": 1234567890,
    "snapshot": "false",
    "db": "debezium_test",
    "schema": "dbo",
    "table": "customers",
    "change_lsn": "00000025:00000398:0001",
    "commit_lsn": "00000025:00000398:0002"
  },
  "op": "c",
  "ts_ms": 1234567890
}
```

- **op**: Operação (`c`=create, `u`=update, `d`=delete, `r`=read/snapshot)
- **before**: Estado anterior (null para INSERT)
- **after**: Estado atual (null para DELETE)
- **source**: Metadados da origem

## 🛠️ Troubleshooting

### Connector não inicia

1. Verifique se o SQL Server está rodando:
   ```bash
   docker ps | grep sqlserver
   ```

2. Verifique se CDC está habilitado:
   ```sql
   SELECT name, is_cdc_enabled FROM sys.databases;
   ```

3. Verifique logs:
   ```bash
   docker logs connect
   ```

### Eventos não aparecem

1. Verifique se a tabela tem CDC habilitado:
   ```sql
   SELECT name, is_tracked_by_cdc FROM sys.tables WHERE name = 'customers';
   ```

2. Verifique se há dados na tabela CDC:
   ```sql
   SELECT * FROM cdc.dbo_customers_CT;
   ```

3. Verifique os tópicos Kafka:
   ```bash
   docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
   ```

## 🔐 Segurança

⚠️ **ATENÇÃO**: Esta POC usa credenciais padrão para facilitar o teste. Em produção:

- Use senhas fortes
- Configure SSL/TLS
- Use usuários com permissões mínimas necessárias
- Configure firewall e rede adequadamente

## 📚 Recursos Adicionais

- [Documentação Oficial Debezium SQL Server](https://debezium.io/documentation/reference/stable/connectors/sqlserver.html)
- [Kafka Connect REST API](https://kafka.apache.org/documentation/#connect_rest)
- [SQL Server CDC Documentation](https://docs.microsoft.com/en-us/sql/relational-databases/track-changes/about-change-data-capture-sql-server)

## 🧹 Limpeza

Para parar e remover todos os containers:

```bash
docker-compose down -v
```

Isso remove também os volumes, limpando todos os dados.

## 📝 Licença

Esta POC é apenas para fins educacionais e de demonstração.
