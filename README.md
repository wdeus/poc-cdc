# POC: Replicar dados SQL Server (origem → destino) com Debezium

Prova de conceito para **replicar dados de uma base SQL Server para outra**, usando CDC (Change Data Capture). A base/tabela de destino pode ser normalizada depois.

**Forma recomendada:** usar **Debezium Engine** (sem Kafka): um único processo lê o CDC da origem e grava na tabela de destino. Offset e schema history ficam em arquivo.

---

## Pré-requisitos

- **Docker** (ou Podman) para subir o SQL Server
- **JDK 17+** para rodar o Engine Sink (Java)
- **Maven** para compilar o projeto

---

## Arquitetura (forma atualizada)

```
SQL Server (tabela origem, CDC habilitado)
    ↓
Debezium Engine (aplicação Java — engine-sink)
    ↓
SQL Server (tabela de destino)
```

- **Origem:** banco `debezium_test`, tabela `dbo.customers`
- **Destino:** mesmo banco, tabela `dbo.customers_dest` (pode ser em outro banco depois)
- **Sem Kafka:** offset e schema history em `engine-sink/data/`

---

## Passo a passo: replicar origem → destino

Siga na ordem. Comandos em PowerShell; para Docker substitua por `podman` se usar Podman.

### 1. Subir o SQL Server

Só o SQL Server é necessário para o cenário com Engine.

```powershell
docker-compose up -d sqlserver
```

Aguarde 1–2 minutos até o SQL Server aceitar conexões. Teste:

```powershell
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -Q "SELECT 1"
```

Se retornar resultado, pode seguir.

### 2. Habilitar CDC no banco

```powershell
Get-Content scripts/enable-cdc.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

### 3. Criar tabela de origem e habilitar CDC nela

```powershell
Get-Content scripts/create-sample-table.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

Isso cria a tabela `dbo.customers` e ativa CDC nela.

### 4. Conceder acesso ao CDC (obrigatório para o Debezium)

O connector verifica acesso com `sp_cdc_help_change_data_capture`; é preciso que o usuário “veja” as capture instances. Execute:

```powershell
Get-Content scripts/grant-cdc-access.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

(O script cria o usuário `debezium_user` e a role `cdc_reader`; o Engine deve conectar como `debezium_user` — veja passo 7. Use `podman` em vez de `docker` se for o seu caso.)  
Apague a pasta `engine-sink/data` (se existir) antes de rodar o Engine.

### 5. Criar tabela de destino

```powershell
Get-Content scripts/create-destination-table.sql | podman exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

Isso cria a tabela `dbo.customers_dest`. Se você já rodou o passo 4 (grant-cdc-access), conceda escrita ao `debezium_user`:

```powershell
podman exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -d debezium_test -Q "GRANT INSERT, UPDATE, DELETE ON dbo.customers_dest TO debezium_user"
```

### 6. (Opcional) Carga inicial

Se já existem dados em `customers` e quer que eles apareçam na destino antes de ligar o Engine:

```powershell
Get-Content scripts/initial-load-destination.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

### 7. Rodar o Engine Sink

O Engine precisa conectar com o usuário **debezium_user** (criado no passo 4). Na pasta do projeto:

```powershell
cd engine-sink
$env:DB_USER="debezium_user"; $env:DB_PASSWORD="Debezium123!"
mvn compile exec:java
```

Ou, em um único comando (PowerShell):  
`$env:DB_USER="debezium_user"; $env:DB_PASSWORD="Debezium123!"; mvn -f engine-sink compile exec:java`

Ou, após `mvn package`:

```powershell
# Windows (PowerShell)
java -cp "target/engine-sink-1.0-SNAPSHOT.jar;target/lib/*" local.debezium.poc.EngineSinkMain

# Linux / macOS
java -cp "target/engine-sink-1.0-SNAPSHOT.jar:target/lib/*" local.debezium.poc.EngineSinkMain
```

Você deve ver mensagens como `[SINK] INSERT id=...` ou `[SINK] UPDATE id=...`. O processo faz primeiro um snapshot inicial e depois acompanha as mudanças em tempo real. Para parar: Ctrl+C.

### 8. Testar a replicação

Em outro terminal, insira ou altere dados na origem:

```powershell
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -d debezium_test -Q "INSERT INTO customers (first_name, last_name, email) VALUES ('Teste', 'Engine', 'teste@example.com')"
```

Ou use o script:

```powershell
Get-Content scripts/insert-test-data.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C
```

Confira na tabela de destino:

```powershell
docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "Debezium123!" -C -d debezium_test -Q "SELECT * FROM customers_dest"
```

---

## Configuração do Engine Sink

Variáveis de ambiente (opcional). Valores padrão:

| Variável     | Padrão        | Descrição          |
|-------------|----------------|--------------------|
| DB_HOST     | localhost      | Host do SQL Server |
| DB_PORT     | 1433           | Porta              |
| DB_NAME     | debezium_test  | Nome do banco      |
| DB_USER     | sa             | Usuário            |
| DB_PASSWORD | Debezium123!   | Senha              |

Exemplo (PowerShell):

```powershell
$env:DB_HOST="localhost"; $env:DB_NAME="debezium_test"; mvn -f engine-sink exec:java
```

---

## Estrutura do projeto

```
debezium-poc/
├── README.md                     # Este arquivo
├── docker-compose.yml            # SQL Server (+ opcional: Kafka, Connect)
├── connector-config/             # Usado apenas no cenário com Kafka
│   └── sqlserver-connector.json
├── scripts/
│   ├── enable-cdc.sql            # Habilitar CDC no banco
│   ├── create-sample-table.sql   # Tabela origem (customers) + CDC
│   ├── grant-cdc-access.sql      # Permissão no schema cdc (obrigatório)
│   ├── create-destination-table.sql  # Tabela destino (customers_dest)
│   ├── initial-load-destination.sql  # Carga inicial opcional
│   └── insert-test-data.sql      # Dados de teste
├── engine-sink/                  # ★ Replicação origem → destino (sem Kafka)
│   ├── pom.xml
│   ├── README.md
│   └── src/.../EngineSinkMain.java
└── consumers/                    # Usado apenas no cenário com Kafka
    ├── consumer.py
    ├── consumer_sink.py
    └── requirements.txt
```

---

## Tabela de destino e normalização

- Por padrão, `customers_dest` espelha a origem. Você pode alterar o schema (colunas, PK, índices) para um modelo normalizado.
- A lógica de escrita está em `EngineSinkMain.java`, na classe `DestinationWriter`. Para normalizar (várias tabelas, renomear colunas, enriquecer), altere os métodos `insert`, `update` e `delete` e as tabelas de destino conforme o novo modelo.

---

## Opção: usar com Kafka (múltiplos consumidores / replay)

Se precisar de Kafka (vários consumidores, retenção de eventos, replay):

1. Subir o ambiente completo: `docker-compose up -d`
2. Habilitar CDC e criar tabelas (passos 2–4 acima)
3. Registrar o connector:  
   `Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -ContentType "application/json" -Body (Get-Content connector-config/sqlserver-connector.json -Raw)`
4. Consumir eventos (ex.: `consumers/consumer.py`) ou usar o sink Python (`consumers/consumer_sink.py`) para gravar na tabela destino.

O arquivo `connector-config/sqlserver-connector.json` contém a configuração do connector (host, banco, tabelas, snapshot, etc.).

---

## Troubleshooting

### Engine não conecta no SQL Server

- Confirme que o container está rodando: `docker ps`
- Se o Engine roda na sua máquina e o SQL Server no Docker, use `DB_HOST=localhost` e a porta 1433 mapeada no `docker-compose`.

### CDC não habilitado

No SQL Server:

```sql
SELECT name, is_cdc_enabled FROM sys.databases WHERE name = 'debezium_test';
SELECT name, is_tracked_by_cdc FROM sys.tables WHERE name = 'customers';
```

Se `is_cdc_enabled` ou `is_tracked_by_cdc` for 0, refaça os passos 2 e 3.

### Eventos não aparecem na destino

- Verifique se a tabela de destino existe: `SELECT * FROM customers_dest`
- Confira no console do Engine se há erros ou mensagens `[SINK]` ou `[DEBUG] Evento recebido`
- **Offset antigo:** se o Engine já rodou antes, ele pode estar retomando de um offset onde não há novos eventos. Apague a pasta de estado e suba de novo para forçar snapshot completo:
  ```powershell
  Remove-Item -Recurse -Force engine-sink\data
  cd engine-sink; mvn compile exec:java
  ```
- **SQL Server Agent:** o CDC do SQL Server depende do Agent. No container, ele costuma vir habilitado (`MSSQL_AGENT_ENABLED=true`). Se usar SQL Server instalado, verifique se o serviço SQL Server Agent está rodando.
- Para novo deploy, o snapshot inicial pode demorar; aguarde alguns segundos e confira os logs.

---

## Segurança

Esta POC usa credenciais simples para teste. Em produção:

- Use senhas fortes e usuários com permissão mínima
- Configure SSL/TLS e rede adequadamente

---

## Limpeza

Parar e remover containers (e volumes):

```powershell
docker-compose down -v
```

---

## Referências

- [Debezium SQL Server Connector](https://debezium.io/documentation/reference/stable/connectors/sqlserver.html)
- [Debezium Engine](https://debezium.io/documentation/reference/stable/development/engine.html)
- [SQL Server CDC](https://docs.microsoft.com/en-us/sql/relational-databases/track-changes/about-change-data-capture-sql-server)

---

*POC para fins educacionais e de demonstração.*
