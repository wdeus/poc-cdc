# Debezium Engine Sink — sem Kafka

Replica CDC da tabela de origem (`dbo.customers`) para a tabela de destino (`dbo.customers_dest`) no mesmo SQL Server, usando **Debezium Engine** embarcado. Não usa Kafka nem Kafka Connect.

- **Offset** e **schema history** são gravados em `data/offset.dat` e `data/schema-history.dat`.
- Ao iniciar, o connector faz snapshot inicial (`snapshot.mode=initial`) e em seguida acompanha as mudanças em tempo real.

## Pré-requisitos

- JDK 17+
- SQL Server com CDC habilitado no banco e na tabela `dbo.customers`
- Tabela de destino criada: execute `../scripts/create-destination-table.sql`

## Como rodar

Na pasta `engine-sink`:

```bash
mvn compile exec:java
```

Ou após `mvn package`:

```bash
java -cp "target/engine-sink-1.0-SNAPSHOT.jar;target/lib/*" local.debezium.poc.EngineSinkMain
```

No Linux/macOS use `:` em vez de `;` no classpath.

## Variáveis de ambiente

| Variável     | Padrão        |
|-------------|---------------|
| DB_HOST     | localhost     |
| DB_PORT     | 1433          |
| DB_NAME     | debezium_test |
| DB_USER     | sa            |
| DB_PASSWORD | Debezium123!  |

## Referência

- [Debezium SQL Server Connector](https://debezium.io/documentation/reference/stable/connectors/sqlserver.html)
- [Debezium Engine](https://debezium.io/documentation/reference/stable/development/engine.html)
