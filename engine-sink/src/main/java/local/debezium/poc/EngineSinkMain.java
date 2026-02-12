package local.debezium.poc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Replica dados da tabela de origem (CDC) para a tabela de destino no SQL Server,
 * usando Debezium Engine embarcado — sem Kafka.
 *
 * Fluxo: SQL Server (origem, CDC) → Debezium Engine → SQL Server (destino).
 * Offset e schema history são persistidos em arquivo.
 */
public class EngineSinkMain {

    private static final String OFFSET_PATH = "data/offset.dat";
    private static final String SCHEMA_HISTORY_PATH = "data/schema-history.dat";
    private static final String DEST_TABLE = "dbo.customers_dest";

    public static void main(String[] args) throws IOException, InterruptedException {
        Path dataDir = Path.of("data");
        Files.createDirectories(dataDir);

        String dbHost = System.getenv().getOrDefault("DB_HOST", "localhost");
        String dbPort = System.getenv().getOrDefault("DB_PORT", "1433");
        String dbName = System.getenv().getOrDefault("DB_NAME", "debezium_test");
        String dbUser = System.getenv().getOrDefault("DB_USER", "sa");
        String dbPassword = System.getenv().getOrDefault("DB_PASSWORD", "Debezium123!");

        Properties props = new Properties();
        props.setProperty("name", "engine-sink");
        props.setProperty("connector.class", "io.debezium.connector.sqlserver.SqlServerConnector");
        props.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
        props.setProperty("offset.storage.file.filename", dataDir.resolve("offset.dat").toAbsolutePath().toString());
        props.setProperty("offset.flush.interval.ms", "5000");

        props.setProperty("database.hostname", dbHost);
        props.setProperty("database.port", dbPort);
        props.setProperty("database.user", dbUser);
        props.setProperty("database.password", dbPassword);
        props.setProperty("database.names", dbName);
        props.setProperty("database.encrypt", "false");
        props.setProperty("database.trustServerCertificate", "true");
        props.setProperty("topic.prefix", "engine-sink");
        props.setProperty("table.include.list", "dbo.customers");
        props.setProperty("snapshot.mode", "initial");
        props.setProperty("snapshot.isolation.mode", "snapshot");

        props.setProperty("schema.history.internal", "io.debezium.storage.file.history.FileSchemaHistory");
        props.setProperty("schema.history.internal.file.filename", dataDir.resolve("schema-history.dat").toAbsolutePath().toString());

        props.setProperty("key.converter.schemas.enable", "false");
        props.setProperty("value.converter.schemas.enable", "false");

        String jdbcUrl = String.format("jdbc:sqlserver://%s:%s;databaseName=%s;user=%s;password=%s;encrypt=false;trustServerCertificate=true",
                dbHost, dbPort, dbName, dbUser, dbPassword);

        ObjectMapper mapper = new ObjectMapper();
        DestinationWriter writer;
        try {
            writer = new DestinationWriter(jdbcUrl);
        } catch (SQLException e) {
            System.err.println("Erro ao conectar no SQL Server: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
            return;
        }

        try (DebeziumEngine<ChangeEvent<String, String>> engine = DebeziumEngine.create(Json.class)
                .using(props)
                .notifying(record -> {
                    try {
                        String value = record.value();
                        if (value == null) return; // tombstone
                        System.out.println("[DEBUG] Evento recebido: " + value.length() + " bytes");
                        JsonNode root = mapper.readTree(value);
                        JsonNode payload = root.has("payload") ? root.get("payload") : root;
                        JsonNode opNode = payload.path("op");
                        if (opNode.isMissingNode()) opNode = payload.get("op");
                        String op = opNode != null && !opNode.isNull() ? opNode.asText(null) : null;
                        if (op == null || op.isEmpty()) {
                            System.out.println("[DEBUG] Ignorando evento sem 'op'. Amostra: " + value.substring(0, Math.min(200, value.length())));
                            return;
                        }
                        JsonNode before = payload.get("before");
                        JsonNode after = payload.get("after");
                        writer.apply(op, before, after);
                    } catch (Exception e) {
                        System.err.println("[ERRO] Ao processar evento: " + e.getMessage());
                        e.printStackTrace();
                    }
                })
                .build()) {

            ExecutorService executor = Executors.newSingleThreadExecutor();
            executor.execute(engine);
            System.out.println("Engine rodando. Origem (CDC) -> Destino (" + DEST_TABLE + "). Ctrl+C para parar.");
            System.out.println("Connector conectando em " + dbHost + ":" + dbPort + " (banco: " + dbName + "). Aguarde snapshot/streaming...");
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    engine.close();
                    executor.shutdown();
                    executor.awaitTermination(30, TimeUnit.SECONDS);
                    writer.close();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }));
            while (!executor.isTerminated()) {
                Thread.sleep(1000);
            }
        }
    }

    static class DestinationWriter implements AutoCloseable {
        private final Connection conn;

        DestinationWriter(String jdbcUrl) throws SQLException {
            this.conn = DriverManager.getConnection(jdbcUrl);
        }

        void apply(String op, JsonNode before, JsonNode after) throws SQLException {
            switch (op) {
                case "c":
                case "r":
                    if (after != null) insert(after);
                    break;
                case "u":
                    if (after != null) update(after);
                    break;
                case "d":
                    if (before != null) delete(before);
                    break;
                default:
                    break;
            }
        }

        private void insert(JsonNode row) throws SQLException {
            String sql = "INSERT INTO " + DEST_TABLE + " (id, first_name, last_name, email, created_at, updated_at, _cdc_synced_at, _cdc_op) VALUES (?, ?, ?, ?, ?, ?, GETDATE(), ?)";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setInt(1, row.path("id").asInt());
                ps.setString(2, row.path("first_name").asText(""));
                ps.setString(3, row.path("last_name").asText(""));
                ps.setString(4, row.path("email").asText(""));
                bindTimestamp(ps, 5, timestamp(row.get("created_at")));
                bindTimestamp(ps, 6, timestamp(row.get("updated_at")));
                ps.setString(7, "c");
                ps.executeUpdate();
                System.out.println("[SINK] INSERT id=" + row.path("id").asInt());
            }
        }

        private void update(JsonNode row) throws SQLException {
            String sql = "UPDATE " + DEST_TABLE + " SET first_name=?, last_name=?, email=?, created_at=?, updated_at=?, _cdc_synced_at=GETDATE(), _cdc_op=? WHERE id=?";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, row.path("first_name").asText(""));
                ps.setString(2, row.path("last_name").asText(""));
                ps.setString(3, row.path("email").asText(""));
                bindTimestamp(ps, 4, timestamp(row.get("created_at")));
                bindTimestamp(ps, 5, timestamp(row.get("updated_at")));
                ps.setString(6, "u");
                ps.setInt(7, row.path("id").asInt());
                ps.executeUpdate();
                System.out.println("[SINK] UPDATE id=" + row.path("id").asInt());
            }
        }

        private void delete(JsonNode row) throws SQLException {
            int id = row.path("id").asInt();
            try (PreparedStatement ps = conn.prepareStatement("DELETE FROM " + DEST_TABLE + " WHERE id=?")) {
                ps.setInt(1, id);
                ps.executeUpdate();
                System.out.println("[SINK] DELETE id=" + id);
            }
        }

        private static void bindTimestamp(PreparedStatement ps, int index, Object value) throws SQLException {
            if (value == null) ps.setNull(index, Types.TIMESTAMP); else ps.setTimestamp(index, (Timestamp) value);
        }

        /**
         * Converte valor temporal do Debezium para java.sql.Timestamp (sempre em ms para SQL Server).
         * Pode vir como número (ms/micros/nanos) ou string ISO. Em caso de dúvida retorna null.
         */
        private static Object timestamp(JsonNode n) {
            if (n == null || n.isNull()) return null;
            try {
                if (n.isNumber()) {
                    long v = n.asLong();
                    if (v == 0) return null;
                    long ms = v;
                    if (v > 1_000_000_000_000_000L)        // microsegundos
                        ms = v / 1_000;
                    else if (v > 1_000_000_000_000_000_000L)  // nanosegundos
                        ms = v / 1_000_000;
                    Timestamp ts = new Timestamp(ms);
                    // SQL Server datetime2: 0001-01-01 a 9999-12-31
                    if (ts.getTime() < -30610224000000L || ts.getTime() > 253402300799999L)
                        return null;
                    return ts;
                }
                if (n.isTextual()) {
                    String s = n.asText().trim();
                    if (s.isEmpty()) return null;
                    // ISO-8601: 2026-02-12T13:53:50.080943Z -> yyyy-mm-dd hh:mm:ss.fff (até 9 dígitos fracionários)
                    s = s.replace("Z", "").replace("T", " ");
                    int dot = s.indexOf('.');
                    if (dot >= 0 && s.length() > dot + 10) s = s.substring(0, dot + 10); // nanosec truncado a 3 casas
                    return Timestamp.valueOf(s.length() > 26 ? s.substring(0, 26) : s);
                }
            } catch (Exception ignored) { }
            return null;
        }

        @Override
        public void close() throws SQLException {
            if (conn != null && !conn.isClosed()) conn.close();
        }
    }
}
