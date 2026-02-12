#!/usr/bin/env python3
"""
Sink: consome eventos Debezium do Kafka e replica na tabela de DESTINO (SQL Server).
Fluxo: tabela origem -> Debezium -> Kafka -> este script -> tabela destino (customers_dest).
A tabela de destino pode ser normalizada depois; por enquanto é cópia espelhada.
"""

import os
import json
import sys
from datetime import datetime

from kafka import KafkaConsumer

# Conexão com SQL Server (pyodbc)


def _to_datetime(val):
    """Converte valor Debezium (epoch ms ou string) para datetime ou None."""
    if val is None:
        return None
    if isinstance(val, (int, float)):
        try:
            return datetime.utcfromtimestamp(val / 1000.0)
        except (OSError, ValueError):
            return None
    if isinstance(val, str):
        try:
            return datetime.fromisoformat(val.replace("Z", "+00:00"))
        except ValueError:
            return None
    return val
try:
    import pyodbc
except ImportError:
    print("Instale o driver: pip install pyodbc")
    sys.exit(1)


# --- Configuração (variáveis de ambiente ou padrão) ---
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "debezium-test.debezium_test.dbo.customers")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "debezium-sink-customers")

# SQL Server destino (mesmo banco da origem nesta POC)
DB_SERVER = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "1433")
DB_NAME = os.getenv("DB_NAME", "debezium_test")
DB_USER = os.getenv("DB_USER", "sa")
DB_PASSWORD = os.getenv("DB_PASSWORD", "Debezium123!")
DRIVER = os.getenv("DB_DRIVER", "ODBC Driver 17 for SQL Server")  # ou "ODBC Driver 18 for SQL Server"

DEST_TABLE = "dbo.customers_dest"


def get_connection():
    """Cria conexão com o SQL Server."""
    conn_str = (
        f"DRIVER={{{DRIVER}}};"
        f"SERVER={DB_SERVER},{DB_PORT};"
        f"DATABASE={DB_NAME};"
        f"UID={DB_USER};"
        f"PWD={DB_PASSWORD};"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(conn_str)


def parse_debezium_message(raw_value):
    """Extrai op, before, after e source do payload Debezium."""
    if isinstance(raw_value, bytes):
        raw_value = json.loads(raw_value.decode("utf-8"))
    elif isinstance(raw_value, str):
        raw_value = json.loads(raw_value)

    value = raw_value.get("payload", raw_value)
    return {
        "op": value.get("op"),
        "before": value.get("before"),
        "after": value.get("after"),
        "source": value.get("source", {}),
    }


def apply_event(cursor, op, before, after):
    """
    Aplica um evento na tabela de destino: INSERT, UPDATE ou DELETE.
    Colunas da tabela destino: id, first_name, last_name, email, created_at, updated_at, _cdc_synced_at, _cdc_op.
    """
    now = datetime.utcnow()

    if op == "d":
        # DELETE: usar 'before' (estado antes do delete) para achar o registro
        row = before
        if not row:
            return
        pk = row.get("id")
        cursor.execute(
            "DELETE FROM dbo.customers_dest WHERE id = ?",
            (pk,),
        )
        print(f"  [SINK] DELETE id={pk}")

    elif op in ("c", "r"):
        # INSERT (c=create, r=read/snapshot)
        row = after
        if not row:
            return
        cursor.execute(
            """
            INSERT INTO dbo.customers_dest
            (id, first_name, last_name, email, created_at, updated_at, _cdc_synced_at, _cdc_op)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row.get("id"),
                row.get("first_name") or "",
                row.get("last_name") or "",
                row.get("email") or "",
                _to_datetime(row.get("created_at")),
                _to_datetime(row.get("updated_at")),
                now,
                op,
            ),
        )
        print(f"  [SINK] INSERT id={row.get('id')}")

    elif op == "u":
        # UPDATE: usar 'after' para atualizar
        row = after
        if not row:
            return
        pk = row.get("id")
        cursor.execute(
            """
            UPDATE dbo.customers_dest
            SET first_name = ?, last_name = ?, email = ?, created_at = ?, updated_at = ?,
                _cdc_synced_at = ?, _cdc_op = ?
            WHERE id = ?
            """,
            (
                row.get("first_name") or "",
                row.get("last_name") or "",
                row.get("email") or "",
                _to_datetime(row.get("created_at")),
                _to_datetime(row.get("updated_at")),
                now,
                op,
                pk,
            ),
        )
        print(f"  [SINK] UPDATE id={pk}")


def main():
    print(f"Kafka: {KAFKA_BOOTSTRAP} | Tópico: {KAFKA_TOPIC}")
    print(f"Destino: {DB_SERVER}:{DB_PORT}/{DB_NAME} -> {DEST_TABLE}")
    print("Aguardando eventos...\n")

    try:
        conn = get_connection()
    except Exception as e:
        print(f"Erro ao conectar no SQL Server: {e}")
        print("Verifique DB_HOST, DB_USER, DB_PASSWORD e se o ODBC Driver está instalado.")
        sys.exit(1)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id=GROUP_ID,
    )

    try:
        for message in consumer:
            try:
                data = parse_debezium_message(message.value)
                op, before, after = data["op"], data["before"], data["after"]
                if not op:
                    continue
                with conn.cursor() as cur:
                    apply_event(cur, op, before, after)
                    conn.commit()
            except Exception as e:
                print(f"Erro ao processar evento: {e}")
                import traceback
                traceback.print_exc()
                conn.rollback()
    except KeyboardInterrupt:
        print("\nSink interrompido.")
    finally:
        conn.close()

    sys.exit(0)


if __name__ == "__main__":
    main()
