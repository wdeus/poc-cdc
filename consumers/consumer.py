#!/usr/bin/env python3
"""
Consumidor Python para eventos do Debezium SQL Server Connector
"""

from kafka import KafkaConsumer
import json
import sys
from datetime import datetime

def format_timestamp(ts_ms):
    """Converte timestamp em milissegundos para formato legível"""
    if ts_ms:
        return datetime.fromtimestamp(ts_ms / 1000).strftime('%Y-%m-%d %H:%M:%S')
    return None

def process_event(event):
    """Processa e exibe um evento do Debezium"""
    try:
        # Parse do JSON
        if isinstance(event.value, bytes):
            raw_value = json.loads(event.value.decode('utf-8'))
        elif isinstance(event.value, str):
            raw_value = json.loads(event.value)
        else:
            raw_value = event.value
        
        # O Debezium pode enviar eventos em dois formatos:
        # 1. Com envelope completo: {"schema": {...}, "payload": {"op": "c", "after": {...}, "source": {...}}}
        # 2. Formato antigo/flat: {"op": "c", "after": {...}, "source": {...}}
        
        # Extrair payload se existir (formato com envelope)
        if 'payload' in raw_value:
            value = raw_value['payload']
        else:
            value = raw_value
        
        # Extrair informações principais
        op = value.get('op', 'unknown')
        before = value.get('before')
        after = value.get('after')
        source = value.get('source', {})
        
        # Se não houver envelope Debezium padrão, pode ser formato antigo com campos diretos
        if not source and not op:
            # Formato antigo: dados diretos no payload
            after = value
            op = value.get('__op', 'unknown')
            source = {
                'schema': 'dbo',
                'table': 'customers',
                'ts_ms': value.get('__source_ts_ms')
            }
        
        # Mapear operação
        op_map = {
            'c': 'CREATE (INSERT)',
            'u': 'UPDATE',
            'd': 'DELETE',
            'r': 'READ (Snapshot)'
        }
        op_name = op_map.get(op, op)
        
        print("\n" + "="*80)
        print(f"Operação: {op_name}")
        print(f"Tabela: {source.get('schema', 'N/A')}.{source.get('table', 'N/A')}")
        print(f"Timestamp: {format_timestamp(source.get('ts_ms'))}")
        print(f"LSN: {source.get('change_lsn', 'N/A')}")
        print("-"*80)
        
        if before:
            print("ANTES:")
            print(json.dumps(before, indent=2, ensure_ascii=False))
        
        if after:
            print("DEPOIS:")
            print(json.dumps(after, indent=2, ensure_ascii=False))
        
        if op == 'd' and not after:
            print("Registro DELETADO")
        
        print("="*80)
        
    except Exception as e:
        print(f"Erro ao processar evento: {e}")
        import traceback
        traceback.print_exc()
        print(f"Evento raw: {event.value}")

def main():
    """Função principal"""
    # Configurações
    bootstrap_servers = ['localhost:9092']
    # Quando database.names é usado, o formato do tópico inclui o nome do banco:
    # {topic.prefix}.{database.name}.{schema}.{table}
    topic = 'debezium-test.debezium_test.dbo.customers'
    
    print(f"Conectando ao Kafka em {bootstrap_servers[0]}...")
    print(f"Consumindo tópico: {topic}")
    print("Aguardando eventos...\n")
    
    try:
        # Criar consumidor
        # Não usar value_deserializer para manter controle total do parsing
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset='earliest',  # Começar do início
            enable_auto_commit=True,
            group_id='debezium-consumer-group'
        )
        
        # Consumir eventos
        for event in consumer:
            process_event(event)
            
    except KeyboardInterrupt:
        print("\n\nConsumo interrompido pelo usuário.")
        sys.exit(0)
    except Exception as e:
        print(f"Erro: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
