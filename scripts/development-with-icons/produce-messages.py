#!/usr/bin/env python3
"""
Produtor Kafka simples que envia mensagens JSON para todos os tópicos
"""
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient
import json
import time
import random
from datetime import datetime

# Configuração do produtor - usando múltiplos brokers para redundância
producer = KafkaProducer(
    bootstrap_servers=['localhost:9095', 'localhost:9097', 'localhost:9099'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    retries=5,
    request_timeout_ms=30000
)

# Buscar todos os tópicos existentes
admin_client = KafkaAdminClient(
    bootstrap_servers=['localhost:9095', 'localhost:9097', 'localhost:9099'],
    client_id='producer-topic-lister'
)

topics = list(admin_client.list_topics())
admin_client.close()

# Filtrar tópicos internos do Kafka (opcional)
topics = [t for t in topics if not t.startswith('__')]

print(f"📋 Tópicos encontrados: {topics}\n")

# Dados de exemplo
users = ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve', 'Frank']
actions = ['login', 'logout', 'purchase', 'view', 'search', 'click']

print("🚀 Produtor Kafka iniciado!")
print(f"📤 Enviando mensagens para {len(topics)} tópicos...")
print("Pressione Ctrl+C para parar\n")

counter = 0

try:
    while True:
        # Escolhe um tópico aleatório
        topic = random.choice(topics)
        
        # Cria mensagem JSON simples
        message = {
            'id': counter,
            'user': random.choice(users),
            'action': random.choice(actions),
            'timestamp': datetime.now().isoformat(),
            'value': random.randint(1, 100)
        }
        
        # Envia para o Kafka
        future = producer.send(topic, value=message)
        
        # Aguarda confirmação
        record_metadata = future.get(timeout=10)
        
        counter += 1
        
        # Log a cada 10 mensagens
        if counter % 10 == 0:
            print(f"✅ {counter} mensagens enviadas | Último: {topic} | "
                  f"Partition: {record_metadata.partition}")
        
        # Pequena pausa (ajuste conforme necessário)
        time.sleep(0.1)

except KeyboardInterrupt:
    print(f"\n\n🛑 Produtor parado. Total de mensagens enviadas: {counter}")
finally:
    producer.flush()
    producer.close()
    print("✅ Conexões fechadas")
