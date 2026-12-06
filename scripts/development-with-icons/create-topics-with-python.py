#!/usr/bin/env python3
"""
Script para criar 12 tópicos Kafka com 3 partições cada
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

# Configuração do cliente admin
admin_client = KafkaAdminClient(
    bootstrap_servers=['localhost:9095', 'localhost:9097', 'localhost:9099'],
    client_id='topic-creator'
)

# Lista de tópicos para criar
topics_to_create = []

#Change for more or less topics
for i in range(1, 5):
    topic1 = NewTopic(
        name=f'topic-{i}',
        num_partitions=3,
        replication_factor=3
    )
    topics_to_create.append(topic1)
#    
#    topic2 = NewTopic(
#        name=f'bitru-{i}',
#        num_partitions=3,
#        replication_factor=3
#    )
#    topics_to_create.append(topic2)
#    
#    topic3 = NewTopic(
#        name=f'disguised-{i}',
#        num_partitions=3,
#        replication_factor=3
#    )
#    topics_to_create.append(topic3)

print("🚀 Criando 12 tópicos com 3 partições cada...")
print("=" * 50)

try:
    # Criar os tópicos
    result = admin_client.create_topics(
        new_topics=topics_to_create,
        validate_only=False
    )
    
    # Verificar resultados
    for topic_name, future in result.items():
        try:
            future.result()  # Aguarda a criação
            print(f"✅ {topic_name} criado com sucesso!")
        except TopicAlreadyExistsError:
            print(f"⚠️  {topic_name} já existe")
        except Exception as e:
            print(f"❌ Erro ao criar {topic_name}: {e}")

except Exception as e:
    print(f"Exception not defined")
# Change to {e} if want to see the exception

print("\n" + "=" * 50)
print("📊 Listando tópicos criados:\n")

# Listar todos os tópicos
topics = admin_client.list_topics()

for topic in sorted(topics):
    print(f"  • {topic}")

print(f"\n✅ Total: {len(topics)} tópicos")

# Fechar conexão
admin_client.close()
print("\n🎉 Concluído!")
