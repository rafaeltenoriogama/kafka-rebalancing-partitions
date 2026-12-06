#!/usr/bin/env python3
"""Move partições de um broker para outro no Kafka"""
import subprocess
import json

def get_topics():
    """Lista todos os tópicos exceto os internos (que começam com __)"""
    cmd = "docker exec kafka-1 kafka-topics --list --bootstrap-server kafka-1:9092"
    out = subprocess.check_output(cmd, shell=True, text=True)
    return [t for t in out.strip().split('\n') if t and not t.startswith('__')]

def get_partitions(topic):
    """Retorna partições de um tópico"""
    cmd = f"docker exec kafka-1 kafka-topics --describe --topic {topic} --bootstrap-server kafka-1:9092"
    out = subprocess.check_output(cmd, shell=True, text=True)
    
    partitions = []
    for line in out.split('\n'):
        if 'Partition:' in line:
            parts = line.split()
            partition = int(parts[3])
            replicas = [int(r) for r in parts[7].split(',')]
            partitions.append((partition, replicas))
    return partitions

def show_distribution(topics):
    """Mostra distribuição de partições por broker"""
    counts = {}
    total = len(topics)
    
    print("\n⏳ Analisando tópicos...")
    for i, topic in enumerate(topics, 1):
        # Indicador de progresso simples
        print(f"  [{i}/{total}] {topic[:40]:<40}", end='\r')
        
        for _, replicas in get_partitions(topic):
            for broker in replicas:
                counts[broker] = counts.get(broker, 0) + 1
    
    print(" " * 80, end='\r')  # Limpa a linha
    print("\n📊 Distribuição de réplicas:")
    for broker in sorted(counts.keys()):
        print(f"  Broker {broker}: {counts[broker]:3d} réplicas {'█' * (counts[broker]//10)}")
    return counts

def create_plan(topics, source, target):
    """Cria plano de reassignment"""
    plan = {"version": 1, "partitions": []}
    total = len(topics)
    
    print("\n⏳ Criando plano...")
    for i, topic in enumerate(topics, 1):
        print(f"  [{i}/{total}] Processando {topic[:40]:<40}", end='\r')
        
        for partition, replicas in get_partitions(topic):
            if source in replicas:
                new_replicas = [target if r == source else r for r in replicas]
                plan["partitions"].append({
                    "topic": topic,
                    "partition": partition,
                    "replicas": new_replicas,
                    "log_dirs": ["any"] * len(new_replicas)
                })
                print(" " * 80, end='\r')  # Limpa antes de imprimir
                print(f"  {topic}:{partition}  {replicas} → {new_replicas}")
    
    print(" " * 80, end='\r')  # Limpa a linha final
    return plan

# Main
topics = get_topics()
print(f"\n✓ Encontrados {len(topics)} tópicos")

counts = show_distribution(topics)

source = int(input(f"\nBroker origem: "))
target = int(input(f"Broker destino: "))

print(f"\n📋 Plano de reassignment:")
plan = create_plan(topics, source, target)

with open('reassignment-plan.json', 'w') as f:
    json.dump(plan, f, indent=2)

print(f"\n✅ Plano salvo: {len(plan['partitions'])} partições a mover")
print("💾 Arquivo: reassignment-plan.json")
