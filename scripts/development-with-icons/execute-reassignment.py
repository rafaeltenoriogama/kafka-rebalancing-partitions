#!/usr/bin/env python3
"""Executa e monitora reassignment de partições"""

import subprocess
import json
import time
import os

def run(cmd):
    """Executa comando"""
    result = subprocess.run(cmd, capture_output=True, text=True, shell=True)
    return result.stdout, result.returncode

def get_all_partitions():
    """Retorna estado atual de TODAS as partições"""
    cmd = "docker exec kafka-1 kafka-topics --list --bootstrap-server kafka-1:9092"
    topics_out, _ = run(cmd)
    topics = [t.strip() for t in topics_out.split('\n') if t and not t.startswith('__')]
    
    partitions_state = {}
    
    for topic in topics:
        cmd = f"docker exec kafka-1 kafka-topics --describe --topic {topic} --bootstrap-server kafka-1:9092"
        out, _ = run(cmd)
        
        for line in out.split('\n'):
            if '\tPartition:' in line or line.strip().startswith('Partition:'):
                # Tenta parsing por tabs primeiro
                if '\t' in line:
                    parts = [p.strip() for p in line.split('\t') if p.strip()]
                else:
                    parts = line.split()
                
                partition_num = None
                replicas = []
                
                for i, part in enumerate(parts):
                    if part.startswith('Partition:'):
                        partition_num = int(part.split(':')[1].strip())
                    elif part.startswith('Replicas:'):
                        replicas_str = part.split(':')[1].strip()
                        replicas = [int(r.strip()) for r in replicas_str.split(',') if r.strip()]
                
                if partition_num is not None and replicas:
                    key = f"{topic}:{partition_num}"
                    partitions_state[key] = replicas
    
    return partitions_state

def check_completion(plan_file, current_state):
    """Verifica se plano foi concluído"""
    with open(plan_file) as f:
        plan = json.load(f)
    
    total = len(plan['partitions'])
    completed = 0
    
    for p in plan['partitions']:
        key = f"{p['topic']}:{p['partition']}"
        current = current_state.get(key, [])
        expected = sorted(p['replicas'])
        
        if sorted(current) == expected:
            completed += 1
    
    return completed, total

# Verifica arquivo
if not os.path.exists('reassignment-plan.json'):
    print("❌ Arquivo não encontrado!")
    exit(1)

with open('reassignment-plan.json') as f:
    plan = json.load(f)

print(f"\n📋 {len(plan['partitions'])} partições | {len(set(p['topic'] for p in plan['partitions']))} tópicos")

confirm = input("⚠️  Iniciar? (s/N): ").strip().lower()
if confirm != 's':
    exit(0)

# Executa
print("\n📤 Copiando plano...")
run("docker cp reassignment-plan.json kafka-1:/tmp/reassignment-plan.json")

print("🚀 Executando...")
out, code = run("""docker exec kafka-1 kafka-reassign-partitions \
    --bootstrap-server kafka-1:9092 \
    --reassignment-json-file /tmp/reassignment-plan.json \
    --execute""")

print(out)
if code != 0:
    print("❌ Erro")
    exit(1)

# Monitora
print("\n👀 Aguardando 5s...")
time.sleep(5)

print("Verificando conclusão...")

for attempt in range(1, 11):  # 10 tentativas
    current = get_all_partitions()
    completed, total = check_completion('reassignment-plan.json', current)
    
    print(f"  Tentativa {attempt}: {completed}/{total} partições OK")
    
    if completed == total:
        print("\n✅ Concluído! Todas as partições foram movidas.")
        exit(0)
    
    if attempt < 10:
        print(f"     Aguardando 10s...")
        time.sleep(10)

print("\n⚠️  Não concluiu após 100s")
print(f"   Status: {completed}/{total} partições")
print("\n🔍 Debug: Verificando primeira partição do plano...")

# Debug
first = plan['partitions'][0]
key = f"{first['topic']}:{first['partition']}"
current_val = current.get(key, 'NÃO ENCONTRADO')
print(f"   {key}")
print(f"   Esperado: {first['replicas']}")
print(f"   Atual: {current_val}")
