#!/bin/bash
# ==============================================================
# setup.sh — Script de configuração do ambiente de desenvolvimento
# ==============================================================
# Como usar:
#   chmod +x scripts/setup.sh
#   ./scripts/setup.sh
# ==============================================================

set -e  # Encerra o script se qualquer comando falhar

echo "=============================================="
echo " Apache Airflow — Setup do Ambiente"
echo "=============================================="

# --- Passo 1: Verificar Docker ---
echo ""
echo "🔍 Verificando pré-requisitos..."

if ! command -v docker &> /dev/null; then
    echo "❌ Docker não encontrado. Instale em: https://www.docker.com/get-started"
    exit 1
fi

if ! command -v docker-compose &> /dev/null && ! docker compose version &> /dev/null; then
    echo "❌ Docker Compose não encontrado."
    exit 1
fi

echo "✅ Docker: $(docker --version)"
echo "✅ Docker Compose disponível"

# --- Passo 2: Criar pastas necessárias ---
echo ""
echo "📁 Criando estrutura de diretórios..."

mkdir -p dags logs plugins

echo "✅ Pastas criadas: dags/, logs/, plugins/"

# --- Passo 3: Copiar arquivo de ambiente ---
if [ ! -f .env ]; then
    cp .env.example .env
    echo "✅ Arquivo .env criado a partir do .env.example"
    echo "⚠️  IMPORTANTE: Edite o .env com suas configurações antes de continuar!"
else
    echo "ℹ️  Arquivo .env já existe"
fi

# --- Passo 4: Inicializar o Airflow ---
echo ""
echo "🚀 Iniciando o Airflow com Docker Compose..."
echo "   (Isso pode levar alguns minutos na primeira vez)"
echo ""

# Baixar as imagens
docker-compose pull

# Inicializar o banco de dados e criar o usuário admin
docker-compose up airflow-init

# --- Passo 5: Subir os serviços ---
echo ""
echo "🟢 Subindo serviços (webserver + scheduler + postgres)..."
docker-compose up -d webserver scheduler postgres

# --- Passo 6: Aguardar o webserver ficar pronto ---
echo ""
echo "⏳ Aguardando o Webserver ficar pronto..."

for i in {1..30}; do
    if curl -s http://localhost:8080/health | grep -q '"status": "healthy"' 2>/dev/null; then
        echo "✅ Webserver está pronto!"
        break
    fi
    echo "   Tentativa $i/30 — aguardando..."
    sleep 5
done

# --- Resumo ---
echo ""
echo "=============================================="
echo " ✅ Airflow configurado com sucesso!"
echo "=============================================="
echo ""
echo " 🌐 Acesse: http://localhost:8080"
echo " 👤 Usuário: admin"
echo " 🔑 Senha:   admin"
echo ""
echo " Para parar:    docker-compose down"
echo " Para os logs:  docker-compose logs -f"
echo " Para restart:  docker-compose restart"
echo "=============================================="
