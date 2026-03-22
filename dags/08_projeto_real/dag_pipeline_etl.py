# ==============================================================
# dag_pipeline_etl.py
# ==============================================================
# PROJETO REAL: Pipeline ETL de Vendas Diário
# ==============================================================
# Contexto de negócio:
#   Uma empresa de e-commerce recebe arquivos de vendas por hora.
#   Este pipeline ETL roda todo dia às 07h e:
#     1. Verifica se o arquivo do dia anterior chegou
#     2. Valida a qualidade dos dados
#     3. Aplica transformações de negócio
#     4. Calcula KPIs de vendas
#     5. Carrega no Data Warehouse
#     6. Envia relatório por e-mail
#
# Conceitos demonstrados:
#   - Pipeline ETL completo e realista
#   - Todos os conceitos anteriores combinados
#   - Tratamento de erros robusto
#   - Geração de métricas e KPIs
#   - Boas práticas de produção
# ==============================================================

from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
from typing import Dict, List
import csv
import os
import json
import random


# ==============================================================
# CONFIGURAÇÕES DO PIPELINE
# ==============================================================

# Esquema esperado do CSV de vendas
SCHEMA_VENDAS = {
    'id_venda': str,
    'id_cliente': str,
    'produto': str,
    'quantidade': int,
    'preco_unitario': float,
    'desconto': float,
    'data_venda': str,
}

TAXA_IMPOSTO = 0.15  # 15% de imposto


# ==============================================================
# DEFINIÇÃO DA DAG
# ==============================================================
@dag(
    dag_id='08_pipeline_etl_vendas',
    description='[PROJETO REAL] Pipeline ETL completo de vendas diárias',
    schedule='0 7 * * *',           # Todo dia às 7h
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'time-dados',
        'retries': 2,
        'retry_delay': timedelta(minutes=10),
        'email_on_failure': False,   # True em produção
        'email_on_retry': False,
    },
    tags=['producao', 'etl', 'vendas', 'projeto-real'],
    doc_md="""
    # Pipeline ETL de Vendas Diárias

    ## Contexto
    Pipeline de dados para processamento diário de vendas do e-commerce.

    ## Agendamento
    Executa todo dia às 07:00 processando os dados do dia anterior.

    ## Responsável
    Time de Dados — dados@empresa.com

    ## Dependências
    - Arquivo de vendas em /data/vendas/vendas_{YYYYMMDD}.csv
    - Connection: postgres_dw (Data Warehouse)

    ## SLA
    Deve concluir até 08:00 (1 hora de janela)

    ## Em caso de falha
    1. Verificar logs da task que falhou
    2. Verificar se o arquivo de entrada chegou
    3. Acionar canal #alertas-dados no Slack
    """,
)
def pipeline_etl_vendas():

    # ----------------------------------------------------------
    # TASK 1 — Gerar Dados de Teste
    # Em produção: o arquivo viria de uma fonte externa (S3, SFTP, etc.)
    # ----------------------------------------------------------
    @task(task_id='gerar_dados_teste')
    def gerar_dados_teste(data_exec: str) -> str:
        """
        [SOMENTE PARA TESTES] Gera um arquivo CSV simulando vendas reais.
        Em produção, este step seria substituído por um FileSensor ou S3KeySensor.
        """
        # Remove traços da data para nome do arquivo: 2024-01-15 → 20240115
        data_nodash = data_exec.replace('-', '')
        caminho = f"/tmp/vendas_{data_nodash}.csv"

        # Categorias e produtos simulados
        produtos = [
            ('Notebook Pro 15"', 4500.00),
            ('Mouse Gamer RGB', 180.00),
            ('Teclado Mecânico', 350.00),
            ('Monitor 27" 4K', 2800.00),
            ('Headset Pro', 450.00),
            ('Webcam HD', 280.00),
        ]

        # Gera entre 50 e 200 vendas aleatórias
        num_vendas = random.randint(50, 200)

        with open(caminho, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=list(SCHEMA_VENDAS.keys()))
            writer.writeheader()

            for i in range(1, num_vendas + 1):
                produto, preco_base = random.choice(produtos)
                desconto = random.choice([0.0, 0.05, 0.10, 0.15, 0.20])
                writer.writerow({
                    'id_venda': f'VND-{data_nodash}-{i:05d}',
                    'id_cliente': f'CLI-{random.randint(1000, 9999)}',
                    'produto': produto,
                    'quantidade': random.randint(1, 5),
                    'preco_unitario': preco_base,
                    'desconto': desconto,
                    'data_venda': data_exec,
                })

        print(f"✅ Arquivo gerado: {caminho} ({num_vendas} vendas)")
        return caminho

    # ----------------------------------------------------------
    # TASK 2 — Validação de Schema
    # Garante que o arquivo chegou no formato correto
    # ----------------------------------------------------------
    @task(task_id='validar_schema', multiple_outputs=True)
    def validar_schema(caminho_arquivo: str) -> Dict:
        """
        Valida se o arquivo CSV está no formato esperado.
        Verifica colunas, tipos de dados e valores obrigatórios.
        """
        print(f"🔍 Validando schema do arquivo: {caminho_arquivo}")

        if not os.path.exists(caminho_arquivo):
            raise FileNotFoundError(f"Arquivo não encontrado: {caminho_arquivo}")

        erros_schema = []
        registros_validos = []
        registros_invalidos = []

        with open(caminho_arquivo, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)

            # Valida se as colunas esperadas existem
            colunas_faltando = set(SCHEMA_VENDAS.keys()) - set(reader.fieldnames or [])
            if colunas_faltando:
                raise ValueError(f"Colunas faltando no arquivo: {colunas_faltando}")

            # Valida cada linha
            for i, linha in enumerate(reader, start=2):  # +2 porque linha 1 é o header
                erros_linha = []

                try:
                    # Valida tipos
                    int(linha['quantidade'])
                    float(linha['preco_unitario'])
                    float(linha['desconto'])
                except ValueError as e:
                    erros_linha.append(f"Linha {i}: tipo inválido — {e}")

                # Valida valores
                if not linha.get('id_venda'):
                    erros_linha.append(f"Linha {i}: id_venda vazio")
                if not linha.get('produto'):
                    erros_linha.append(f"Linha {i}: produto vazio")
                if float(linha.get('preco_unitario', 0)) <= 0:
                    erros_linha.append(f"Linha {i}: preço inválido")
                if not (0 <= float(linha.get('desconto', 0)) <= 1):
                    erros_linha.append(f"Linha {i}: desconto fora do intervalo [0, 1]")

                if erros_linha:
                    registros_invalidos.append({'linha': i, 'erros': erros_linha, 'dados': dict(linha)})
                    erros_schema.extend(erros_linha)
                else:
                    registros_validos.append(dict(linha))

        total = len(registros_validos) + len(registros_invalidos)
        percentual_ok = round(len(registros_validos) / total * 100, 2) if total > 0 else 0

        print(f"\n📊 Resultado da Validação:")
        print(f"   Total de registros: {total}")
        print(f"   ✅ Válidos: {len(registros_validos)} ({percentual_ok}%)")
        print(f"   ❌ Inválidos: {len(registros_invalidos)}")

        if erros_schema:
            print(f"\n⚠️ Erros encontrados:")
            for erro in erros_schema[:5]:  # mostra apenas os primeiros 5
                print(f"   - {erro}")
            if len(erros_schema) > 5:
                print(f"   ... e mais {len(erros_schema) - 5} erros")

        # Falha o pipeline se qualidade for muito baixa
        if percentual_ok < 70:
            raise ValueError(
                f"Qualidade dos dados abaixo do mínimo: {percentual_ok}% "
                f"(mínimo: 70%). Verificar arquivo de origem."
            )

        return {
            'registros_validos': registros_validos,
            'registros_invalidos': registros_invalidos,
            'total': total,
            'percentual_qualidade': percentual_ok,
            'caminho_arquivo': caminho_arquivo,
        }

    # ----------------------------------------------------------
    # TASK 3 — Transformação
    # Aplica regras de negócio e enriquece os dados
    # ----------------------------------------------------------
    @task(task_id='transformar_dados')
    def transformar_dados(dados_validados: Dict) -> Dict:
        """
        Aplica transformações de negócio sobre os registros válidos:
        1. Calcula valor líquido (com desconto)
        2. Calcula valor com imposto
        3. Normaliza nome dos produtos
        4. Adiciona categoria por faixa de valor
        """
        registros = dados_validados['registros_validos']
        print(f"⚙️ Transformando {len(registros)} registros...")

        registros_transformados = []

        for r in registros:
            quantidade = int(r['quantidade'])
            preco_unitario = float(r['preco_unitario'])
            desconto = float(r['desconto'])

            # Cálculo do valor bruto
            valor_bruto = quantidade * preco_unitario

            # Cálculo do valor com desconto
            valor_desconto = valor_bruto * desconto
            valor_liquido = valor_bruto - valor_desconto

            # Cálculo do imposto
            valor_imposto = valor_liquido * TAXA_IMPOSTO
            valor_final = valor_liquido + valor_imposto

            # Categorização por faixa de valor
            if valor_final < 500:
                faixa_valor = 'BAIXO_TICKET'
            elif valor_final < 2000:
                faixa_valor = 'MEDIO_TICKET'
            else:
                faixa_valor = 'ALTO_TICKET'

            registros_transformados.append({
                **r,                               # todos os campos originais
                'valor_bruto': round(valor_bruto, 2),
                'valor_desconto': round(valor_desconto, 2),
                'valor_liquido': round(valor_liquido, 2),
                'valor_imposto': round(valor_imposto, 2),
                'valor_final': round(valor_final, 2),
                'faixa_valor': faixa_valor,
                'produto_normalizado': r['produto'].upper().replace(' ', '_'),
            })

        valor_total = sum(r['valor_final'] for r in registros_transformados)
        print(f"✅ Transformação concluída. Valor total: R$ {valor_total:,.2f}")

        return {
            'registros': registros_transformados,
            'total_registros': len(registros_transformados),
            'valor_total_final': round(valor_total, 2),
        }

    # ----------------------------------------------------------
    # TASK 4 — Cálculo de KPIs
    # Gera métricas de negócio para o relatório
    # ----------------------------------------------------------
    @task(task_id='calcular_kpis')
    def calcular_kpis(dados_transformados: Dict) -> Dict:
        """
        Calcula os KPIs de vendas do dia:
        - Total de vendas por produto
        - Ticket médio
        - Top 3 produtos por faturamento
        - Distribuição por faixa de valor
        """
        registros = dados_transformados['registros']
        print(f"📊 Calculando KPIs para {len(registros)} registros...")

        # --- KPI 1: Totais gerais ---
        total_registros = len(registros)
        faturamento_bruto = sum(r['valor_bruto'] for r in registros)
        total_descontos = sum(r['valor_desconto'] for r in registros)
        faturamento_liquido = sum(r['valor_liquido'] for r in registros)
        total_impostos = sum(r['valor_imposto'] for r in registros)
        faturamento_final = sum(r['valor_final'] for r in registros)
        ticket_medio = faturamento_final / total_registros if total_registros > 0 else 0

        # --- KPI 2: Vendas por produto ---
        vendas_por_produto: Dict = {}
        for r in registros:
            produto = r['produto']
            if produto not in vendas_por_produto:
                vendas_por_produto[produto] = {'quantidade': 0, 'faturamento': 0}
            vendas_por_produto[produto]['quantidade'] += int(r['quantidade'])
            vendas_por_produto[produto]['faturamento'] += r['valor_final']

        # Top 3 produtos por faturamento
        top_produtos = sorted(
            vendas_por_produto.items(),
            key=lambda x: x[1]['faturamento'],
            reverse=True
        )[:3]

        # --- KPI 3: Distribuição por faixa ---
        faixas = {}
        for r in registros:
            faixa = r['faixa_valor']
            faixas[faixa] = faixas.get(faixa, 0) + 1

        kpis = {
            'data_referencia': registros[0]['data_venda'] if registros else '',
            'total_vendas': total_registros,
            'faturamento_bruto': round(faturamento_bruto, 2),
            'total_descontos': round(total_descontos, 2),
            'faturamento_liquido': round(faturamento_liquido, 2),
            'total_impostos': round(total_impostos, 2),
            'faturamento_final': round(faturamento_final, 2),
            'ticket_medio': round(ticket_medio, 2),
            'percentual_desconto': round(total_descontos / faturamento_bruto * 100, 2),
            'top_produtos': [
                {'produto': p, 'quantidade': d['quantidade'], 'faturamento': round(d['faturamento'], 2)}
                for p, d in top_produtos
            ],
            'distribuicao_faixa': faixas,
        }

        print(f"\n💰 KPIs calculados:")
        print(f"   Faturamento final: R$ {kpis['faturamento_final']:,.2f}")
        print(f"   Ticket médio: R$ {kpis['ticket_medio']:,.2f}")
        print(f"   Desconto médio: {kpis['percentual_desconto']}%")

        return kpis

    # ----------------------------------------------------------
    # TASK 5 — Carga no DW (simulada)
    # ----------------------------------------------------------
    @task(task_id='carregar_dw')
    def carregar_dw(dados_transformados: Dict, kpis: Dict) -> str:
        """
        Carrega os dados transformados no Data Warehouse.

        Em produção, usaria PostgresHook ou outro Hook:
        hook = PostgresHook(postgres_conn_id='postgres_dw')
        hook.run("DELETE FROM fato_vendas WHERE data = '{data}'")
        hook.insert_rows('fato_vendas', rows, target_fields=cols)
        """
        data_ref = kpis['data_referencia']
        total = dados_transformados['total_registros']

        print(f"📤 Carregando {total} registros no DW para a data {data_ref}...")
        print(f"   [SIMULADO] Executando: DELETE FROM fato_vendas WHERE data = '{data_ref}'")
        print(f"   [SIMULADO] INSERT INTO fato_vendas VALUES (...) — {total} linhas")
        print(f"   [SIMULADO] UPDATE dim_kpis_diarios SET ...")
        print(f"✅ Carga concluída!")

        return f"DW atualizado: {total} registros para {data_ref}"

    # ----------------------------------------------------------
    # TASK 6 — Relatório Final
    # ----------------------------------------------------------
    @task(task_id='gerar_relatorio', trigger_rule=TriggerRule.ALL_SUCCESS)
    def gerar_relatorio(kpis: Dict, resultado_carga: str) -> None:
        """Gera e exibe o relatório final do pipeline."""
        print("\n" + "=" * 60)
        print("  📊  RELATÓRIO DIÁRIO DE VENDAS — AIRFLOW ETL")
        print("=" * 60)
        print(f"  Data de Referência:    {kpis['data_referencia']}")
        print(f"  Total de Vendas:       {kpis['total_vendas']:>10,}")
        print(f"  Faturamento Bruto:     R$ {kpis['faturamento_bruto']:>12,.2f}")
        print(f"  (-) Descontos:         R$ {kpis['total_descontos']:>12,.2f} ({kpis['percentual_desconto']}%)")
        print(f"  (=) Fat. Líquido:      R$ {kpis['faturamento_liquido']:>12,.2f}")
        print(f"  (-) Impostos (15%):    R$ {kpis['total_impostos']:>12,.2f}")
        print(f"  (=) Fat. FINAL:        R$ {kpis['faturamento_final']:>12,.2f}")
        print(f"  Ticket Médio:          R$ {kpis['ticket_medio']:>12,.2f}")
        print("-" * 60)
        print("  🏆 TOP 3 PRODUTOS:")
        for i, p in enumerate(kpis['top_produtos'], 1):
            print(f"     {i}. {p['produto']:<25} R$ {p['faturamento']:>10,.2f}")
        print("-" * 60)
        print("  📦 DISTRIBUIÇÃO POR TICKET:")
        for faixa, qtd in kpis['distribuicao_faixa'].items():
            pct = round(qtd / kpis['total_vendas'] * 100, 1)
            print(f"     {faixa:<20} {qtd:>5} vendas ({pct}%)")
        print("=" * 60)
        print(f"  ✅ {resultado_carga}")
        print("=" * 60)

    # ----------------------------------------------------------
    # ORQUESTRAÇÃO DO PIPELINE
    # ----------------------------------------------------------
    from airflow.operators.python import PythonOperator

    # Pega a data de execução via template
    # Em produção, a data vem do contexto do DAG Run
    @task(task_id='obter_data_execucao')
    def obter_data(**context) -> str:
        data = context['ds']
        print(f"📅 Processando dados de: {data}")
        return data

    # Fluxo completo do pipeline ETL
    data = obter_data()
    arquivo = gerar_dados_teste(data)
    dados_validados = validar_schema(arquivo)
    dados_transformados = transformar_dados(dados_validados)
    kpis = calcular_kpis(dados_transformados)
    resultado_carga = carregar_dw(dados_transformados, kpis)
    gerar_relatorio(kpis, resultado_carga)


# Instanciar a DAG
dag_etl = pipeline_etl_vendas()
