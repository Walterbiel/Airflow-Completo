# ==============================================================
# dag_python_operator.py
# ==============================================================
# Objetivo: Aprofundar no PythonOperator com casos de uso reais
# Conceitos ensinados:
#   - PythonOperator com op_kwargs
#   - Acesso ao contexto de execução
#   - Templates via op_kwargs
#   - Tratamento de erros dentro de tasks
#   - Retorno de valores (XCom automático)
# ==============================================================

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import random
import json


default_args = {
    'owner': 'walter',
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
}


# ==============================================================
# BLOCO DE FUNÇÕES
# Defina as funções FORA da DAG para melhor organização
# ==============================================================

def extrair_dados_api(endpoint: str, **context):
    """
    Simula a extração de dados de uma API externa.

    Parâmetros:
        endpoint (str): URL do endpoint da API
        **context: Contexto do Airflow injetado automaticamente

    O parâmetro 'endpoint' vem do op_kwargs da task.
    O **context é injetado automaticamente pelo Airflow.
    """
    data_execucao = context['ds']  # Data no formato YYYY-MM-DD
    dag_run_id = context['run_id']

    print(f"🌐 Chamando API: {endpoint}")
    print(f"📅 Data de referência: {data_execucao}")

    # Simula dados retornados pela API
    dados_simulados = [
        {'id': i, 'valor': round(random.uniform(10.0, 500.0), 2), 'data': data_execucao}
        for i in range(1, 11)  # 10 registros simulados
    ]

    total = len(dados_simulados)
    print(f"✅ {total} registros extraídos da API")

    # O que for retornado é salvo automaticamente como XCom
    return {
        'total_registros': total,
        'dados': dados_simulados,
        'endpoint': endpoint,
        'data': data_execucao,
    }


def validar_dados(**context):
    """
    Valida os dados extraídos na etapa anterior.
    Demonstra como buscar XCom de uma task anterior.
    """
    ti = context['ti']  # TaskInstance — permite acessar XComs

    # Busca o retorno da tarefa 'extrair_api'
    resultado_extracao = ti.xcom_pull(
        task_ids='extrair_api',
        key='return_value'  # chave padrão quando usamos 'return'
    )

    if resultado_extracao is None:
        raise ValueError("Nenhum dado foi recebido da etapa de extração!")

    dados = resultado_extracao['dados']
    total = resultado_extracao['total_registros']

    print(f"🔍 Validando {total} registros...")

    # Validações simuladas
    registros_validos = [r for r in dados if r['valor'] > 0]
    registros_invalidos = total - len(registros_validos)

    if registros_invalidos > 0:
        print(f"⚠️ {registros_invalidos} registros inválidos encontrados")
    else:
        print("✅ Todos os registros são válidos")

    # Retorna estatísticas de validação
    return {
        'validos': len(registros_validos),
        'invalidos': registros_invalidos,
        'percentual_qualidade': round(len(registros_validos) / total * 100, 2)
    }


def transformar_dados(multiplicador: float, **context):
    """
    Transforma os dados aplicando regras de negócio.

    Parâmetros:
        multiplicador (float): Fator de conversão de moeda
        **context: Contexto do Airflow
    """
    ti = context['ti']

    # Busca dados de múltiplas tasks anteriores
    extracao = ti.xcom_pull(task_ids='extrair_api', key='return_value')
    validacao = ti.xcom_pull(task_ids='validar_dados', key='return_value')

    dados = extracao['dados']
    qualidade = validacao['percentual_qualidade']

    print(f"⚙️ Transformando dados (qualidade: {qualidade}%)...")
    print(f"   Multiplicador aplicado: {multiplicador}")

    # Aplica transformação
    dados_transformados = [
        {
            'id': r['id'],
            'valor_original': r['valor'],
            'valor_convertido': round(r['valor'] * multiplicador, 2),
            'data': r['data'],
        }
        for r in dados
    ]

    soma_total = sum(r['valor_convertido'] for r in dados_transformados)
    print(f"💰 Soma total após conversão: {soma_total:.2f}")

    return {
        'dados_transformados': dados_transformados,
        'soma_total': soma_total,
        'qualidade_dados': qualidade,
    }


def gerar_relatorio(destinatario: str, **context):
    """
    Gera e imprime um relatório final com o resumo do pipeline.

    Parâmetros:
        destinatario (str): E-mail ou nome do destinatário do relatório
    """
    ti = context['ti']
    data = context['ds']

    # Busca os resultados consolidados
    resultado_transformacao = ti.xcom_pull(task_ids='transformar_dados', key='return_value')
    resultado_validacao = ti.xcom_pull(task_ids='validar_dados', key='return_value')

    print("\n" + "=" * 60)
    print("📊 RELATÓRIO DO PIPELINE DE DADOS")
    print("=" * 60)
    print(f"📅 Data de Processamento: {data}")
    print(f"📧 Destinatário: {destinatario}")
    print(f"✅ Registros válidos: {resultado_validacao['validos']}")
    print(f"❌ Registros inválidos: {resultado_validacao['invalidos']}")
    print(f"📈 Qualidade dos dados: {resultado_validacao['percentual_qualidade']}%")
    print(f"💰 Valor total processado: R$ {resultado_transformacao['soma_total']:.2f}")
    print("=" * 60)


# ==============================================================
# DEFINIÇÃO DA DAG
# ==============================================================
with DAG(
    dag_id='02_python_operator_avancado',
    description='PythonOperator com XCom, op_kwargs e contexto',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['operators', 'python', 'xcoms', 'didatico'],
) as dag:

    # --- Task 1: Extração ---
    extrair = PythonOperator(
        task_id='extrair_api',
        python_callable=extrair_dados_api,
        op_kwargs={
            # Parâmetros extras passados para a função
            # Além destes, o **context é injetado automaticamente
            'endpoint': 'https://api.exemplo.com/v1/vendas',
        },
    )

    # --- Task 2: Validação ---
    validar = PythonOperator(
        task_id='validar_dados',
        python_callable=validar_dados,
        # Sem op_kwargs — a função só usa o context
    )

    # --- Task 3: Transformação ---
    transformar = PythonOperator(
        task_id='transformar_dados',
        python_callable=transformar_dados,
        op_kwargs={
            'multiplicador': 5.20,  # Fator de conversão USD → BRL
        },
    )

    # --- Task 4: Relatório ---
    relatorio = PythonOperator(
        task_id='gerar_relatorio',
        python_callable=gerar_relatorio,
        op_kwargs={
            'destinatario': 'time-dados@empresa.com',
        },
    )

    # --- Dependências em sequência ---
    extrair >> validar >> transformar >> relatorio
