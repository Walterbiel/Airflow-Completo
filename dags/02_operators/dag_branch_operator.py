# ==============================================================
# dag_branch_operator.py
# ==============================================================
# Objetivo: Demonstrar o BranchPythonOperator para fluxos condicionais
# Conceitos ensinados:
#   - BranchPythonOperator
#   - Lógica condicional em pipelines
#   - TriggerRule para convergência após branch
#   - Tarefa "skipped" vs "success"
# ==============================================================

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import random


# ==============================================================
# FUNÇÕES
# ==============================================================

def verificar_volume_dados(**context):
    """
    Simula a verificação do volume de dados recebidos.
    Retorna o total de registros do dia.
    """
    data = context['ds']

    # Simula variação no volume de dados (número aleatório para fins didáticos)
    total = random.choice([50, 500, 1500, 15000])
    print(f"📊 Volume de dados para {data}: {total} registros")
    return total


def decidir_processamento(**context):
    """
    Função de decisão do Branch.

    REGRA DE NEGÓCIO:
    - < 100 registros   → processar_lote_pequeno
    - 100 a 999         → processar_lote_medio
    - >= 1000           → processar_lote_grande

    IMPORTANTE: A função DEVE retornar o task_id (string)
    ou uma lista de task_ids da próxima tarefa a executar.
    As outras tarefas serão marcadas como "skipped".
    """
    ti = context['ti']
    total = ti.xcom_pull(task_ids='verificar_volume', key='return_value')

    print(f"🔀 Decidindo processamento para {total} registros...")

    if total < 100:
        print("  → Roteando para: processamento de LOTE PEQUENO")
        return 'processar_lote_pequeno'
    elif total < 1000:
        print("  → Roteando para: processamento de LOTE MÉDIO")
        return 'processar_lote_medio'
    else:
        print("  → Roteando para: processamento de LOTE GRANDE")
        return 'processar_lote_grande'


def processar_lote_pequeno(**context):
    """Processamento leve para volumes pequenos."""
    ti = context['ti']
    total = ti.xcom_pull(task_ids='verificar_volume', key='return_value')
    print(f"⚡ Processamento simples: {total} registros em memória")
    return f"Lote pequeno ({total} registros) processado"


def processar_lote_medio(**context):
    """Processamento padrão para volumes médios."""
    ti = context['ti']
    total = ti.xcom_pull(task_ids='verificar_volume', key='return_value')
    print(f"⚙️ Processamento padrão: {total} registros com pandas")
    return f"Lote médio ({total} registros) processado"


def processar_lote_grande(**context):
    """Processamento pesado para grandes volumes."""
    ti = context['ti']
    total = ti.xcom_pull(task_ids='verificar_volume', key='return_value')
    print(f"🏋️ Processamento distribuído: {total} registros via Spark")
    return f"Lote grande ({total} registros) processado"


def notificar_conclusao(**context):
    """
    Tarefa final que roda independentemente de qual branch foi escolhido.

    ATENÇÃO: Por padrão, uma tarefa só roda se TODOS os pais tiveram sucesso.
    Mas aqui os outros branches serão "skipped", não "success".
    Por isso usamos TriggerRule.ONE_SUCCESS — roda se pelo menos 1 pai tiver sucesso.
    """
    ti = context['ti']
    data = context['ds']

    # Tenta buscar o resultado de cada branch possível
    # O XCom retorna None para as tasks que foram "skipped"
    resultado = (
        ti.xcom_pull(task_ids='processar_lote_pequeno', key='return_value') or
        ti.xcom_pull(task_ids='processar_lote_medio', key='return_value') or
        ti.xcom_pull(task_ids='processar_lote_grande', key='return_value')
    )

    print(f"✅ Pipeline concluído para {data}")
    print(f"   Resultado: {resultado}")


# ==============================================================
# DAG
# ==============================================================
with DAG(
    dag_id='02_branch_operator',
    description='BranchPythonOperator: roteamento condicional de tarefas',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={'owner': 'walter', 'retries': 1},
    tags=['operators', 'branch', 'condicional', 'didatico'],
    doc_md="""
    # Branch Operator

    Pipeline com roteamento condicional baseado no volume de dados.

    ## Fluxo

    ```
                                    ┌→ processar_lote_pequeno (< 100) ──┐
    verificar → branch_decisao ────┤→ processar_lote_medio (100-999) ──┼→ notificar
                                    └→ processar_lote_grande (>= 1000) ─┘
    ```

    ## Regra
    O volume é simulado aleatoriamente a cada execução.
    """,
) as dag:

    # --- Task 1: Verificar volume ---
    verificar = PythonOperator(
        task_id='verificar_volume',
        python_callable=verificar_volume_dados,
    )

    # --- Task 2: Branch (decisão) ---
    # O BranchPythonOperator retorna o task_id do próximo passo
    # Todas as outras tarefas do branch serão marcadas como "skipped"
    branch = BranchPythonOperator(
        task_id='branch_decisao',
        python_callable=decidir_processamento,
    )

    # --- Tasks 3a, 3b, 3c: Processamentos alternativos ---
    lote_pequeno = PythonOperator(
        task_id='processar_lote_pequeno',
        python_callable=processar_lote_pequeno,
    )

    lote_medio = PythonOperator(
        task_id='processar_lote_medio',
        python_callable=processar_lote_medio,
    )

    lote_grande = PythonOperator(
        task_id='processar_lote_grande',
        python_callable=processar_lote_grande,
    )

    # --- Task 4: Notificação final ---
    # TriggerRule.ONE_SUCCESS: executa se pelo menos 1 upstream tiver sucesso
    # Necessário porque as outras branches ficam em "skipped", não "success"
    notificar = PythonOperator(
        task_id='notificar_conclusao',
        python_callable=notificar_conclusao,
        trigger_rule=TriggerRule.ONE_SUCCESS,  # ← ESSENCIAL para convergência após branch
    )

    # --- Dependências ---
    verificar >> branch
    branch >> [lote_pequeno, lote_medio, lote_grande]
    [lote_pequeno, lote_medio, lote_grande] >> notificar
