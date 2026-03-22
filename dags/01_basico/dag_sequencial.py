# ==============================================================
# dag_sequencial.py
# ==============================================================
# Objetivo: Demonstrar diferentes padrões de dependência entre tarefas
# Conceitos ensinados:
#   - Execução sequencial
#   - Execução paralela
#   - Convergência (fan-in)
#   - Divergência (fan-out)
#   - Mistura de padrões
# ==============================================================

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta


# Função genérica de exemplo para todas as tarefas
def executar_etapa(nome_etapa: str, **context):
    """
    Função genérica que simula a execução de uma etapa.
    Imprime o nome da etapa e a data de execução.
    """
    print(f"▶ Executando etapa: {nome_etapa}")
    print(f"  Data: {context['ds']}")
    print(f"  Task ID: {context['task'].task_id}")
    return f"{nome_etapa} concluída"


with DAG(
    dag_id='01_padroes_dependencia',
    description='Demonstra padrões de dependência: sequencial, paralelo e misto',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['basico', 'dependencias', 'didatico'],
    doc_md="""
    # Padrões de Dependência

    Esta DAG demonstra visualmente os diferentes padrões de fluxo:

    ```
    SEQUENCIAL:  A → B → C → D

    PARALELO:       ┌→ B ─┐
                A ──┤     ├── D
                    └→ C ─┘

    FAN-OUT:    A → [B, C, D]

    FAN-IN:     [A, B, C] → D

    MISTO:
                ┌→ B ─────────────────────┐
    inicio ─── A                           ├── fim
                └→ C → [D, E] → F ────────┘
    ```
    """,
) as dag:

    # ==============================================================
    # EXEMPLO 1 — Sequência simples (A → B → C → D)
    # Cada tarefa espera a anterior terminar
    # ==============================================================

    seq_a = PythonOperator(
        task_id='seq_A',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Sequencial A'},
    )

    seq_b = PythonOperator(
        task_id='seq_B',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Sequencial B'},
    )

    seq_c = PythonOperator(
        task_id='seq_C',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Sequencial C'},
    )

    # Dependência sequencial: A → B → C
    seq_a >> seq_b >> seq_c

    # ==============================================================
    # EXEMPLO 2 — Paralelismo (B e C rodam ao mesmo tempo após A)
    # Fan-Out seguido de Fan-In
    #
    #           ┌→ paralelo_b ─┐
    # paralelo_a                 ├→ paralelo_d
    #           └→ paralelo_c ─┘
    # ==============================================================

    paralelo_a = PythonOperator(
        task_id='paralelo_A',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Paralelo A'},
    )

    paralelo_b = PythonOperator(
        task_id='paralelo_B',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Paralelo B'},
    )

    paralelo_c = PythonOperator(
        task_id='paralelo_C',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Paralelo C'},
    )

    paralelo_d = PythonOperator(
        task_id='paralelo_D',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Paralelo D'},
    )

    # A dispara B e C em paralelo. D aguarda AMBOS terminarem.
    paralelo_a >> [paralelo_b, paralelo_c] >> paralelo_d

    # ==============================================================
    # EXEMPLO 3 — Pipeline misto realista
    # Simula um pipeline ETL com extração paralela e carga única
    #
    #                   ┌→ extrair_api ──────┐
    # inicio_pipeline ──┤                     ├→ consolidar → carregar → fim_pipeline
    #                   └→ extrair_banco ─────┘
    # ==============================================================

    inicio_pipeline = EmptyOperator(task_id='inicio_pipeline')

    extrair_api = PythonOperator(
        task_id='extrair_api',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Extrair dados da API'},
    )

    extrair_banco = PythonOperator(
        task_id='extrair_banco',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Extrair dados do banco'},
    )

    consolidar = PythonOperator(
        task_id='consolidar_fontes',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Consolidar fontes de dados'},
    )

    carregar = PythonOperator(
        task_id='carregar_dw',
        python_callable=executar_etapa,
        op_kwargs={'nome_etapa': 'Carregar no Data Warehouse'},
    )

    fim_pipeline = EmptyOperator(task_id='fim_pipeline')

    # Fluxo misto: paralelismo na extração, convergência na consolidação
    inicio_pipeline >> [extrair_api, extrair_banco] >> consolidar >> carregar >> fim_pipeline
