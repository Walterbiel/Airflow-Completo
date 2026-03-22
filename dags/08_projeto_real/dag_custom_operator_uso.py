# ==============================================================
# dag_custom_operator_uso.py
# ==============================================================
# Objetivo: Demonstrar o uso do Operator customizado criado em plugins/
# ==============================================================

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from datetime import datetime

# Importa o Operator customizado que criamos em plugins/
from custom_operator import RelatorioVendasOperator

with DAG(
    dag_id='08b_custom_operator',
    description='Demonstra o uso de um Operator customizado criado em plugins/',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['plugin', 'custom-operator', 'didatico'],
) as dag:

    inicio = EmptyOperator(task_id='inicio')

    # Usando o Operator customizado
    # Os campos data_referencia e caminho_saida suportam templates Jinja2
    relatorio_txt = RelatorioVendasOperator(
        task_id='gerar_relatorio_txt',
        data_referencia='{{ ds }}',                        # template → '2024-01-15'
        caminho_saida='/tmp/relatorio_{{ ds_nodash }}.txt', # template → '/tmp/relatorio_20240115.txt'
        formato='txt',
    )

    relatorio_csv = RelatorioVendasOperator(
        task_id='gerar_relatorio_csv',
        data_referencia='{{ ds }}',
        caminho_saida='/tmp/relatorio_{{ ds_nodash }}.csv',
        formato='csv',
    )

    fim = EmptyOperator(task_id='fim')

    # Gera ambos os formatos em paralelo
    inicio >> [relatorio_txt, relatorio_csv] >> fim
