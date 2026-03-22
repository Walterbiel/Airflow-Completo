# ==============================================================
# dag_xcoms_exemplo.py
# ==============================================================
# Objetivo: Demonstrar XComs em profundidade
# Conceitos ensinados:
#   - xcom_push manual com chaves customizadas
#   - xcom_pull de múltiplas tasks
#   - retorno automático como XCom
#   - XCom com dicionários aninhados
#   - Boas práticas de XCom
# ==============================================================

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta


# ==============================================================
# FUNÇÕES
# ==============================================================

def etapa_coleta(**context):
    """
    Demonstra push MANUAL de múltiplos XComs com chaves customizadas.

    Útil quando você quer nomear claramente cada dado armazenado
    ao invés de usar apenas 'return_value'.
    """
    ti = context['ti']  # TaskInstance — objeto que controla a task atual

    # --- Push manual com chave customizada ---
    # Armazena cada informação com uma chave descritiva
    ti.xcom_push(key='total_registros', value=1500)
    ti.xcom_push(key='caminho_arquivo', value='/tmp/dados_brutos.parquet')
    ti.xcom_push(key='fonte', value='API_VENDAS')
    ti.xcom_push(key='status_coleta', value='sucesso')

    # --- Push via return (chave = 'return_value') ---
    # Retornar um dicionário complexo como resumo
    return {
        'inicio': '2024-01-15T08:00:00',
        'fim': '2024-01-15T08:05:00',
        'duracao_segundos': 300,
    }


def etapa_qualidade(**context):
    """
    Demonstra pull de XComs de uma task anterior usando chaves específicas.
    """
    ti = context['ti']

    # --- Pull de XComs com chaves específicas ---
    total = ti.xcom_pull(
        task_ids='coleta_dados',
        key='total_registros'       # chave customizada
    )
    caminho = ti.xcom_pull(
        task_ids='coleta_dados',
        key='caminho_arquivo'       # outra chave customizada
    )
    fonte = ti.xcom_pull(
        task_ids='coleta_dados',
        key='fonte'
    )
    resumo_coleta = ti.xcom_pull(
        task_ids='coleta_dados',
        key='return_value'          # retorno automático da função anterior
    )

    print(f"📊 Verificando qualidade de {total} registros")
    print(f"   Fonte: {fonte}")
    print(f"   Arquivo: {caminho}")
    print(f"   Duração da coleta: {resumo_coleta['duracao_segundos']}s")

    # Simula análise de qualidade
    registros_ok = int(total * 0.98)    # 98% OK
    registros_nok = total - registros_ok

    # Retorna resultado da qualidade via return_value
    return {
        'total': total,
        'aprovados': registros_ok,
        'reprovados': registros_nok,
        'percentual_ok': round(registros_ok / total * 100, 2),
        'caminho_arquivo': caminho,
    }


def etapa_transformacao(**context):
    """
    Demonstra pull de XComs de MÚLTIPLAS tasks ao mesmo tempo.
    """
    ti = context['ti']

    # --- Pull de múltiplos task_ids de uma vez ---
    # Retorna uma lista com o 'return_value' de cada task_id, na ordem
    resultados = ti.xcom_pull(
        task_ids=['coleta_dados', 'qualidade_dados'],
        key='return_value'
    )
    # resultados[0] = return de 'coleta_dados'
    # resultados[1] = return de 'qualidade_dados'

    resumo_coleta = resultados[0]
    resultado_qualidade = resultados[1]

    print(f"⚙️ Transformando {resultado_qualidade['aprovados']} registros aprovados")
    print(f"   Descartando {resultado_qualidade['reprovados']} registros reprovados")

    # Simulação de transformação
    dados_transformados = {
        'registros_processados': resultado_qualidade['aprovados'],
        'caminho_saida': '/tmp/dados_transformados.parquet',
        'regras_aplicadas': ['normalizar_valores', 'remover_duplicatas', 'enriquecer_geo'],
    }

    return dados_transformados


def etapa_carga(**context):
    """
    Task final que consolida todos os XComs e realiza a carga.
    """
    ti = context['ti']

    # Coleta XComs de todas as etapas anteriores
    coleta = ti.xcom_pull(task_ids='coleta_dados', key='return_value')
    qualidade = ti.xcom_pull(task_ids='qualidade_dados', key='return_value')
    transformacao = ti.xcom_pull(task_ids='transformar_dados', key='return_value')

    print("\n" + "=" * 55)
    print("📤 RESUMO DO PIPELINE — ETAPA DE CARGA")
    print("=" * 55)
    print(f"✅ Total coletado:      {qualidade['total']:>10} registros")
    print(f"✅ Total aprovados:     {qualidade['aprovados']:>10} registros")
    print(f"❌ Total reprovados:    {qualidade['reprovados']:>10} registros")
    print(f"📈 Qualidade:          {qualidade['percentual_ok']:>9}%")
    print(f"📁 Arquivo saída: {transformacao['caminho_saida']}")
    print(f"⚙️  Regras aplicadas: {', '.join(transformacao['regras_aplicadas'])}")
    print("=" * 55)
    print("✅ Carga realizada com sucesso!")


# ==============================================================
# DAG
# ==============================================================
with DAG(
    dag_id='04_xcoms_detalhado',
    description='XComs: comunicação entre tarefas com push/pull manual e automático',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={'owner': 'walter', 'retries': 1},
    tags=['xcoms', 'comunicacao', 'didatico'],
    doc_md="""
    # XComs em Profundidade

    ## Fluxo
    ```
    coleta → qualidade → transformação → carga
    ```

    ## Onde ver os XComs?
    1. Execute a DAG
    2. Clique em qualquer task concluída
    3. Clique na aba **XCom**
    4. Veja todos os valores armazenados

    Ou vá em: Admin → XComs (mostra todos os XComs de todas as DAGs)
    """,
) as dag:

    inicio = EmptyOperator(task_id='inicio')

    coleta = PythonOperator(
        task_id='coleta_dados',
        python_callable=etapa_coleta,
    )

    qualidade = PythonOperator(
        task_id='qualidade_dados',
        python_callable=etapa_qualidade,
    )

    transformar = PythonOperator(
        task_id='transformar_dados',
        python_callable=etapa_transformacao,
    )

    carregar = PythonOperator(
        task_id='carregar_dados',
        python_callable=etapa_carga,
    )

    fim = EmptyOperator(task_id='fim')

    inicio >> coleta >> qualidade >> transformar >> carregar >> fim
