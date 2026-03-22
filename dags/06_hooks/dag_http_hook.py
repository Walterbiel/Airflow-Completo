# ==============================================================
# dag_http_hook.py
# ==============================================================
# Objetivo: Demonstrar o uso de Hooks para integração com APIs
# Conceitos ensinados:
#   - HttpHook para chamadas REST
#   - Como usar Hooks dentro de PythonOperator
#   - Tratamento de respostas de API
#   - Configuração de Connection para APIs
# ==============================================================

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook
from datetime import datetime, timedelta
import json


default_args = {
    'owner': 'walter',
    'retries': 3,                        # APIs podem ter instabilidades — mais retries
    'retry_delay': timedelta(minutes=2),
}


# ==============================================================
# FUNÇÕES
# ==============================================================

def buscar_dados_api(**context):
    """
    Demonstra como usar o HttpHook para chamar uma API REST.

    CONFIGURAÇÃO NECESSÁRIA no Airflow:
    Vá em Admin → Connections e crie:
    - Conn ID: api_publica
    - Conn Type: HTTP
    - Host: https://jsonplaceholder.typicode.com
    - (sem usuário/senha para essa API pública)

    Para fins didáticos, a API JSONPlaceholder é gratuita e pública.
    """
    data_exec = context['ds']

    # --- Usando HttpHook ---
    # O HttpHook gerencia a conexão, headers de autenticação,
    # base URL e outras configurações cadastradas na Connection
    hook = HttpHook(
        method='GET',
        http_conn_id='api_publica'  # Connection cadastrada no Airflow
    )

    try:
        print(f"🌐 Chamando API pública (data ref: {data_exec})...")

        # Faz a requisição GET para /todos (lista de tarefas da API de exemplo)
        response = hook.run(
            endpoint='/todos',                # URL relativa (base vem da Connection)
            data={'_limit': '5'},             # parâmetros query string
            headers={'Accept': 'application/json'},
            extra_options={
                'timeout': 30,               # timeout de 30 segundos
                'verify': True,              # verificar SSL
            }
        )

        # Verifica se a resposta foi bem-sucedida
        response.raise_for_status()

        # Parseia o JSON da resposta
        dados = response.json()

        print(f"✅ API respondeu com {len(dados)} registros")
        print(f"   Primeiro registro: {dados[0] if dados else 'Nenhum'}")

        return {
            'total_registros': len(dados),
            'dados': dados,
            'status_code': response.status_code,
        }

    except Exception as e:
        print(f"❌ Erro ao chamar API: {str(e)}")
        raise  # Re-lança a exceção para o Airflow marcar como falha


def buscar_usuario_especifico(user_id: int, **context):
    """
    Demonstra HttpHook com endpoint parametrizado.
    Busca dados de um usuário específico.
    """
    hook = HttpHook(method='GET', http_conn_id='api_publica')

    try:
        response = hook.run(
            endpoint=f'/users/{user_id}',    # endpoint com parâmetro de rota
            headers={'Accept': 'application/json'},
        )
        response.raise_for_status()

        usuario = response.json()
        print(f"👤 Usuário encontrado: {usuario.get('name')} ({usuario.get('email')})")
        return usuario

    except Exception as e:
        print(f"❌ Erro ao buscar usuário {user_id}: {str(e)}")
        raise


def processar_e_salvar(**context):
    """
    Consolida os dados de múltiplas chamadas de API e gera um relatório.
    """
    ti = context['ti']

    # Busca XComs das chamadas de API anteriores
    resultado_todos = ti.xcom_pull(task_ids='buscar_todos', key='return_value')
    usuario = ti.xcom_pull(task_ids='buscar_usuario', key='return_value')

    print("\n📊 CONSOLIDAÇÃO DOS DADOS DA API")
    print("=" * 50)

    if resultado_todos:
        print(f"📋 Total de registros recebidos: {resultado_todos['total_registros']}")
        print(f"   Status HTTP: {resultado_todos['status_code']}")

    if usuario:
        print(f"\n👤 Informações do usuário:")
        print(f"   Nome: {usuario.get('name')}")
        print(f"   Email: {usuario.get('email')}")
        print(f"   Empresa: {usuario.get('company', {}).get('name', 'N/A')}")

    print("\n✅ Dados processados e salvos com sucesso!")


# ==============================================================
# DAG
# ==============================================================
with DAG(
    dag_id='06_http_hook',
    description='HttpHook: integração com APIs REST usando Connections do Airflow',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['hooks', 'api', 'http', 'didatico'],
    doc_md="""
    # HTTP Hook

    ## Pré-requisito
    Configure a Connection no Airflow antes de executar:

    1. Vá em **Admin → Connections**
    2. Clique em **+** (Add)
    3. Preencha:
       - **Conn ID:** `api_publica`
       - **Conn Type:** `HTTP`
       - **Host:** `https://jsonplaceholder.typicode.com`
    4. Salve

    ## Fluxo
    ```
    buscar_todos + buscar_usuario (paralelo)
             ↓
      processar_e_salvar
    ```

    ## API usada para testes
    JSONPlaceholder (https://jsonplaceholder.typicode.com)
    API gratuita e pública para testes e prototipação.
    """,
) as dag:

    buscar_todos = PythonOperator(
        task_id='buscar_todos',
        python_callable=buscar_dados_api,
    )

    buscar_usuario = PythonOperator(
        task_id='buscar_usuario',
        python_callable=buscar_usuario_especifico,
        op_kwargs={'user_id': 1},
    )

    processar = PythonOperator(
        task_id='processar_e_salvar',
        python_callable=processar_e_salvar,
    )

    # Chamadas de API rodam em paralelo, processamento aguarda as duas
    [buscar_todos, buscar_usuario] >> processar
