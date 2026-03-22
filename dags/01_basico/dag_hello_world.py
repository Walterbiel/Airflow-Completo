# ==============================================================
# dag_hello_world.py
# ==============================================================
# Objetivo: Primeira DAG — o famoso "Hello World" do Airflow
# Conceitos ensinados:
#   - Estrutura mínima de uma DAG
#   - BashOperator
#   - PythonOperator
#   - Dependência simples entre tarefas
# ==============================================================

# --- Imports do Airflow ---
from airflow import DAG                              # Classe principal da DAG
from airflow.operators.bash import BashOperator      # Executa comandos Bash
from airflow.operators.python import PythonOperator  # Executa funções Python
from airflow.operators.empty import EmptyOperator    # Tarefa vazia (placeholder)

# --- Imports Python padrão ---
from datetime import datetime, timedelta

# ==============================================================
# BLOCO 1 — Argumentos padrão
# Estas configurações se aplicam a TODAS as tarefas desta DAG
# a menos que uma tarefa sobrescreva individualmente
# ==============================================================
default_args = {
    'owner': 'walter',                   # Responsável pela DAG
    'depends_on_past': False,            # Não depende da execução anterior
    'email_on_failure': False,           # Não enviar e-mail em falha
    'email_on_retry': False,             # Não enviar e-mail em retry
    'retries': 1,                        # 1 tentativa automática em caso de falha
    'retry_delay': timedelta(minutes=5), # Espera 5 minutos antes de tentar novamente
}

# ==============================================================
# BLOCO 2 — Função Python que será executada por uma task
# ==============================================================
def dizer_hello(**context):
    """
    Função simples que imprime uma saudação.

    O parâmetro **context é injetado automaticamente pelo Airflow
    e contém informações sobre a execução atual da DAG:
    - context['ds']: data de execução no formato YYYY-MM-DD
    - context['run_id']: identificador único desta execução
    - context['dag']: objeto da DAG
    - context['task']: objeto da task atual
    """
    # Pegar a data de execução do contexto
    data_execucao = context['ds']
    dag_id = context['dag'].dag_id

    print("=" * 50)
    print("🚀 Olá, mundo! Esta é minha primeira DAG no Airflow!")
    print(f"📅 Data de execução: {data_execucao}")
    print(f"📋 DAG ID: {dag_id}")
    print("=" * 50)

    # O valor retornado é automaticamente salvo como XCom
    return f"Hello executado com sucesso em {data_execucao}"


def dizer_tchau(**context):
    """Última tarefa que indica o fim do pipeline."""
    data = context['ds']
    print(f"✅ Pipeline finalizado para a data {data}. Até a próxima!")


# ==============================================================
# BLOCO 3 — Definição da DAG
# O bloco "with DAG(...) as dag:" cria o contexto da DAG
# Todas as tarefas criadas dentro deste bloco pertencem a esta DAG
# ==============================================================
with DAG(
    # Identificador único da DAG — aparece na interface do Airflow
    dag_id='01_hello_world',

    # Descrição exibida na interface
    description='Primeira DAG: Hello World para aprender a estrutura básica',

    # Agendamento — None significa que só roda manualmente
    # Outros exemplos: '@daily', '0 9 * * *', timedelta(hours=6)
    schedule=None,

    # Data de início — o Airflow não executa antes desta data
    start_date=datetime(2024, 1, 1),

    # catchup=False evita que o Airflow tente executar todas as datas passadas
    catchup=False,

    # Passa os argumentos padrão definidos acima
    default_args=default_args,

    # Tags para organização e filtro na interface
    tags=['basico', 'hello-world', 'didatico'],

    # Documentação exibida na aba "Docs" da DAG na interface
    doc_md="""
    # DAG Hello World

    Esta DAG é o ponto de entrada para aprender o Airflow.

    ## O que ela faz
    1. Inicia com uma tarefa de início (EmptyOperator)
    2. Executa um comando Bash simples
    3. Executa uma função Python com saudação
    4. Finaliza com uma tarefa de fim (EmptyOperator)

    ## Conceitos demonstrados
    - Estrutura básica de uma DAG
    - BashOperator
    - PythonOperator
    - EmptyOperator (placeholder)
    - Dependências sequenciais
    """,
) as dag:

    # ----------------------------------------------------------
    # TAREFA 1 — EmptyOperator
    # Usado como marcador de início/fim de pipeline
    # Não executa nada, apenas serve como ponto de referência
    # ----------------------------------------------------------
    inicio = EmptyOperator(
        task_id='inicio',  # ID único dentro da DAG
    )

    # ----------------------------------------------------------
    # TAREFA 2 — BashOperator
    # Executa um comando de terminal
    # {{ ds }} é uma variável de template Jinja2 que vira a data
    # ----------------------------------------------------------
    imprimir_data = BashOperator(
        task_id='imprimir_data_bash',
        bash_command='echo "Data de execução da DAG: {{ ds }}" && echo "Hostname: $(hostname)"',
        # bash_command aceita templates Jinja2
    )

    # ----------------------------------------------------------
    # TAREFA 3 — PythonOperator
    # Executa a função Python definida acima
    # ----------------------------------------------------------
    hello = PythonOperator(
        task_id='dizer_hello',
        python_callable=dizer_hello,  # função a ser chamada
        # op_kwargs={'nome': 'Walter'}  # parâmetros extras para a função
    )

    # ----------------------------------------------------------
    # TAREFA 4 — PythonOperator (fim do pipeline)
    # ----------------------------------------------------------
    tchau = PythonOperator(
        task_id='dizer_tchau',
        python_callable=dizer_tchau,
    )

    # ----------------------------------------------------------
    # TAREFA 5 — EmptyOperator de fim
    # ----------------------------------------------------------
    fim = EmptyOperator(
        task_id='fim',
    )

    # ----------------------------------------------------------
    # BLOCO 4 — Dependências (Ordem de execução)
    # O operador >> define: "A deve rodar antes de B"
    # Leitura: inicio → imprimir_data → hello → tchau → fim
    # ----------------------------------------------------------
    inicio >> imprimir_data >> hello >> tchau >> fim
