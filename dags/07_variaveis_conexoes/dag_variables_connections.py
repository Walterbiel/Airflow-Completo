# ==============================================================
# dag_variables_connections.py
# ==============================================================
# Objetivo: Demonstrar Variables e Connections na prática
# Conceitos ensinados:
#   - Variable.get() com default
#   - Variable.get() com JSON
#   - Usando Variables em templates
#   - Demonstrando onde configurar Connections
#   - Boas práticas de configuração
# ==============================================================

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from datetime import datetime, timedelta


default_args = {
    'owner': 'walter',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# ==============================================================
# FUNÇÕES
# ==============================================================

def demonstrar_variables(**context):
    """
    Demonstra como usar Variables do Airflow para configuração.

    IMPORTANTE: Configure as Variables antes de executar esta DAG.

    Via UI: Admin → Variables → +
    Via CLI: airflow variables set NOME VALOR

    Variables usadas nesta DAG:
    - ambiente          : 'dev', 'staging' ou 'producao'
    - config_pipeline   : JSON com configurações
    - max_registros     : número máximo de registros a processar
    """
    print("📋 Demonstração de Variables do Airflow\n")

    # --- Variable simples com valor padrão ---
    # O default_var evita erro se a variável não estiver cadastrada
    ambiente = Variable.get(
        key='ambiente',
        default_var='dev'  # valor padrão se a variável não existir
    )
    print(f"🌍 Ambiente: {ambiente}")

    # --- Variable com conversão de tipo ---
    max_registros = int(Variable.get(
        key='max_registros',
        default_var='1000'  # Variables são sempre strings, converter quando necessário
    ))
    print(f"📊 Máximo de registros: {max_registros}")

    # --- Variable com JSON (objeto complexo) ---
    # Cadastre como: {"bucket": "meu-bucket", "prefixo": "dados/", "formato": "parquet"}
    config_str = Variable.get(
        key='config_pipeline',
        default_var='{"bucket": "bucket-dev", "prefixo": "dados/", "formato": "csv"}'
    )

    # deserialize_json=True faz o parse automático do JSON
    config = Variable.get(
        key='config_pipeline',
        deserialize_json=True,  # converte string JSON → dict Python
        default_var={"bucket": "bucket-dev", "prefixo": "dados/", "formato": "csv"}
    )

    print(f"\n⚙️ Configurações do pipeline:")
    print(f"   Bucket: {config['bucket']}")
    print(f"   Prefixo: {config['prefixo']}")
    print(f"   Formato: {config['formato']}")

    # --- Usando Variables para adaptar comportamento ---
    if ambiente == 'producao':
        print("\n🚀 Modo PRODUÇÃO: processando dados reais")
        caminho_saida = f"s3://{config['bucket']}/{config['prefixo']}"
    else:
        print(f"\n🔧 Modo {ambiente.upper()}: processando dados de teste")
        caminho_saida = f"/tmp/test/{config['prefixo']}"

    print(f"   Caminho de saída: {caminho_saida}")

    return {
        'ambiente': ambiente,
        'max_registros': max_registros,
        'caminho_saida': caminho_saida,
    }


def demonstrar_connections_conceito(**context):
    """
    Demonstra o conceito de Connections e como configurá-las.

    NOTA: Este exemplo não faz uma conexão real (para não precisar
    de banco de dados configurado). Mostra como você USARIA.
    """
    print("🔌 Demonstração de Connections do Airflow\n")

    print("Como criar uma Connection via UI:")
    print("  1. Vá em Admin → Connections")
    print("  2. Clique em + (Add a new record)")
    print("  3. Preencha os campos:")
    print("     - Conn Id: postgres_dw")
    print("     - Conn Type: Postgres")
    print("     - Host: seu-servidor.rds.amazonaws.com")
    print("     - Schema: datawarehouse")
    print("     - Login: airflow_user")
    print("     - Password: *** (criptografada)")
    print("     - Port: 5432")
    print("  4. Salve\n")

    print("Como usar no código:")
    print("""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    def minha_task():
        # O Hook busca as credenciais pelo conn_id
        # Você nunca vê a senha no código!
        hook = PostgresHook(postgres_conn_id='postgres_dw')
        df = hook.get_pandas_df("SELECT * FROM tabela")
        print(f"Registros: {len(df)}")
    """)

    print("Tipos de Connection disponíveis:")
    tipos = [
        ('Postgres', 'Bancos PostgreSQL'),
        ('MySQL', 'Bancos MySQL/MariaDB'),
        ('HTTP', 'APIs REST/HTTP'),
        ('Amazon Web Services', 'AWS (S3, RDS, Redshift)'),
        ('Google Cloud', 'GCP (BigQuery, GCS)'),
        ('FTP', 'Servidores FTP'),
        ('SSH', 'Conexões SSH'),
        ('Slack', 'Notificações Slack'),
    ]

    for tipo, descricao in tipos:
        print(f"   - {tipo}: {descricao}")


def simular_pipeline_configuravel(**context):
    """
    Demonstra um pipeline que se adapta automaticamente às Variables.
    O comportamento muda conforme o ambiente configurado.
    """
    ti = context['ti']
    config_execucao = ti.xcom_pull(task_ids='demonstrar_variables', key='return_value')

    ambiente = config_execucao['ambiente']
    max_reg = config_execucao['max_registros']
    caminho = config_execucao['caminho_saida']

    print(f"\n🔄 Executando pipeline configurável")
    print(f"   Ambiente: {ambiente}")
    print(f"   Processando até {max_reg} registros")
    print(f"   Salvando em: {caminho}")

    # Simula processamento adaptado ao ambiente
    if ambiente == 'dev':
        print("   → [DEV] Usando dados mockados, logs verbosos")
    elif ambiente == 'staging':
        print("   → [STAGING] Usando subset dos dados de produção")
    else:
        print("   → [PROD] Processamento completo com dados reais")

    print("\n✅ Pipeline concluído com sucesso!")


# ==============================================================
# DAG
# ==============================================================
with DAG(
    dag_id='07_variables_connections',
    description='Variables e Connections: configuração centralizada e segura',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['variables', 'connections', 'configuracao', 'didatico'],
    doc_md="""
    # Variables e Connections

    ## Como preparar o ambiente

    ### Variables (Admin → Variables)
    | Chave | Valor exemplo |
    |-------|---------------|
    | `ambiente` | `dev` |
    | `max_registros` | `1000` |
    | `config_pipeline` | `{"bucket": "meu-bucket", "prefixo": "dados/", "formato": "parquet"}` |

    ### Connections (Admin → Connections)
    Veja a task `demonstrar_connections_conceito` para instruções.
    """,
) as dag:

    # Demonstra uso de Variables
    task_variables = PythonOperator(
        task_id='demonstrar_variables',
        python_callable=demonstrar_variables,
    )

    # Demonstra conceito de Connections
    task_connections = PythonOperator(
        task_id='demonstrar_connections_conceito',
        python_callable=demonstrar_connections_conceito,
    )

    # Pipeline que usa as configurações
    task_pipeline = PythonOperator(
        task_id='pipeline_configuravel',
        python_callable=simular_pipeline_configuravel,
    )

    # Exemplo de Variable em template Jinja2 (BashOperator)
    task_template = BashOperator(
        task_id='variable_em_template',
        # {{ var.value.ambiente }} acessa a Variable 'ambiente' diretamente no template
        bash_command='echo "Rodando em ambiente: {{ var.value.get(\"ambiente\", \"dev\") }}"',
    )

    # Variables e Connections são independentes, pipeline depende de Variables
    [task_variables, task_connections] >> task_pipeline >> task_template
