# ==============================================================
# dag_file_sensor.py
# ==============================================================
# Objetivo: Demonstrar o uso de Sensors para aguardar eventos
# Conceitos ensinados:
#   - FileSensor (aguardar arquivo)
#   - Modo poke vs reschedule
#   - Timeout e poke_interval
#   - Integração sensor + processamento
# ==============================================================

from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os


default_args = {
    'owner': 'walter',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# ==============================================================
# FUNÇÕES
# ==============================================================

def processar_arquivo(**context):
    """
    Processa o arquivo após o sensor confirmar que ele existe.
    O sensor garante que o arquivo estará disponível quando esta função rodar.
    """
    # Monta o nome do arquivo usando a data de execução
    data_nodash = context['ds_nodash']  # Ex: 20240115
    caminho = f"/tmp/dados_{data_nodash}.csv"

    print(f"📂 Processando arquivo: {caminho}")

    # Verifica se o arquivo existe (o sensor já garantiu isso, mas checamos por segurança)
    if os.path.exists(caminho):
        # Simula leitura e processamento do arquivo
        with open(caminho, 'r') as f:
            linhas = f.readlines()
        print(f"✅ Arquivo lido com sucesso: {len(linhas)} linhas")
        return {'arquivo': caminho, 'linhas': len(linhas)}
    else:
        # Em ambiente de teste o arquivo pode não existir
        print(f"⚠️ Arquivo de teste não encontrado (normal em ambiente de desenvolvimento)")
        return {'arquivo': caminho, 'linhas': 0}


def mover_arquivo_processado(**context):
    """
    Após processar, move o arquivo para pasta de arquivamento.
    Padrão comum em pipelines de dados: arquivo → processando → processado
    """
    data_nodash = context['ds_nodash']
    caminho_original = f"/tmp/dados_{data_nodash}.csv"
    caminho_destino = f"/tmp/processado/dados_{data_nodash}.csv"

    print(f"📦 Arquivando: {caminho_original} → {caminho_destino}")
    # Aqui você usaria os.rename() ou shutil.move() em produção
    print("✅ Arquivo arquivado com sucesso")


# ==============================================================
# DAG
# ==============================================================
with DAG(
    dag_id='03_file_sensor',
    description='FileSensor: aguarda arquivo chegar antes de processar',
    schedule='0 8 * * *',        # Roda todo dia às 8h
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sensors', 'arquivo', 'didatico'],
    doc_md="""
    # File Sensor DAG

    ## Fluxo
    ```
    aguardar_arquivo (FileSensor)
           ↓
    processar_arquivo (PythonOperator)
           ↓
    arquivar_arquivo (PythonOperator)
    ```

    ## Comportamento do Sensor
    - Verifica a cada 60 segundos se o arquivo existe
    - Se não encontrar em 4 horas, a task falha
    - Usa mode='reschedule' para não bloquear workers

    ## Para testar
    Crie o arquivo manualmente:
    ```bash
    echo "id,valor" > /tmp/dados_$(date +%Y%m%d).csv
    echo "1,100" >> /tmp/dados_$(date +%Y%m%d).csv
    ```
    """,
) as dag:

    # ----------------------------------------------------------
    # SENSOR — Aguarda o arquivo aparecer no sistema de arquivos
    #
    # Parâmetros importantes:
    # - filepath: caminho do arquivo a aguardar (aceita templates Jinja2)
    # - mode: 'poke' (bloqueia worker) ou 'reschedule' (libera worker)
    # - poke_interval: segundos entre cada verificação
    # - timeout: segundos máximos de espera (após isso → falha)
    # - soft_fail: True = marcar como 'skipped' ao invés de 'failed' no timeout
    # ----------------------------------------------------------
    aguardar_arquivo = FileSensor(
        task_id='aguardar_arquivo_csv',

        # Caminho do arquivo — suporta templates Jinja2
        # {{ ds_nodash }} vira a data sem traços: 20240115
        filepath='/tmp/dados_{{ ds_nodash }}.csv',

        # mode='reschedule' libera o worker entre verificações
        # Ideal para waits longos para não desperdiçar recursos
        mode='reschedule',

        # Verifica a cada 60 segundos
        poke_interval=60,

        # Desiste após 4 horas (14400 segundos)
        timeout=14400,

        # soft_fail=False → falha a task se timeout for atingido
        # soft_fail=True  → marca como 'skipped' (útil para arquivos opcionais)
        soft_fail=False,
    )

    # ----------------------------------------------------------
    # CRIADOR DE ARQUIVO para TESTE
    # Em produção este step não existiria — o arquivo viria de uma fonte externa
    # Aqui criamos o arquivo para poder testar a DAG localmente
    # ----------------------------------------------------------
    criar_arquivo_teste = BashOperator(
        task_id='criar_arquivo_teste',
        bash_command="""
        mkdir -p /tmp
        echo "id,produto,valor,data" > /tmp/dados_{{ ds_nodash }}.csv
        echo "1,Produto A,150.00,{{ ds }}" >> /tmp/dados_{{ ds_nodash }}.csv
        echo "2,Produto B,250.00,{{ ds }}" >> /tmp/dados_{{ ds_nodash }}.csv
        echo "3,Produto C,350.00,{{ ds }}" >> /tmp/dados_{{ ds_nodash }}.csv
        echo "Arquivo criado: /tmp/dados_{{ ds_nodash }}.csv"
        """,
    )

    # ----------------------------------------------------------
    # PROCESSAMENTO após o sensor confirmar o arquivo
    # ----------------------------------------------------------
    processar = PythonOperator(
        task_id='processar_arquivo',
        python_callable=processar_arquivo,
    )

    arquivar = PythonOperator(
        task_id='arquivar_arquivo',
        python_callable=mover_arquivo_processado,
    )

    # --- Dependências ---
    # Para fins de teste: criar arquivo → sensor confirma → processa → arquiva
    # Em produção: sensor → processa → arquiva (sem criar arquivo)
    criar_arquivo_teste >> aguardar_arquivo >> processar >> arquivar
