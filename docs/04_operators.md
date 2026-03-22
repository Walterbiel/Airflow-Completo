# 04 — Operators (Operadores)

## O que são Operators?

Operators são as **classes que definem o que uma tarefa vai fazer**.

Cada tarefa em uma DAG é uma instância de um Operator. Você escolhe o operator certo de acordo com o que precisa fazer.

Analogia: se a DAG é a receita, os Operators são os utensílios de cozinha — cada um tem uma função específica.

---

## Categorias de Operators

### 1. Action Operators (Ação)
Executam uma ação diretamente.

| Operator | O que faz |
|---|---|
| `PythonOperator` | Executa uma função Python |
| `BashOperator` | Executa um comando Bash/Shell |
| `EmailOperator` | Envia um e-mail |
| `BranchPythonOperator` | Decide qual caminho seguir |
| `SQLExecuteQueryOperator` | Executa uma query SQL |

### 2. Transfer Operators (Transferência)
Movem dados de um lugar para outro.

| Operator | O que faz |
|---|---|
| `S3ToRedshiftOperator` | Move dados do S3 para o Redshift |
| `PostgresToGCSOperator` | Move do PostgreSQL para o GCS |
| `SFTPToS3Operator` | Move de servidor SFTP para S3 |

### 3. Sensors (Sensores)
Aguardam uma condição ser verdadeira antes de continuar.

| Sensor | O que aguarda |
|---|---|
| `FileSensor` | Um arquivo existir |
| `HttpSensor` | Uma URL responder |
| `S3KeySensor` | Um arquivo no S3 existir |
| `TimeDeltaSensor` | Um tempo passar |

---

## PythonOperator

O mais usado. Executa qualquer função Python.

```python
from airflow.operators.python import PythonOperator

def minha_funcao(**context):
    """
    O parâmetro **context contém informações sobre a execução:
    - context['ds'] → data de execução no formato YYYY-MM-DD
    - context['run_id'] → ID único do DAG Run
    - context['task'] → objeto Task
    - context['dag'] → objeto DAG
    """
    data_execucao = context['ds']
    print(f"Executando para a data: {data_execucao}")
    return "resultado aqui"  # retornado vai para o XCom automaticamente

tarefa = PythonOperator(
    task_id='executar_python',
    python_callable=minha_funcao,   # função a ser chamada
    op_kwargs={'parametro': 'valor'},  # parâmetros extras para a função
)
```

---

## BashOperator

Executa comandos de terminal. Útil para scripts shell, comandos dbt, etc.

```python
from airflow.operators.bash import BashOperator

tarefa_bash = BashOperator(
    task_id='executar_bash',
    bash_command='echo "Data: {{ ds }}" && python /scripts/meu_script.py',
    # {{ ds }} é uma template variable do Jinja2 que vira a data de execução
)
```

---

## BranchPythonOperator

Decide qual tarefa executar a seguir com base em uma lógica Python.

```python
from airflow.operators.python import BranchPythonOperator

def decidir_caminho(**context):
    """Retorna o task_id da próxima tarefa a executar"""
    hora_atual = context['data_interval_start'].hour
    if hora_atual < 12:
        return 'processar_manha'   # task_id da tarefa da manhã
    else:
        return 'processar_tarde'   # task_id da tarefa da tarde

branch = BranchPythonOperator(
    task_id='decidir',
    python_callable=decidir_caminho,
)

tarefa_manha = PythonOperator(task_id='processar_manha', ...)
tarefa_tarde = PythonOperator(task_id='processar_tarde', ...)
tarefa_fim = PythonOperator(task_id='finalizar', ...)

# O branch decide entre manha e tarde
# finalizar só roda quando uma delas terminar
branch >> [tarefa_manha, tarefa_tarde]
tarefa_manha >> tarefa_fim
tarefa_tarde >> tarefa_fim
```

---

## EmailOperator

Envia notificações por e-mail ao final de um pipeline.

```python
from airflow.operators.email import EmailOperator

enviar_email = EmailOperator(
    task_id='enviar_relatorio',
    to='destinatario@empresa.com',
    subject='Pipeline concluído — {{ ds }}',
    html_content="""
        <h3>Pipeline executado com sucesso!</h3>
        <p>Data de processamento: {{ ds }}</p>
        <p>DAG: {{ dag.dag_id }}</p>
    """,
    # Para usar, configure SMTP nas Connections do Airflow
)
```

---

## Template Variables (Jinja2)

O Airflow suporta templates Jinja2 em vários parâmetros dos operators:

| Variável | Valor |
|---|---|
| `{{ ds }}` | Data de execução (YYYY-MM-DD) |
| `{{ ds_nodash }}` | Data sem traços (YYYYMMDD) |
| `{{ execution_date }}` | DateTime completo |
| `{{ dag.dag_id }}` | ID da DAG |
| `{{ task.task_id }}` | ID da tarefa atual |
| `{{ run_id }}` | ID único do DAG Run |
| `{{ prev_ds }}` | Data da execução anterior |
| `{{ next_ds }}` | Data da próxima execução |

---

## Próximo Tópico
👉 [05 — Sensors](05_sensors.md)
