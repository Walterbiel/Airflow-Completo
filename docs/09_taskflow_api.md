# 09 — TaskFlow API

## O que é a TaskFlow API?

Introduzida no Airflow 2.0, a **TaskFlow API** é uma forma moderna e mais Pythonica de escrever DAGs usando **decoradores**.

Em vez de instanciar Operators explicitamente, você decora funções Python e o Airflow cuida do resto — incluindo o gerenciamento automático de XComs.

---

## Comparação: Estilo Clássico vs TaskFlow API

### Estilo Clássico (pré-Airflow 2.0)
```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def extrair():
    dados = {"total": 100, "arquivo": "/tmp/dados.csv"}
    return dados

def transformar(**context):
    ti = context['ti']
    dados = ti.xcom_pull(task_ids='extrair', key='return_value')
    resultado = {"processados": dados["total"], "ok": True}
    return resultado

def carregar(**context):
    ti = context['ti']
    resultado = ti.xcom_pull(task_ids='transformar', key='return_value')
    print(f"Carregando {resultado['processados']} registros")

with DAG('pipeline_classico', start_date=datetime(2024, 1, 1), schedule=None) as dag:
    t1 = PythonOperator(task_id='extrair', python_callable=extrair)
    t2 = PythonOperator(task_id='transformar', python_callable=transformar)
    t3 = PythonOperator(task_id='carregar', python_callable=carregar)
    t1 >> t2 >> t3
```

### TaskFlow API (Airflow 2.0+)
```python
from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id='pipeline_taskflow',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    tags=['exemplo', 'taskflow'],
)
def pipeline_taskflow():
    """
    Com o decorador @dag, a função se torna a DAG.
    Com o decorador @task, a função se torna uma Task.
    Os retornos são automaticamente gerenciados como XComs!
    """

    @task
    def extrair():
        """Retorno automático vira XCom."""
        dados = {"total": 100, "arquivo": "/tmp/dados.csv"}
        return dados  # ← XCom push automático

    @task
    def transformar(dados: dict):
        """
        O parâmetro 'dados' recebe automaticamente o XCom da tarefa anterior.
        Não precisa de xcom_pull manual!
        """
        resultado = {"processados": dados["total"], "ok": True}
        return resultado  # ← XCom push automático

    @task
    def carregar(resultado: dict):
        """Recebe automaticamente o resultado da transformação."""
        print(f"Carregando {resultado['processados']} registros")
        print(f"Status: {'OK' if resultado['ok'] else 'ERRO'}")

    # Definição de dependências passa a ser funcional
    # Os retornos de uma função são passados como parâmetros para a próxima
    dados_brutos = extrair()
    dados_processados = transformar(dados_brutos)
    carregar(dados_processados)

# Instanciar a DAG (obrigatório!)
pipeline = pipeline_taskflow()
```

---

## Vantagens da TaskFlow API

| Aspecto | Clássico | TaskFlow API |
|---|---|---|
| XCom push | Manual (`ti.xcom_push`) | Automático (via retorno) |
| XCom pull | Manual (`ti.xcom_pull`) | Automático (via parâmetro) |
| Dependências | `task1 >> task2` | Passagem de parâmetros |
| Boilerplate | Muito | Pouco |
| Legibilidade | Médio | Alto |
| Task IDs | Definido em `task_id=` | Nome da função |

---

## Decoradores Disponíveis

### `@task`
Transforma uma função Python em uma Task PythonOperator.

```python
@task(
    task_id='minha_tarefa',    # opcional — padrão é o nome da função
    retries=3,                  # número de tentativas
    retry_delay=timedelta(minutes=5),
    pool='pool_dados',          # pool de workers
    queue='high_priority',      # fila de execução
)
def minha_tarefa():
    return "resultado"
```

### `@task.branch`
Substitui o `BranchPythonOperator`.

```python
@task.branch
def decidir(valor: int):
    """Retorna o task_id do próximo passo."""
    if valor > 100:
        return 'processar_grande'
    else:
        return 'processar_pequeno'
```

### `@task.sensor`  (Airflow 2.5+)
Cria sensors customizados como decoradores.

```python
@task.sensor(poke_interval=30, timeout=3600, mode='reschedule')
def aguardar_dados():
    """Retorna True quando a condição for satisfeita."""
    from airflow.sensors.base import PokeReturnValue
    arquivo_existe = verificar_arquivo('/data/input.csv')
    return PokeReturnValue(is_done=arquivo_existe)
```

---

## Múltiplas Saídas com `multiple_outputs`

Quando você quer que o retorno seja mapeado como múltiplos XComs:

```python
@task(multiple_outputs=True)
def extrair_multiplos():
    """
    Com multiple_outputs=True, o dicionário retornado é desempacotado
    em XComs individuais:
    - chave 'total' fica em xcom_pull(key='total')
    - chave 'arquivo' fica em xcom_pull(key='arquivo')
    """
    return {
        "total": 1500,
        "arquivo": "/data/resultado.csv",
        "status": "ok"
    }

@task
def usar_resultado(total: int, arquivo: str):
    print(f"Total: {total}, Arquivo: {arquivo}")

# Desempacotamento direto!
resultado = extrair_multiplos()
usar_resultado(resultado["total"], resultado["arquivo"])
```

---

## Quando usar TaskFlow vs Clássico?

### Use TaskFlow API quando:
- A tarefa é principalmente código Python
- Você precisa passar dados entre tarefas
- Quer código mais limpo e legível

### Use Operadores clássicos quando:
- Usa Operators especializados (`S3ToRedshiftOperator`, `SparkSubmitOperator`, etc.)
- Precisa de controle fino sobre configurações do Operator
- O provider não tem decorador TaskFlow

### Mistura — totalmente válido!
```python
@dag(...)
def pipeline_misto():

    # Sensor clássico
    sensor = FileSensor(task_id='aguardar', filepath='/data/input.csv')

    # TaskFlow para lógica Python
    @task
    def processar():
        return "resultado"

    # Operator clássico para ação especializada
    carregar = S3ToRedshiftOperator(task_id='carregar', ...)

    # Conectar tudo
    resultado = processar()
    sensor >> resultado >> carregar
```

---

## Próximo Tópico
👉 [10 — Boas Práticas](10_boas_praticas.md)
