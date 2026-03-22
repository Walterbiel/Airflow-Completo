# 05 — Sensors (Sensores)

## O que são Sensors?

Sensors são um tipo especial de Operator que **aguarda uma condição ser verdadeira** antes de liberar a próxima tarefa.

Eles "ficam em loop" verificando a condição em intervalos regulares até que:
- A condição seja verdadeira → continua o pipeline
- O timeout seja atingido → falha com `AirflowSensorTimeout`

---

## Casos de Uso Reais

| Situação | Sensor indicado |
|---|---|
| Aguardar arquivo chegar no servidor | `FileSensor` |
| Aguardar API ficar disponível | `HttpSensor` |
| Aguardar arquivo no S3 | `S3KeySensor` |
| Aguardar outra DAG terminar | `ExternalTaskSensor` |
| Aguardar uma tabela ser populada | `SqlSensor` |
| Aguardar um horário específico | `TimeDeltaSensor` |

---

## Modos de Execução dos Sensors

### `poke` (padrão)
- O sensor ocupa um worker enquanto verifica
- Intervalo padrão: 60 segundos entre cada verificação
- Bom para waits curtos (minutos)

```python
sensor = FileSensor(
    task_id='aguardar_arquivo',
    filepath='/data/arquivo.csv',
    mode='poke',                   # ocupa worker enquanto espera
    poke_interval=30,              # verifica a cada 30 segundos
    timeout=3600,                  # máximo de 1 hora esperando
)
```

### `reschedule`
- O sensor libera o worker entre verificações
- Mais eficiente para waits longos (horas)
- O worker é alocado apenas durante a verificação

```python
sensor = FileSensor(
    task_id='aguardar_arquivo',
    filepath='/data/arquivo.csv',
    mode='reschedule',             # libera worker entre verificações
    poke_interval=300,             # verifica a cada 5 minutos
    timeout=86400,                 # máximo de 24 horas esperando
)
```

---

## FileSensor

Aguarda um arquivo ou diretório existir no sistema de arquivos.

```python
from airflow.sensors.filesystem import FileSensor

aguardar_arquivo = FileSensor(
    task_id='aguardar_csv',
    filepath='/data/vendas_{{ ds_nodash }}.csv',  # suporta templates!
    fs_conn_id='fs_default',       # Connection do tipo File System
    mode='reschedule',
    poke_interval=60,              # verifica a cada 1 minuto
    timeout=7200,                  # desiste após 2 horas
    soft_fail=False,               # True = marca como skipped ao invés de failed
)
```

---

## HttpSensor

Aguarda uma URL HTTP retornar uma resposta válida (status 200 por padrão).

```python
from airflow.sensors.http import HttpSensor

aguardar_api = HttpSensor(
    task_id='aguardar_api',
    http_conn_id='minha_api',      # Connection do tipo HTTP
    endpoint='/health',            # endpoint a verificar
    method='GET',
    response_check=lambda response: response.json().get('status') == 'ok',
    # response_check: função que recebe a resposta e retorna True/False
    mode='poke',
    poke_interval=30,
    timeout=600,
)
```

---

## ExternalTaskSensor

Aguarda uma tarefa específica em outra DAG ser concluída com sucesso.

```python
from airflow.sensors.external_task import ExternalTaskSensor

aguardar_dag_upstream = ExternalTaskSensor(
    task_id='aguardar_pipeline_dados',
    external_dag_id='pipeline_dados_brutos',  # ID da outra DAG
    external_task_id='carregar_no_dw',        # ID da tarefa naquela DAG
    mode='reschedule',
    poke_interval=120,              # verifica a cada 2 minutos
    timeout=3600,                   # desiste após 1 hora
    allowed_states=['success'],     # estados aceitos para continuar
    failed_states=['failed'],       # estados que devem causar falha aqui também
)
```

---

## Dicas Importantes

### 1. Sempre defina `timeout`
Sem timeout, o sensor pode ficar esperando indefinidamente, travando workers.

### 2. Use `mode='reschedule'` para waits longos
Se o arquivo pode demorar horas para chegar, use `reschedule` para não bloquear workers.

### 3. Use `soft_fail=True` para tornar o sensor opcional
```python
sensor = FileSensor(
    task_id='verificar_arquivo_opcional',
    filepath='/data/opcional.csv',
    soft_fail=True,  # marca como 'skipped' ao invés de 'failed' se timeout
)
```

---

## Próximo Tópico
👉 [06 — Hooks](06_hooks.md)
