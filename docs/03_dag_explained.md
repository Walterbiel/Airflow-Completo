# 03 — DAGs Explicadas em Detalhes

## O que é uma DAG?

DAG significa **Directed Acyclic Graph** (Grafo Dirigido Acíclico).

- **Directed (Dirigido):** as arestas têm direção — define a ordem de execução
- **Acyclic (Acíclico):** não pode haver ciclos — uma tarefa não pode depender de si mesma
- **Graph (Grafo):** conjunto de nós (tarefas) conectados por arestas (dependências)

---

## Anatomia de uma DAG

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# 1. ARGUMENTOS PADRÃO
# Configurações que se aplicam a todas as tarefas da DAG por padrão
default_args = {
    'owner': 'walter',           # Dono da DAG (para organização)
    'depends_on_past': False,    # A tarefa depende do sucesso da execução anterior?
    'email_on_failure': False,   # Enviar e-mail se falhar?
    'email_on_retry': False,     # Enviar e-mail se tentar novamente?
    'retries': 1,                # Número de tentativas em caso de falha
    'retry_delay': timedelta(minutes=5),  # Espera entre tentativas
}

# 2. DEFINIÇÃO DA DAG
# O bloco "with DAG(...) as dag:" é a forma moderna de criar uma DAG
with DAG(
    dag_id='nome_unico_da_dag',         # ID único — aparece na UI
    description='Descrição da DAG',     # Texto explicativo
    schedule='0 9 * * *',              # Cron: todo dia às 9h
    start_date=datetime(2024, 1, 1),    # Data de início
    catchup=False,                      # Não executar datas passadas
    default_args=default_args,          # Argumentos padrão
    tags=['exemplo', 'didatico'],       # Tags para filtrar na UI
) as dag:

    # 3. TAREFAS
    tarefa_1 = PythonOperator(
        task_id='nome_da_tarefa',
        python_callable=minha_funcao,
    )

    # 4. DEPENDÊNCIAS
    tarefa_1  # tarefa_1 roda sozinha (sem dependência)
```

---

## Parâmetros Importantes da DAG

### `dag_id`
- Identificador único da DAG
- Aparece na interface do Airflow
- Use snake_case e nomes descritivos
- Exemplo: `pipeline_vendas_diario`, `relatorio_semanal_mkt`

### `schedule` (ou `schedule_interval`)
Define quando a DAG é executada. Aceita:

| Formato | Exemplo | Significado |
|---|---|---|
| Cron | `'0 9 * * *'` | Todo dia às 9h |
| Cron | `'0 9 * * 1-5'` | Dias úteis às 9h |
| Preset | `'@daily'` | Todo dia à meia-noite |
| Preset | `'@hourly'` | Toda hora |
| Preset | `'@weekly'` | Toda semana |
| Preset | `'@monthly'` | Todo mês |
| Preset | `'@once'` | Apenas uma vez |
| None | `None` | Só manual |
| timedelta | `timedelta(hours=6)` | A cada 6 horas |

### `start_date`
- Data de início do agendamento
- O Airflow não executa DAGs antes desta data

### `catchup`
- `True`: executa todas as rodadas passadas que ainda não rodaram
- `False`: ignora o passado e só executa a partir de agora
- **Recomendação:** sempre use `catchup=False` em novos projetos

### `retries` e `retry_delay`
- `retries=3` → tenta 3 vezes antes de marcar como falha
- `retry_delay=timedelta(minutes=5)` → espera 5 min entre tentativas

---

## Definindo Dependências entre Tarefas

Existem duas formas de definir a ordem de execução:

### Forma 1 — Operador `>>`  (bitshift)
```python
# A → B → C (executa em sequência)
tarefa_a >> tarefa_b >> tarefa_c

# A e B em paralelo, depois C
[tarefa_a, tarefa_b] >> tarefa_c

# A, depois B e C em paralelo
tarefa_a >> [tarefa_b, tarefa_c]
```

### Forma 2 — Método `set_downstream` / `set_upstream`
```python
tarefa_a.set_downstream(tarefa_b)  # equivale a: tarefa_a >> tarefa_b
tarefa_b.set_upstream(tarefa_a)    # equivale a: tarefa_a >> tarefa_b
```

---

## Estados de uma Task

| Estado | Cor | Significado |
|---|---|---|
| `none` | Cinza | Aguardando agendamento |
| `scheduled` | Verde-água | Agendada para execução |
| `queued` | Bege | Aguardando worker disponível |
| `running` | Verde-limão | Em execução |
| `success` | Verde-escuro | Concluída com sucesso |
| `failed` | Vermelho | Falhou |
| `up_for_retry` | Laranja | Aguardando nova tentativa |
| `skipped` | Rosa | Ignorada (via BranchOperator) |
| `upstream_failed` | Laranja-escuro | Tarefa anterior falhou |

---

## execution_date vs data_interval

No Airflow 2.x:
- `execution_date` foi renomeado para `data_interval_start`
- Representa o **início do intervalo de dados** que a DAG está processando
- Exemplo: uma DAG diária que roda dia 02/01 está processando dados do dia 01/01

---

## Próximo Tópico
👉 [04 — Operators](04_operators.md)
