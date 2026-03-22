# 10 — Boas Práticas com Apache Airflow

## 1. Escreva DAGs Idempotentes

**Idempotente** = executar a mesma DAG duas vezes com a mesma data não gera dados duplicados ou inconsistentes.

```python
# ❌ Não idempotente — cada execução adiciona mais dados
def carregar_dados():
    df.to_sql('tabela', con=engine, if_exists='append')

# ✅ Idempotente — sobrescreve dados do período
def carregar_dados(**context):
    data = context['ds']
    engine.execute(f"DELETE FROM tabela WHERE data = '{data}'")
    df.to_sql('tabela', con=engine, if_exists='append')
```

---

## 2. Nunca use `datetime.now()` em DAGs

Use as template variables ou o `data_interval_start` do contexto.

```python
# ❌ Errado — pega a data atual, não a data de execução da DAG
def processar():
    hoje = datetime.now()  # pode dar data errada em re-execuções

# ✅ Correto — usa a data do intervalo da DAG
def processar(**context):
    data_processamento = context['data_interval_start']
    data_str = context['ds']  # formato YYYY-MM-DD
```

---

## 3. Mantenha DAGs leves e rápidas de parsear

O Scheduler lê os arquivos Python de DAG a cada 30 segundos. **Nunca coloque lógica pesada no nível do módulo** (fora de funções).

```python
# ❌ Errado — conexão ao banco ao parsear o arquivo (lento e perigoso)
import pandas as pd
df = pd.read_sql("SELECT * FROM config", engine)  # executa ao importar!

# ✅ Correto — conexão apenas dentro da função de tarefa
def carregar_config(**context):
    df = pd.read_sql("SELECT * FROM config", engine)  # executa só quando a task roda
```

---

## 4. Use `catchup=False` por padrão

```python
with DAG(
    dag_id='minha_dag',
    start_date=datetime(2020, 1, 1),  # Data no passado
    catchup=False,  # ← Não executa todas as datas passadas!
    schedule='@daily',
) as dag:
    ...
```

Sem `catchup=False`, o Airflow tentaria criar um DAG Run para cada dia desde 2020!

---

## 5. Use `default_args` para configurações comuns

```python
# ✅ Centralize configurações que se aplicam a todas as tarefas
default_args = {
    'owner': 'time-dados',
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'email_on_failure': True,
    'email': ['alerta@empresa.com'],
}

with DAG('minha_dag', default_args=default_args, ...) as dag:
    ...
```

---

## 6. Organize suas DAGs em pastas por domínio

```
dags/
├── financeiro/
│   ├── dag_fechamento_mensal.py
│   └── dag_relatorio_diario.py
├── marketing/
│   ├── dag_campanhas.py
│   └── dag_leads.py
├── operacoes/
│   └── dag_estoque.py
└── utils/
    └── helpers.py  ← funções compartilhadas
```

---

## 7. Use Tags para organizar na interface

```python
with DAG(
    dag_id='relatorio_vendas',
    tags=['financeiro', 'diario', 'producao'],  # filtros na UI
    ...
) as dag:
    ...
```

---

## 8. Nunca faça XCom de DataFrames grandes

```python
# ❌ Errado — passa DataFrame inteiro pelo XCom (banco pode explodir)
def processar(**context):
    df = pd.read_csv('/dados/enorme.csv')  # 500MB de dados
    return df  # ← XCom com 500MB!

# ✅ Correto — salva o arquivo, passa apenas o caminho
def processar(**context):
    df = pd.read_csv('/dados/enorme.csv')
    caminho_saida = f"/tmp/processado_{context['ds_nodash']}.parquet"
    df.to_parquet(caminho_saida)
    return caminho_saida  # ← XCom com apenas uma string
```

---

## 9. Trate os tempos de timeout

Sempre defina timeouts para evitar tarefas "travadas":

```python
from airflow.models.baseoperator import BaseOperator

tarefa = PythonOperator(
    task_id='processar',
    python_callable=minha_funcao,
    execution_timeout=timedelta(hours=2),  # ← falha após 2 horas
)

sensor = FileSensor(
    task_id='aguardar',
    filepath='/data/arquivo.csv',
    timeout=3600,  # ← falha após 1 hora
    poke_interval=60,
)
```

---

## 10. Use Pools para controlar paralelismo

Pools limitam o número de tarefas rodando em paralelo:

```python
# No Admin → Pools: criar pool 'banco_producao' com slots=5

tarefa = PythonOperator(
    task_id='query_pesada',
    python_callable=executar_query,
    pool='banco_producao',  # ← máximo 5 queries simultâneas neste banco
)
```

---

## 11. Documente suas DAGs

```python
with DAG(
    dag_id='pipeline_vendas',
    doc_md="""
    # Pipeline de Vendas

    ## O que faz
    Processa as vendas diárias e carrega no DW.

    ## Agendamento
    Roda todo dia às 06:00.

    ## Dependências
    Aguarda o fechamento do ERP (DAG: erp_fechamento).

    ## Responsável
    Time de Dados — dados@empresa.com
    """,
    ...
) as dag:
    ...
```

---

## 12. Escreva Testes para suas DAGs

```python
# tests/test_dag_integrity.py
def test_dag_carrega_sem_erros():
    """Verifica se a DAG pode ser importada sem erros."""
    from dags.pipeline_vendas import dag
    assert dag is not None

def test_dag_tem_retries():
    """Verifica se todas as tasks têm retry configurado."""
    from dags.pipeline_vendas import dag
    for task in dag.tasks:
        assert task.retries > 0, f"Task {task.task_id} sem retry!"
```

---

## Resumo de Regras de Ouro

| Regra | Por quê |
|---|---|
| DAGs idempotentes | Re-execuções seguras |
| Sem `datetime.now()` | Backfills funcionam corretamente |
| `catchup=False` | Não gera execuções acumuladas |
| XCom só para metadados | Não sobrecarrega o banco |
| Credenciais em Connections | Segurança e centralização |
| Tags em todas as DAGs | Organização na UI |
| Timeout em sensors | Evita tarefas travadas |
| Documentação nas DAGs | Facilita manutenção |
| Testes de integridade | Detecta erros antes de deployar |
