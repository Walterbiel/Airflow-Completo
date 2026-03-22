# 07 — XComs (Cross-Communication)

## O que são XComs?

XComs (**Cross-Communications**) é o mecanismo do Airflow para **passar dados entre tarefas**.

Por padrão, as tarefas no Airflow são **isoladas** — cada uma roda em seu próprio processo e não conhece o resultado das outras. O XCom é a ponte que conecta esse resultado.

---

## Como funciona?

1. Uma tarefa **faz push** (envia um valor para o XCom)
2. Outra tarefa **faz pull** (recupera esse valor do XCom)
3. Os dados são armazenados no **banco de metadados** do Airflow

---

## Limitações Importantes

> ⚠️ XComs são para **pequenas quantidades de dados** (metadados, IDs, caminhos de arquivo, contagens).
>
> **Não use XComs para passar DataFrames inteiros ou arquivos grandes!**
>
> O limite padrão para SQLite é 2GB, mas na prática use XComs apenas para strings, números e dicionários pequenos.

Para passar grandes volumes de dados entre tarefas, use:
- Salvar em arquivo → passar o caminho via XCom
- Salvar no S3 → passar o path via XCom
- Salvar no banco → passar o ID ou query via XCom

---

## XCom Push (Enviando dados)

### Forma 1 — Retorno automático da função
Quando uma função Python retorna um valor, ele é automaticamente salvo no XCom com a chave `return_value`.

```python
def extrair_dados(**context):
    """
    O valor retornado é automaticamente salvo no XCom.
    Chave padrão: 'return_value'
    """
    total_registros = 1500
    return total_registros  # ← salvo automaticamente no XCom
```

### Forma 2 — Push manual via context
```python
def extrair_dados(**context):
    """
    Usa xcom_push para salvar múltiplos valores com chaves customizadas.
    """
    task_instance = context['ti']  # 'ti' é o objeto TaskInstance

    # Push com chave customizada
    task_instance.xcom_push(key='total_linhas', value=1500)
    task_instance.xcom_push(key='arquivo', value='/data/vendas.csv')
    task_instance.xcom_push(key='status', value='ok')
```

---

## XCom Pull (Recebendo dados)

```python
def transformar_dados(**context):
    """
    Usa xcom_pull para recuperar valores de tarefas anteriores.
    """
    task_instance = context['ti']

    # Pegar o retorno padrão de outra tarefa
    total = task_instance.xcom_pull(
        task_ids='extrair_dados',       # task_id de quem enviou
        key='return_value'              # chave padrão
    )

    # Pegar um valor com chave customizada
    arquivo = task_instance.xcom_pull(
        task_ids='extrair_dados',
        key='arquivo'
    )

    # Pegar de múltiplas tarefas de uma vez
    resultados = task_instance.xcom_pull(
        task_ids=['task_a', 'task_b'],  # lista de task_ids
        key='return_value'
    )
    # resultados será uma lista: [valor_de_a, valor_de_b]

    print(f"Total de linhas a processar: {total}")
    print(f"Arquivo: {arquivo}")
```

---

## XCom com Templates Jinja2

Você pode usar XComs diretamente em parâmetros de templates:

```python
tarefa_bash = BashOperator(
    task_id='usar_resultado',
    # Pega o XCom da tarefa 'extrair' diretamente no template
    bash_command="echo 'Total: {{ ti.xcom_pull(task_ids=\"extrair\") }}'",
)
```

---

## Exemplo Completo — Pipeline com XCom

```python
def passo_1_extrai(**context):
    """Simula extração de dados. Retorna caminho do arquivo gerado."""
    caminho = f"/tmp/dados_{context['ds_nodash']}.csv"
    # ... lógica de extração ...
    return caminho  # XCom push automático

def passo_2_transforma(**context):
    """Recebe o caminho do arquivo e processa."""
    ti = context['ti']
    caminho = ti.xcom_pull(task_ids='extrair', key='return_value')
    print(f"Processando arquivo: {caminho}")
    return {'linhas_ok': 1200, 'linhas_erro': 50}  # XCom push automático

def passo_3_carrega(**context):
    """Recebe o resultado da transformação."""
    ti = context['ti']
    resultado = ti.xcom_pull(task_ids='transformar', key='return_value')
    print(f"Carregando {resultado['linhas_ok']} linhas válidas")
    print(f"Ignorando {resultado['linhas_erro']} linhas com erro")
```

---

## Visualizando XComs na Interface

Na interface do Airflow:
1. Vá na DAG desejada
2. Clique em um DAG Run
3. Clique em uma Task Instance
4. Clique na aba **XCom**
5. Veja todos os valores armazenados por aquela tarefa

Você também pode ver todos os XComs em: **Admin → XComs**

---

## Próximo Tópico
👉 [08 — Variables e Connections](08_variables_connections.md)
