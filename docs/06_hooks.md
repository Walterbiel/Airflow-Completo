# 06 — Hooks

## O que são Hooks?

Hooks são **interfaces de comunicação com sistemas externos**.

Enquanto Operators definem **o que fazer**, Hooks definem **como se conectar** a bancos de dados, APIs, serviços em nuvem, etc.

Operators geralmente usam Hooks internamente. Você também pode usar Hooks diretamente dentro de um `PythonOperator` para ter mais controle.

---

## Analogia

```
Operator  = o trabalhador (sabe o que fazer)
Hook      = a ferramenta (sabe como se conectar)
Connection = as credenciais (usuário, senha, host)
```

---

## Hooks mais Comuns

| Hook | Para se conectar a |
|---|---|
| `PostgresHook` | PostgreSQL |
| `MySqlHook` | MySQL |
| `S3Hook` | AWS S3 |
| `HttpHook` | APIs REST |
| `GCSHook` | Google Cloud Storage |
| `BigQueryHook` | Google BigQuery |
| `SlackHook` | Slack |
| `FTPHook` | Servidor FTP |

---

## PostgresHook — Exemplo Prático

```python
from airflow.providers.postgres.hooks.postgres import PostgresHook

def consultar_banco(**context):
    """
    Usa o PostgresHook para executar uma query e retornar resultado.
    A Connection 'postgres_producao' deve estar cadastrada no Airflow.
    """
    # Cria o hook apontando para uma Connection cadastrada no Airflow
    hook = PostgresHook(postgres_conn_id='postgres_producao')

    # Executa uma query SQL e retorna como lista de tuplas
    registros = hook.get_records("SELECT id, nome FROM clientes LIMIT 10")

    # Também podemos pegar como DataFrame do pandas
    df = hook.get_pandas_df("SELECT * FROM vendas WHERE data = '{{ ds }}'")

    # Executar INSERT/UPDATE/DELETE
    hook.run("UPDATE tabela SET processado = true WHERE data = '{{ ds }}'")

    print(f"Total de registros: {len(registros)}")
    return len(registros)
```

---

## HttpHook — Exemplo Prático

```python
from airflow.providers.http.hooks.http import HttpHook

def chamar_api(**context):
    """
    Usa o HttpHook para fazer requisições HTTP.
    A Connection 'minha_api_rest' deve ter a URL base cadastrada.
    """
    # Cria o hook apontando para uma Connection do tipo HTTP
    hook = HttpHook(
        http_conn_id='minha_api_rest',
        method='GET'
    )

    # Faz a requisição para o endpoint especificado
    # A URL final será: [URL da Connection]/api/v1/dados
    response = hook.run(
        endpoint='/api/v1/dados',
        data={'data': context['ds']},    # parâmetros da query string
        headers={'Authorization': 'Bearer token_aqui'},
        extra_options={'timeout': 30}    # timeout de 30 segundos
    )

    # Processa a resposta
    dados = response.json()
    print(f"Dados recebidos: {len(dados)} registros")
    return dados
```

---

## S3Hook — Exemplo Prático

```python
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

def processar_s3(**context):
    """
    Usa o S3Hook para interagir com o AWS S3.
    """
    # Cria o hook com as credenciais AWS cadastradas no Airflow
    hook = S3Hook(aws_conn_id='aws_producao')

    # Verificar se arquivo existe
    existe = hook.check_for_key(
        key='dados/vendas_{{ ds_nodash }}.csv',
        bucket_name='meu-bucket-dados'
    )

    if existe:
        # Fazer download do arquivo
        hook.download_file(
            key='dados/vendas.csv',
            bucket_name='meu-bucket-dados',
            local_path='/tmp/vendas.csv'
        )

    # Fazer upload de arquivo
    hook.load_file(
        filename='/tmp/resultado.csv',
        key='resultados/resultado_{{ ds_nodash }}.csv',
        bucket_name='meu-bucket-dados',
        replace=True  # sobrescreve se já existir
    )
```

---

## Por que usar Hooks ao invés de bibliotecas diretas?

**Sem Hook:**
```python
import psycopg2
conn = psycopg2.connect(
    host='meu-server',
    user='admin',
    password='senha123',  # ← credencial no código! Inseguro!
)
```

**Com Hook:**
```python
hook = PostgresHook(postgres_conn_id='meu_banco')
# Credenciais armazenadas com segurança no metastore do Airflow
# Criptografadas com Fernet Key
```

Vantagens dos Hooks:
- Credenciais centralizadas e criptografadas
- Sem senhas no código fonte
- Fácil de trocar credenciais sem alterar código
- Reutilização entre DAGs

---

## Próximo Tópico
👉 [07 — XComs](07_xcoms.md)
