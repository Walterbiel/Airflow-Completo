# 08 — Variables e Connections

## Variables (Variáveis)

### O que são?
Variables são **pares chave-valor armazenados no banco de metadados** do Airflow.

Use para guardar configurações que podem mudar entre ambientes (dev/prod) sem alterar o código.

### Criando Variables

**Via interface (Admin → Variables):**
```
Chave: caminho_dados
Valor: /data/producao/
```

**Via CLI:**
```bash
airflow variables set caminho_dados /data/producao/
airflow variables get caminho_dados
```

**Via código (para popular automaticamente):**
```python
from airflow.models import Variable
Variable.set("caminho_dados", "/data/producao/")
```

### Usando Variables no código

```python
from airflow.models import Variable

def minha_funcao():
    # Buscar uma variável (gera erro se não existir)
    caminho = Variable.get("caminho_dados")

    # Buscar com valor padrão (não gera erro se não existir)
    caminho = Variable.get("caminho_dados", default_var="/data/default/")

    # Buscar variável JSON (deserializa automaticamente)
    config = Variable.get("config_pipeline", deserialize_json=True)
    # config agora é um dicionário Python, não uma string

    print(f"Caminho: {caminho}")
    print(f"Config: {config}")
```

### Variables com JSON
Você pode armazenar objetos JSON complexos como variável:

```
Chave: config_pipeline
Valor: {"bucket": "meu-bucket", "tabela": "vendas", "retry": 3}
```

```python
config = Variable.get("config_pipeline", deserialize_json=True)
print(config["bucket"])   # meu-bucket
print(config["tabela"])   # vendas
```

### Variables em Templates
```python
tarefa = BashOperator(
    task_id='usar_variavel',
    bash_command="python processar.py --caminho {{ var.value.caminho_dados }}",
    # {{ var.value.NOME }} → valor da variável como string
    # {{ var.json.NOME }} → valor desserializado como JSON
)
```

---

## Connections (Conexões)

### O que são?
Connections são **configurações de acesso a sistemas externos** armazenadas de forma segura e criptografada no Airflow.

Centralizam credenciais de: bancos de dados, APIs, serviços em nuvem, FTP, etc.

### Campos de uma Connection

| Campo | Descrição | Exemplo |
|---|---|---|
| `Conn Id` | Identificador único | `postgres_producao` |
| `Conn Type` | Tipo de sistema | `Postgres` |
| `Host` | Endereço do servidor | `db.empresa.com` |
| `Schema` | Banco/schema padrão | `vendas` |
| `Login` | Usuário | `airflow_user` |
| `Password` | Senha (criptografada) | `senha_secreta` |
| `Port` | Porta | `5432` |
| `Extra` | Configurações extras (JSON) | `{"sslmode": "require"}` |

### Criando uma Connection

**Via interface (Admin → Connections):**
1. Clique em `+` (Add a new record)
2. Preencha os campos
3. Salve

**Via CLI:**
```bash
airflow connections add 'postgres_producao' \
    --conn-type 'postgres' \
    --conn-host 'db.empresa.com' \
    --conn-schema 'vendas' \
    --conn-login 'airflow_user' \
    --conn-password 'senha_secreta' \
    --conn-port '5432'
```

**Via variável de ambiente (ideal para Docker/Kubernetes):**
```bash
# Formato: AIRFLOW_CONN_[CONN_ID_EM_MAIUSCULAS]
export AIRFLOW_CONN_POSTGRES_PRODUCAO='postgresql://airflow_user:senha@db.empresa.com:5432/vendas'
```

### Usando Connections no código

```python
from airflow.providers.postgres.hooks.postgres import PostgresHook

def consultar_banco(**context):
    """
    O Hook busca automaticamente as credenciais pelo conn_id
    Você nunca vê a senha no código!
    """
    hook = PostgresHook(postgres_conn_id='postgres_producao')
    df = hook.get_pandas_df("SELECT * FROM vendas WHERE data = '{{ ds }}'")
    return len(df)
```

---

## Boas Práticas

### 1. Nunca coloque credenciais no código
```python
# ❌ Errado — senha no código
conn = psycopg2.connect(host='db.empresa.com', password='senha123')

# ✅ Correto — usar Connection do Airflow
hook = PostgresHook(postgres_conn_id='meu_banco')
```

### 2. Use Variables para configurações que mudam por ambiente
```python
# ✅ Config via Variable — fácil de mudar sem alterar código
env = Variable.get("ambiente", default_var="dev")
bucket = Variable.get(f"bucket_{env}")
```

### 3. Nomeie Connections de forma clara e consistente
```
# ✅ Bom
postgres_dw_producao
postgres_dw_homologacao
api_salesforce_prod
s3_dados_brutos

# ❌ Ruim
banco1
conn_teste
minha_conn
```

---

## Próximo Tópico
👉 [09 — TaskFlow API](09_taskflow_api.md)
