# Apache Airflow — Guia Completo Didático

> Do zero ao pipeline de produção: aprenda orquestração de dados com Apache Airflow de forma prática, comentada e explicativa.

---

## Sumário

- [Visão Geral](#visão-geral)
- [O que você vai aprender](#o-que-você-vai-aprender)
- [Arquitetura do Projeto](#arquitetura-do-projeto)
- [Estrutura de Pastas](#estrutura-de-pastas)
- [Tecnologias Utilizadas](#tecnologias-utilizadas)
- [Pré-requisitos](#pré-requisitos)
- [Como Instalar e Executar](#como-instalar-e-executar)
- [Roteiro de Estudos](#roteiro-de-estudos)
- [DAGs do Projeto](#dags-do-projeto)
- [Documentação Teórica](#documentação-teórica)
- [Como Testar](#como-testar)
- [Boas Práticas Aplicadas](#boas-práticas-aplicadas)
- [Possíveis Melhorias](#possíveis-melhorias)
- [Autor](#autor)

---

## Visão Geral

Este repositório é um **curso completo e prático sobre Apache Airflow**, organizado de forma progressiva: dos conceitos mais básicos até um pipeline ETL de produção completo.

Cada DAG é um módulo de aprendizado independente, com código 100% comentado, explicações inline e documentação teórica correspondente.

**Ideal para:**
- Engenheiros de dados aprendendo orquestração
- Analistas de dados migrando de scripts cron para pipelines gerenciados
- Times implementando Airflow pela primeira vez
- Qualquer pessoa que queira entender como pipelines de dados funcionam na prática

---

## O que você vai aprender

| Tópico | Arquivo de Estudo |
|--------|-------------------|
| Conceitos básicos e arquitetura | `docs/01_conceitos_basicos.md` |
| Componentes internos do Airflow | `docs/02_arquitetura.md` |
| Estrutura de uma DAG | `docs/03_dag_explained.md` |
| Operators (Python, Bash, Branch) | `docs/04_operators.md` |
| Sensors (File, HTTP, External) | `docs/05_sensors.md` |
| Hooks (Postgres, HTTP, S3) | `docs/06_hooks.md` |
| XComs (comunicação entre tasks) | `docs/07_xcoms.md` |
| Variables e Connections | `docs/08_variables_connections.md` |
| TaskFlow API (Airflow 2.0+) | `docs/09_taskflow_api.md` |
| Boas práticas de produção | `docs/10_boas_praticas.md` |

---

## Arquitetura do Projeto

```
┌──────────────────────────────────────────────────────────────┐
│                    Apache Airflow                            │
│                                                              │
│  ┌──────────────┐   ┌──────────────┐   ┌─────────────────┐ │
│  │  Webserver   │   │  Scheduler   │   │    Metastore    │ │
│  │  :8080       │◄──│              │──►│   PostgreSQL    │ │
│  └──────────────┘   └──────┬───────┘   └─────────────────┘ │
│                             │                                │
│                     ┌───────▼───────┐                       │
│                     │   Executor    │                       │
│                     │  (Local)      │                       │
│                     └───────┬───────┘                       │
│                             │ executa                       │
│              ┌──────────────┼──────────────┐               │
│         ┌────▼────┐   ┌─────▼────┐  ┌──────▼────┐        │
│         │  DAG 1  │   │  DAG 2   │  │   DAG N   │        │
│         └─────────┘   └──────────┘  └───────────┘        │
└──────────────────────────────────────────────────────────────┘

Fluxo de execução:
  Arquivo .py → Scheduler detecta → Cria DAG Run → Executor roda Tasks → Logs no Metastore
```

---

## Estrutura de Pastas

```
apache-airflow-didatico/
│
├── 📄 README.md                        ← Você está aqui
├── 📄 docker-compose.yml               ← Sobe o ambiente completo
├── 📄 requirements.txt                 ← Dependências Python
├── 📄 .env.example                     ← Template de variáveis de ambiente
├── 📄 .gitignore                       ← Arquivos ignorados pelo Git
│
├── 📁 docs/                            ← Documentação teórica por tópico
│   ├── 01_conceitos_basicos.md         ← O que é Airflow, DAG, Task, Operator
│   ├── 02_arquitetura.md               ← Webserver, Scheduler, Executor, Metastore
│   ├── 03_dag_explained.md             ← Anatomia de uma DAG, parâmetros, estados
│   ├── 04_operators.md                 ← PythonOperator, BashOperator, Branch
│   ├── 05_sensors.md                   ← FileSensor, HttpSensor, ExternalTaskSensor
│   ├── 06_hooks.md                     ← PostgresHook, HttpHook, S3Hook
│   ├── 07_xcoms.md                     ← Comunicação entre tasks
│   ├── 08_variables_connections.md     ← Configuração centralizada e segura
│   ├── 09_taskflow_api.md              ← Forma moderna (Airflow 2.0+)
│   └── 10_boas_praticas.md             ← Idempotência, segurança, performance
│
├── 📁 dags/                            ← Pipeline práticos comentados
│   ├── 01_basico/
│   │   ├── dag_hello_world.py          ← [INICIO] Primeira DAG: estrutura mínima
│   │   └── dag_sequencial.py           ← Padrões de dependência: seq/paralelo/misto
│   │
│   ├── 02_operators/
│   │   ├── dag_python_operator.py      ← PythonOperator com XCom e context
│   │   └── dag_branch_operator.py      ← Fluxo condicional com BranchPythonOperator
│   │
│   ├── 03_sensores/
│   │   └── dag_file_sensor.py          ← FileSensor: aguardar arquivo
│   │
│   ├── 04_xcoms/
│   │   └── dag_xcoms_exemplo.py        ← Push/pull manual e automático de XComs
│   │
│   ├── 05_taskflow/
│   │   └── dag_taskflow_api.py         ← @dag, @task, @task.branch
│   │
│   ├── 06_hooks/
│   │   └── dag_http_hook.py            ← HttpHook com Connection da API
│   │
│   ├── 07_variaveis_conexoes/
│   │   └── dag_variables_connections.py ← Variable.get() e uso de Connections
│   │
│   └── 08_projeto_real/
│       ├── dag_pipeline_etl.py         ← [AVANÇADO] ETL completo de vendas diárias
│       └── dag_custom_operator_uso.py  ← Usando o Operator customizado do plugin
│
├── 📁 plugins/
│   └── custom_operator.py             ← Como criar seu próprio Operator
│
├── 📁 tests/
│   └── test_dag_integrity.py          ← Testes de integridade das DAGs
│
└── 📁 scripts/
    └── setup.sh                        ← Script de setup automatizado
```

---

## Tecnologias Utilizadas

| Tecnologia | Versão | Papel no Projeto |
|---|---|---|
| **Apache Airflow** | 2.9.2 | Motor de orquestração de workflows |
| **Python** | 3.11+ | Linguagem das DAGs e lógica de negócio |
| **PostgreSQL** | 15 | Banco de metadados do Airflow |
| **Docker** | 24+ | Containerização do ambiente |
| **Docker Compose** | 2+ | Orquestração dos containers |
| **pytest** | 7.4+ | Testes de integridade das DAGs |

---

## Pré-requisitos

Você precisa ter instalado:

- **Docker Desktop** (inclui Docker e Docker Compose)
  - Windows/Mac: https://www.docker.com/get-started
  - Linux: `sudo apt install docker.io docker-compose`
- **Git** para clonar o repositório
- **4GB de RAM livre** mínimo para o Airflow rodar bem
- Porta **8080** disponível no seu computador

---

## Como Instalar e Executar

### Opção 1 — Script automático (Linux/Mac)

```bash
# 1. Clone o repositório
git clone https://github.com/Walterbiel/apache-airflow-didatico.git
cd apache-airflow-didatico

# 2. Dê permissão e execute o script de setup
chmod +x scripts/setup.sh
./scripts/setup.sh

# 3. Acesse a interface
# URL: http://localhost:8080
# Login: admin / Senha: admin
```

### Opção 2 — Passo a passo manual

```bash
# 1. Clone o repositório
git clone https://github.com/Walterbiel/apache-airflow-didatico.git
cd apache-airflow-didatico

# 2. Crie o arquivo de ambiente
cp .env.example .env

# 3. Crie as pastas necessárias
mkdir -p dags logs plugins

# 4. Inicialize o banco do Airflow (rode uma vez)
docker-compose up airflow-init

# 5. Suba os serviços
docker-compose up -d

# 6. Verifique se está tudo rodando
docker-compose ps

# 7. Acesse a interface
# http://localhost:8080  |  admin / admin
```

### Comandos úteis

```bash
# Ver status dos containers
docker-compose ps

# Ver logs em tempo real
docker-compose logs -f

# Ver logs de um serviço específico
docker-compose logs -f scheduler

# Parar todos os serviços
docker-compose down

# Parar e remover volumes (apaga dados!)
docker-compose down -v

# Reiniciar após mudanças no docker-compose
docker-compose restart

# Executar uma DAG manualmente via CLI
docker-compose exec scheduler airflow dags trigger 01_hello_world

# Listar todas as DAGs via CLI
docker-compose exec scheduler airflow dags list
```

---

## Roteiro de Estudos

Siga esta ordem para aprender progressivamente:

### Semana 1 — Fundamentos

```
📖 Leia: docs/01_conceitos_basicos.md
📖 Leia: docs/02_arquitetura.md
💻 Execute: dags/01_basico/dag_hello_world.py
💻 Execute: dags/01_basico/dag_sequencial.py
```

### Semana 2 — Operators e Fluxo

```
📖 Leia: docs/03_dag_explained.md
📖 Leia: docs/04_operators.md
💻 Execute: dags/02_operators/dag_python_operator.py
💻 Execute: dags/02_operators/dag_branch_operator.py
```

### Semana 3 — Sensors, Hooks e XComs

```
📖 Leia: docs/05_sensors.md
📖 Leia: docs/06_hooks.md
📖 Leia: docs/07_xcoms.md
💻 Execute: dags/03_sensores/dag_file_sensor.py
💻 Execute: dags/04_xcoms/dag_xcoms_exemplo.py
💻 Execute: dags/06_hooks/dag_http_hook.py
```

### Semana 4 — Configuração e TaskFlow

```
📖 Leia: docs/08_variables_connections.md
📖 Leia: docs/09_taskflow_api.md
💻 Execute: dags/07_variaveis_conexoes/dag_variables_connections.py
💻 Execute: dags/05_taskflow/dag_taskflow_api.py
```

### Semana 5 — Projeto Real e Boas Práticas

```
📖 Leia: docs/10_boas_praticas.md
💻 Execute: dags/08_projeto_real/dag_pipeline_etl.py
💻 Estude: plugins/custom_operator.py
💻 Execute: tests/test_dag_integrity.py
```

---

## DAGs do Projeto

### 01 — Hello World
**Arquivo:** `dags/01_basico/dag_hello_world.py`
- Estrutura mínima de uma DAG
- BashOperator, PythonOperator, EmptyOperator
- Dependência sequencial simples

### 02 — Padrões de Dependência
**Arquivo:** `dags/01_basico/dag_sequencial.py`
- Execução sequencial
- Execução paralela (fan-out)
- Convergência (fan-in)
- Pipeline misto ETL simulado

### 03 — PythonOperator Avançado
**Arquivo:** `dags/02_operators/dag_python_operator.py`
- `op_kwargs` para parâmetros customizados
- Acesso ao contexto de execução
- XCom automático via retorno
- Pipeline completo com 4 etapas

### 04 — Branch Operator
**Arquivo:** `dags/02_operators/dag_branch_operator.py`
- Roteamento condicional por volume de dados
- `TriggerRule.ONE_SUCCESS` para convergência
- Tasks marcadas como `skipped` vs `success`

### 05 — File Sensor
**Arquivo:** `dags/03_sensores/dag_file_sensor.py`
- `FileSensor` em modo `reschedule`
- `poke_interval` e `timeout`
- Fluxo completo: aguardar → processar → arquivar

### 06 — XComs em Profundidade
**Arquivo:** `dags/04_xcoms/dag_xcoms_exemplo.py`
- `xcom_push` manual com chaves customizadas
- `xcom_pull` de múltiplas tasks
- Boas práticas: XCom apenas para metadados

### 07 — TaskFlow API
**Arquivo:** `dags/05_taskflow/dag_taskflow_api.py`
- Decoradores `@dag` e `@task`
- `@task.branch` para condicionais
- `multiple_outputs=True`
- Passagem automática de dados

### 08 — HTTP Hook
**Arquivo:** `dags/06_hooks/dag_http_hook.py`
- `HttpHook` com Connection cadastrada
- Chamadas paralelas a endpoints diferentes
- Tratamento de erros e retry

### 09 — Variables e Connections
**Arquivo:** `dags/07_variaveis_conexoes/dag_variables_connections.py`
- `Variable.get()` com `default_var`
- `deserialize_json=True`
- Pipeline adaptável ao ambiente (dev/prod)

### 10 — Pipeline ETL Real
**Arquivo:** `dags/08_projeto_real/dag_pipeline_etl.py`
- Pipeline ETL completo de vendas diárias
- Validação de schema, transformação e cálculo de KPIs
- Geração de relatório final com métricas de negócio
- Uso de `multiple_outputs`, `trigger_rule` e `TaskFlow API`

---

## Documentação Teórica

Todos os tópicos teóricos estão em `docs/` com exemplos de código:

| Arquivo | Conteúdo |
|---|---|
| `01_conceitos_basicos.md` | DAG, Task, Operator, Scheduler, Executor |
| `02_arquitetura.md` | Webserver, Metastore, Workers, fluxo de execução |
| `03_dag_explained.md` | Anatomia, parâmetros, estados, dependências |
| `04_operators.md` | Action Operators, Transfer, templates Jinja2 |
| `05_sensors.md` | Poke vs Reschedule, timeout, soft_fail |
| `06_hooks.md` | Hooks disponíveis, vantagens sobre conexões diretas |
| `07_xcoms.md` | Push manual, pull de múltiplas tasks, limitações |
| `08_variables_connections.md` | Tipos de Connection, JSON variables, segurança |
| `09_taskflow_api.md` | Comparativo clássico vs TaskFlow, quando usar cada um |
| `10_boas_praticas.md` | 12 regras de ouro para Airflow em produção |

---

## Como Testar

### Testes de integridade das DAGs

```bash
# Instalar dependências de teste
pip install pytest apache-airflow

# Executar todos os testes
pytest tests/ -v

# Executar teste específico
pytest tests/test_dag_integrity.py::TestDagIntegrity::test_dag_ids_unicos -v

# Com relatório de cobertura
pytest tests/ -v --tb=short
```

### Teste manual via interface

1. Acesse `http://localhost:8080`
2. Na lista de DAGs, ative a DAG desejada (toggle)
3. Clique no ícone ▶ para disparar manualmente
4. Clique na DAG para ver o gráfico de execução
5. Clique em uma task para ver os logs

### Verificar DAGs via CLI

```bash
# Listar todas as DAGs
docker-compose exec scheduler airflow dags list

# Verificar erros de importação
docker-compose exec scheduler airflow dags list-import-errors

# Testar uma task específica (sem criar DAG Run)
docker-compose exec scheduler airflow tasks test 01_hello_world dizer_hello 2024-01-15
```

---

## Boas Práticas Aplicadas

Este projeto demonstra na prática as seguintes boas práticas:

| Prática | Onde ver |
|---|---|
| DAGs idempotentes | `dag_pipeline_etl.py` — DELETE antes de INSERT |
| Sem `datetime.now()` | Todos os arquivos usam `context['ds']` |
| `catchup=False` | Todas as DAGs |
| `default_args` centralizados | Todos os arquivos |
| Credenciais em Connections | `dag_http_hook.py`, `dag_variables_connections.py` |
| XCom apenas para metadados | `dag_xcoms_exemplo.py` — comentado |
| Timeout em sensors | `dag_file_sensor.py` — `timeout=14400` |
| Tags em todas as DAGs | Todas as DAGs |
| Documentação nas DAGs | `doc_md` em todas as DAGs |
| Testes de integridade | `tests/test_dag_integrity.py` |
| Custom Operators reutilizáveis | `plugins/custom_operator.py` |

---

## Possíveis Melhorias

Para evoluir este projeto:

- [ ] Adicionar `CeleryExecutor` com múltiplos workers no docker-compose
- [ ] Implementar `KubernetesExecutor` para ambiente cloud-native
- [ ] Adicionar integração com AWS S3 (usando `S3KeySensor` e `S3Hook`)
- [ ] Criar DAG com `SparkSubmitOperator` para processamento distribuído
- [ ] Implementar `SlackOperator` para notificações em tempo real
- [ ] Adicionar autenticação LDAP/OAuth no Webserver
- [ ] Configurar monitoramento com Prometheus e Grafana
- [ ] Adicionar testes unitários das funções de transformação
- [ ] Implementar DAG de monitoramento de saúde dos pipelines
- [ ] Criar exemplos com `DynamicTaskMapping` (Airflow 2.3+)

---

## Autor

**Walter Gonzaga**

| Canal | Link |
|-------|------|
| YouTube | [@gonzagadosdados](https://www.youtube.com/@gonzagadosdados) |
| Instagram | [@walter.codadados](https://www.instagram.com/walter.codadados) |
| LinkedIn | [walter-gonzaga](https://www.linkedin.com/in/walter-gonzaga) |
| GitHub | [Walterbiel](https://github.com/Walterbiel) |

---

> Se este projeto te ajudou, deixa uma ⭐ no repositório e compartilha com quem está aprendendo Airflow!
