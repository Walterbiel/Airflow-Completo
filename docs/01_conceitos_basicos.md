# 01 — Conceitos Básicos do Apache Airflow

## O que é o Apache Airflow?

O **Apache Airflow** é uma plataforma de orquestração de workflows (fluxos de trabalho) criada pelo Airbnb em 2014 e doada à Apache Software Foundation em 2016.

Em termos simples: ele é um **agendador inteligente de tarefas** que permite criar, monitorar e gerenciar pipelines de dados de forma visual e programática.

---

## Por que usar o Airflow?

| Problema sem Airflow | Solução com Airflow |
|---|---|
| Scripts agendados por cron sem visibilidade | Interface visual com logs e status em tempo real |
| Dependências entre scripts difíceis de gerenciar | Dependências declaradas explicitamente em DAGs |
| Falhas silenciosas sem notificação | Alertas automáticos por e-mail ou Slack |
| Re-execução manual em caso de falha | Retry automático configurável |
| Sem histórico de execuções | Histórico completo no banco de metadados |

---

## Principais Conceitos

### DAG (Directed Acyclic Graph)
- É o **coração do Airflow**
- Representa um pipeline completo
- Define quais tarefas existem e em que ordem devem rodar
- **Directed**: as setas têm direção (A → B significa que B depende de A)
- **Acyclic**: não pode ter ciclos (A → B → A é proibido)

```
[Extrai Dados] → [Transforma] → [Carrega no BD] → [Envia Relatório]
```

### Task (Tarefa)
- É uma **unidade de trabalho** dentro de uma DAG
- Cada tarefa faz uma coisa específica
- Pode ser: executar Python, rodar SQL, chamar uma API, esperar um arquivo, etc.

### Operator
- É o **tipo de tarefa**
- Define o que a tarefa vai fazer
- Exemplos: `PythonOperator`, `BashOperator`, `SQLExecuteQueryOperator`

### Scheduler
- Componente que **monitora as DAGs** e as dispara conforme o agendamento
- Verifica constantemente se alguma DAG deve ser executada

### Webserver
- Interface gráfica onde você visualiza e controla suas DAGs
- Acesso em `http://localhost:8080`

### Executor
- Decide **como** as tarefas são executadas (localmente, em paralelo, em Kubernetes, etc.)
- `LocalExecutor` — executa na mesma máquina, em paralelo
- `CeleryExecutor` — distribui tarefas em múltiplos workers
- `KubernetesExecutor` — cada tarefa vira um Pod no Kubernetes

### Metastore (Banco de Dados)
- Banco de dados onde o Airflow armazena: DAG runs, logs, conexões, variáveis
- Por padrão SQLite (desenvolvimento) ou PostgreSQL (produção)

---

## Arquitetura Simplificada

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Usuário   │────▶│  Webserver  │────▶│  Metastore  │
└─────────────┘     └─────────────┘     └─────────────┘
                                               ▲
                    ┌─────────────┐            │
                    │  Scheduler  │────────────┘
                    └──────┬──────┘
                           │ dispara tarefas
                    ┌──────▼──────┐
                    │  Executor   │
                    └──────┬──────┘
                           │ executa
                    ┌──────▼──────┐
                    │   Workers   │
                    └─────────────┘
```

---

## Ciclo de Vida de uma DAG Run

```
Agendado (Scheduled)
       ↓
Enfileirado (Queued)
       ↓
Rodando (Running)
       ↓
Sucesso (Success) ou Falha (Failed)
```

---

## Próximo Tópico
👉 [02 — Arquitetura Detalhada](02_arquitetura.md)
