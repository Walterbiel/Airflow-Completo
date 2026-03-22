# 02 — Arquitetura do Apache Airflow

## Visão Geral dos Componentes

O Airflow é composto por 5 componentes principais que trabalham em conjunto:

---

## 1. Webserver

**O que faz:**
- Serve a interface gráfica (UI) do Airflow
- Permite visualizar DAGs, execuções, logs e status
- Permite acionar DAGs manualmente, pausar, ativar e monitorar
- Expõe a REST API do Airflow

**Porta padrão:** `8080`

**Tecnologia:** Flask (Python)

---

## 2. Scheduler

**O que faz:**
- Lê os arquivos `.py` da pasta de DAGs
- Verifica quais DAGs devem ser executadas (baseado no `schedule`)
- Cria "DAG Runs" e "Task Instances" no metastore
- Envia tarefas ao Executor quando estão prontas

**Analogia:** é como um gerente que olha o calendário e diz "está na hora de iniciar este processo".

---

## 3. Executor

**O que faz:**
- Recebe as tarefas do Scheduler
- Decide como e onde executar cada tarefa

**Tipos de Executor:**

| Executor | Uso | Paralelismo |
|---|---|---|
| `SequentialExecutor` | Desenvolvimento simples | 1 tarefa por vez |
| `LocalExecutor` | Desenvolvimento/pequeno prod | N tarefas em paralelo na mesma máquina |
| `CeleryExecutor` | Produção escalável | N workers distribuídos |
| `KubernetesExecutor` | Produção cloud-native | Cada tarefa = 1 Pod |
| `CeleryKubernetesExecutor` | Híbrido | Combina os dois |

---

## 4. Metastore (Banco de Dados)

**O que faz:**
- Armazena todos os metadados do Airflow
- Registra: DAG runs, task instances, logs, usuários, conexões, variáveis, XComs

**Bancos suportados:**
- SQLite (só para desenvolvimento — não suporta paralelismo)
- PostgreSQL ✅ (recomendado para produção)
- MySQL ✅ (suportado para produção)

---

## 5. Workers

**O que faz:**
- Executam de fato o código das tarefas
- No `LocalExecutor`, são processos/threads na mesma máquina
- No `CeleryExecutor`, são processos em máquinas separadas

---

## Fluxo Completo de Execução

```
1. Você escreve uma DAG em Python e salva em /dags/minha_dag.py

2. O Scheduler detecta o novo arquivo e parseia a DAG

3. O Scheduler verifica: "está na hora de executar esta DAG?"
   - Sim: cria um DAG Run e Task Instances no Metastore
   - Não: aguarda

4. As Tasks com dependências satisfeitas ficam em estado "Queued"

5. O Executor pega as Tasks "Queued" e as envia para Workers

6. Os Workers executam o código Python da tarefa

7. O resultado (sucesso/falha) é gravado no Metastore

8. O Scheduler verifica se a próxima task pode iniciar

9. O Webserver exibe o estado atualizado em tempo real
```

---

## Diagrama de Comunicação

```
┌──────────────────────────────────────────────────────┐
│                      Airflow                         │
│                                                      │
│  ┌──────────┐    ┌──────────┐    ┌──────────────┐  │
│  │Webserver │    │Scheduler │    │   Metastore  │  │
│  │  :8080   │◄───│          │───▶│  PostgreSQL  │  │
│  └──────────┘    └────┬─────┘    └──────────────┘  │
│                        │                             │
│                   ┌────▼─────┐                      │
│                   │ Executor │                      │
│                   └────┬─────┘                      │
│                        │                             │
│            ┌───────────┼───────────┐               │
│       ┌────▼───┐  ┌────▼───┐ ┌────▼───┐           │
│       │Worker 1│  │Worker 2│ │Worker N│           │
│       └────────┘  └────────┘ └────────┘           │
└──────────────────────────────────────────────────────┘
```

---

## Pasta de DAGs

Por padrão, o Airflow lê arquivos `.py` da pasta configurada em `dags_folder`.

O Scheduler faz isso em intervalos regulares (padrão: 30 segundos). Se você adicionar uma DAG nova, pode levar até 30 segundos para aparecer na UI.

```
/opt/airflow/dags/        ← dentro do container Docker
./dags/                   ← no seu computador (montado via volume)
    ├── minha_dag.py
    ├── outra_dag.py
    └── subpasta/
        └── dag_especifica.py
```

---

## Próximo Tópico
👉 [03 — DAGs Explicadas](03_dag_explained.md)
