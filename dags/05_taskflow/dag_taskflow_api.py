# ==============================================================
# dag_taskflow_api.py
# ==============================================================
# Objetivo: Demonstrar a TaskFlow API moderna do Airflow 2.0+
# Conceitos ensinados:
#   - Decoradores @dag e @task
#   - Passagem automática de dados entre tasks (sem xcom_pull manual)
#   - @task.branch para lógica condicional
#   - multiple_outputs=True
#   - Mistura de TaskFlow com Operators clássicos
# ==============================================================

from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
from typing import Dict, List
import random


# ==============================================================
# DEFINIÇÃO DA DAG COM @dag
# O decorador @dag transforma a função em uma DAG
# ==============================================================
@dag(
    dag_id='05_taskflow_api_completo',
    description='TaskFlow API: forma moderna e limpa de escrever DAGs no Airflow 2.0+',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'walter',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    tags=['taskflow', 'moderno', 'decoradores', 'didatico'],
    doc_md="""
    # TaskFlow API

    ## Por que usar?
    - Menos código boilerplate
    - XComs gerenciados automaticamente
    - Código mais legível e Pythonico

    ## Como funciona
    O retorno de cada função vira automaticamente um XCom.
    Passar o retorno como parâmetro para outra função
    faz o pull automático do XCom.

    ## Fluxo desta DAG
    ```
    extrair_dados
          ↓
    validar_schema
          ↓
    branch_por_qualidade
         / \\
    alta  baixa
     \\   /
    consolidar
          ↓
    gerar_metricas
          ↓
    salvar_resultado
    ```
    """,
)
def pipeline_taskflow():
    """
    A docstring desta função aparece como descrição da DAG na interface.
    Todo o pipeline é definido dentro desta função.
    """

    # ----------------------------------------------------------
    # @task — Decorador que transforma função em Task
    # O task_id padrão é o nome da função
    # ----------------------------------------------------------

    @task(task_id='extrair_dados')
    def extrair() -> Dict:
        """
        Extrai dados de uma fonte simulada.
        O retorno é automaticamente salvo como XCom (key='return_value').
        """
        print("🔄 Iniciando extração de dados...")

        # Simula dados extraídos
        dados = {
            'registros': [
                {'id': 1, 'nome': 'Produto A', 'valor': 150.0, 'categoria': 'A'},
                {'id': 2, 'nome': 'Produto B', 'valor': -10.0, 'categoria': 'B'},  # inválido
                {'id': 3, 'nome': 'Produto C', 'valor': 300.0, 'categoria': 'A'},
                {'id': 4, 'nome': '', 'valor': 200.0, 'categoria': 'C'},           # nome vazio
                {'id': 5, 'nome': 'Produto E', 'valor': 500.0, 'categoria': 'B'},
            ],
            'fonte': 'API_CATALOGO',
            'timestamp': str(datetime.now()),
        }

        print(f"✅ {len(dados['registros'])} registros extraídos")
        return dados  # ← XCom push automático!


    @task(task_id='validar_schema', multiple_outputs=True)
    def validar(dados: Dict) -> Dict:
        """
        Valida o schema e qualidade dos dados.

        O parâmetro 'dados' recebe automaticamente o XCom da task 'extrair'.
        Não precisamos de xcom_pull!

        multiple_outputs=True desempacota o dict retornado em XComs separados:
        - xcom_pull(key='aprovados') → lista de registros válidos
        - xcom_pull(key='reprovados') → lista de registros inválidos
        - xcom_pull(key='percentual_qualidade') → float
        """
        registros = dados['registros']
        aprovados = []
        reprovados = []

        for r in registros:
            erros = []

            # Regra 1: valor não pode ser negativo
            if r['valor'] < 0:
                erros.append('valor_negativo')

            # Regra 2: nome não pode ser vazio
            if not r.get('nome'):
                erros.append('nome_vazio')

            if erros:
                r['erros'] = erros
                reprovados.append(r)
            else:
                aprovados.append(r)

        total = len(registros)
        percentual = round(len(aprovados) / total * 100, 2)

        print(f"📊 Validação concluída:")
        print(f"   ✅ Aprovados: {len(aprovados)}")
        print(f"   ❌ Reprovados: {len(reprovados)}")
        print(f"   📈 Qualidade: {percentual}%")

        # Com multiple_outputs=True, cada chave vira um XCom separado
        return {
            'aprovados': aprovados,
            'reprovados': reprovados,
            'percentual_qualidade': percentual,
        }


    @task.branch(task_id='branch_qualidade')
    def decidir_por_qualidade(percentual_qualidade: float) -> str:
        """
        @task.branch substitui o BranchPythonOperator.
        Retorna o task_id do próximo passo baseado na qualidade dos dados.
        """
        print(f"🔀 Qualidade dos dados: {percentual_qualidade}%")

        if percentual_qualidade >= 80:
            print("   → Qualidade ALTA: seguindo fluxo normal")
            return 'processar_qualidade_alta'
        else:
            print("   → Qualidade BAIXA: seguindo fluxo de tratamento")
            return 'processar_qualidade_baixa'


    @task(task_id='processar_qualidade_alta')
    def processar_alta(aprovados: List[Dict]) -> str:
        """Processamento normal para dados de alta qualidade."""
        print(f"⚡ Processamento rápido: {len(aprovados)} registros aprovados")
        total_valor = sum(r['valor'] for r in aprovados)
        print(f"   Valor total: R$ {total_valor:.2f}")
        return f"Alta qualidade: {len(aprovados)} registros, R$ {total_valor:.2f}"


    @task(task_id='processar_qualidade_baixa')
    def processar_baixa(aprovados: List[Dict]) -> str:
        """Processamento com tratamento extra para dados de baixa qualidade."""
        print(f"🔧 Processamento com tratamento: {len(aprovados)} registros aprovados")
        print("   Aplicando enriquecimento e correções adicionais...")
        total_valor = sum(r['valor'] for r in aprovados)
        return f"Baixa qualidade tratada: {len(aprovados)} registros, R$ {total_valor:.2f}"


    @task(
        task_id='salvar_resultado',
        trigger_rule=TriggerRule.ONE_SUCCESS,  # ← roda mesmo que alguns upstream sejam skipped
    )
    def salvar(resultado_alta: str = None, resultado_baixa: str = None) -> str:
        """
        Salva o resultado final independentemente do branch escolhido.
        trigger_rule=ONE_SUCCESS garante que roda mesmo com branches skipped.
        """
        resultado_final = resultado_alta or resultado_baixa
        print(f"\n✅ PIPELINE CONCLUÍDO")
        print(f"   Resultado: {resultado_final}")
        return resultado_final


    # ----------------------------------------------------------
    # INSTANCIAR E CONECTAR AS TASKS
    # Na TaskFlow API, você chama as funções e passa os retornos
    # O Airflow entende automaticamente as dependências
    # ----------------------------------------------------------

    # Chama extrair() → retorna dict → passa para validar()
    dados_brutos = extrair()

    # validar() recebe os dados e retorna com multiple_outputs
    resultado_validacao = validar(dados_brutos)

    # O branch recebe apenas o percentual (uma chave do multiple_outputs)
    branch = decidir_por_qualidade(resultado_validacao['percentual_qualidade'])

    # Cada caminho do branch recebe os aprovados
    res_alta = processar_alta(resultado_validacao['aprovados'])
    res_baixa = processar_baixa(resultado_validacao['aprovados'])

    # Branch conecta para os dois caminhos possíveis
    branch >> [res_alta, res_baixa]

    # O resultado final aguarda qualquer um dos caminhos
    salvar(resultado_alta=res_alta, resultado_baixa=res_baixa)


# IMPORTANTE: É preciso instanciar a DAG chamando a função!
dag_instancia = pipeline_taskflow()
