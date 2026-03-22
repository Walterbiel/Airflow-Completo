# ==============================================================
# custom_operator.py
# ==============================================================
# Objetivo: Demonstrar como criar Operators customizados
# Conceitos ensinados:
#   - Herança de BaseOperator
#   - Método execute()
#   - template_fields para suporte a Jinja2
#   - Uso do Hook dentro de um Operator
# ==============================================================

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from typing import Optional
import logging

# Logger padrão do Airflow (aparece nos logs da task na interface)
logger = logging.getLogger(__name__)


class RelatorioVendasOperator(BaseOperator):
    """
    Operator customizado para geração de relatórios de vendas.

    Este operador demonstra como criar Operators personalizados
    reutilizáveis para lógica específica do seu negócio.

    Parâmetros:
        data_referencia (str): Data do relatório no formato YYYY-MM-DD.
                               Suporta templates Jinja2.
        caminho_saida (str): Caminho onde o relatório será salvo.
                             Suporta templates Jinja2.
        formato (str): Formato do relatório ('csv', 'json', 'txt').
                       Padrão: 'txt'.
        conn_id (str): ID da Connection para o banco de dados.

    Exemplo de uso:
        gerar_relatorio = RelatorioVendasOperator(
            task_id='gerar_relatorio',
            data_referencia='{{ ds }}',
            caminho_saida='/tmp/relatorio_{{ ds_nodash }}.txt',
            formato='txt',
        )
    """

    # template_fields: lista de atributos que suportam templates Jinja2
    # O Airflow renderiza automaticamente {{ ds }}, {{ ds_nodash }}, etc.
    # nesses campos antes de executar a task
    template_fields = ['data_referencia', 'caminho_saida']

    # ui_color: cor do operator na interface gráfica do Airflow
    ui_color = '#4CAF50'  # Verde

    @apply_defaults  # Aplica default_args automaticamente (padrão em Airflow 2.x)
    def __init__(
        self,
        data_referencia: str,
        caminho_saida: str,
        formato: str = 'txt',
        conn_id: Optional[str] = None,
        **kwargs,  # IMPORTANTE: sempre passe **kwargs para o __init__ do BaseOperator
    ):
        """
        Construtor do Operator.
        Sempre chame super().__init__(**kwargs) para passar parâmetros
        como task_id, retries, etc. para o BaseOperator.
        """
        super().__init__(**kwargs)

        # Armazena os parâmetros como atributos
        self.data_referencia = data_referencia
        self.caminho_saida = caminho_saida
        self.formato = formato
        self.conn_id = conn_id

    def execute(self, context: dict):
        """
        Método principal do Operator.

        É aqui que a lógica da task é executada.
        Este método é chamado pelo Airflow quando a task é disparada.

        Parâmetros:
            context (dict): Contexto do Airflow com variáveis como
                           ds, run_id, dag, task_instance, etc.

        Retorno:
            O valor retornado é salvo como XCom (key='return_value').
        """
        # Neste ponto, self.data_referencia já está renderizado:
        # Se você passou '{{ ds }}', agora é '2024-01-15'
        logger.info(f"Iniciando RelatorioVendasOperator")
        logger.info(f"Data de referência: {self.data_referencia}")
        logger.info(f"Caminho de saída: {self.caminho_saida}")
        logger.info(f"Formato: {self.formato}")

        # Acessa informações do contexto
        dag_run_id = context['run_id']
        task_id = context['task'].task_id

        # Simula busca de dados (em produção: usar Hook aqui)
        dados_vendas = self._buscar_dados_vendas(self.data_referencia)

        # Gera o relatório
        conteudo = self._formatar_relatorio(dados_vendas, self.formato)

        # Salva no caminho especificado
        with open(self.caminho_saida, 'w', encoding='utf-8') as f:
            f.write(conteudo)

        logger.info(f"Relatório gerado com sucesso: {self.caminho_saida}")

        return {
            'caminho': self.caminho_saida,
            'formato': self.formato,
            'data': self.data_referencia,
            'linhas': len(dados_vendas),
        }

    def _buscar_dados_vendas(self, data: str) -> list:
        """
        Método auxiliar para buscar dados de vendas.
        Em produção: usa um Hook para conectar ao banco.

        Exemplo com PostgresHook:
            hook = PostgresHook(postgres_conn_id=self.conn_id)
            return hook.get_records(
                f"SELECT produto, SUM(valor) FROM vendas WHERE data = '{data}' GROUP BY 1"
            )
        """
        # Dados simulados para demonstração
        return [
            ('Notebook Pro', 45000.00, 10),
            ('Mouse Gamer', 5400.00, 30),
            ('Teclado Mecânico', 10500.00, 30),
        ]

    def _formatar_relatorio(self, dados: list, formato: str) -> str:
        """Formata os dados no formato especificado."""
        if formato == 'txt':
            linhas = [f"RELATÓRIO DE VENDAS — {self.data_referencia}", "=" * 50]
            for produto, valor, qtd in dados:
                linhas.append(f"{produto:<25} Qtd: {qtd:>5}  Valor: R$ {valor:>12,.2f}")
            linhas.append("=" * 50)
            linhas.append(f"Total: R$ {sum(v for _, v, _ in dados):,.2f}")
            return '\n'.join(linhas)

        elif formato == 'csv':
            linhas = ['produto,valor,quantidade']
            for produto, valor, qtd in dados:
                linhas.append(f"{produto},{valor},{qtd}")
            return '\n'.join(linhas)

        elif formato == 'json':
            import json
            return json.dumps([
                {'produto': p, 'valor': v, 'quantidade': q}
                for p, v, q in dados
            ], indent=2, ensure_ascii=False)

        else:
            raise ValueError(f"Formato não suportado: {formato}. Use: txt, csv, json")
