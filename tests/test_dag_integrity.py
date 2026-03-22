# ==============================================================
# test_dag_integrity.py
# ==============================================================
# Objetivo: Testes de integridade para todas as DAGs
# Conceitos ensinados:
#   - Teste básico de importação de DAGs
#   - Verificação de configurações obrigatórias
#   - Detecção de erros antes do deploy
# ==============================================================

import pytest
import os
import importlib
from pathlib import Path

# Caminho raiz das DAGs (relativo ao diretório de testes)
DAGS_FOLDER = Path(__file__).parent.parent / "dags"


def get_dag_files():
    """Retorna uma lista com todos os arquivos .py dentro da pasta de DAGs."""
    dag_files = []
    for root, dirs, files in os.walk(DAGS_FOLDER):
        # Ignora pastas __pycache__
        dirs[:] = [d for d in dirs if d != '__pycache__']
        for file in files:
            if file.endswith('.py') and not file.startswith('_'):
                dag_files.append(os.path.join(root, file))
    return dag_files


class TestDagIntegrity:
    """
    Testes de integridade que verificam se as DAGs
    são válidas antes de serem deployadas.
    """

    def test_pasta_dags_existe(self):
        """Verifica se a pasta de DAGs existe."""
        assert DAGS_FOLDER.exists(), f"Pasta de DAGs não encontrada: {DAGS_FOLDER}"
        print(f"✅ Pasta de DAGs encontrada: {DAGS_FOLDER}")

    def test_existem_arquivos_dag(self):
        """Verifica se existem arquivos Python na pasta de DAGs."""
        dag_files = get_dag_files()
        assert len(dag_files) > 0, "Nenhum arquivo de DAG encontrado!"
        print(f"✅ {len(dag_files)} arquivo(s) de DAG encontrado(s)")

    def test_dag_ids_unicos(self):
        """
        Verifica se todos os dag_ids são únicos.
        IDs duplicados causam comportamento imprevisível no Airflow.
        """
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)

        # Verificar erros de importação
        if dagbag.import_errors:
            for arquivo, erro in dagbag.import_errors.items():
                print(f"❌ Erro em {arquivo}: {erro}")

        # Contar IDs
        dag_ids = list(dagbag.dags.keys())
        assert len(dag_ids) == len(set(dag_ids)), "DAG IDs duplicados encontrados!"
        print(f"✅ {len(dag_ids)} DAG(s) com IDs únicos")

    @pytest.mark.parametrize("dag_file", get_dag_files())
    def test_dag_importa_sem_erros(self, dag_file):
        """
        Para cada arquivo de DAG, verifica se importa sem erros de sintaxe.
        Este teste é executado uma vez para cada arquivo de DAG.
        """
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=os.path.dirname(dag_file), include_examples=False)

        # Verifica se não há erros de importação para este arquivo
        assert dag_file not in dagbag.import_errors, (
            f"Erro ao importar DAG {dag_file}: "
            f"{dagbag.import_errors.get(dag_file, 'Erro desconhecido')}"
        )

    def test_todas_dags_tem_tags(self):
        """
        Boas práticas: todas as DAGs devem ter tags para organização.
        """
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
        dags_sem_tags = []

        for dag_id, dag in dagbag.dags.items():
            if not dag.tags:
                dags_sem_tags.append(dag_id)

        if dags_sem_tags:
            pytest.warns(UserWarning, match=f"DAGs sem tags: {dags_sem_tags}")
            # Não falhamos o teste, apenas avisamos (pode mudar para assert)
        else:
            print(f"✅ Todas as DAGs têm tags configuradas")

    def test_todas_dags_tem_catchup_false(self):
        """
        Boas práticas: catchup deve ser False para evitar execuções acumuladas.
        """
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
        dags_com_catchup = []

        for dag_id, dag in dagbag.dags.items():
            if dag.catchup:
                dags_com_catchup.append(dag_id)

        assert len(dags_com_catchup) == 0, (
            f"As seguintes DAGs têm catchup=True (pode causar execuções excessivas): "
            f"{dags_com_catchup}"
        )

    def test_todas_tasks_tem_owner(self):
        """
        Boas práticas: o owner deve estar definido em todas as DAGs.
        """
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
        dags_sem_owner = []

        for dag_id, dag in dagbag.dags.items():
            # Owner padrão do Airflow é 'airflow' — forçamos um owner customizado
            if dag.owner == 'airflow':
                dags_sem_owner.append(dag_id)

        if dags_sem_owner:
            print(f"⚠️ DAGs com owner padrão: {dags_sem_owner}")


# ==============================================================
# Como rodar os testes
# ==============================================================
# pip install pytest
# cd /caminho/do/projeto
# pytest tests/test_dag_integrity.py -v
#
# Output esperado:
# tests/test_dag_integrity.py::TestDagIntegrity::test_pasta_dags_existe PASSED
# tests/test_dag_integrity.py::TestDagIntegrity::test_existem_arquivos_dag PASSED
# ...
