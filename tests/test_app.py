"""Testes da interface com o executor de testes do próprio Streamlit (sem navegador).
Pulados se o Streamlit não estiver instalado."""
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = str(Path(__file__).resolve().parent.parent / "app.py")


@pytest.fixture
def config_file(tmp_path, monkeypatch):
    """Arquivo de configuração só deste teste (a configuração real do usuário nunca é lida)."""
    import settings_store
    arquivo = tmp_path / "configuracao.toml"
    monkeypatch.setenv(settings_store.ENV_VAR, str(arquivo))
    monkeypatch.setattr(settings_store, "LEGACY_FILE", tmp_path / "legado.json")
    return arquivo


@pytest.fixture
def novo_app(config_file, tmp_path, monkeypatch):
    import session_hub
    monkeypatch.setenv("SQS_PLAIN_EDITOR", "1")
    # sem credenciais AWS de verdade: as chamadas falham na hora, em vez de tentar a rede
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
                "AWS_DEFAULT_PROFILE", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws_config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "aws_credentials"))
    session_hub.HUB.reset()

    def criar():
        at = AppTest.from_file(APP, default_timeout=30)
        at.run()
        assert not at.exception, at.exception
        return at
    return criar


@pytest.fixture
def app(novo_app):
    return novo_app()


def _botao(at, texto):
    return next(b for b in at.button if texto in b.label)


def _motor_falso(monkeypatch, resultado=None, chamadas=None):
    """Troca o Spark local por um motor que só registra o código recebido."""
    import engines
    resultado = resultado or {"ok": True, "columns": [], "rows": [], "log": []}
    chamadas = chamadas if chamadas is not None else []

    class Motor:
        kind = "local"
        session_id = "local"

        def __init__(self, instance=None, account=None):
            self.instance = instance

        def session_status(self, *a):
            return "READY"

        def ensure_session(self, on_status=None, on_created=None):
            return "local"

        def cancel_statement(self, *a, **k):
            return False

        def stop(self, *a):
            pass

        def run(self, code, on_status=None, **k):
            compile(code, "<gerado>", "exec")
            chamadas.append(code)
            return dict(resultado)

    monkeypatch.setattr(engines, "LocalSparkEngine", Motor)
    return chamadas


# --------------------------------------------------------------------------- tela e execução
def test_tela_abre_sem_erros(app):
    assert any("Spark Query Studio" in m.value for m in app.markdown)
    assert app.text_area[0].value.startswith("SELECT")


def test_query_vazia_mostra_erro(app):
    app.text_area[0].set_value("   ")
    _botao(app, "Executar").click().run()
    assert not app.exception
    assert any("vazia" in e.value for e in app.error)


def test_executa_com_motor_falso(app, monkeypatch):
    _motor_falso(monkeypatch, {"ok": True, "elapsed": 0.1, "log": ["view x <- y"],
                               "columns": [{"name": "id", "type": "int"}, {"name": "id", "type": "int"}],
                               "rows": [[1, 2], [3, 4]]})
    app.session_state["engine_kind"] = "local"
    downloads_antes = len(app.get("download_button"))
    app.text_area[0].set_value("SELECT 1 AS id, 2 AS id")
    _botao(app, "Executar").click().run()

    assert not app.exception, app.exception
    assert not app.error, [e.value for e in app.error]
    tabelas = [d.value for d in app.dataframe]
    resultado_df = next(df for df in tabelas if list(df.columns) == ["id", "id_2"])  # nomes repetidos ganham sufixo
    assert len(resultado_df) == 2
    # Exportar CSV + dicionário de dados em CSV e JSON (aba Metadados)
    assert len(app.get("download_button")) == downloads_antes + 3
    assert any(s.label == "Formato do CSV" for s in app.selectbox)


def test_bloqueia_base_fora_da_orquestracao(app, monkeypatch):
    chamadas = _motor_falso(monkeypatch)
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value("SELECT * FROM minha_view JOIN db.nao_declarada x ON 1=1").run()
    assert any("db.nao_declarada" in c.value for c in app.caption)       # aviso já na digitação

    _botao(app, "Executar").click().run()
    assert not app.exception
    assert any("`db.nao_declarada`" in e.value and "não está na orquestração" in e.value for e in app.error)
    assert chamadas == []                                                # nada foi enviado ao cluster


def test_desligar_a_conferencia_libera_a_execucao(app, monkeypatch):
    chamadas = _motor_falso(monkeypatch)
    app.session_state["engine_kind"] = "local"
    next(c for c in app.checkbox if "orquestração" in c.label).uncheck().run()
    app.text_area[0].set_value("SELECT * FROM db.nao_declarada").run()
    _botao(app, "Executar").click().run()
    assert len(chamadas) == 1


def test_erro_de_tabela_do_spark_vira_mensagem_clara(app, monkeypatch):
    _motor_falso(monkeypatch, {"ok": False, "log": [], "traceback": "...",
                               "error": "AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view "
                                        "`db`.`sumida` cannot be found."})
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value("SELECT * FROM minha_view").run()
    _botao(app, "Executar").click().run()
    assert any("`db.sumida`" in e.value and "orquestração" in e.value for e in app.error)


def test_erro_do_spark_vem_resumido_com_dica(app, monkeypatch):
    erro = ("Py4JJavaError: An error occurred while calling o120.showString.\n"
            ": java.nio.file.AccessDeniedException: s3://bucket-da-outra-conta/vendas/part-0.parquet: "
            "Access Denied (Service: Amazon S3; Status Code: 403; Error Code: AccessDenied)\n"
            "\tat org.apache.hadoop.fs.s3a.S3AUtils.translateException(S3AUtils.java:255)\n")
    _motor_falso(monkeypatch, {"ok": False, "log": [], "traceback": "Traceback ...", "error": erro})
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value("SELECT * FROM minha_view").run()
    _botao(app, "Executar").click().run()
    assert any("Acesso negado ao S3" in e.value for e in app.error)
    assert any("Lake Formation" in i.value for i in app.info)
    resumo = [c.value for c in app.code]
    assert any("AccessDeniedException" in c and "S3AUtils" not in c for c in resumo)     # sem a pilha do Java


_COLUNAS = [f"col_{i}" for i in range(140)] + ["doc"]
_ERRO_COLUNA = ("AnalysisException: Column 'doc_str' does not exist. Did you mean one of the following? ["
                + ", ".join(f"minha_view.{c}" for c in _COLUNAS) + "]; line 3 pos 2;\n'Project ['doc_str]\n")
_QUERY_COLUNA = "SET x = 1;\nSELECT doc,\n  col_1,\n  doc_str, nome_str\nFROM minha_view"


def _resultado_coluna(**extra):
    return dict({"ok": False, "log": [], "traceback": "Traceback ...", "error": _ERRO_COLUNA, "statement": 1,
                 "inputs": [{"alias": "minha_view", "kind": "catalog", "source": "meu_database.minha_tabela",
                             "read": "nativa", "columns": _COLUNAS, "catalog": _COLUNAS}]}, **extra)


def test_erro_de_coluna_aponta_a_linha_e_o_motivo(app, monkeypatch):
    usuario = {"minha_view": {"source": "meu_database.minha_tabela", "columns": _COLUNAS + ["doc_str", "nome_str"]}}
    _motor_falso(monkeypatch, _resultado_coluna(user_catalog=usuario))
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value(_QUERY_COLUNA).run()
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    assert [e.value for e in app.error] == ["**A role da sessão não enxerga a coluna `doc_str`**"]
    assert any("linha 4, coluna 3 (comando 2 de 2)" in m.value for m in app.markdown)
    trecho = next(c.value for c in app.code if "^" in c.value)
    assert trecho == "3 |   col_1,\n4 |   doc_str, nome_str\n  |   ^^^^^^^"
    causa = app.info[0].value
    assert "Lake Formation" in causa and "`doc_str`, `nome_str`" in causa
    assert any("`minha_view` (`meu_database.minha_tabela`, 141 colunas)" in c.value for c in app.caption)
    assert not any("col_139" in c.value for c in app.code if "^" not in c.value and "Traceback" not in c.value)


def test_erro_de_coluna_no_glue_confere_o_catalogo_do_seu_usuario(app, monkeypatch):
    import column_errors
    import engines
    import session_hub
    monkeypatch.setattr(engines.GlueSessionEngine, "session_status", lambda self, *a: "READY")
    monkeypatch.setattr(session_hub.HUB, "run", lambda engine, code, on_status=None, **k: _resultado_coluna())
    pedidos = []

    def catalogo(glue, inputs, default_database="", budget_s=8.0):
        pedidos.append([i.alias for i in inputs])
        return {"minha_view": {"source": "meu_database.minha_tabela", "columns": _COLUNAS + ["doc_str"]}}
    monkeypatch.setattr(column_errors, "user_catalog_columns", catalogo)
    app.session_state["engine_kind"] = "glue"
    app.run()
    app.text_area[0].set_value(_QUERY_COLUNA).run()
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    assert pedidos == [["minha_view"]]
    assert any("A role da sessão não enxerga a coluna `doc_str`" in e.value for e in app.error)


def test_erro_de_sintaxe_aponta_a_linha_da_query(app, monkeypatch):
    # o comando começa no comentário (linha 2 do editor): a linha 4 dele é a linha 5 do editor
    erro = ("ParseException: \n[PARSE_SYNTAX_ERROR] Syntax error at or near 'FROM'.(line 4, pos 0)\n\n== SQL ==\n"
            "-- minha query\n\nSELECT a,\nFROM minha_view\n^^^\n")
    _motor_falso(monkeypatch, {"ok": False, "log": [], "traceback": "", "error": erro, "statement": 0})
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value("\n-- minha query\n\nSELECT a,\nFROM minha_view").run()
    _botao(app, "Executar").click().run()
    assert any("Erro de sintaxe" in e.value for e in app.error)
    assert any("linha 5, coluna 1" in m.value for m in app.markdown)
    assert any(c.value == "4 | SELECT a,\n5 | FROM minha_view\n  | ^" for c in app.code)
    assert not any("== SQL ==" in c.value for c in app.code)       # a linha já aparece com o número do editor


def test_unresolved_operator_aponta_a_linha_e_a_cte(app, monkeypatch):
    sql = ("WITH base AS (\n  SELECT id,\n    CASE WHEN regiao IS NULL THEN '00' ELSE regiao END AS regiao\n"
           "  FROM minha_view\n)\nSELECT id FROM minha_view")
    erro = "AnalysisException: unresolved operator 'Project [id#1, CASE WHEN isnull('regiao) THEN 00 ELSE 'regiao END AS regiao#9];"
    _motor_falso(monkeypatch, {"ok": False, "log": [], "traceback": "", "error": erro, "statement": 0,
                               "inputs": [{"alias": "minha_view", "kind": "catalog", "read": "nativa",
                                           "source": "meu_database.minha_tabela", "columns": ["id", "valor"],
                                           "catalog": ["id", "valor"]}]})
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value(sql).run()
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    assert [e.value for e in app.error] == ["**A coluna `regiao` não existe**"]
    assert any("linha 3, coluna 15" in m.value for m in app.markdown)       # o Spark 3.3 não diz: vem da query
    assert any(c.value.endswith("\n  | " + " " * 14 + "^^^^^^") for c in app.code)
    assert "que a query final não usa" in app.info[0].value


def test_marcacao_do_erro_no_editor():
    from ui.query import _aceita_marcacao
    from ui.results import error_annotations
    res = _resultado_coluna(origem={"sql": _QUERY_COLUNA, "orch": None, "engine": "local"})
    [marca] = error_annotations(res, _QUERY_COLUNA)
    assert (marca["row"], marca["column"], marca["type"]) == (3, 2, "error")
    assert marca["text"] == "A coluna doc_str não existe"                 # o detalhe fica no Passo 3
    assert error_annotations(res, _QUERY_COLUNA + " ") == []          # a query mudou: a marcação sai
    assert error_annotations(dict(res, ok=True), _QUERY_COLUNA) == []
    assert _aceita_marcacao(lambda value="", annotations=None, key=None: value)
    assert not _aceita_marcacao(lambda value="", key=None: value)        # streamlit-ace antigo: não passa o argumento


def test_botoes_de_orquestracao_e_athena(app):
    rotulos = [b.label for b in app.button]
    assert any("Importar query do Athena" in r for r in rotulos)
    assert any("Abrir orquestração" in r for r in rotulos)


def test_limpar(app):
    _botao(app, "Limpar").click().run()
    assert app.text_area[0].value == ""


def test_modo_somente_leitura_bloqueia_comando_que_grava(app, monkeypatch):
    chamadas = _motor_falso(monkeypatch)
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value("INSERT INTO db.destino SELECT * FROM minha_view").run()
    assert any("somente leitura" in c.value for c in app.caption)
    _botao(app, "Executar").click().run()
    assert not app.exception
    assert any("grava ou altera dados" in e.value for e in app.error)
    assert chamadas == []


def test_liberar_escrita_permite_executar(app, monkeypatch):
    chamadas = _motor_falso(monkeypatch)
    app.session_state["engine_kind"] = "local"
    next(c for c in app.checkbox if "gravam ou alteram" in c.label).check().run()
    app.text_area[0].set_value("INSERT INTO db.destino SELECT * FROM minha_view").run()
    _botao(app, "Executar").click().run()
    assert len(chamadas) == 1


def test_perfil_aws_inexistente_nao_derruba_a_tela(app):
    from engines import AwsAccount
    app.session_state["account"] = AwsAccount(region="sa-east-1", auth_mode="profile",
                                              profile="perfil_que_nao_existe_sqs")
    app.session_state["engine_kind"] = "glue"
    app.run()
    assert not app.exception, app.exception
    assert any("Configuração" in e.value for e in app.error)


def test_glue_6_avisa_do_modo_ansi(app):
    app.session_state["engine_kind"] = "glue"
    app.run()
    next(s for s in app.selectbox if s.label == "Versão do Glue").set_value("6.0").run()
    assert any("ANSI" in c.value for c in app.caption)


# --------------------------------------------------------------------------- sessão
def _slot_glue_padrao():
    import engines
    import session_hub
    motor = engines.GlueSessionEngine(engines.AwsAccount(), engines.InstanceConfig(), glue_client=object(),
                                      sts_client=object())
    return session_hub.HUB.slot(motor)


def test_oferece_reaproveitar_sessao_anterior(app, monkeypatch):
    import engines
    monkeypatch.setattr(engines.GlueSessionEngine, "session_status", lambda self, *a: "READY")
    slot = _slot_glue_padrao()
    slot.reusable = [{"Id": "sqs-abc", "Status": "READY", "fingerprint": "8 x G.2X · Glue 4.0", "IdleTimeout": 30}]
    app.session_state["engine_kind"] = "glue"
    app.run()
    assert any("sqs-abc" in i.value for i in app.info)
    assert any("A configuração da barra lateral passa a ser a dela" in i.value for i in app.info)
    _botao(app, "Reaproveitar").click().run()
    assert not app.exception, app.exception
    assert slot.session_id == "sqs-abc"
    assert any("sqs-abc" in s.value for s in app.success)
    # a sessão tinha outra configuração: a da tela passa a ser a dela, e as execuções não ficam bloqueadas
    assert app.session_state["instance"].fingerprint() == "8 x G.2X · Glue 4.0"
    assert not any("outra configuração" in w.value for w in app.warning)
    assert next(s for s in app.selectbox if s.label == "Versão do Glue").value == "4.0"


def test_oferta_de_reaproveitar_nao_mostra_os_argumentos_extras(app, monkeypatch):
    import engines
    monkeypatch.setattr(engines.GlueSessionEngine, "session_status", lambda self, *a: "READY")
    slot = _slot_glue_padrao()
    fp = engines.InstanceConfig(glue_version="5.0", extra_args={"--conf": "senha=VALOR_SINTETICO"}).fingerprint()
    slot.reusable = [{"Id": "sqs-xyz", "Status": "READY", "fingerprint": fp, "IdleTimeout": 30}]
    app.session_state["engine_kind"] = "glue"
    app.run()
    oferta = next(i.value for i in app.info if "sqs-xyz" in i.value)
    assert "com argumentos extras" in oferta and "VALOR_SINTETICO" not in oferta


def test_sessao_do_app_vale_para_outra_aba(novo_app, monkeypatch):
    import engines
    monkeypatch.setattr(engines.GlueSessionEngine, "session_status", lambda self, *a: "READY")
    slot = _slot_glue_padrao()
    slot.session_id, slot.status, slot.fingerprint = "sqs-da-outra-aba", "READY", "2 x G.1X · Glue 5.0"
    at = novo_app()
    at.session_state["engine_kind"] = "glue"
    at.run()
    assert any("sqs-da-outra-aba" in s.value for s in at.success)
    assert any("Encerra sozinha" in c.value for c in at.caption) or slot.expected_end() is None


def test_sessao_ocupada_avisa_e_mantem_o_cancelar(app, monkeypatch):
    import session_hub
    cancelamentos = []

    def run_ocupada(*a, **k):
        raise session_hub.ExecutionInProgress("Já há uma consulta em andamento nesta sessão.")

    monkeypatch.setattr(session_hub.HUB, "run", run_ocupada)
    monkeypatch.setattr(session_hub.HUB, "cancel_running", lambda engine: cancelamentos.append(engine) or True)
    app.session_state["engine_kind"] = "glue"
    app.run()
    app.text_area[0].set_value("SELECT 1 AS id")
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    assert any("em andamento" in e.value for e in app.error)
    assert cancelamentos == []                       # nada é cancelado sem pedir
    _botao(app, "Cancelar execução").click().run()   # o botão continua na tela
    assert not app.exception, app.exception
    assert len(cancelamentos) == 1
    assert any("cancelada" in e.value for e in app.error)


def test_configuracao_diferente_da_sessao_impede_a_execucao(app, monkeypatch):
    import engines
    monkeypatch.setattr(engines.GlueSessionEngine, "session_status", lambda self, *a: "READY")
    monkeypatch.setattr(engines.GlueSessionEngine, "run",
                        lambda self, *a, **k: pytest.fail("a query não pode ser enviada"))
    slot = _slot_glue_padrao()
    com_extra = engines.InstanceConfig(glue_version="5.0", extra_args={"--conf": "spark.x.token=SEGREDO"})
    slot.session_id, slot.status, slot.fingerprint = "sqs-glue50", "READY", com_extra.fingerprint()
    app.session_state["engine_kind"] = "glue"
    app.run()
    next(s for s in app.selectbox if s.label == "Versão do Glue").set_value("4.0").run()
    app.text_area[0].set_value("SELECT 1 AS id")
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    erros = " ".join(e.value for e in app.error)
    assert "Query não enviada" in erros and "versão do Glue: 5.0 na sessão, 4.0 pedida" in erros
    detalhe = " ".join(c.value for c in app.code)
    assert "⏹️ Encerrar" in detalhe                          # orienta a troca explícita
    assert app.session_state["result"]["ok"] is False      # impedimento, não validação bem-sucedida
    assert slot.session_id == "sqs-glue50"                  # a sessão ativa continua
    avisos = " ".join(w.value for w in app.warning)
    assert "versão do Glue" in avisos
    assert "SEGREDO" not in erros + avisos + detalhe        # o fingerprint bruto não aparece


def test_limpar_cache_da_sessao(app, monkeypatch):
    chamadas = _motor_falso(monkeypatch)
    app.session_state["engine_kind"] = "local"
    app.run()
    _botao(app, "Limpar cache").click().run()
    assert not app.exception, app.exception
    assert len(chamadas) == 1 and "clearCache" in chamadas[0]


# --------------------------------------------------------------------------- Lake Formation (Glue 4.0)
def _glue_4_com_lake_formation(app):
    app.session_state["engine_kind"] = "glue"
    app.run()
    next(s for s in app.selectbox if s.label == "Versão do Glue").set_value("4.0").run()
    next(c for c in app.checkbox if c.label == "Ler as tabelas pelo Lake Formation").check().run()


def test_lake_formation_no_glue_4_le_pelo_glue_context(app):
    _glue_4_com_lake_formation(app)
    assert not app.exception, app.exception
    assert any("GlueContext" in c.value for c in app.caption)
    codigo = next(c.value for c in app.code if "_statements" in c.value)
    assert "'reader': 'glue_context'" in codigo and "create_dynamic_frame.from_catalog" in codigo


def test_caixa_do_esquema_do_catalogo(app):
    # só aparece com a leitura pelo GlueContext; marcada, a leitura nativa vai com useCatalogSchema
    assert not any("useCatalogSchema" in c.label for c in app.checkbox)
    _glue_4_com_lake_formation(app)
    caixa = next(c for c in app.checkbox if "useCatalogSchema" in c.label)
    assert caixa.value is False
    codigo = next(c.value for c in app.code if "_statements" in c.value)
    assert "'catalog_schema': False" in codigo
    caixa.check().run()
    assert not app.exception, app.exception
    assert app.session_state["catalog_schema"] is True
    codigo = next(c.value for c in app.code if "_statements" in c.value)
    assert "'catalog_schema': True" in codigo and '_opcoes["useCatalogSchema"] = True' in codigo


def test_lake_formation_no_glue_4_exige_o_alias(app):
    _glue_4_com_lake_formation(app)
    app.text_area[0].set_value("SELECT * FROM meu_database.minha_tabela").run()
    assert any("Use o alias" in c.value for c in app.caption)
    _botao(app, "Executar").click().run()
    assert any("use o alias `minha_view`" in e.value for e in app.error)


# --------------------------------------------------------------------------- arquivo de configuração
def test_configuracao_vem_do_arquivo(config_file, novo_app):
    config_file.write_text('[aws]\nregiao = "sa-east-1"\nrole_glue = "arn:aws:iam::123456789012:role/Glue"\n'
                           '[instancia]\nworkers = 7\nversao_glue = "4.0"\n', encoding="utf-8")
    at = novo_app()
    assert at.session_state["account"].region == "sa-east-1"
    assert at.session_state["instance"].num_workers == 7
    assert any("Configuração lida de `configuracao.toml`" in c.value for c in at.caption)
    assert not any("precisa de ajuste" in w.value for w in at.warning)


def test_configuracao_com_problema_mostra_aviso_e_abre_a_janela(config_file, novo_app):
    config_file.write_text('[aws]\nregiao = "sa-east1"\nperfil = dev\n', encoding="utf-8")    # erro de digitação
    at = novo_app()
    assert any("precisa de ajuste" in w.value for w in at.warning)
    _botao(at, "Abrir a configuração para corrigir").click().run()
    assert not at.exception, at.exception
    texto = next(t for t in at.text_area if t.label == "Conteúdo do configuracao.toml")
    assert "perfil = dev" in texto.value
    assert any("Erro de digitação" in e.value for e in at.error)


# O AppTest não simula as janelas (st.dialog): cada interação roda a página inteira e a janela some.
# Por isso o conteúdo das janelas é testado desenhado direto na página.
def _script_janela(nome):
    from ui import state
    state.init()
    if nome == "config":
        from ui.config_dialog import config_body
        config_body()
    elif nome == "orquestracao":
        from ui.orchestration import orchestration_body
        orchestration_body()
    elif nome == "processo":
        from ui.s3_queries import process_body
        process_body()
    else:
        from ui.orchestration import athena_body
        athena_body()


@pytest.fixture
def janela(novo_app):          # novo_app: mesmo isolamento de configuração e de AWS da tela inteira
    def abrir(nome, **estado):
        at = AppTest.from_function(_script_janela, args=(nome,), default_timeout=30)
        for chave, valor in estado.items():
            at.session_state[chave] = valor
        at.run()
        assert not at.exception, at.exception
        return at
    return abrir


def test_janela_de_configuracao_corrige_o_texto_do_arquivo(config_file, janela):
    config_file.write_text('[aws]\nregiao = "sa-east-1"\nperfil = dev\n', encoding="utf-8")
    at = janela("config")
    texto = next(t for t in at.text_area if t.label == "Conteúdo do configuracao.toml")
    assert _botao(at, "Salvar este texto no arquivo").disabled            # com erro, não grava
    texto.set_value('[aws]\nregiao = "sa-east-1"\nperfil = "dev"\n').run()
    assert any("não tem erros" in c.value for c in at.caption)
    _botao(at, "Salvar este texto no arquivo").click().run()
    assert not at.exception, at.exception
    assert config_file.read_text(encoding="utf-8") == '[aws]\nregiao = "sa-east-1"\nperfil = "dev"\n'
    assert at.session_state["config_loaded"].ok and at.session_state["account"].profile == "dev"


def test_janela_de_configuracao_salva_no_arquivo(config_file, janela):
    at = janela("config")
    next(t for t in at.text_input if t.label == "Região").set_value("sa-east-1").run()
    next(t for t in at.text_input if t.label == "ARN da IAM Role do Glue").set_value(
        "arn:aws:iam::123456789012:role/GlueDev").run()
    next(n for n in at.number_input if n.label == "Número de workers").set_value(6).run()
    next(c for c in at.checkbox if "Lake Formation" in c.label).check().run()
    assert any("GlueContext" in c.value or "Full Table Access" in c.value for c in at.caption)
    _botao(at, "Salvar no arquivo").click().run()
    assert not at.exception, at.exception
    texto = config_file.read_text(encoding="utf-8")
    assert 'regiao = "sa-east-1"' in texto and "workers = 6" in texto and "GlueDev" in texto
    assert "lake_formation = true" in texto
    assert at.session_state["instance"].num_workers == 6 and at.session_state["instance"].lake_formation


def test_janela_de_configuracao_aplicar_nao_mexe_no_arquivo(config_file, janela):
    at = janela("config")
    next(t for t in at.text_input if t.label == "Região").set_value("eu-west-1").run()
    _botao(at, "Aplicar").click().run()
    assert at.session_state["account"].region == "eu-west-1" and not config_file.exists()


def test_janela_de_configuracao_aponta_valor_invalido(janela):
    at = janela("config")
    next(t for t in at.text_input if t.label == "Região").set_value("brasil").run()
    assert any("Região `brasil` inválida" in w.value for w in at.warning)
    assert _botao(at, "Salvar no arquivo").disabled


def test_chaves_nao_vao_para_o_arquivo_sem_pedir(config_file, janela):
    at = janela("config")
    next(s for s in at.selectbox if s.label == "Autenticação").set_value("keys").run()
    next(t for t in at.text_input if t.label == "Access key ID").set_value("AKIAEXEMPLO").run()
    next(t for t in at.text_input if t.label == "Secret access key").set_value("segredo").run()
    _botao(at, "Salvar no arquivo").click().run()
    assert not at.exception, at.exception
    texto = config_file.read_text(encoding="utf-8")
    assert "segredo" not in texto and 'autenticacao = "chaves"' in texto
    assert at.session_state["account"].secret_key == "segredo"          # continua valendo enquanto o app roda


# --------------------------------------------------------------------------- janelas de orquestração e Athena
def test_janela_de_orquestracao_ve_edicoes_ainda_nao_aplicadas(app, monkeypatch):
    # Simula uma edição na tabela de entradas que ainda não foi "aplicada" em lugar nenhum:
    # a janela precisa mostrar (e salvar) a versão editada, não a anterior.
    import streamlit as st
    original = st.data_editor

    def editor_editado(data, *args, key=None, **kwargs):
        out = original(data, *args, key=key, **kwargs)
        if key and key.startswith("inputs_editor"):
            out = out.copy()
            out.loc[0, "alias"] = "alias_editado"
        return out

    monkeypatch.setattr(st, "data_editor", editor_editado)
    _botao(app, "Abrir orquestração").click().run()
    assert not app.exception, app.exception
    janela = next(t for t in app.text_area if t.label == "JSON da orquestração")
    assert '"alias_editado"' in janela.value


def test_janela_de_orquestracao_aplica_o_json(janela):
    at = janela("orquestracao", orch_draft='{"entradas": []}')
    texto = next(t for t in at.text_area if t.label == "JSON da orquestração")
    texto.set_value('{"entradas": [{"alias": "vendas", "source": "db.vendas", "filter": "dt = \'1\'"}], '
                    '"database_padrao": "db"}').run()
    assert any("1 entrada(s)" in c.value for c in at.caption)
    _botao(at, "Aplicar").click().run()
    assert not at.exception, at.exception
    entradas = at.session_state["inputs_base"]
    assert list(entradas["alias"]) == ["vendas"] and list(entradas["filter"]) == ["dt = '1'"]


def test_janela_de_orquestracao_mostra_json_invalido(janela):
    at = janela("orquestracao", orch_draft='{"entradas": []}')
    next(t for t in at.text_area if t.label == "JSON da orquestração").set_value("{ isso não é json").run()
    assert at.error and _botao(at, "Aplicar").disabled


def test_janela_do_athena_monta_a_orquestracao(janela):
    pytest.importorskip("sqlglot")
    at = janela("athena", engine_kind="local")          # sem consultar o Glue
    sql = ("WITH v AS (SELECT * FROM db.vendas WHERE dt = '2026-10-01')\n"
           "SELECT cliente, sum(valor) AS total FROM v GROUP BY 1")
    next(t for t in at.text_area if t.label == "Query do Athena").set_value(sql).run()
    _botao(at, "Gerar orquestração").click().run()
    assert not at.exception, at.exception
    assert any("db.vendas" in str(df.value.values) for df in at.dataframe)
    _botao(at, "Aplicar e revisar a orquestração").click().run()
    assert not at.exception, at.exception
    entradas = at.session_state["inputs_base"]
    assert list(entradas["source"]) == ["db.vendas"] and "dt" in entradas["filter"][0]
    assert "db.vendas" not in at.session_state["sql"]           # a query passa a usar o alias
    assert at.session_state["open_orch_after"] is True          # a orquestração abre para revisar


def _aws_falsa(monkeypatch, **clientes):
    """Troca os clientes boto3 da conta por falsos (glue, s3, athena)."""
    import engines
    monkeypatch.setattr(engines.AwsAccount, "client", lambda self, servico: clientes[servico])


def test_janela_do_athena_estima_o_tamanho_da_sessao(janela, monkeypatch):
    pytest.importorskip("sqlglot")
    from tests.fakes import FakeAthena, FakeCatalog, FakeS3, athena_execution, glue_partition, glue_table
    gib = 1024 ** 3
    sql = "SELECT cliente, valor FROM db.vendas WHERE dt BETWEEN '2026-10-01' AND '2026-10-03'"
    particoes = [glue_partition(f"2026-10-0{d}", totalSize=40 * gib) for d in range(1, 6)]
    athena = FakeAthena([athena_execution("a1", sql, scanned=60 * gib)], runtime={"a1": {
        "Rows": {"InputRows": 10 ** 9}, "OutputStage": {"SubStages": [{"OutputBytes": 200 * gib}]}}})
    _aws_falsa(monkeypatch, glue=FakeCatalog({("db", "vendas"): glue_table()}, {("db", "vendas"): particoes}),
               s3=FakeS3(), athena=athena)
    at = janela("athena", engine_kind="glue")
    next(t for t in at.text_area if t.label == "Query do Athena").set_value(sql).run()
    _botao(at, "Gerar orquestração").click().run()
    assert not at.exception, at.exception

    est = at.session_state["sizing"]
    assert est.ok and est.confidence == "alta" and est.read_bytes == 60 * gib
    assert any(est.label in s.value and "DPU" in s.value for s in at.success)
    assert any("Athena, mesma query" in c.value for c in at.caption)
    assert any("vendas" in str(df.value.values) and "120 GB" in str(df.value.values) for df in at.dataframe)
    # o tempo desejado refaz a conta na hora, sem consultar a AWS de novo
    chamadas = len(athena.calls)
    next(s for s in at.selectbox if s.label == "Processar em").set_value(600).run()
    assert at.session_state["sizing"].num_workers < est.num_workers and len(athena.calls) == chamadas
    est = at.session_state["sizing"]

    _botao(at, "Aplicar e revisar a orquestração").click().run()
    assert not at.exception, at.exception
    inst = at.session_state["instance"]
    assert (inst.worker_type, inst.num_workers) == (est.worker_type, est.num_workers)
    conf = dict(zip(at.session_state["conf_base"]["chave"], at.session_state["conf_base"]["valor"], strict=True))
    assert conf["spark.sql.shuffle.partitions"] == str(est.shuffle_partitions)
    assert conf["spark.sql.adaptive.enabled"] == "true"              # as outras configurações continuam


def test_janela_do_athena_troca_partitions_pelo_valor_do_catalogo(janela, monkeypatch):
    pytest.importorskip("sqlglot")
    from tests.fakes import FakeCatalog, glue_partition, glue_table
    glue = FakeCatalog({("db", "w"): glue_table(keys=(("anomes", "string"),))},
                       {("db", "w"): [glue_partition("202608"), glue_partition("202609")]})
    _aws_falsa(monkeypatch, glue=glue)
    at = janela("athena", engine_kind="glue")
    next(c for c in at.checkbox if c.label.startswith("Estimar")).uncheck().run()
    assert any(c.label.startswith("Trocar max/min") for c in at.checkbox)
    sql = 'SELECT * FROM db.w WHERE anomes = (SELECT max(anomes) FROM "db"."w$partitions")'
    next(t for t in at.text_area if t.label == "Query do Athena").set_value(sql).run()
    _botao(at, "Gerar orquestração").click().run()
    assert not at.exception, at.exception
    r = at.session_state["athena_result"]
    assert [(i.alias, i.filter) for i in r.orchestration.inputs] == [("w", "anomes = '202609'")]
    assert any("tabela do Athena com a lista de partições" in w.value for w in at.warning)


def test_janela_do_athena_sem_estimativa_nao_consulta_a_aws(janela, monkeypatch):
    pytest.importorskip("sqlglot")
    _aws_falsa(monkeypatch)                                           # qualquer cliente pedido daria erro
    at = janela("athena", engine_kind="local")
    next(t for t in at.text_area if t.label == "Query do Athena").set_value("SELECT * FROM db.t").run()
    _botao(at, "Gerar orquestração").click().run()
    assert not at.exception, at.exception
    assert at.session_state["sizing_data"] is None
    assert not any("Tamanho sugerido" in m.value for m in at.markdown)


# --------------------------------------------------------------------------- busca no S3
_B = "meu-bucket"
_ARQUIVOS_S3 = {
    (_B, "queries/financeiro/athena/vendas.sql"): b"SELECT * FROM db.vendas WHERE dt = '2026-10-01'",
    (_B, "queries/financeiro/spark/vendas.sql"): b"SELECT * FROM vendas",
    (_B, "queries/financeiro/orchestration/vendas.json"):
        b'{"entradas": [{"alias": "vendas", "source": "db.vendas", "filter": "dt = \'2026-10-01\'"}]}',
    (_B, "queries/financeiro/metadata/vendas.json"): b'{"colunas": [{"coluna": "valor", "descricao": "Valor em R$"}]}',
    (_B, "queries/antigo/athena/orchestration/vendas.json"): b'{"saf": {"motor": "athena"}}',
    (_B, "queries/financeiro/athena/clientes.sql"): b"SELECT * FROM db.clientes",
    (_B, "queries/antigo/athena/clientes.sql"): b"SELECT id FROM db.clientes",
}


def _s3_falso(monkeypatch, **kw):
    from fakes import FakeS3
    s3 = FakeS3(buckets=[_B], contents=_ARQUIVOS_S3, **kw)
    _aws_falsa(monkeypatch, s3=s3)
    return s3


def _buscar_no_s3(at, nome, raiz="s3://meu-bucket/queries/", rotulo="Tabela"):
    next(t for t in at.text_input if t.label == rotulo).set_value(nome)
    next(t for t in at.text_input if t.label == "Pasta raiz").set_value(raiz)
    _botao(at, "Buscar").click().run()
    assert not at.exception, at.exception


def _query_do_athena(at) -> str:
    return next(t for t in at.text_area if t.label == "Query do Athena").value


def test_athena_busca_no_s3_e_abre_a_query_do_athena(janela, monkeypatch):
    s3 = _s3_falso(monkeypatch)
    at = janela("athena", engine_kind="local")
    _buscar_no_s3(at, "db.vendas")
    assert _query_do_athena(at) == "SELECT * FROM db.vendas WHERE dt = '2026-10-01'"     # a de /athena/, não a do Spark
    assert any("Aberta de: s3://meu-bucket/queries/financeiro/athena/vendas.sql" in c.value for c in at.caption)
    assert s3.read == [(_B, "queries/financeiro/athena/vendas.sql")]
    listagens = len(s3.listed)
    _buscar_no_s3(at, "vendas")                                          # mesma pasta: a lista já lida vale
    assert len(s3.listed) == listagens


def test_athena_com_duas_queries_deixa_escolher(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("athena", engine_kind="local")
    _buscar_no_s3(at, "clientes")
    assert _query_do_athena(at) == ""                                   # duas do Athena: nada abre sozinho
    escolha = next(r for r in at.radio if r.label == "Arquivos encontrados")
    escolha.set_value(next(o for o in escolha.options if "antigo" in o)).run()
    _botao(at, "Abrir esta query").click().run()
    assert not at.exception, at.exception
    assert _query_do_athena(at) == "SELECT id FROM db.clientes"


def test_athena_sem_o_arquivo_e_bucket_de_fora(janela, monkeypatch):
    s3 = _s3_falso(monkeypatch)
    at = janela("athena", engine_kind="local")
    _buscar_no_s3(at, "nao_existe")
    assert any("Nenhum `nao_existe.sql`" in w.value for w in at.warning)
    _buscar_no_s3(at, "vendas", raiz="s3://bucket-de-outra-conta/queries/")
    assert any("não é da conta logada" in e.value for e in at.error)
    assert all(b == _B for b, _ in s3.listed)


def test_athena_navega_nas_pastas_e_abre_o_arquivo(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("athena", engine_kind="local")
    next(t for t in at.text_input if t.label == "Pasta raiz").set_value("s3://meu-bucket/queries/")
    _botao(at, "Navegar nas pastas").click().run()
    assert any("s3://meu-bucket/queries/" in m.value for m in at.markdown)
    _botao(at, "📁 antigo/").click().run()
    _botao(at, "📁 athena/").click().run()
    _botao(at, "📄 clientes.sql").click().run()
    assert not at.exception, at.exception
    assert _query_do_athena(at) == "SELECT id FROM db.clientes"
    assert not any("s3://meu-bucket/queries/antigo/athena/" in m.value for m in at.markdown)    # fechou
    _botao(at, "Navegar nas pastas").click().run()
    _botao(at, "Acima").click().run()
    _botao(at, "Buckets").click().run()
    assert any(b.label == "🪣 meu-bucket" for b in at.button)


def test_processo_do_spark_acha_os_tres_arquivos_e_usa(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("processo")
    _buscar_no_s3(at, "vendas", rotulo="Base final")
    assert any("financeiro/spark/vendas.sql" in c.value for c in at.caption)
    assert any("financeiro/metadata/vendas.json" in c.value for c in at.caption)
    orquestracao = next(r for r in at.radio if r.label == "Orquestração (JSON)")
    assert len(orquestracao.options) == 2 and "financeiro/orchestration" in orquestracao.value.key
    next(t for t in at.toggle if t.label == "Comparar o conteúdo").set_value(True).run()
    assert any('"motor": "athena"' in c.value for c in at.code)
    _botao(at, "Usar os arquivos escolhidos").click().run()
    assert not at.exception, at.exception
    assert at.session_state["sql"] == "SELECT * FROM vendas"
    assert list(at.session_state["inputs_base"]["source"]) == ["db.vendas"]
    assert at.session_state["metadata_descricoes"] == {"valor": "Valor em R$"}
    assert len(at.session_state["s3p_resumo"]["feito"]) == 3


def test_processo_com_orquestracao_do_saf_fica_pendente(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("processo")
    _buscar_no_s3(at, "vendas", rotulo="Base final")
    orquestracao = next(r for r in at.radio if r.label == "Orquestração (JSON)")
    orquestracao.set_value(next(o for o in orquestracao.options if "antigo" in o)).run()   # opções: os rótulos
    _botao(at, "Usar os arquivos escolhidos").click().run()
    assert not at.exception, at.exception
    resumo = at.session_state["s3p_resumo"]
    assert any("formato que o app ainda não converte" in p for p in resumo["pendente"])
    assert at.session_state["saf_orquestracao"][0].endswith("antigo/athena/orchestration/vendas.json")
    assert list(at.session_state["inputs_base"]["alias"]) == ["minha_view"]           # o Passo 1 não mudou


def test_processo_escolhe_cada_arquivo_navegando(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("processo")
    next(t for t in at.text_input if t.label == "Pasta raiz").set_value("s3://meu-bucket/queries/financeiro/")
    _botao(at, "Navegar nas pastas").click().run()
    _botao(at, "📁 spark/").click().run()
    _botao(at, "📄 vendas.sql").click().run()
    assert at.session_state["s3p_escolhas"]["query"].key == "queries/financeiro/spark/vendas.sql"
    assert at.session_state["s3p_alvo"] == "orquestracao"                # o próximo tipo que falta
    _botao(at, "Acima").click().run()
    _botao(at, "📁 metadata/").click().run()
    next(r for r in at.radio if r.label == "O arquivo clicado vai para").set_value("metadados").run()
    _botao(at, "📄 vendas.json").click().run()
    assert not at.exception, at.exception
    escolhas = at.session_state["s3p_escolhas"]
    assert escolhas["metadados"].key == "queries/financeiro/metadata/vendas.json" and escolhas["orquestracao"] is None
    _botao(at, "Usar os arquivos escolhidos").click().run()
    assert at.session_state["sql"] == "SELECT * FROM vendas"


def _json_da_orquestracao(at) -> str:
    return next(t for t in at.text_area if t.label == "JSON da orquestração").value


def test_orquestracao_busca_no_s3_escolhe_entre_duas_e_aplica(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("orquestracao", orch_draft='{"entradas": []}')
    _buscar_no_s3(at, "vendas", rotulo="Base final")
    assert _json_da_orquestracao(at) == '{"entradas": []}'              # duas com esse nome: nada abre sozinho
    assert any("Achei 2 orquestrações" in i.value for i in at.info)
    escolha = next(r for r in at.radio if r.label == "Arquivos encontrados")
    assert "financeiro/orchestration" in escolha.value.key               # a sem motor no caminho vem antes da do Athena
    next(t for t in at.toggle if t.label == "Comparar o conteúdo").set_value(True).run()
    assert any('"motor": "athena"' in c.value for c in at.code)
    _botao(at, "Abrir este JSON").click().run()
    assert not at.exception, at.exception
    assert '"source": "db.vendas"' in _json_da_orquestracao(at)
    assert any("Aberta de: s3://meu-bucket/queries/financeiro/orchestration/vendas.json" in c.value
               for c in at.caption)
    _botao(at, "Aplicar").click().run()
    assert not at.exception, at.exception
    assert list(at.session_state["inputs_base"]["source"]) == ["db.vendas"]


def test_orquestracao_do_saf_no_editor_nao_apaga_as_entradas(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("orquestracao", orch_draft='{"entradas": []}')
    _buscar_no_s3(at, "vendas", rotulo="Base final")
    escolha = next(r for r in at.radio if r.label == "Arquivos encontrados")
    escolha.set_value(next(o for o in escolha.options if "antigo" in o)).run()
    _botao(at, "Abrir este JSON").click().run()
    assert _json_da_orquestracao(at) == '{"saf": {"motor": "athena"}}'
    assert any("não é uma orquestração do app" in e.value for e in at.error) and _botao(at, "Aplicar").disabled
    # o mesmo para um JSON de outro formato aberto da máquina ou colado
    next(t for t in at.text_area if t.label == "JSON da orquestração").set_value('{"processo": "x"}').run()
    assert any("como o do SAF" in e.value for e in at.error) and _botao(at, "Aplicar").disabled


def test_orquestracao_unica_abre_direto_e_navegacao(janela, monkeypatch):
    _s3_falso(monkeypatch)
    # o nome da última busca (por exemplo, a do processo do Spark) já vem preenchido
    at = janela("orquestracao", orch_draft='{"entradas": []}', s3_ultimo_nome="vendas")
    assert next(t for t in at.text_input if t.label == "Base final").value == "vendas"
    next(t for t in at.text_input if t.label == "Pasta raiz").set_value("s3://meu-bucket/queries/financeiro/")
    _botao(at, "Buscar").click().run()
    assert not at.exception, at.exception
    assert '"source": "db.vendas"' in _json_da_orquestracao(at)        # uma só: abre direto
    # navegando: só pastas e JSON; o clique abre no editor e fecha a navegação
    at = janela("orquestracao", orch_draft='{"entradas": []}')
    next(t for t in at.text_input if t.label == "Pasta raiz").set_value("s3://meu-bucket/queries/")
    _botao(at, "Navegar nas pastas").click().run()
    _botao(at, "📁 antigo/").click().run()
    _botao(at, "📁 athena/").click().run()
    assert not any(b.label.startswith("📄 clientes.sql") for b in at.button)    # a navegação mostra só JSON
    _botao(at, "📁 orchestration/").click().run()
    _botao(at, "📄 vendas.json").click().run()
    assert not at.exception, at.exception
    assert _json_da_orquestracao(at) == '{"saf": {"motor": "athena"}}'
    assert not any("s3://meu-bucket/queries/antigo/athena/orchestration/" in m.value for m in at.markdown)


def test_orquestracao_nao_encontrada_e_json_fora_da_pasta(janela, monkeypatch):
    from fakes import FakeS3
    conteudo = {(_B, "q/outros/vendas.json"): b'{"entradas": []}', (_B, "q/metadata/vendas.json"): b"{}"}
    _aws_falsa(monkeypatch, s3=FakeS3(buckets=[_B], contents=conteudo))
    at = janela("orquestracao", orch_draft='{"entradas": []}')
    _buscar_no_s3(at, "nao_existe", raiz="s3://meu-bucket/q/", rotulo="Base final")
    assert any("Nenhum `nao_existe.json` numa pasta `/orchestration/`" in w.value for w in at.warning)
    _buscar_no_s3(at, "vendas", raiz="s3://meu-bucket/q/", rotulo="Base final")
    assert any("fora de uma pasta `/orchestration/`" in w.value for w in at.warning)
    escolha = next(r for r in at.radio if r.label == "Arquivos encontrados")
    assert [o for o in escolha.options if "metadata" in o] == []            # o de metadados não é orquestração


def test_buscas_no_s3_guardam_o_nome_para_as_outras(janela, monkeypatch):
    _s3_falso(monkeypatch)
    at = janela("processo")
    _buscar_no_s3(at, "db.vendas", rotulo="Base final")
    assert at.session_state["s3_ultimo_nome"] == "vendas"
    at = janela("athena", engine_kind="local", s3_ultimo_nome="vendas")
    assert next(t for t in at.text_input if t.label == "Tabela").value == "vendas"


def test_passo_2_tem_a_busca_no_s3_e_mostra_o_que_foi_carregado(app):
    app.session_state["s3p_resumo"] = {"feito": ["a query foi para o editor (`s3://b/q.sql`)"], "pendente": []}
    app.run()
    assert any(b.label == "☁️ Buscar no S3" for b in app.button)
    assert any("A query foi para o editor" in c.value for c in app.caption)
    _botao(app, "✖").click().run()
    assert app.session_state["s3p_resumo"] is None


def test_descricoes_dos_metadados_do_s3_entram_no_dicionario(app, monkeypatch):
    _motor_falso(monkeypatch, {"ok": True, "log": [], "rows": [[1, 2.5]],
                               "columns": [{"name": "ID", "type": "int"}, {"name": "valor", "type": "double"}]})
    app.session_state["engine_kind"] = "local"
    app.session_state["metadata_descricoes"] = {"id": "Identificador da venda"}
    app.run()
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    dicionario = next(d for d in app.dataframe if "descricao" in d.value.columns).value
    assert list(dicionario["descricao"]) == ["Identificador da venda", ""]


def test_configuracao_guarda_a_pasta_das_queries(config_file, janela):
    at = janela("config")
    next(t for t in at.text_input if t.label == "Pasta das queries no S3 (opcional)").set_value(
        "s3://meu-bucket/queries/").run()
    _botao(at, "Salvar no arquivo").click().run()
    assert not at.exception, at.exception
    assert 'pasta_queries = "s3://meu-bucket/queries/"' in config_file.read_text(encoding="utf-8")
    assert at.session_state["account"].queries_root == "s3://meu-bucket/queries/"


def test_barra_lateral_sugere_a_ultima_estimativa(novo_app):
    import sizing
    at = AppTest.from_file(APP, default_timeout=30)
    at.session_state["sizing"] = sizing.Estimate(worker_type="G.2X", num_workers=9, confidence="média")
    at.run()
    assert not at.exception, at.exception
    assert any("**G.2X × 9**" in c.value for c in at.sidebar.caption)
    next(b for b in at.sidebar.button if b.label == "Usar").click().run()
    assert not at.exception, at.exception
    inst = at.session_state["instance"]
    assert (inst.worker_type, inst.num_workers) == ("G.2X", 9)
    assert not any("**G.2X × 9**" in c.value for c in at.sidebar.caption)     # já está em uso


# --------------------------------------------------------------------------- database padrão
def _campo_db(at):
    return next(t for t in at.text_input if t.label == "Database padrão (USE)")


def test_database_padrao_vem_preenchido_e_pode_ficar_vazio(config_file, novo_app):
    at = novo_app()
    assert _campo_db(at).value == "workspace_db" and at.session_state["default_db"] == "workspace_db"
    config_file.write_text('[instancia]\ndatabase_padrao = ""\n', encoding="utf-8")
    at = novo_app()
    assert _campo_db(at).value == "" and at.session_state["default_db"] == ""


def test_database_padrao_da_configuracao_vale_a_nao_ser_que_tenha_sido_trocado(janela):
    at = janela("config")
    _campo_db(at).set_value("analytics_db").run()
    _botao(at, "Aplicar").click().run()
    assert at.session_state["default_db"] == "analytics_db"            # seguiu a configuração
    at.session_state["default_db"] = "meu_db"                          # trocado na orquestração
    at.run()
    _campo_db(at).set_value("outro_db").run()
    _botao(at, "Aplicar").click().run()
    assert at.session_state["default_db"] == "meu_db"                   # a escolha da orquestração fica


def test_aviso_do_log_aparece_no_resultado(app, monkeypatch):
    aviso = "AVISO: o database padrão workspace_db não foi usado (Database not found). A query segue sem ele."
    _motor_falso(monkeypatch, {"ok": True, "elapsed": 0.1, "log": ["USE x", aviso],
                               "columns": [{"name": "id", "type": "int"}], "rows": [[1]]})
    app.session_state["engine_kind"] = "local"
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    assert any(c.value.startswith("⚠️ o database padrão workspace_db não foi usado") for c in app.caption)


# --------------------------------------------------------------------------- resultado completo
def _capturar_downloads(monkeypatch):
    """Guarda o que cada botão de download recebe (bytes ou a função que gera o arquivo no clique)."""
    from streamlit.delta_generator import DeltaGenerator
    original = DeltaGenerator.download_button
    capturados = {}

    def captura(self, label, data, *a, **k):
        capturados[label] = data
        return original(self, label, data, *a, **k)

    monkeypatch.setattr(DeltaGenerator, "download_button", captura)
    return capturados


def test_tela_mostra_o_total_e_o_csv_leva_todas_as_linhas(app, monkeypatch):
    import ui.results
    _motor_falso(monkeypatch, {"ok": True, "elapsed": 0.1, "log": [], "columns": [{"name": "id", "type": "int"}],
                               "rows": [[1], [2]], "total_rows": 1234, "result_key": "abc123"})
    pedidos = []

    def completo(run, sql, orch, reader, formato, on_status=None, result_key=None, **k):
        pedidos.append((sql, reader, formato, result_key))
        return "\ufeffid\n1\n2\n3\n".encode(), {"rows": 1234, "truncated": False, "rerun": False}

    monkeypatch.setattr(ui.results, "fetch_full_result", completo)
    capturados = _capturar_downloads(monkeypatch)
    app.session_state["engine_kind"] = "local"
    app.text_area[0].set_value("SELECT id FROM minha_view").run()
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception

    assert any(m.label == "Linhas no resultado" and m.value == "1.234" for m in app.metric)
    assert any("as primeiras 2 de 1.234 linhas" in c.value for c in app.caption)
    gerar = capturados["⬇️ Exportar CSV (1.234 linhas)"]
    assert callable(gerar) and pedidos == []                        # nada é gerado antes do clique
    assert gerar().startswith("\ufeffid".encode())                  # o clique gera o arquivo inteiro
    assert pedidos == [("SELECT id FROM minha_view", "spark", "excel_br", "abc123")]


def test_csv_sai_da_tela_quando_ela_ja_tem_tudo(app, monkeypatch):
    _motor_falso(monkeypatch, {"ok": True, "elapsed": 0.1, "log": [], "columns": [{"name": "id", "type": "int"}],
                               "rows": [[1], [2]], "total_rows": 2, "result_key": "abc123"})
    capturados = _capturar_downloads(monkeypatch)
    app.session_state["engine_kind"] = "local"
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    assert capturados["⬇️ Exportar CSV (2 linhas)"] == "\ufeffid\n1\n2\n".encode()
    assert not any("as primeiras" in c.value for c in app.caption)


def test_sem_contar_as_linhas_a_tela_volta_a_mostrar_as_exibidas(app, monkeypatch):
    chamadas = _motor_falso(monkeypatch, {"ok": True, "elapsed": 0.1, "log": [], "rows": [[1]] * 100,
                                          "columns": [{"name": "id", "type": "int"}]})
    capturados = _capturar_downloads(monkeypatch)
    app.session_state["engine_kind"] = "local"
    next(c for c in app.checkbox if c.label == "Contar todas as linhas do resultado").uncheck().run()
    _botao(app, "Executar").click().run()
    assert not app.exception, app.exception
    assert "'count': False" in chamadas[-1]
    assert any(m.label == "Linhas exibidas" and m.value == "100" for m in app.metric)
    assert callable(capturados["⬇️ Exportar CSV (todas as linhas)"])   # chegou no limite: pode haver mais
