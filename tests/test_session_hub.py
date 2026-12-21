import base64
import json
import threading
import time

import pytest

import engines
import session_hub
from code_builder import RESULT_MARKER
from engines import AwsAccount, EngineError, GlueSessionEngine, InstanceConfig
from fakes import FakeGlueClient, FakeSts, IllegalSessionStateException, SessionBusyException

ARN = FakeSts().arn


@pytest.fixture(autouse=True)
def sem_espera(monkeypatch):
    monkeypatch.setattr(engines.time, "sleep", lambda s: None)
    monkeypatch.setattr(session_hub.time, "sleep", lambda s: None)


@pytest.fixture
def hub():
    return session_hub.SessionHub()


def _conta(**kw):
    return AwsAccount(**{"region": "sa-east-1", "glue_role_arn": "arn:aws:iam::123456789012:role/Glue", **kw})


def _motor(glue, inst=None, **conta):
    return GlueSessionEngine(_conta(**conta), inst or InstanceConfig(), glue_client=glue, sts_client=FakeSts())


def _saida(obj=None):
    obj = obj or {"ok": True, "columns": [], "rows": [], "log": []}
    return {"Status": "OK", "Data": {"TextPlain": RESULT_MARKER + base64.b64encode(json.dumps(obj).encode()).decode()}}


def _envelhece(hub, motor, segundos=60):
    """Faz de conta que o último status consultado é antigo."""
    hub.slot(motor).checked_at -= segundos


# --------------------------------------------------------------------------- uma sessão só
def test_cria_a_sessao_uma_vez_e_reaproveita(hub):
    glue = FakeGlueClient(session_states=["PROVISIONING", "READY"], output=_saida())
    motor = _motor(glue)
    assert hub.run(motor, "a")["ok"]
    chamadas = len(glue.get_session_calls)
    assert hub.run(_motor(glue), "b")["ok"]                 # outro motor (outra aba): mesma sessão
    assert len(glue.created) == 1
    assert len(glue.get_session_calls) == chamadas          # status conferido há pouco: sem nova consulta
    assert {sid for sid, _ in glue.statements} == {glue.created[0]["Id"]}


def test_confere_o_status_antes_de_rodar_se_passou_tempo(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    hub.run(motor, "a")
    _envelhece(hub, motor)
    chamadas = len(glue.get_session_calls)
    hub.run(motor, "b")
    assert len(glue.get_session_calls) == chamadas + 1 and len(glue.created) == 1


def test_sessao_que_caiu_e_recriada_antes_de_rodar(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    hub.run(motor, "a")
    _envelhece(hub, motor)
    glue.session_states = ["TIMEOUT", "READY"]              # encerrou por tempo sem uso
    avisos = []
    assert hub.run(motor, "b", avisos.append)["ok"]
    assert len(glue.created) == 2
    assert glue.statements[-1][0] == glue.created[1]["Id"]
    assert any("encerrou" in a for a in avisos)


def test_sessao_que_caiu_entre_a_conferencia_e_o_envio(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    hub.run(motor, "a")
    glue.run_errors = [IllegalSessionStateException("Session is not ready")]
    assert hub.run(motor, "b")["ok"]                        # recusada no envio: cria outra e reenvia
    assert len(glue.created) == 2
    assert [c for _, c in glue.statements] == ["a", "b"]    # a query rodou uma vez só


def test_nao_reenvia_query_que_chegou_a_rodar(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida(),
                          get_statement_errors=[IllegalSessionStateException("Session stopped")])
    with pytest.raises(IllegalSessionStateException):
        hub.run(_motor(glue), "a")
    assert len(glue.statements) == 1 and len(glue.created) == 1


def test_sessao_ocupada_espera_e_tenta_de_novo(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida(),
                          run_errors=[SessionBusyException("busy"), SessionBusyException("busy")])
    avisos = []
    assert hub.run(_motor(glue), "a", avisos.append)["ok"]
    assert any("ocupada" in a for a in avisos)


def test_sessao_ocupada_por_muito_tempo_vira_erro_claro(hub, monkeypatch):
    glue = FakeGlueClient(session_states=["READY"], output=_saida(),
                          run_errors=[SessionBusyException("busy")] * 3)
    relogio = iter(range(0, 10_000, 40))
    monkeypatch.setattr(session_hub.time, "time", lambda: next(relogio))
    with pytest.raises(EngineError, match="ocupada"):
        hub.run(_motor(glue), "a")


def test_cancelar_pelo_botao(hub):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING", "CANCELLED"])
    motor = _motor(glue)
    slot = hub.slot(motor)
    slot.running = {"session": "sqs-x", "id": 3}
    assert hub.cancel_running(motor) is True
    assert glue.cancelled == [3] and slot.running is None
    assert hub.cancel_running(motor) is False


# --------------------------------------------------------------------------- duas execuções na mesma sessão (QA-01)
# A e B são duas abas (dois motores) da mesma conta/região. A intercalação é feita com callbacks:
# B roda dentro de um callback de A, sem threads nem sleep.
class _Rerun(BaseException):
    """Como o RerunException do Streamlit: interrompe a espera sem ser uma Exception."""


class ThrottlingException(Exception):
    pass


def _b_tenta_rodar(hub, glue, saidas):
    try:
        saidas.append(hub.run(_motor(glue), "b"))
    except EngineError as e:
        saidas.append(e)


@pytest.mark.parametrize("momento", ["antes_do_id", "depois_do_id"])
def test_outra_aba_nao_envia_nem_cancela_a_execucao_em_andamento(hub, momento):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING", "RUNNING", "AVAILABLE"],
                          output=_saida())
    saidas_b = []
    if momento == "antes_do_id":                     # A já chamou run_statement, o Glue ainda não devolveu o ID
        enviar = glue.run_statement

        def run_statement_de_a(SessionId, Code):
            if not saidas_b:
                _b_tenta_rodar(hub, glue, saidas_b)
            return enviar(SessionId, Code)

        glue.run_statement = run_statement_de_a
        avisos_a = lambda m: None                    # noqa: E731
    else:                                            # A já recebeu o ID e está acompanhando a query
        def avisos_a(m):
            if m.startswith("Query:") and not saidas_b:
                _b_tenta_rodar(hub, glue, saidas_b)

    motor_a = _motor(glue)
    assert hub.run(motor_a, "a", avisos_a)["ok"]
    assert len(saidas_b) == 1 and isinstance(saidas_b[0], EngineError) and "em andamento" in str(saidas_b[0])
    assert [c for _, c in glue.statements] == ["a"]   # uma submissão
    assert glue.cancelled == []                       # nenhum cancelamento automático
    assert len(glue.created) == 1                     # nenhuma sessão extra
    assert hub.slot(motor_a).running is None


def test_depois_que_a_termina_b_usa_a_sessao_e_callback_atrasado_de_a_nao_apaga_b(hub):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING", "AVAILABLE"], output=_saida())
    motor_a = _motor(glue)
    callbacks_de_a = []
    rodar = motor_a.run

    def run_de_a(code, on_status, **kw):
        callbacks_de_a.append(kw["on_submitted"])
        return rodar(code, on_status, **kw)

    motor_a.run = run_de_a
    assert hub.run(motor_a, "a")["ok"]
    slot = hub.slot(motor_a)
    assert slot.running is None

    durante_b = []

    def avisos_b(m):
        if m.startswith("Query:") and not durante_b:
            callbacks_de_a[0](99)                     # o on_submitted de A chega atrasado
            durante_b.append(dict(slot.running))

    glue.statement_states = ["RUNNING", "AVAILABLE"]
    assert hub.run(_motor(glue), "b", avisos_b)["ok"]
    assert durante_b[0]["id"] == 2 and durante_b[0]["session"] == slot.session_id   # continua sendo o de B
    assert [c for _, c in glue.statements] == ["a", "b"] and len(glue.created) == 1 and glue.cancelled == []
    assert slot.running is None


def test_falha_antes_do_envio_libera_a_sessao(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida(), run_errors=[RuntimeError("rede caiu")])
    motor = _motor(glue)
    with pytest.raises(RuntimeError):
        hub.run(motor, "a")
    assert hub.slot(motor).running is None
    assert hub.run(_motor(glue), "b")["ok"]
    assert [c for _, c in glue.statements] == ["b"] and glue.cancelled == []


def test_falha_no_acompanhamento_depois_do_envio_preserva_o_id(hub):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING", "AVAILABLE"], output=_saida(),
                          get_statement_errors=[ThrottlingException("Rate exceeded")])
    motor = _motor(glue)
    with pytest.raises(ThrottlingException):
        hub.run(motor, "a")
    slot = hub.slot(motor)
    assert slot.running["id"] == 1 and slot.running["session"] == slot.session_id   # estado remoto desconhecido
    with pytest.raises(EngineError, match="em andamento"):
        hub.run(_motor(glue), "b")                    # a query de A ainda roda no Glue
    assert [c for _, c in glue.statements] == ["a"] and glue.cancelled == []   # sem reenvio nem cancelamento
    glue.statement_states = ["RUNNING", "CANCELLED"]
    assert hub.cancel_running(_motor(glue)) is True   # cancelamento explícito continua disponível
    assert glue.cancelled == [1] and slot.running is None


def test_espera_interrompida_pela_tela_mantem_o_rastreio_para_cancelar(hub):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING", "RUNNING", "AVAILABLE"],
                          output=_saida())
    motor = _motor(glue)

    def interrompe(m):
        if m.startswith("Query:"):
            raise _Rerun()

    with pytest.raises(_Rerun):
        hub.run(motor, "a", interrompe)
    slot = hub.slot(motor)
    assert slot.running["id"] == 1
    with pytest.raises(EngineError, match="em andamento"):
        hub.run(_motor(glue), "b")                    # uma aba nova não prova que a anterior foi abandonada
    assert glue.cancelled == []
    glue.statement_states = ["RUNNING", "CANCELLED"]
    assert hub.cancel_running(motor) is True          # botão Cancelar depois do rerun
    assert glue.cancelled == [1] and slot.running is None
    glue.statement_states = ["AVAILABLE"]
    assert hub.run(motor, "c")["ok"] and [c for _, c in glue.statements] == ["a", "c"]


def test_execucao_interrompida_que_ja_terminou_libera_a_sessao(hub):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING"], output=_saida())
    motor = _motor(glue)

    def interrompe(m):
        if m.startswith("Query:"):
            raise _Rerun()

    with pytest.raises(_Rerun):
        hub.run(motor, "a", interrompe)
    glue.statement_states = ["AVAILABLE"]             # a query terminou enquanto ninguém acompanhava
    assert hub.run(_motor(glue), "b")["ok"]
    assert [c for _, c in glue.statements] == ["a", "b"] and glue.cancelled == []
    assert hub.slot(motor).running is None


def test_execucao_interrompida_cuja_sessao_caiu_nao_trava_a_proxima(hub):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING"], output=_saida())
    motor = _motor(glue)

    def interrompe(m):
        if m.startswith("Query:"):
            raise _Rerun()

    with pytest.raises(_Rerun):
        hub.run(motor, "a", interrompe)
    glue.get_statement_errors = [IllegalSessionStateException("Session stopped")]
    _envelhece(hub, motor)
    glue.session_states = ["TIMEOUT", "READY"]
    glue.statement_states = ["AVAILABLE"]
    assert hub.run(_motor(glue), "b")["ok"]          # a sessão antiga caiu: cria outra e roda
    assert len(glue.created) == 2 and glue.cancelled == []


def test_cancelar_enquanto_a_query_esta_sendo_enviada(hub):
    glue = FakeGlueClient(session_states=["READY"], statement_states=["RUNNING", "CANCELLED"], output=_saida())
    enviar = glue.run_statement
    pedidos = []

    def run_statement_lento(SessionId, Code):
        pedidos.append(hub.cancel_running(_motor(glue)))   # Cancelar antes de o Glue devolver o ID
        return enviar(SessionId, Code)

    glue.run_statement = run_statement_lento
    motor = _motor(glue)
    res = hub.run(motor, "a")
    assert pedidos == [True] and glue.cancelled == [1] and not res["ok"]
    assert hub.slot(motor).running is None


class _MotorLocal:
    """Spark local simulado: roda no próprio processo. ao_rodar simula outra aba chegando no meio."""
    kind = "local"

    def __init__(self, ao_rodar=None, falha=None):
        self.ao_rodar, self.falha, self.rodou, self.session_id = ao_rodar, falha, [], "local"

    def ensure_session(self, on_status=lambda m: None):
        return "local"

    def run(self, code, on_status=lambda m: None, **_):
        self.rodou.append(code)
        if self.ao_rodar:
            chegada, self.ao_rodar = self.ao_rodar, None
            chegada()
        if self.falha:
            raise self.falha
        return {"ok": True, "columns": [], "rows": [], "log": []}


def test_spark_local_roda_uma_query_por_vez(hub):
    # as abas dividem o mesmo processo e as mesmas variáveis do código: a segunda não roda junto
    b, avisos = _MotorLocal(), []

    def b_chega():
        with pytest.raises(session_hub.ExecutionInProgress) as e:
            hub.run(b, "query de B")
        avisos.append(str(e.value))

    a = _MotorLocal(ao_rodar=b_chega)
    assert hub.run(a, "query de A")["ok"]
    assert a.rodou == ["query de A"] and b.rodou == []
    assert "Spark local" in avisos[0] and "Cancelar" not in avisos[0]       # no local não há o que cancelar
    assert hub.run(b, "query de B")["ok"] and b.rodou == ["query de B"]     # depois de A, B roda
    # uma falha (ou a tela interrompendo) também libera: a execução local sempre termina neste processo
    with pytest.raises(RuntimeError):
        hub.run(_MotorLocal(falha=RuntimeError("quebrou")), "c")
    assert hub.slot(b).running is None and hub.run(b, "de novo")["ok"]


# --------------------------------------------------------------------------- sessão anterior (app reiniciado)
def _anterior(sid, inst, status="READY", dono=ARN):
    return {"Id": sid, "Status": status, "CreatedOn": "2026-10-29", "IdleTimeout": 30,
            "Description": f"Spark Query Studio · {inst.fingerprint()}", "Tags": {engines.OWNER_TAG: dono}}


def test_reaproveita_sessao_anterior_com_a_mesma_configuracao(hub):
    inst = InstanceConfig(num_workers=4)
    glue = FakeGlueClient(session_states=["READY"], output=_saida(),
                          listed_sessions=[_anterior("sqs-antiga", inst)])
    motor = _motor(glue, inst)
    avisos = []
    assert hub.run(motor, "a", avisos.append, fingerprint=inst.fingerprint())["ok"]
    assert glue.created == [] and glue.statements[0][0] == "sqs-antiga"
    assert hub.slot(motor).adopted == "sqs-antiga" and any("Reaproveitando" in a for a in avisos)


def test_nao_reaproveita_sessao_com_outra_configuracao(hub):
    inst = InstanceConfig(num_workers=4)
    glue = FakeGlueClient(session_states=["READY"], output=_saida(),
                          listed_sessions=[_anterior("sqs-outra", InstanceConfig(num_workers=10)),
                                           _anterior("sqs-de-outro", inst, dono="arn:aws:sts::1:assumed-role/X/y")])
    motor = _motor(glue, inst)
    hub.run(motor, "a", fingerprint=inst.fingerprint())
    assert len(glue.created) == 1
    assert [s["Id"] for s in hub.slot(motor).reusable] == ["sqs-outra"]     # fica oferecida na tela


def test_escolher_sessao_anterior_na_tela(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    hub.adopt(motor, {"Id": "sqs-escolhida", "Status": "READY", "fingerprint": "x", "IdleTimeout": 60})
    hub.run(motor, "a")
    assert glue.created == [] and glue.statements[0][0] == "sqs-escolhida"


# --------------------------------------------------------------------------- segundo plano
def _espera(cond, limite=5):
    fim = time.monotonic() + limite
    while not cond() and time.monotonic() < fim:
        threading.Event().wait(0.01)
    assert cond()


def test_inicio_em_segundo_plano_e_a_execucao_usa_a_mesma_sessao(hub):
    glue = FakeGlueClient(session_states=["PROVISIONING", "PROVISIONING", "READY"], output=_saida())
    motor = _motor(glue)
    assert hub.start_background(motor) is True
    _espera(lambda: not hub.slot(motor).starting)
    slot = hub.slot(motor)
    assert slot.session_id == glue.created[0]["Id"] and slot.status == "READY" and slot.error is None
    hub.run(motor, "a")
    assert len(glue.created) == 1


def test_erro_no_inicio_em_segundo_plano_vai_para_a_tela(hub):
    motor = _motor(FakeGlueClient(), glue_role_arn="")
    hub.start_background(motor)
    _espera(lambda: not hub.slot(motor).starting)
    assert "IAM Role" in hub.slot(motor).error


def test_execucao_espera_a_sessao_que_ja_esta_subindo(hub):
    entrou, liberar = threading.Event(), threading.Event()
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    criar = glue.create_session

    def create_session_lento(**kw):
        entrou.set()
        liberar.wait(5)
        return criar(**kw)

    glue.create_session = create_session_lento
    motor = _motor(glue)
    hub.start_background(motor)
    assert entrou.wait(5)                       # o segundo plano está criando a sessão
    resultado = []
    t = threading.Thread(target=lambda: resultado.append(hub.run(_motor(glue), "a")))
    t.start()
    threading.Event().wait(0.05)
    assert not glue.statements                  # a execução está esperando, sem criar outra sessão
    liberar.set()
    t.join(5)
    assert resultado and resultado[0]["ok"]
    assert len(glue.created) == 1 and [c for _, c in glue.statements] == ["a"]


# --------------------------------------------------------------------------- tela
def test_status_da_tela_usa_cache(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    hub.run(motor, "a")
    chamadas = len(glue.get_session_calls)
    assert hub.status(motor) == "READY" and hub.status(motor) == "READY"
    assert len(glue.get_session_calls) == chamadas
    _envelhece(hub, motor)
    glue.session_states = ["TIMEOUT"]
    assert hub.status(motor) == "TIMEOUT" and hub.slot(motor).session_id is None


def test_contas_diferentes_tem_sessoes_diferentes(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    hub.run(_motor(glue, profile="dev"), "a")
    hub.run(_motor(glue, profile="prod"), "b")
    assert len(glue.created) == 2


def test_encerrar(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    hub.run(motor, "a")
    sid = hub.slot(motor).session_id
    hub.stop(motor)
    assert glue.stopped == [sid] and hub.slot(motor).session_id is None


def test_horario_previsto_de_encerramento(hub, monkeypatch):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue, InstanceConfig(idle_timeout_min=30))
    monkeypatch.setattr(session_hub.time, "time", lambda: 1_000.0)
    hub.run(motor, "a")
    assert hub.slot(motor).expected_end() == 1_000.0 + 30 * 60


# --------------------------------------------------------------------------- configuração da sessão ativa (QA-02)
FP_50 = InstanceConfig(glue_version="5.0").fingerprint()
FP_40 = InstanceConfig(glue_version="4.0").fingerprint()


def _sessao_ativa_50(hub, glue, caminho):
    """Sessão Glue 5.0 já registrada no hub, em cada um dos três caminhos do _ensure_locked."""
    motor = _motor(glue, InstanceConfig(glue_version="5.0"))
    status = "PROVISIONING" if caminho == "provisionando" else "READY"
    hub.adopt(motor, {"Id": "sqs-glue50", "Status": status, "fingerprint": FP_50, "IdleTimeout": 30})
    if caminho == "status_reconsultado":
        _envelhece(hub, motor)
        glue.session_states = ["READY"]
    elif caminho == "provisionando":
        glue.session_states = ["PROVISIONING", "READY"]
    return hub.slot(motor)


CAMINHOS = ["cache_ready_recente", "status_reconsultado", "provisionando"]


@pytest.mark.parametrize("caminho", CAMINHOS)
def test_mesma_configuracao_reaproveita_a_sessao(hub, caminho):
    glue = FakeGlueClient(output=_saida())
    slot = _sessao_ativa_50(hub, glue, caminho)
    motor = _motor(glue, InstanceConfig(glue_version="5.0"))
    assert hub.run(motor, "a", fingerprint=FP_50)["ok"]
    assert glue.created == [] and glue.statements == [("sqs-glue50", "a")] and slot.session_id == "sqs-glue50"


@pytest.mark.parametrize("caminho", CAMINHOS)
def test_configuracao_diferente_nao_roda_na_sessao_ativa(hub, caminho):
    glue = FakeGlueClient(output=_saida())
    slot = _sessao_ativa_50(hub, glue, caminho)
    motor = _motor(glue, InstanceConfig(glue_version="4.0"))
    with pytest.raises(EngineError, match="versão do Glue") as erro:
        hub.run(motor, "a", fingerprint=FP_40)
    assert "5.0" in str(erro.value) and "4.0" in str(erro.value)
    assert glue.statements == [] and glue.created == [] and glue.stopped == []   # nada enviado, criado ou parado
    assert slot.session_id == "sqs-glue50" and slot.running is None               # a sessão é preservada


def test_sessao_sem_configuracao_conhecida_nao_e_tratada_como_compativel(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    hub.adopt(motor, {"Id": "sqs-desconhecida", "Status": "READY", "IdleTimeout": 30})
    with pytest.raises(EngineError, match="confirmar"):
        hub.run(motor, "a", fingerprint=FP_50)
    assert glue.statements == [] and glue.created == [] and glue.stopped == []


def test_divergencia_nao_mostra_os_argumentos_extras(hub):
    glue = FakeGlueClient(session_states=["READY"], output=_saida())
    motor = _motor(glue)
    com_extra = InstanceConfig(glue_version="5.0", extra_args={"--conf": "spark.x.token=SEGREDO"}).fingerprint()
    hub.adopt(motor, {"Id": "sqs-extra", "Status": "READY", "fingerprint": com_extra, "IdleTimeout": 30})
    with pytest.raises(EngineError) as erro:
        hub.run(motor, "a", fingerprint=FP_50)
    assert "argumentos extras" in str(erro.value) and "SEGREDO" not in str(erro.value)
