import ast
import json
from pathlib import Path
import subprocess
import sys

import pytest
from data_provider import data as crypto, manifest
from data_provider import moex_data
from data_provider.errors import DataError
from core.data_input import prepare_input,replay_input,DataInputError
from tests._data_input_helpers import publish as crypto_pack
from ._moex_helpers import T,H,published


def test_dense_positive_and_real_crypto_routes(tmp_path,monkeypatch):
    root,ident=published(tmp_path/'moex')
    assert moex_data.inspect_pack(root,verify=True)['verified']
    assert len(moex_data.load_slice(root,ident,start=T,end=T+4*H).base)==48
    source=crypto_pack(tmp_path/'crypto');pin=prepare_input(source,date_filter=False).facts
    descriptor=dict(source,pack_root=str(root))
    def denied(*a,**k):pytest.fail('old payload route reached')
    monkeypatch.setattr(crypto,'require_pyarrow',denied)
    operations=[lambda:crypto.inspect_pack(root),
                lambda:crypto.load_slice(root,source['instrument_id'],start='2024-01-01T00:00:00Z',end='2024-01-02T00:00:00Z'),
                lambda:prepare_input(descriptor,date_filter=False),
                lambda:replay_input(pin,root_override=str(root))]
    for operation in operations:
        with pytest.raises((DataError,DataInputError),match='unsupported_market'):operation()
    raw=json.loads((root/'manifest.json').read_text());raw['schema_version']=1
    with pytest.raises(DataError,match='unsupported_market'):manifest.validate_manifest(raw)


def test_strategy_lab_actual_preflight_refusal(tmp_path,monkeypatch):
    from tools.strategy_lab.generate import generate_dataset
    from tools.strategy_lab import parquet
    from tools.strategy_lab.config import REPO_ROOT
    root,_=published(tmp_path/'moex')
    spec=REPO_ROOT/'tools/strategy_lab/runspecs/s07_off_example.json'
    monkeypatch.setattr(parquet,'execute_grid_v2_candidates',lambda *a,**k:pytest.fail('strategy execution'))
    with pytest.raises(Exception,match='unsupported_market'):
        generate_dataset(spec,data_root=root,output_dir=tmp_path/'out',window_selectors=[2],preflight_only=True)
    assert not (tmp_path/'out/manifest.json').exists()


def test_actual_locate_pack_refuses_before_persistence(tmp_path,monkeypatch):
    from core import storage
    from ui.server import app
    from tests._data_input_helpers import grid_payload
    root,_=published(tmp_path/'moex')
    pin=prepare_input(crypto_pack(tmp_path/'crypto'),date_filter=False).facts
    saved={'study':{'study_id':'moex-refusal','strategy_id':'s03_reversal_v11_regime_er_b2',
                    'config_json':{**grid_payload(),'data_input':pin}},'trials':[]}
    monkeypatch.setattr(storage,'load_study_from_db',lambda _:saved)
    monkeypatch.setattr(storage,'update_study_config_json',lambda *a,**k:pytest.fail('locator persisted'))
    monkeypatch.setattr(crypto,'require_pyarrow',lambda:pytest.fail('legacy payload decoded'))
    with app.test_client() as client:
        response=client.post('/api/studies/moex-refusal/locate-parquet-pack',json={'packRoot':str(root)})
    assert response.status_code==400,response.get_data(as_text=True)
    assert 'unsupported_market' in response.get_json()['error']


def test_pattern_lab_real_study_admission(tmp_path,monkeypatch):
    from tools.pattern_lab import study
    from ._helpers import study_request,study_protocol,fixed_horizon_model,TWO_GREEN_EVERY_BAR
    root,_=published(tmp_path/'moex')
    request=study_request(protocol=study_protocol(first_ms=T,coverage_end_ms=T+4*H),
                          start_ms=T+H,end_ms=T+4*H,warmup_ms=T,timeframes=[5],
                          hypotheses=[TWO_GREEN_EVERY_BAR],models=[fixed_horizon_model(5,[5])])
    with pytest.raises(Exception,match='unsupported_market'):
        study.run_study(request=request,data_root=root,output_root=tmp_path/'study')


@pytest.mark.parametrize('first',['provider','lab'])
def test_both_fresh_import_orders_offline_and_lazy(first):
    code='''
import sys
sys.path.insert(0,'src')
def deny(event,args):
    if event.startswith(('socket.','urllib.')):raise AssertionError(event)
sys.addaudithook(deny)
ORDER
assert 'pyarrow.parquet' not in sys.modules
assert not any(n.startswith(('core','flask','ui','strategies','src.data_provider')) for n in sys.modules)
assert data_provider.moex_data is sys.modules['data_provider.moex_data']
'''
    provider='import data_provider.moex_data, data_provider.moex_publication'
    order=provider+'\nimport tools.pattern_lab' if first=='provider' else 'import tools.pattern_lab\n'+provider
    result=subprocess.run([sys.executable,'-B','-X','utf8','-c',code.replace('ORDER',order)],capture_output=True,text=True,timeout=60)
    assert result.returncode==0,result.stderr


def test_foreign_moex_module_refused():
    code="import sys,types; m=types.ModuleType('data_provider.moex_data'); m.__file__='/foreign/moex_data.py'; sys.modules[m.__name__]=m; import tools.pattern_lab"
    result=subprocess.run([sys.executable,'-B','-X','utf8','-c',code],capture_output=True,text=True,timeout=60)
    assert result.returncode!=0 and 'Foreign data_provider' in result.stderr


def test_existing_provider_ast_restriction_remains_active():
    # Execute exactly the maintained scanner, without importing/collecting its test module.
    path=Path(__file__).with_name('test_pattern_lab_cli.py')
    tree=ast.parse(path.read_text(encoding='utf-8'))
    function=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='forbidden_provider_imports')
    namespace={'ast':ast}
    exec(compile(ast.Module(body=[function],type_ignores=[]),str(path),'exec'),namespace)
    provider=Path(__file__).resolve().parents[2]/'src/data_provider'
    for file in provider.rglob('*.py'):
        assert not namespace['forbidden_provider_imports'](file.read_text(encoding='utf-8')),file
