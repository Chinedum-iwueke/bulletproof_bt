from copy import deepcopy
import numpy as np
import pytest

from bt.governance.data_requirements import RequirementsError, fingerprint
from bt.governance.diagnostic_tools import run_diagnostic
from bt.governance.reproducibility_fixtures import reproducibility_fixtures


def payload():
    return {'cases': [{'preimage_utf8': 'abc', 'seed_bytes': 8, 'byte_order': 'big',
        'generator': 'PCG64DXSM', 'integer_high': 17, 'draw_count': 8}], 'max_work_units': 1000}


@pytest.mark.parametrize('generator', ['PCG64', 'PCG64DXSM'])
@pytest.mark.parametrize('order', ['big', 'little'])
def test_exact_replay_and_explicit_runtime(generator, order):
    data = payload()
    data['cases'][0].update(generator=generator, byte_order=order)
    before = deepcopy(data)
    result = reproducibility_fixtures(data)
    case = result['cases'][0]
    sha = 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'
    seed = int.from_bytes(bytes.fromhex(sha)[:8], order)
    expected = np.random.Generator(getattr(np.random, generator)(seed)).integers(0, 17, 8, dtype=np.int64).tolist()
    assert case['preimage_hex'] == '616263' and case['sha256'] == sha
    assert case['seed_unsigned_decimal'] == str(seed)
    assert case['draw_indices'] == expected and case['stream_digest'] == fingerprint(expected)
    assert result['runtime']['numpy_version'] == np.__version__
    assert result['work_units'] == 11 and data == before
    assert reproducibility_fixtures(data) == result


@pytest.mark.parametrize('field,value', [
    ('preimage_utf8', 'x'*4097), ('preimage_utf8', '\ud800'),
    ('seed_bytes', True), ('seed_bytes', 33), ('generator', 'shell'),
    ('integer_high', 0), ('integer_high', True), ('integer_high', 2**31+1),
    ('draw_count', 257), ('draw_count', -1), ('byte_order', 'native')])
def test_invalid_cases_fail_before_generation(field, value):
    data = payload(); data['cases'][0][field] = value
    with pytest.raises(RequirementsError): reproducibility_fixtures(data)


def test_budget_and_case_bounds():
    data = payload(); data['max_work_units'] = 10
    with pytest.raises(RequirementsError): reproducibility_fixtures(data)
    data = payload(); data['cases'] *= 17
    with pytest.raises(RequirementsError): reproducibility_fixtures(data)
    data = payload(); data['command'] = 'not allowed'
    with pytest.raises(RequirementsError): reproducibility_fixtures(data)


def test_native_dispatch_binds_source_payload_and_no_execution_authority():
    source = 'a'*40
    request = dict(schema_version='native-diagnostic-request-v1', tool='reproducibility_fixtures_v1',
        source_commit=source, subject_digest='b'*64, payload=payload())
    receipt = run_diagnostic(request, runtime_source_commit=source, evidence_catalog={})
    assert receipt['request_digest'] == fingerprint(request)
    assert receipt['result']['status'] == 'synthetic_fixture_only'
    assert all(receipt[k] is False for k in ('execution_authority', 'scientific_certification', 'market_data_used'))
    assert 'reproducibility_fixtures.py' in receipt['implementation_digests']
    assert receipt['receipt_digest'] == fingerprint({k:v for k,v in receipt.items() if k!='receipt_digest'})
    disabled = run_diagnostic(request, runtime_source_commit=source, evidence_catalog={},
                              disabled_tools=['reproducibility_fixtures_v1'])
    assert disabled['result']['status'] == 'await_engineering'
