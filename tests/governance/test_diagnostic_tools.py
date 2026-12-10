from copy import deepcopy

import pytest

from bt.governance.data_requirements import RequirementsError, fingerprint
from bt.governance.diagnostic_tools import run_diagnostic
from bt.governance.requirements_feasibility import plan_requirements
from tests.governance.test_design_adequacy import contract
from tests.governance.test_requirements_feasibility import evidence

SOURCE = "c"*40


def setup(tool="design_adequacy_v1"):
    document = {"claim": "Synthetic test assumption, not verified market evidence"}
    catalog = {fingerprint(document): document}
    design = contract()
    design["meaningful_effect"]["evidence_digests"] = list(catalog)
    request = dict(schema_version="native-diagnostic-request-v1", tool=tool,
        source_commit=SOURCE, subject_digest="b"*64, payload=design)
    return request, catalog


def run(request, catalog, **kwargs):
    return run_diagnostic(request, runtime_source_commit=SOURCE, evidence_catalog=catalog, **kwargs)


@pytest.mark.parametrize('count', [19, 300, 1024])
def test_resource_contract_retains_large_catalog(count):
    from copy import deepcopy
    request, catalog = setup()
    for i in range(count - 1):
        document = {'retained_evidence': i}
        catalog[fingerprint(document)] = document
    before = deepcopy(catalog)
    receipt = run(request, catalog)
    assert receipt['evidence_catalog_digest'] == fingerprint(before)
    assert catalog == before


@pytest.mark.parametrize('kind', ['count', 'document', 'envelope', 'hash'])
def test_resource_contract_rejects_without_dropping_evidence(kind):
    from copy import deepcopy
    request, catalog = setup()
    if kind == 'count':
        for i in range(1024):
            document = {'retained_evidence': i}
            catalog[fingerprint(document)] = document
    elif kind == 'document':
        document = {'text': 'x' * 1048576}
        catalog[fingerprint(document)] = document
    elif kind == 'envelope':
        request['payload']['large'] = 'x' * (3 * 1048576)
    else:
        catalog[next(iter(catalog))]['changed'] = True
    before = deepcopy(catalog)
    with pytest.raises(RequirementsError):
        run(request, catalog)
    assert catalog == before


def test_receipt_reproducibility_and_evidence_binding():
    request, catalog = setup()
    receipt = run(request, catalog)
    assert receipt == run(request, catalog)
    assert receipt['execution_authority'] is receipt['scientific_certification'] is False
    assert receipt['receipt_digest'] == fingerprint({k:v for k,v in receipt.items() if k!='receipt_digest'})
    assert receipt['implementation_digests']
    assert receipt['result']['status'] == 'requires_independent_review_and_native_calibration'


@pytest.mark.parametrize('change', ['source', 'evidence', 'missing', 'oversize'])
def test_binding_or_input_failure_precedes_calculation(change):
    request, catalog = setup()
    if change == 'source': request['source_commit'] = 'a'*40
    if change == 'evidence': catalog[next(iter(catalog))]['claim'] = 'changed'
    if change == 'missing': catalog = {}
    if change == 'oversize': request['payload']['estimand'] = 'x'*(3*1048576+1)
    with pytest.raises(RequirementsError): run(request, catalog)


def test_unknown_and_disabled_tools_defer_not_import():
    request, catalog = setup('__import__("os")')
    assert run(request, catalog)['result']['status'] == 'await_engineering'
    request['tool'] = 'design_adequacy_v1'
    assert run(request, catalog, disabled_tools=('design_adequacy_v1',))['result']['status'] == 'await_engineering'


def calibration():
    request, catalog = setup('residual_calibration_v1')
    design = request['payload']
    design['estimator_id'] = 'frozen_residual_contrast_v1'
    design['multiplicity'] = 'single_primary_one_sided_0.05'
    design['eligibility_policy'] = 'all_synthetic_rows'
    design['undefined_replicate_policy'] = 'invalidate_experiment'
    design['calibration'].update(outer_replicates=3, inner_replicates=99,
        max_work_units=100000, dgp_ids=['iid_null_v1','ar_null_v1','iid_shift_v1'])
    request['payload'] = dict(design=design, sample_size=80, block_length=12)
    return request, catalog


def test_registered_calibration_has_scoped_metrics_and_known_truth():
    request, catalog = calibration()
    report = run(request, catalog)
    assert report == run(request, catalog)
    assert report['evidence_kind'] == 'synthetic_calibration'
    for item in report['result']['results']:
        assert item['valid_experiments'] + item['invalid_experiments'] == 3
        assert item['rejection_all_experiments']['denominator'] == 3
    assert report['result']['results'][0]['truth_primary'] == 0
    assert report['result']['results'][2]['truth_primary'] == .25


def test_unsupported_estimator_and_excessive_work_never_execute():
    request, catalog = calibration()
    request['payload']['design']['estimator_id'] = 'full_candidate_ols'
    assert run(request, catalog)['result']['status'] == 'await_engineering'
    request, catalog = calibration()
    request['payload']['design']['calibration']['max_work_units'] = 1000
    with pytest.raises(RequirementsError): run(request, catalog)


def test_large_declaration_cannot_raise_execution_ceiling(monkeypatch):
    import bt.governance.diagnostic_tools as tools
    request, catalog = calibration()
    request['payload']['design']['calibration'].update(
        outer_replicates=104, inner_replicates=10000,
        max_work_units=266_240_000)

    def forbidden(*args, **kwargs):
        pytest.fail('Execution began before the work ceiling check')

    monkeypatch.setattr(tools.random, 'Random', forbidden)
    monkeypatch.setattr(tools, 'paired_bootstrap', forbidden)
    with pytest.raises(RequirementsError, match='admitted work budget'):
        run(request, catalog)

    request['tool'] = 'design_adequacy_v1'
    request['payload'] = request['payload']['design']
    receipt = run(request, catalog)
    assert receipt['execution_authority'] is False
    assert receipt['scientific_certification'] is False


def test_native_planning_carries_diagnostic_and_defers_unavailable_tool():
    e = evidence()
    source = 'a'*40
    request, catalog = setup('not_registered')
    request['source_commit'] = source
    request['subject_digest'] = fingerprint(e['discovery_candidate'])
    e.update(diagnostic_request=request, diagnostic_evidence_catalog=catalog)
    report = plan_requirements(e, source_commit=source)
    assert report['status'] == 'deferred'
    assert 'diagnostic:await_engineering' in report['reasons']
    assert report['native_diagnostic']['request_digest'] == fingerprint(request)


def test_recursive_dispatch_rejected():
    request, catalog = setup('requirements_feasibility_v1')
    request['payload'] = {'diagnostic_request': {}}
    with pytest.raises(RequirementsError, match='recursive'): run(request, catalog)


@pytest.mark.parametrize('field,value', [
    ('multiplicity', 'joint_holm'), ('eligibility_policy', 'candidate_filter'),
    ('undefined_replicate_policy', 'drop_draws'),
])
def test_unsupported_policy_cannot_be_approximated(field, value):
    request, catalog = calibration()
    request['payload']['design'][field] = value
    report = run(request, catalog)
    assert report['result']['status'] == 'await_engineering'
    assert report['evidence_kind'] == 'design_diagnostic'


def test_dgp_order_does_not_change_random_streams():
    request, catalog = calibration()
    first = run(request, catalog)['result']['results']
    request['payload']['design']['calibration']['dgp_ids'].reverse()
    assert first == list(reversed(run(request, catalog)['result']['results']))


@pytest.mark.parametrize('declared_budget', [1000000, 266240000])
def test_structured_design_never_runs_the_legacy_marginal_probe(monkeypatch, declared_budget):
    from tests.governance.test_calibration_consistency import experiment_fixture
    from bt.governance import diagnostic_tools
    experiment, design, cal = experiment_fixture()
    cal['max_work_units'] = declared_budget
    request, catalog = calibration()
    request['payload']['design'].update(experiment=experiment, calibration_design=design, calibration=cal)
    monkeypatch.setattr(diagnostic_tools, '_calibrate', lambda *_: pytest.fail('Wrong executor must not run'))
    assert run(request, catalog)['result']['reason'] == 'structured_calibration_executor_unavailable'
    request['payload']['design']['calibration_design'] = {}
    assert run(request, catalog)['result']['status'] == 'requires_method_correction'
