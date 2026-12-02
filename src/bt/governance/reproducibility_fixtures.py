"""Bounded synthetic seed/stream fixtures; no arbitrary code or market data."""
import hashlib

import numpy as np

from bt.governance.data_requirements import RequirementsError, fingerprint


def reproducibility_fixtures(payload):
    if not isinstance(payload, dict) or set(payload) != {'cases', 'max_work_units'}:
        raise RequirementsError('invalid fixture payload')
    cases, budget = payload['cases'], payload['max_work_units']
    if type(budget) is not int or not 1 <= budget <= 10000000:
        raise RequirementsError('invalid fixture work budget')
    if not isinstance(cases, list) or not 1 <= len(cases) <= 16:
        raise RequirementsError('fixture case count exceeds bound')
    validated, work = [], 0
    generators = {'PCG64': np.random.PCG64, 'PCG64DXSM': np.random.PCG64DXSM}
    for case in cases:
        if not isinstance(case, dict) or set(case) != {
                'preimage_utf8', 'seed_bytes', 'byte_order', 'generator', 'integer_high', 'draw_count'}:
            raise RequirementsError('invalid fixture case fields')
        text = case['preimage_utf8']
        if not isinstance(text, str):
            raise RequirementsError('fixture preimage must be explicit UTF-8 text')
        try:
            raw = text.encode('utf-8')
        except UnicodeError as exc:
            raise RequirementsError('invalid fixture UTF-8') from exc
        if not 1 <= len(raw) <= 4096:
            raise RequirementsError('fixture preimage exceeds bound')
        if (type(case['seed_bytes']) is not int or not 1 <= case['seed_bytes'] <= 32
                or case['byte_order'] not in ('big', 'little')
                or not isinstance(case['generator'], str) or case['generator'] not in generators
                or type(case['integer_high']) is not int or not 1 <= case['integer_high'] <= 2**31
                or type(case['draw_count']) is not int or not 1 <= case['draw_count'] <= 256):
            raise RequirementsError('invalid fixture seed or stream bounds')
        work += len(raw) + case['draw_count']
        validated.append((case, raw))
    if work > budget:
        raise RequirementsError('fixture exceeds admitted work budget')
    results = []
    for case, raw in validated:
        hashed = hashlib.sha256(raw).digest()
        seed = int.from_bytes(hashed[:case['seed_bytes']], case['byte_order'], signed=False)
        rng = np.random.Generator(generators[case['generator']](seed))
        draws = rng.integers(0, case['integer_high'], size=case['draw_count'],
                             dtype=np.int64, endpoint=False).tolist()
        results.append({'case': dict(case), 'preimage_hex': raw.hex(),
            'sha256': hashed.hex(), 'seed_unsigned_decimal': str(seed),
            'draw_indices': draws, 'stream_digest': fingerprint(draws)})
    return {'status': 'synthetic_fixture_only', 'work_units': work,
        'runtime': {'numpy_version': np.__version__}, 'cases': results,
        'seed_rule': 'Unsigned first seed_bytes of SHA-256(UTF-8 preimage), explicit byte order; no normalization.',
        'stream_rule': 'NumPy Generator integer draws, int64, low=0, high exclusive; digest is canonical JSON integer-list SHA-256.',
        'scope': 'Exact reproducibility fixtures only; no estimator validity, uncertainty calibration, market outcomes or scientific acceptance.'}
