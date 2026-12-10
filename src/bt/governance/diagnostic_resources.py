"""Native diagnostic resource contract v1; mirrored byte-for-byte in Bulletproof.

Capacity is not scientific validity. Never trim a catalog to pass these checks.
"""
import hashlib
import json

CONTRACT = {
    'schema_version': 'native-diagnostic-resources-v1',
    'max_documents': 1024,
    'max_document_bytes': 1048576,
    'max_envelope_bytes': 3 * 1048576,
    'overflow': 'await_authority_or_capacity_preserve_evidence',
}


class DiagnosticCapacityError(ValueError):
    pass


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=True, allow_nan=False).encode()


def validate_resources(request, catalog, contract=CONTRACT):
    if not isinstance(request, dict) or not isinstance(catalog, dict):
        raise ValueError('Invalid diagnostic request/catalog mapping')
    measurements = {'documents': len(catalog), 'largest_document_bytes': 0,
                    'envelope_bytes': len(canonical(dict(request=request, evidence_catalog=catalog)))}
    for ref, document in catalog.items():
        if not isinstance(document, dict):
            raise ValueError('Invalid diagnostic evidence document')
        raw = canonical(document)
        if hashlib.sha256(raw).hexdigest() != ref:
            raise ValueError('evidence content digest mismatch')
        measurements['largest_document_bytes'] = max(measurements['largest_document_bytes'], len(raw))
    exceeded = [name for name, limit in (
        ('documents', 'max_documents'), ('largest_document_bytes', 'max_document_bytes'),
        ('envelope_bytes', 'max_envelope_bytes')) if measurements[name] > contract[limit]]
    if exceeded:
        raise DiagnosticCapacityError('Diagnostic capacity exceeded: ' + ', '.join(exceeded)
            + '; measurements=' + json.dumps(measurements, sort_keys=True)
            + '; preserve complete evidence and await capacity')
    return {'contract': dict(contract), 'measurements': measurements,
            'evidence_catalog_digest': hashlib.sha256(canonical(catalog)).hexdigest(),
            'scientific_approval': False, 'execution_authority': False}
