"""Lossless bounded packets. Segments change transport, never content or authority."""
import base64
import hashlib
import json

FORMAT = 'scientific-packet-v1'
SEGMENT_BYTES = 32768
STORAGE_BYTES = 3 * 1048576
WIRE_BYTES = 5 * 1048576


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True,
                      allow_nan=False).encode()


def pack(value, *, purpose):
    raw = canonical(value)
    if not isinstance(value, dict) or not raw or len(raw) > STORAGE_BYTES:
        raise ValueError('scientific_storage_budget_exceeded: retain source and await capacity; never truncate')
    segments = []
    for offset in range(0, len(raw), SEGMENT_BYTES):
        part = raw[offset:offset+SEGMENT_BYTES]
        segments.append(dict(offset=offset, sha256=hashlib.sha256(part).hexdigest(),
                             payload=base64.b64encode(part).decode('ascii')))
    return dict(schema_version=FORMAT, purpose=purpose, byte_count=len(raw),
        sha256=hashlib.sha256(raw).hexdigest(), segments=segments,
        scientific_approval=False, execution_authority=False)


def unpack(packet, *, purpose):
    if (not isinstance(packet, dict) or set(packet) != {
            'schema_version', 'purpose', 'byte_count', 'sha256', 'segments',
            'scientific_approval', 'execution_authority'}
            or packet['schema_version'] != FORMAT or packet['purpose'] != purpose
            or packet['scientific_approval'] is not False or packet['execution_authority'] is not False
            or type(packet['byte_count']) is not int or not 0 < packet['byte_count'] <= STORAGE_BYTES
            or not isinstance(packet['segments'], list)
            or len(packet['segments']) != (packet['byte_count'] + SEGMENT_BYTES-1)//SEGMENT_BYTES
            or len(canonical(packet)) > WIRE_BYTES):
        raise ValueError('Invalid scientific packet manifest or resource budget')
    raw = bytearray()
    for segment in packet['segments']:
        if (not isinstance(segment, dict) or set(segment) != {'offset', 'sha256', 'payload'}
                or type(segment['offset']) is not int or segment['offset'] != len(raw)
                or not isinstance(segment['payload'], str) or len(segment['payload']) > 4*((SEGMENT_BYTES+2)//3)):
            raise ValueError('Invalid scientific segment binding')
        part = base64.b64decode(segment['payload'], validate=True)
        if (len(part) != min(SEGMENT_BYTES, packet['byte_count']-len(raw))
                or hashlib.sha256(part).hexdigest() != segment['sha256']):
            raise ValueError('Scientific segment integrity failure')
        raw.extend(part)
    if len(raw) != packet['byte_count'] or hashlib.sha256(raw).hexdigest() != packet['sha256']:
        raise ValueError('Incomplete scientific packet')
    value = json.loads(raw)
    if not isinstance(value, dict) or canonical(value) != raw:
        raise ValueError('Scientific packet is not canonical JSON')
    return value
