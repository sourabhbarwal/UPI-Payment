'use strict';

const protobuf = require('protobufjs');
const path = require('path');

const PROTO_DIR = path.join(__dirname, '../proto');

let _root = null;

async function getRoot() {
  if (_root) return _root;
  _root = new protobuf.Root();
  await _root.load([
    path.join(PROTO_DIR, 'bank_request.proto'),
    path.join(PROTO_DIR, 'bank_response.proto'),
    path.join(PROTO_DIR, 'payment_request.proto'),
    path.join(PROTO_DIR, 'payment_response.proto'),
  ], { keepCase: false });
  return _root;
}

async function encode(typeName, payload) {
  const root = await getRoot();
  const Type = root.lookupType(`pb.${typeName}`);
  const normalizedPayload = { ...payload };
  for (const field of Type.fieldsArray) {
    const value = normalizedPayload[field.name];
    if (typeof value !== 'string' || !['int64', 'uint64'].includes(field.type)) continue;
    if (!/^-?\d+$/.test(value)) {
      throw new Error(`Proto encode error [${typeName}]: ${field.name} must be an integer`);
    }

    const integer = BigInt(value);
    const minimum = field.type === 'uint64' ? 0n : -(1n << 63n);
    const maximum = field.type === 'uint64' ? (1n << 64n) - 1n : (1n << 63n) - 1n;
    if (integer < minimum || integer > maximum) {
      throw new Error(`Proto encode error [${typeName}]: ${field.name} is outside ${field.type} range`);
    }

    normalizedPayload[field.name] = protobuf.util.Long.fromString(
      value,
      field.type === 'uint64',
    );
  }

  const err = Type.verify(normalizedPayload);
  if (err) throw new Error(`Proto encode error [${typeName}]: ${err}`);
  return Buffer.from(Type.encode(Type.create(normalizedPayload)).finish());
}

async function decode(typeName, buffer) {
  const root = await getRoot();
  const Type = root.lookupType(`pb.${typeName}`);
  return Type.toObject(Type.decode(buffer), { longs: String });
}

module.exports = { encode, decode };
