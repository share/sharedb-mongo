module.exports = createPlainDataCopier;

function createPlainDataCopier(value) {
  var pristineCopy;
  try {
    pristineCopy = copyPlainData(value);
  } catch (error) {
    if (error instanceof TypeError) return undefined;
    throw error;
  }
  return function() {
    return copyPlainData(pristineCopy);
  };
}

function copyPlainData(value) {
  if (typeof value === 'function') throw new TypeError('Cannot copy a function');
  if (typeof value !== 'object' || value === null) return value;
  var prototype = Object.getPrototypeOf(value);
  if (prototype === Date.prototype) return new Date(value.getTime());
  if (prototype === Array.prototype) return value.map(copyPlainData);
  if (prototype === Object.prototype || prototype === null) return copyPlainObject(value, prototype);
  if (isObjectId(value)) return value;
  throw new TypeError('Cannot copy a class instance');
}

function isObjectId(value) {
  return value._bsontype === 'ObjectId' || value._bsontype === 'ObjectID';
}

function copyPlainObject(object, prototype) {
  var copy = Object.create(prototype);
  var keys = Object.keys(object);
  for (var i = 0; i < keys.length; i++) {
    defineOwnValue(copy, keys[i], copyPlainData(object[keys[i]]));
  }
  return copy;
}

function defineOwnValue(object, key, value) {
  if (key !== '__proto__') {
    object[key] = value;
    return;
  }
  Object.defineProperty(object, key, {
    value: value,
    writable: true,
    enumerable: true,
    configurable: true
  });
}
