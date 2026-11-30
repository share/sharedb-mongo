var createPlainDataCopier = require('./plain-data-copier');

module.exports = RequestDeduplicator;

function RequestDeduplicator() {
  this._joinersByKey = Object.create(null);
}

RequestDeduplicator.prototype.run = function(keyParts, fetch, callback) {
  if (!keyParts.every(isJsonPrimitive)) return fetch(callback);
  var key = JSON.stringify(keyParts);
  var joinersByKey = this._joinersByKey;

  var joiners = joinersByKey[key];
  if (joiners) {
    joiners.push(callback);
    return;
  }

  joiners = joinersByKey[key] = [];
  try {
    fetch(function(error, result) {
      delete joinersByKey[key];
      scheduleJoiners(joiners, fetch, error, result);
      callback(error, result);
    });
  } catch (error) {
    delete joinersByKey[key];
    throw error;
  }
};

function isJsonPrimitive(value) {
  return value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && isFinite(value));
}

function scheduleJoiners(joiners, fetch, error, result) {
  if (!joiners.length) return;
  var respond = joinerResponse(fetch, error, result);
  joiners.forEach(function(joiner) {
    Promise.resolve().then(function() {
      respond(joiner);
    });
  });
}

function joinerResponse(fetch, error, result) {
  if (error) {
    return function(joiner) {
      joiner(error);
    };
  }
  var copyResult = createPlainDataCopier(result);
  if (!copyResult) {
    return function refetchForJoiner(joiner) {
      fetch(joiner);
    };
  }
  return function(joiner) {
    joiner(null, copyResult());
  };
}
