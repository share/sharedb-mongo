var expect = require('chai').expect;
var ObjectId = require('../mongodb').ObjectId;
var createPlainDataCopier = require('../src/plain-data-copier');

describe('createPlainDataCopier', function() {
  var nullPrototypeObject = Object.create(null);
  nullPrototypeObject.a = 1;
  var sparse = [1];
  sparse[2] = 3;

  [
    {name: 'null', value: null},
    {name: 'undefined', value: undefined},
    {name: 'NaN', value: NaN},
    {name: 'a string', value: 'a'},
    {name: 'a symbol', value: Symbol.iterator},
    {name: 'an empty array', value: []},
    {name: 'a sparse array', value: sparse},
    {name: 'an object with a null prototype', value: nullPrototypeObject},
    {name: 'an undefined property', value: {a: undefined}},
    {name: 'a Date', value: new Date(0)},
    {name: 'an invalid Date', value: new Date(NaN)},
    {name: 'nested plain data', value: {a: [1, 'b', {c: null, d: new Date(0)}], e: true}}
  ].forEach(function(testCase) {
    it('copies ' + testCase.name, function() {
      var copy = createPlainDataCopier(testCase.value)();
      expect(copy).to.deep.equal(testCase.value);
      expect(Object.getPrototypeOf(Object(copy))).to.equal(Object.getPrototypeOf(Object(testCase.value)));
    });
  });

  it('makes a fresh copy each time', function() {
    var value = {a: [{b: 1}], date: new Date(0)};
    var copy = createPlainDataCopier(value);
    var first = copy();
    var second = copy();
    expect(first).not.to.equal(value);
    expect(first).not.to.equal(second);
    expect(first.a[0]).not.to.equal(second.a[0]);
    expect(first.date).not.to.equal(second.date);
  });

  it('is unaffected by changes to the original after the copier is made', function() {
    var value = {a: [1], date: new Date(0)};
    var copy = createPlainDataCopier(value);
    value.a.push(2);
    value.date.setTime(1);
    expect(copy()).to.deep.equal({a: [1], date: new Date(0)});
  });

  it('copies an own __proto__ property as an own property', function() {
    var value = JSON.parse('{"__proto__": {"a": 1}}');
    var copy = createPlainDataCopier(value)();
    expect(Object.getPrototypeOf(copy)).to.equal(Object.prototype);
    expect(Object.keys(copy)).to.eql(['__proto__']);
    expect(copy.__proto__).to.eql({a: 1});
  });

  it('shares ObjectIds instead of copying them', function() {
    var objectId = new ObjectId();
    var copy = createPlainDataCopier({a: [{b: objectId}]})();
    expect(copy.a[0].b).to.equal(objectId);
  });

  it('copies a plain object that claims to be an ObjectId', function() {
    var value = {_bsontype: 'ObjectId'};
    var copy = createPlainDataCopier(value)();
    expect(copy).to.eql(value);
    expect(copy).not.to.equal(value);
  });

  function ClassInstance() {}

  [
    {name: 'a function', value: function() {}},
    {name: 'a Map', value: new Map()},
    {name: 'a class instance', value: new ClassInstance()},
    {name: 'a nested non-plain value', value: {a: [{b: new Map()}]}}
  ].forEach(function(testCase) {
    it('does not copy ' + testCase.name, function() {
      expect(createPlainDataCopier(testCase.value)).to.equal(undefined);
    });
  });

  it('rethrows an error that is not about copyability', function() {
    var value = {
      get a() {
        throw new RangeError('getter failed');
      }
    };
    expect(function() {
      createPlainDataCopier(value);
    }).to.throw(RangeError, 'getter failed');
  });
});
