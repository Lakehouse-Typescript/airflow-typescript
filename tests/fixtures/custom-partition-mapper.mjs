export class RegionalMapper {
  type = 'example.regional.v1';
  expectedDecodedType = 'string';

  constructor(region) {
    if (typeof region !== 'string' || !region.length) throw new TypeError('Region is required.');
    this.region = region;
  }

  serialize() {
    return { region: this.region };
  }

  toDownstream(key) {
    if (!key.startsWith(this.region + '::')) throw new TypeError('Unexpected region.');
    return 'all';
  }

  decodeDownstream(key) {
    return key;
  }

  encodeUpstream(value) {
    if (typeof value !== 'string') throw new TypeError('Expected a string.');
    return this.region + '::' + value;
  }

  formatDownstream(value) {
    return this.encodeUpstream(value);
  }

  mapPartitionKey(key) {
    return [{ partitionKey: this.toDownstream(key), upstreamPartitionKeys: [key], partitionDate: null }];
  }
}

export const partitionMapperFactories = {
  'example.regional.v1': ({ region }) => new RegionalMapper(region),
};
