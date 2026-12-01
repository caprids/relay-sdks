import { describe, expect, it } from 'vitest';

import { ByteReader, ByteWriter, utf8Encode } from '../protocol/bytes.js';
import {
  ControlMessageDeframer,
  decodeControlMessage,
  decodeKeyValuePairs,
  decodeLocationFilter,
  decodeMessageParameters,
  encodeFetch,
  encodeFetchOk,
  encodeGoaway,
  encodeKeyValuePairs,
  encodeLocationFilter,
  encodeMessageParameters,
  encodePublishDone,
  encodePublishNamespace,
  encodePublishStateNotify,
  encodeRequestError,
  encodeRequestOk,
  encodeRequestUpdate,
  encodeSetup,
  encodeSubscribe,
  encodeSubscribeOk,
  encodeSubscribeTracks,
  isEmptyFetchRange,
  isRetryablePublishDoneStatus,
  isRetryableRequestErrorCode,
  type LocationFilter,
  MESSAGE_TYPE,
  type MessageParameters,
  MOQT_PROTOCOL_ID,
  MOQT_PROTOCOL_IDS,
  type MoqtProtocolId,
  PARAMETER_TYPE,
  PUBLISH_DONE_STATUS,
  REQUEST_ERROR_CODE,
  SETUP_OPTION,
} from '../protocol/control-messages.js';
import { MoqtProtocolError } from '../protocol/errors.js';

function frames(...messages: Uint8Array[]): Uint8Array {
  const merged = new Uint8Array(messages.reduce((total, m) => total + m.length, 0));
  let offset = 0;

  for (const message of messages) {
    merged.set(message, offset);
    offset += message.length;
  }

  return merged;
}

function decodeAll(bytes: Uint8Array) {
  const deframer = new ControlMessageDeframer();

  return deframer.push(bytes).map((frame) => decodeControlMessage(frame));
}

function encodeParameters(parameters: MessageParameters, protocol: MoqtProtocolId = MOQT_PROTOCOL_ID): Uint8Array {
  const writer = new ByteWriter();

  encodeMessageParameters(writer, parameters, protocol);
  return writer.toBytes();
}

describe('ControlMessageDeframer', () => {
  it('reassembles messages split across arbitrary chunk boundaries', () => {
    const encoded = frames(
      encodeSubscribe({ requestId: 0, trackNamespace: ['live', 'a'], trackName: 'video' }),
      encodeGoaway(250)
    );

    // Split at every possible boundary and confirm both frames come out.
    for (let split = 1; split < encoded.length; split++) {
      const deframer = new ControlMessageDeframer();
      const first = deframer.push(encoded.subarray(0, split));
      const second = deframer.push(encoded.subarray(split));
      const all = [...first, ...second];

      expect(all).toHaveLength(2);
      expect(all[0]!.type).toBe(MESSAGE_TYPE.SUBSCRIBE);
      expect(all[1]!.type).toBe(MESSAGE_TYPE.GOAWAY);
      expect(deframer.pendingBytes).toBe(0);
    }
  });

  it('yields one frame per push when messages arrive whole', () => {
    const deframer = new ControlMessageDeframer();

    expect(deframer.push(encodeGoaway(0))).toHaveLength(1);
    expect(deframer.push(encodePublishDone(0x2, 5, 'track ended'))).toHaveLength(1);
  });
});

describe('encodeSubscribe', () => {
  it('round-trips through the decoder', () => {
    const parameters: MessageParameters = {
      subscriberPriority: 16,
      groupOrder: 'ascending',
      locationFilter: { type: 'next-object' },
      forward: 1,
    };
    const [message] = decodeAll(
      encodeSubscribe({ requestId: 4, trackNamespace: ['live', 'stream1'], trackName: 'catalog', parameters })
    );

    expect(message).toMatchObject({
      kind: 'subscribe',
      requestId: 4,
      trackNamespace: ['live', 'stream1'],
      trackName: 'catalog',
      parameters: {
        subscriberPriority: 16,
        groupOrder: 'ascending',
        locationFilter: { type: 'next-object' },
        forward: 1,
      },
    });
  });

  it('round-trips the canonical current-group join: Next Object plus a StartGroup=1 fill', () => {
    const parameters: MessageParameters = {
      locationFilter: { type: 'next-object' },
      fillParameters: { locationFilter: { type: 'relative-group', groupsBeforeNext: 1 } },
    };
    const [message] = decodeAll(
      encodeSubscribe({ requestId: 0, trackNamespace: ['live'], trackName: 'video', parameters })
    );

    expect(message).toMatchObject({ kind: 'subscribe', parameters });
  });

  it('round-trips a subscriber max age', () => {
    const parameters: MessageParameters = { subscriberPriority: 16, maxAge: 500 };
    const [message] = decodeAll(
      encodeSubscribe({ requestId: 4, trackNamespace: ['live'], trackName: 'audio', parameters })
    );

    expect(message).toMatchObject({ kind: 'subscribe', requestId: 4, parameters });
  });

  it('rejects empty namespace fields', () => {
    expect(() => encodeSubscribe({ requestId: 0, trackNamespace: [''], trackName: 't' })).toThrow(MoqtProtocolError);
  });
});

describe('encodeFetch', () => {
  it('round-trips a fetch whose range rides in LOCATION_FILTER', () => {
    const [message] = decodeAll(
      encodeFetch({
        requestId: 2,
        trackNamespace: ['live'],
        trackName: 'video',
        parameters: { locationFilter: { type: 'absolute', start: { group: 10, object: 0 }, endGroupDelta: 2 } },
      })
    );

    expect(message).toEqual({
      kind: 'fetch',
      request: {
        requestId: 2,
        trackNamespace: ['live'],
        trackName: 'video',
        parameters: { locationFilter: { type: 'absolute', start: { group: 10, object: 0 }, endGroupDelta: 2 } },
      },
    });
  });

  it('round-trips an unfiltered fetch (the whole track up to Largest Object)', () => {
    const [message] = decodeAll(encodeFetch({ requestId: 6, trackNamespace: ['live'], trackName: 'catalog' }));

    expect(message).toEqual({
      kind: 'fetch',
      request: { requestId: 6, trackNamespace: ['live'], trackName: 'catalog', parameters: {} },
    });
  });
});

describe('encodeRequestOk', () => {
  it.each(MOQT_PROTOCOL_IDS)('round-trips a LARGEST_OBJECT and Track Properties on %s', (protocol) => {
    const trackProperties = [
      { type: 1, value: new Uint8Array([4, 5]) },
      { type: 8, value: 1_000_000 },
    ];
    const parameters = { largestObject: { group: 200, object: 3 } };

    expect(decodeAll(encodeRequestOk(parameters, protocol, trackProperties))).toEqual([
      { kind: 'request-ok', parameters, trackProperties },
    ]);
    expect(decodeAll(encodeRequestOk({}, protocol, trackProperties))).toEqual([
      { kind: 'request-ok', parameters: {}, trackProperties },
    ]);
  });

  it.each(MOQT_PROTOCOL_IDS)('adds no bytes for empty Track Properties on %s', (protocol) => {
    expect(encodeRequestOk({}, protocol, [])).toEqual(encodeRequestOk({}, protocol));
  });
});

describe('encodeRequestUpdate', () => {
  it('round-trips a subscriber max age', () => {
    const parameters: MessageParameters = { forward: 1, maxAge: 900 };

    expect(decodeAll(encodeRequestUpdate(6, parameters))).toEqual([
      { kind: 'request-update', requestId: 6, parameters },
    ]);
  });
});

describe('encodeSubscribeOk', () => {
  it('round-trips alias, parameters, and track properties', () => {
    const [message] = decodeAll(
      encodeSubscribeOk(7, { expires: 30_000, largestObject: { group: 41, object: 12 } }, [{ type: 0x02, value: 1 }])
    );

    expect(message).toMatchObject({
      kind: 'subscribe-ok',
      trackAlias: 7,
      parameters: { expires: 30_000, largestObject: { group: 41, object: 12 } },
    });
    expect(message).toHaveProperty('trackProperties', [{ type: 0x02, value: 1 }]);
  });
});

describe('encodePublishDone', () => {
  it('round-trips a counted stream total', () => {
    const [message] = decodeAll(encodePublishDone(PUBLISH_DONE_STATUS.TRACK_ENDED, 5, 'ended'));

    expect(message).toEqual({
      kind: 'publish-done',
      statusCode: PUBLISH_DONE_STATUS.TRACK_ENDED,
      streamCount: 5,
      reason: 'ended',
    });
  });

  it('reads the 2^64-1 "could not count" sentinel as an undefined stream count', () => {
    // Status, then the 9-byte varint 0xFF..FF (2^64-1), then an empty reason.
    const body = Uint8Array.of(PUBLISH_DONE_STATUS.GOING_AWAY, ...new Array<number>(9).fill(0xff), 0x00);
    const message = decodeControlMessage({ type: MESSAGE_TYPE.PUBLISH_DONE, body });

    expect(message).toEqual({
      kind: 'publish-done',
      statusCode: PUBLISH_DONE_STATUS.GOING_AWAY,
      streamCount: undefined,
      reason: '',
    });
  });

  it('rejects a stream count above 2^53-1 that is not the sentinel', () => {
    // A 9-byte varint one bit short of the sentinel: 2^63 + …, not a count any publisher can mean.
    const body = Uint8Array.of(PUBLISH_DONE_STATUS.GOING_AWAY, 0xff, 0x80, ...new Array<number>(7).fill(0xff), 0x00);

    expect(() => decodeControlMessage({ type: MESSAGE_TYPE.PUBLISH_DONE, body })).toThrow(MoqtProtocolError);
  });
});

describe('encodePublishStateNotify', () => {
  it('round-trips the changed parameters', () => {
    const parameters: MessageParameters = {
      largestObject: { group: 9, object: 4 },
      locationFilter: { type: 'relative-group', groupsBeforeNext: 0 },
    };
    const [message] = decodeAll(encodePublishStateNotify(parameters));

    expect(message).toEqual({ kind: 'publish-state-notify', parameters });
  });
});

describe('encodeRequestError', () => {
  it('round-trips code, retry interval, and reason', () => {
    const [message] = decodeAll(encodeRequestError(REQUEST_ERROR_CODE.DOES_NOT_EXIST, 'no such track', 1500));

    expect(message).toEqual({
      kind: 'request-error',
      errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST,
      retryInterval: 1500,
      reason: 'no such track',
    });
  });
});

describe('encodeSetup', () => {
  it('round-trips setup options as generic key-value pairs', () => {
    const [message] = decodeAll(
      encodeSetup([
        { type: SETUP_OPTION.MOQT_IMPLEMENTATION, value: utf8Encode('spf-test') },
        { type: SETUP_OPTION.MAX_REQUEST_UPDATES, value: 3 },
      ])
    );

    expect(message?.kind).toBe('setup');

    if (message?.kind !== 'setup') return;

    // Serialized in ascending type order regardless of input order.
    expect(message.options.map((o) => o.type)).toEqual([
      SETUP_OPTION.MOQT_IMPLEMENTATION,
      SETUP_OPTION.MAX_REQUEST_UPDATES,
    ]);
    expect(message.options[1]!.value).toBe(3);
  });
});

describe('encodeGoaway', () => {
  it('encodes a zero-length URI (client rule) and round-trips the timeout', () => {
    const [message] = decodeAll(encodeGoaway(500));

    expect(message).toEqual({ kind: 'goaway', newSessionUri: '', timeout: 500 });
  });
});

describe('encodePublishNamespace', () => {
  it('round-trips through the decoder', () => {
    const [message] = decodeAll(
      encodePublishNamespace({ requestId: 1, trackNamespace: ['anon'], parameters: { forward: 1 } })
    );

    expect(message).toMatchObject({
      kind: 'publish-namespace',
      requestId: 1,
      trackNamespace: ['anon'],
      parameters: { forward: 1 },
    });
  });
});

describe('encodeSubscribeTracks', () => {
  it('round-trips through the decoder as a subscribe-tracks kind', () => {
    const [message] = decodeAll(
      encodeSubscribeTracks({ requestId: 1, trackNamespacePrefix: ['live'], parameters: { forward: 1 } })
    );

    expect(message).toEqual({
      kind: 'subscribe-tracks',
      requestId: 1,
      trackNamespacePrefix: ['live'],
      parameters: { forward: 1 },
    });
  });

  it('round-trips with no parameters and a zero-field prefix', () => {
    const [message] = decodeAll(encodeSubscribeTracks({ requestId: 5, trackNamespacePrefix: [] }));

    expect(message).toEqual({
      kind: 'subscribe-tracks',
      requestId: 5,
      trackNamespacePrefix: [],
      parameters: {},
    });
  });

  it('encodes 0x51 on the wire (draft-22 §9.18), byte-for-byte', () => {
    // type 0x51 (varint), 16-bit length, request id 1, prefix count 0, parameter count 0.
    const bytes = encodeSubscribeTracks({ requestId: 1, trackNamespacePrefix: [] });
    const deframer = new ControlMessageDeframer();
    const [frame] = deframer.push(bytes);

    expect(frame?.type).toBe(MESSAGE_TYPE.SUBSCRIBE_TRACKS);
    expect([...bytes]).toEqual([0x51, 0x00, 0x03, 0x01, 0x00, 0x00]);
  });
});

describe('decodeControlMessage', () => {
  it('throws MoqtProtocolError for unknown message types', () => {
    expect(() => decodeControlMessage({ type: 0x99, body: new Uint8Array(0) })).toThrow(MoqtProtocolError);
  });

  it('throws when the body has trailing bytes', () => {
    // GOAWAY body: uri length 0, timeout 0, plus a stray trailing byte.
    expect(() => decodeControlMessage({ type: MESSAGE_TYPE.GOAWAY, body: new Uint8Array([0, 0, 0xab]) })).toThrow(
      MoqtProtocolError
    );
  });

  it('throws MoqtProtocolError (not RangeError) for a truncated body', () => {
    // PUBLISH_NAMESPACE body cut short: request id, then no namespace —
    // the RangeError from reading past the frame must be normalized so
    // malformed frames terminate the session.
    expect(() => decodeControlMessage({ type: MESSAGE_TYPE.PUBLISH_NAMESPACE, body: new Uint8Array([0x01]) })).toThrow(
      MoqtProtocolError
    );

    // A namespace field whose declared length overruns the frame.
    const body = new ByteWriter();

    body.writeVarint(1); // request id
    body.writeVarint(1); // field count
    body.writeVarint(10); // field length, followed by only 2 bytes
    body.writeBytes(utf8Encode('ab'));
    expect(() => decodeControlMessage({ type: MESSAGE_TYPE.PUBLISH_NAMESPACE, body: body.toBytes() })).toThrow(
      MoqtProtocolError
    );
  });
});

describe('encodeMessageParameters', () => {
  it('round-trips every supported parameter', () => {
    const parameters: MessageParameters = {
      objectDeliveryTimeout: 100,
      subgroupDeliveryTimeout: 200,
      authorizationTokens: [utf8Encode('tok-a'), utf8Encode('tok-b')],
      expires: 60_000,
      largestObject: { group: 100, object: 3 },
      forward: 0,
      subscriberPriority: 200,
      locationFilter: { type: 'absolute', start: { group: 5, object: 1 }, endGroupDelta: 4 },
      groupOrder: 'descending',
      fillParameters: {
        fillTimeout: 500,
        subscriberPriority: 8,
        locationFilter: { type: 'relative-group', groupsBeforeNext: 1 },
        groupOrder: 'ascending',
      },
      newGroupRequest: 42,
      includeProperties: 0,
      maxAge: 250,
    };
    const decoded = decodeMessageParameters(new ByteReader(encodeParameters(parameters)));

    expect(decoded).toEqual(parameters);
  });

  it('throws MoqtProtocolError on an unknown parameter type', () => {
    // Hand-craft: 1 parameter, type 0x99 (unknown).
    const writer = new ByteWriter();

    writer.writeVarint(1);
    writer.writeVarint(0x99);
    expect(() => decodeMessageParameters(new ByteReader(writer.toBytes()))).toThrow(MoqtProtocolError);
  });

  // Upstream draft-20 vector from moq-dev/moq#3561, independent of our encoder.
  it('frames LARGEST_OBJECT as two bare varints, byte-for-byte with moq-relay 0.14.17 and 0.15.8', () => {
    const bytes = Uint8Array.of(0x01, 0x09, 0x80, 0xff, 0x80, 0x80);
    const parameters = { largestObject: { group: 255, object: 128 } };

    expect(encodeParameters(parameters)).toEqual(bytes);
    expect(decodeMessageParameters(new ByteReader(bytes))).toEqual(parameters);
  });

  it.each([
    [0x01, 0x09],
    [0x01, 0x09, 0x80],
    [0x01, 0x09, 0x01],
    [0x01, 0x09, 0x01, 0x80],
  ])('rejects a truncated LARGEST_OBJECT: %j', (...bytes) => {
    expect(() => decodeControlMessage({ type: MESSAGE_TYPE.SUBSCRIBE_OK, body: Uint8Array.of(7, ...bytes) })).toThrow(
      MoqtProtocolError
    );
  });

  it.each([
    { group: 0, object: 0, locationBytes: [0, 0] },
    { group: 1, object: 2, locationBytes: [1, 2] },
    { group: 255, object: 128, locationBytes: [0x80, 0xff, 0x80, 0x80] },
  ])(
    'decodes SUBSCRIBE_OK with Largest Object $group/$object and following fields',
    ({ group, object, locationBytes }) => {
      // Alias 7; two parameters: Largest Object, then delta 1 => Fill Timeout (0x0a);
      // one track property: type 2, value 1. The frame length is a big-endian uint16.
      const body = [7, 2, 9, ...locationBytes, 1, 5, 2, 1];
      const bytes = Uint8Array.of(4, 0, body.length, ...body);
      const parameters = { largestObject: { group, object }, fillTimeout: 5 };

      expect(decodeAll(bytes)).toEqual([
        { kind: 'subscribe-ok', trackAlias: 7, parameters, trackProperties: [{ type: 2, value: 1 }] },
      ]);
      expect(encodeSubscribeOk(7, parameters, [{ type: 2, value: 1 }])).toEqual(bytes);
      const trailing = Uint8Array.of(...body, 0);
      expect(() => decodeControlMessage({ type: MESSAGE_TYPE.SUBSCRIBE_OK, body: trailing })).toThrow(
        MoqtProtocolError
      );
    }
  );

  it('frames INCLUDE_PROPERTIES as a raw byte and rejects values other than 0 and 1', () => {
    // §9.20.21 and moq-relay 0.17.0: a uint8 with no Length.
    expect(Array.from(encodeParameters({ includeProperties: 0 }))).toEqual([0x01, 0x35, 0x00]);

    const reader = new ByteReader(Uint8Array.of(0x01, 0x35, 0x00));

    expect(decodeMessageParameters(reader)).toEqual({ includeProperties: 0 });
    expect(reader.remaining).toBe(0);
    expect(() => decodeMessageParameters(new ByteReader(Uint8Array.of(0x01, 0x35, 0x02)))).toThrow(
      /INCLUDE_PROPERTIES/
    );
  });

  // The MoQ Timestamp extension's MAX_AGE (0x915C6): an even type, so a bare varint, in the delta-typed list.
  it('frames MAX_AGE as a bare varint after a 3-byte type delta', () => {
    const bytes = Uint8Array.of(0x01, 0xc9, 0x15, 0xc6, 0x81, 0xf4);
    const reader = new ByteReader(bytes);

    expect(PARAMETER_TYPE.MAX_AGE).toBe(0x915c6);
    expect(encodeParameters({ maxAge: 500 })).toEqual(bytes);
    expect(decodeMessageParameters(reader)).toEqual({ maxAge: 500 });
    expect(reader.remaining).toBe(0);
  });

  it('writes MAX_AGE last, its type as a delta from the one before', () => {
    // SUBSCRIBER_PRIORITY is 0x20: count 2, type 0x20, value 16, then delta 0x915c6 - 0x20 = 0x915a6, then 500.
    const bytes = Uint8Array.of(0x02, 0x20, 0x10, 0xc9, 0x15, 0xa6, 0x81, 0xf4);
    const parameters = { subscriberPriority: 16, maxAge: 500 };

    expect(0x915c6 - 0x20).toBe(0x915a6);
    expect(encodeParameters(parameters)).toEqual(bytes);
    expect(decodeMessageParameters(new ByteReader(bytes))).toEqual(parameters);
  });

  it.each([0, 1, 2 ** 53 - 1])('round-trips a MAX_AGE of %d', (maxAge) => {
    expect(decodeMessageParameters(new ByteReader(encodeParameters({ maxAge })))).toEqual({ maxAge });
  });

  it.each([-1, 1.5, 2 ** 53, Number.NaN])('refuses to encode a MAX_AGE of %d', (maxAge) => {
    expect(() => encodeParameters({ maxAge })).toThrow(RangeError);
  });

  it.each([
    ['8-byte', [0xfe, 0x20, 0, 0, 0, 0, 0, 0]],
    ['9-byte', [0xff, 0, 0x20, 0, 0, 0, 0, 0, 0]],
  ])('rejects a MAX_AGE of 2^53 in the %s varint form', (_form, varint) => {
    const writer = new ByteWriter();

    writer.writeVarint(1);
    writer.writeVarint(PARAMETER_TYPE.MAX_AGE);
    writer.writeBytes(Uint8Array.from(varint));
    expect(() => decodeMessageParameters(new ByteReader(writer.toBytes()))).toThrow(MoqtProtocolError);
  });

  it('accepts a MAX_AGE of 2^53 - 1 in the 8-byte varint form', () => {
    const writer = new ByteWriter();

    writer.writeVarint(1);
    writer.writeVarint(PARAMETER_TYPE.MAX_AGE);
    writer.writeBytes(Uint8Array.of(0xfe, 0x1f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff));
    expect(decodeMessageParameters(new ByteReader(writer.toBytes()))).toEqual({ maxAge: 2 ** 53 - 1 });
  });

  it('frames ACTIVE_COUNT as a bare varint and decodes it from a REQUEST_OK', () => {
    expect(SETUP_OPTION.ACTIVE_COUNT).toBe(0x40b64);
    expect(PARAMETER_TYPE.ACTIVE_COUNT).toBe(0x40b66);
    expect(encodeParameters({ activeCount: 3 })).toEqual(Uint8Array.of(0x01, 0xc4, 0x0b, 0x66, 0x03));
    expect(decodeAll(encodeRequestOk({ activeCount: 3 }))).toEqual([
      { kind: 'request-ok', parameters: { activeCount: 3 }, trackProperties: [] },
    ]);
  });

  it.each([
    ['SUBSCRIBE_OK', () => encodeSubscribeOk(1, { activeCount: 0 })],
    ['REQUEST_UPDATE', () => encodeRequestUpdate(2, { activeCount: 0 })],
    ['a bare parameter list', () => encodeParameters({ activeCount: 0 })],
  ])('refuses ACTIVE_COUNT in %s as an unknown parameter type', (where, encode) => {
    const bytes = encode();
    const decode =
      where === 'a bare parameter list' ? () => decodeMessageParameters(new ByteReader(bytes)) : () => decodeAll(bytes);

    expect(decode).toThrow(MoqtProtocolError);
    expect(decode).toThrow(/unknown message parameter type/);
  });

  it('encodes FILL_PARAMETERS as a nested parameter list', () => {
    const bytes = encodeParameters({
      fillParameters: { locationFilter: { type: 'relative-group', groupsBeforeNext: 1 } },
    });

    // count 1, type 0x23, length 4, then the nested list: count 1, type 0x21, Location Filter Type 0x01 (Relative
    // Start), StartGroup 1. The draft-20 spelling is the same bytes: length 1, then StartGroup 1.
    expect(Array.from(bytes)).toEqual([0x01, 0x23, 0x04, 0x01, 0x21, 0x01, 0x01]);
  });

  it('rejects parameters outside Table 7 inside FILL_PARAMETERS, on both sides', () => {
    // Decode: FILL_PARAMETERS whose nested list carries FORWARD (0x10).
    const writer = new ByteWriter();

    writer.writeVarint(1);
    writer.writeVarint(PARAMETER_TYPE.FILL_PARAMETERS);
    writer.writeVarint(3);
    writer.writeVarint(1); // nested count
    writer.writeVarint(PARAMETER_TYPE.FORWARD);
    writer.writeUint8(1);
    expect(() => decodeMessageParameters(new ByteReader(writer.toBytes()))).toThrow(/FILL_PARAMETERS/);

    // Encode: a range filter type the fill scope excludes (TRACK_PROPERTY_FILTER).
    expect(() =>
      encodeParameters({
        fillParameters: { rangeFilters: [{ type: PARAMETER_TYPE.TRACK_PROPERTY_FILTER, value: new Uint8Array(0) }] },
      })
    ).toThrow(/FILL_PARAMETERS/);
  });
});

describe('encodeLocationFilter', () => {
  const filters: LocationFilter[] = [
    { type: 'none' },
    { type: 'next-object' },
    { type: 'relative-group', groupsBeforeNext: 0 },
    { type: 'relative-group', groupsBeforeNext: 1 },
    { type: 'relative-group', groupsBeforeNext: 5 },
    { type: 'absolute', start: { group: 3, object: 9 } },
    { type: 'absolute', start: { group: 3, object: 9 }, endGroupDelta: 0 },
    { type: 'absolute', start: { group: 3, object: 9 }, endGroupDelta: 2, endObject: 7 },
  ];

  it.each(MOQT_PROTOCOL_IDS)('round-trips every filter shape on %s', (protocol) => {
    for (const filter of filters) {
      expect(decodeLocationFilter(encodeLocationFilter(filter, protocol), protocol)).toEqual(filter);
    }
  });

  it.each(MOQT_PROTOCOL_IDS)(
    'round-trips every filter shape as a parameter on %s, nested in FILL_PARAMETERS too',
    (protocol) => {
      for (const filter of filters) {
        const parameters: MessageParameters = {
          locationFilter: filter,
          groupOrder: 'ascending',
          fillParameters: { locationFilter: filter, groupOrder: 'descending' },
        };
        const reader = new ByteReader(encodeParameters(parameters, protocol));

        expect(decodeMessageParameters(reader, protocol)).toEqual(parameters);
        expect(reader.remaining).toBe(0);
      }
    }
  );

  it('defaults to draft-22', () => {
    expect(MOQT_PROTOCOL_ID).toBe('moqt-22');
    expect(Array.from(encodeLocationFilter({ type: 'next-object' }))).toEqual([0x05]);
  });

  it('opens with the Location Filter Type on draft-22 (§9.20.9, Table 6)', () => {
    const encode = (filter: LocationFilter) => Array.from(encodeLocationFilter(filter, 'moqt-22'));

    expect(encode({ type: 'none' })).toEqual([0x00]);
    expect(encode({ type: 'relative-group', groupsBeforeNext: 1 })).toEqual([0x01, 1]);
    expect(encode({ type: 'absolute', start: { group: 3, object: 9 } })).toEqual([0x02, 3, 9]);
    expect(encode({ type: 'absolute', start: { group: 3, object: 9 }, endGroupDelta: 2 })).toEqual([0x03, 3, 9, 2]);
    expect(encode({ type: 'absolute', start: { group: 3, object: 9 }, endGroupDelta: 2, endObject: 7 })).toEqual([
      0x04, 3, 9, 2, 7,
    ]);
    expect(encode({ type: 'next-object' })).toEqual([0x05]);
    // Draft-22 has a spelling for an open-ended absolute {0,0}, so it is not normalized away.
    expect(encode({ type: 'absolute', start: { group: 0, object: 0 } })).toEqual([0x02, 0, 0]);
  });

  it('writes the draft-22 parameter without a length prefix', () => {
    // count 1, type 0x21, Location Filter Type 0x05 (Next Object), and nothing else.
    expect(Array.from(encodeParameters({ locationFilter: { type: 'next-object' } }, 'moqt-22'))).toEqual([
      0x01, 0x21, 0x05,
    ]);
    // A following parameter's delta comes straight after the filter's last field.
    expect(
      Array.from(
        encodeParameters(
          { locationFilter: { type: 'absolute', start: { group: 3, object: 9 } }, groupOrder: 'descending' },
          'moqt-22'
        )
      )
    ).toEqual([0x02, 0x21, 0x02, 3, 9, 0x01, 0x02]);
  });

  it('selects the meaning by field count on draft-20 (draft-20 §5.1.2)', () => {
    const encode = (filter: LocationFilter) => Array.from(encodeLocationFilter(filter, 'moqt-20'));

    expect(encode({ type: 'none' })).toEqual([]);
    expect(encode({ type: 'relative-group', groupsBeforeNext: 1 })).toEqual([1]);
    expect(encode({ type: 'next-object' })).toEqual([0, 0]);
    expect(encode({ type: 'absolute', start: { group: 3, object: 9 } })).toEqual([3, 9]);
    expect(encode({ type: 'absolute', start: { group: 3, object: 9 }, endGroupDelta: 2, endObject: 7 })).toEqual([
      3, 9, 2, 7,
    ]);
    // The draft-20 parameter is length-prefixed.
    expect(Array.from(encodeParameters({ locationFilter: { type: 'next-object' } }, 'moqt-20'))).toEqual([
      0x01, 0x21, 0x02, 0, 0,
    ]);
  });

  it('normalizes an open-ended absolute {0,0} to no filter on draft-20 rather than the Next Object spelling', () => {
    expect(Array.from(encodeLocationFilter({ type: 'absolute', start: { group: 0, object: 0 } }, 'moqt-20'))).toEqual(
      []
    );
    // Bounded, {0,0} is a real absolute start.
    expect(
      Array.from(
        encodeLocationFilter({ type: 'absolute', start: { group: 0, object: 0 }, endGroupDelta: 3 }, 'moqt-20')
      )
    ).toEqual([0, 0, 3]);
  });

  it.each(MOQT_PROTOCOL_IDS)('rejects an end object without an end group on %s', (protocol) => {
    expect(() =>
      encodeLocationFilter({ type: 'absolute', start: { group: 1, object: 0 }, endObject: 4 }, protocol)
    ).toThrow(MoqtProtocolError);
  });

  it('rejects an unknown Location Filter Type on draft-22', () => {
    expect(() => decodeLocationFilter(Uint8Array.of(0x06), 'moqt-22')).toThrow(/Location Filter Type/);
    expect(() => decodeMessageParameters(new ByteReader(Uint8Array.of(0x01, 0x21, 0x06)), 'moqt-22')).toThrow(
      MoqtProtocolError
    );
  });

  it('rejects a draft-22 filter missing the fields its type selects, or with bytes left over', () => {
    expect(() => decodeLocationFilter(Uint8Array.of(0x04, 3, 9, 2), 'moqt-22')).toThrow(RangeError);
    expect(() => decodeLocationFilter(Uint8Array.of(0x05, 0), 'moqt-22')).toThrow(MoqtProtocolError);
    expect(() =>
      decodeControlMessage(
        { type: MESSAGE_TYPE.REQUEST_UPDATE, body: Uint8Array.of(2, 1, 0x21, 0x03, 3, 9) },
        'moqt-22'
      )
    ).toThrow(MoqtProtocolError);
  });

  it('rejects more than four fields on draft-20', () => {
    expect(() => decodeLocationFilter(Uint8Array.of(1, 2, 3, 4, 5), 'moqt-20')).toThrow(MoqtProtocolError);
  });

  it.each([
    ['moqt-22', [0x03]],
    ['moqt-20', []],
  ] as const)('rejects an end group past the supported range on %s', (protocol, prefix) => {
    const writer = new ByteWriter();

    for (const byte of prefix) writer.writeVarint(byte);
    writer.writeVarint(Number.MAX_SAFE_INTEGER);
    writer.writeVarint(0);
    writer.writeVarint(1);
    expect(() => decodeLocationFilter(writer.toBytes(), protocol)).toThrow(MoqtProtocolError);
  });
});

describe('isEmptyFetchRange', () => {
  const largest = { group: 4, object: 2 };

  it('is empty for every filter before the track has content', () => {
    expect(isEmptyFetchRange({ type: 'none' }, undefined)).toBe(true);
    expect(isEmptyFetchRange({ type: 'relative-group', groupsBeforeNext: 1 }, undefined)).toBe(true);
    expect(isEmptyFetchRange({ type: 'absolute', start: { group: 0, object: 0 } }, undefined)).toBe(true);
  });

  it('is empty when the start lies past Largest Object', () => {
    expect(isEmptyFetchRange({ type: 'next-object' }, largest)).toBe(true);
    expect(isEmptyFetchRange({ type: 'relative-group', groupsBeforeNext: 0 }, largest)).toBe(true);
    expect(isEmptyFetchRange({ type: 'absolute', start: { group: 4, object: 3 } }, largest)).toBe(true);
    expect(isEmptyFetchRange({ type: 'absolute', start: { group: 5, object: 0 } }, largest)).toBe(true);
  });

  it('is nonempty when the start is at or before Largest Object', () => {
    expect(isEmptyFetchRange({ type: 'none' }, largest)).toBe(false);
    expect(isEmptyFetchRange({ type: 'relative-group', groupsBeforeNext: 1 }, largest)).toBe(false);
    expect(isEmptyFetchRange({ type: 'relative-group', groupsBeforeNext: 9 }, largest)).toBe(false);
    expect(isEmptyFetchRange({ type: 'absolute', start: { group: 4, object: 2 } }, largest)).toBe(false);
    expect(isEmptyFetchRange({ type: 'absolute', start: { group: 1, object: 7 }, endGroupDelta: 0 }, largest)).toBe(
      false
    );
  });

  it('is empty only when a bounded absolute end precedes its start', () => {
    const start = { group: 2, object: 5 };

    expect(isEmptyFetchRange({ type: 'absolute', start, endGroupDelta: 0, endObject: 4 }, largest)).toBe(true);
    expect(isEmptyFetchRange({ type: 'absolute', start, endGroupDelta: 0, endObject: 5 }, largest)).toBe(false);
    expect(isEmptyFetchRange({ type: 'absolute', start, endGroupDelta: 1, endObject: 0 }, largest)).toBe(false);
  });
});

describe('encodeFetchOk', () => {
  it('round-trips and rejects end-of-track values other than 0 and 1', () => {
    const notEnded = encodeFetchOk(false, { group: 3, object: 9 });
    const ended = encodeFetchOk(true, { group: 3, object: 9 });

    expect(decodeAll(notEnded)[0]).toMatchObject({ kind: 'fetch-ok', endOfTrack: false });
    expect(decodeAll(ended)[0]).toMatchObject({ kind: 'fetch-ok', endOfTrack: true });

    // The end-of-track byte is the single position where the two differ.
    const offset = notEnded.findIndex((byte, index) => byte !== ended[index]);
    const invalid = notEnded.slice();

    invalid[offset] = 2;
    expect(() => decodeAll(invalid)).toThrow(MoqtProtocolError);
  });
});

describe('encodeKeyValuePairs', () => {
  it('delta-encodes types and round-trips even/odd values', () => {
    const pairs = [
      { type: 0x02, value: 7 },
      { type: 0x07, value: utf8Encode('bytes') },
      { type: 0x08, value: 1_000_000 },
    ];
    const writer = new ByteWriter();

    encodeKeyValuePairs(writer, pairs);
    const bytes = writer.toBytes();

    // First delta is the absolute type (0x02), then 5, then 1.
    expect(bytes[0]).toBe(0x02);
    const decoded = decodeKeyValuePairs(new ByteReader(bytes), bytes.length);

    expect(decoded).toEqual(pairs);
  });
});

describe('isRetryableRequestErrorCode', () => {
  it('keeps transient state-shaped failures retryable', () => {
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.DOES_NOT_EXIST)).toBe(true);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.TIMEOUT)).toBe(true);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.INTERNAL_ERROR)).toBe(true);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.GOING_AWAY)).toBe(true);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.EXCESSIVE_LOAD)).toBe(true);
    // EXPIRED_AUTH_TOKEN has its own refresh path; the generic classifier
    // must not preempt it.
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.EXPIRED_AUTH_TOKEN)).toBe(true);
  });

  it('treats request-shaped rejections as permanent', () => {
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.UNAUTHORIZED)).toBe(false);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.MALFORMED_AUTH_TOKEN)).toBe(false);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.NOT_SUPPORTED)).toBe(false);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.MALFORMED_TRACK)).toBe(false);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.INVALID_FILTER)).toBe(false);
    expect(isRetryableRequestErrorCode(REQUEST_ERROR_CODE.REDIRECT)).toBe(false);
  });

  it('degrades unknown codes to retryable, not dead', () => {
    expect(isRetryableRequestErrorCode(0x7fff)).toBe(true);
  });
});

describe('isRetryablePublishDoneStatus', () => {
  it('keeps publisher/relay life-cycle ends retryable', () => {
    expect(isRetryablePublishDoneStatus(PUBLISH_DONE_STATUS.TRACK_ENDED)).toBe(true);
    expect(isRetryablePublishDoneStatus(PUBLISH_DONE_STATUS.GOING_AWAY)).toBe(true);
    expect(isRetryablePublishDoneStatus(PUBLISH_DONE_STATUS.TOO_FAR_BEHIND)).toBe(true);
    expect(isRetryablePublishDoneStatus(0x7fff)).toBe(true);
  });

  it('treats auth-shaped and malformed-track ends as permanent', () => {
    expect(isRetryablePublishDoneStatus(PUBLISH_DONE_STATUS.UNAUTHORIZED)).toBe(false);
    expect(isRetryablePublishDoneStatus(PUBLISH_DONE_STATUS.EXPIRED)).toBe(false);
    expect(isRetryablePublishDoneStatus(PUBLISH_DONE_STATUS.MALFORMED_TRACK)).toBe(false);
  });
});
