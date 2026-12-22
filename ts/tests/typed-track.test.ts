import type { MoqtObject } from '@caprid/moq-core';
import { afterEach, describe, expect, expectTypeOf, it, vi } from 'vitest';
import {
  connectRelayPublisher,
  connectRelaySubscriber,
  defineTrack,
  jsonCodec,
  type PayloadCodec,
  type RelayGroupWriter,
  type RelaySubscriber,
  type RelayTrackWriter,
  type SupervisedPublisher,
  type SupervisedSubscriber,
  type TypedGroupWriter,
  type TypedSubscriptionHandlers,
  type TypedTrack,
  type TypedTrackWriter,
  type TypedWantHandlers,
} from '../src/index.js';
import {
  createDocumentService,
  createLatestValueReader,
  type DocumentService,
  type PresenceChange,
  type PresencePublisher,
  type PresenceViewHandlers,
} from '../src/media.js';
import { superviseRelaySubscriber } from '../src/supervised-subscriber.js';
import { typedTrackWriter, valueHandlers } from '../src/typed-track.js';
import { type MaybeMovedOff, MOVED_OFF } from '../src/write-slot.js';
import { createRelayHub } from './helpers/relay-hub.js';
import { settle } from './helpers/slot-track.js';
import { type FakeSubscriber, fakePublisher, fakeSubscriber, until } from './helpers/supervision-fakes.js';

interface Chat {
  from: string;
  text: string;
}

function parseChat(value: unknown): Chat {
  const { from, text } = (value ?? {}) as Partial<Chat>;
  if (typeof from !== 'string' || typeof text !== 'string') throw new TypeError('not a chat message');
  return { from, text };
}

const Chat = defineTrack('chat', jsonCodec(parseChat));
const encoder = new TextEncoder();
const json = (value: unknown) => encoder.encode(JSON.stringify(value));
const object = (payload: Uint8Array, groupId = 0, status: MoqtObject['status'] = 'normal'): MoqtObject => ({
  groupId,
  objectId: 0,
  subgroupId: 0,
  status,
  properties: [],
  payload,
});

/** One byte per value; 13 is refused, as an unreadable payload would be. */
const Byte = defineTrack<number>('byte', {
  encode: (value) => Uint8Array.of(value),
  decode: (payload) => {
    if (payload[0] === 13) throw new RangeError('unlucky');
    return payload[0] as number;
  },
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe('defineTrack and jsonCodec', () => {
  it('pairs a checked name with a codec, frozen', () => {
    expect(Chat.name).toBe('chat');
    expect(Object.isFrozen(Chat)).toBe(true);
    expect(() => defineTrack('', jsonCodec())).toThrow(TypeError);
    expect(() => defineTrack(7 as never, jsonCodec())).toThrow(TypeError);
    expect(() => defineTrack('x', {} as never)).toThrow(TypeError);
    expect(() => defineTrack('x', { encode: () => new Uint8Array() } as never)).toThrow(TypeError);
    expect(() => jsonCodec('nope' as never)).toThrow(TypeError);
  });

  it('encodes as writeJSON does and decodes through parse', () => {
    const message = { from: 'ada', text: 'hi' };
    expect(new TextDecoder().decode(Chat.codec.encode(message))).toBe('{"from":"ada","text":"hi"}');
    expect(Chat.codec.decode(json(message))).toEqual(message);
    expect(() => Chat.codec.decode(json({ from: 'ada' }))).toThrow('not a chat message');
    expect(() => Chat.codec.decode(Uint8Array.of(0xff))).toThrow(TypeError);
    expect(() => Chat.codec.encode((() => {}) as never)).toThrow(TypeError);
    expect(jsonCodec().decode(json([1, 2]))).toEqual([1, 2]);
    for (const value of [Number.NaN, new Map([['a', 1]]), new Set([1])]) {
      expect(() => jsonCodec().encode({ value })).toThrow(TypeError);
    }
  });

  it('reads a normal object and refuses a status-only one', () => {
    expect(Chat.read(object(json({ from: 'a', text: 'b' })))).toEqual({ from: 'a', text: 'b' });
    expect(() => Chat.read(object(new Uint8Array(), 0, 'end-of-group'))).toThrow(TypeError);
  });

  it('infers the value type from parse and refuses an explicit one without it', () => {
    expectTypeOf(Chat).toEqualTypeOf<TypedTrack<Chat>>();
    expectTypeOf(defineTrack('raw', jsonCodec())).toEqualTypeOf<TypedTrack<unknown>>();
    expectTypeOf(jsonCodec((value) => value as Chat)).toEqualTypeOf<PayloadCodec<Chat>>();
    // @ts-expect-error an explicit type needs a parse function: trusting the publisher is spelled as a cast
    jsonCodec<Chat>();
  });
});

describe('typed tracks end to end', () => {
  const url = 'https://relay.example.com/moq';
  const namespace = ['room', 'typed'];
  const cleanup: (() => unknown)[] = [];

  afterEach(async () => {
    for (const dispose of cleanup.splice(0).reverse()) await dispose();
  });

  async function connect() {
    const hub = createRelayHub();
    cleanup.push(() => hub.destroy());
    const publisher = await connectRelayPublisher({ url, namespace, createTransport: hub.connectPublisher });
    cleanup.push(() => publisher.close());
    const subscriber = await connectRelaySubscriber({ url, createTransport: hub.connectSubscriber });
    cleanup.push(() => subscriber.close());
    return { publisher, subscriber };
  }

  it('writes values with writeValue and delivers them decoded to onValue, after onObject', async () => {
    const { publisher, subscriber } = await connect();
    const writer = publisher.registerTrack({ track: Chat });
    expect(writer.track).toBe(Chat);
    const seen: string[] = [];
    subscriber.subscribe(
      { namespace, track: Chat },
      {
        onObject: () => seen.push('object'),
        onValue: (message, received) => seen.push(`${message.from}: ${message.text} @${received.groupId}`),
      },
    );
    await writer.writeValue({ from: 'ada', text: 'hi' });
    await writer.writeValue({ from: 'bob', text: 'yo' });
    await vi.waitFor(() => expect(seen).toHaveLength(4));
    expect(seen).toEqual(['object', 'ada: hi @0', 'object', 'bob: yo @1']);
  });

  it('reports a refused payload to onDecodeError, skips it, and carries on', async () => {
    const { publisher, subscriber } = await connect();
    const writer = publisher.registerTrack({ track: Chat });
    const values: Chat[] = [];
    const refused: unknown[] = [];
    subscriber.subscribe(
      { namespace, track: Chat },
      { onValue: (message) => values.push(message), onDecodeError: (error) => refused.push(error) },
    );
    await writer.writeJSON({ nickname: 'x' });
    await writer.writeValue({ from: 'ada', text: 'hi' });
    await vi.waitFor(() => expect(values).toHaveLength(1));
    expect(values).toEqual([{ from: 'ada', text: 'hi' }]);
    expect(refused).toHaveLength(1);
    expect((refused[0] as Error).message).toBe('not a chat message');
  });

  it('logs a refused payload when there is no onDecodeError', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    const { publisher, subscriber } = await connect();
    const writer = publisher.registerTrack({ track: Chat });
    const values: Chat[] = [];
    subscriber.subscribe({ namespace, track: Chat }, { onValue: (message) => values.push(message) });
    await writer.write(Uint8Array.of(0xff));
    await writer.writeValue({ from: 'ada', text: 'hi' });
    await vi.waitFor(() => expect(values).toHaveLength(1));
    expect(logged).toHaveBeenCalledOnce();
    expect(String(logged.mock.calls[0]?.[0])).toContain('track chat');
  });

  it('writes values on an open group', async () => {
    const { publisher, subscriber } = await connect();
    const writer = publisher.registerTrack({ track: Chat });
    const values: Chat[] = [];
    subscriber.subscribe({ namespace, track: Chat }, { onValue: (message) => values.push(message) });
    const group = await writer.openGroup();
    await group.writeValue({ from: 'ada', text: 'one' });
    await group.writeValue({ from: 'ada', text: 'two' });
    await group.close();
    await vi.waitFor(() => expect(values).toHaveLength(2));
    expect(values.map((message) => message.text)).toEqual(['one', 'two']);
  });

  it('rejects writeValue when the codec cannot encode, leaving the writer usable', async () => {
    const { publisher, subscriber } = await connect();
    const writer = publisher.registerTrack({ track: Byte });
    const values: number[] = [];
    subscriber.subscribe({ namespace, track: Byte }, { onValue: (value) => values.push(value) });
    const failing = defineTrack<number>('failing', {
      encode: () => {
        throw new RangeError('too big');
      },
      decode: () => 0,
    });
    const broken = publisher.registerTrack({ track: failing });
    await expect(broken.writeValue(1)).rejects.toThrow('too big');
    expect(broken.closed).toBe(false);
    await writer.writeValue(7);
    await vi.waitFor(() => expect(values).toEqual([7]));
  });

  it('delivers values on a switchable subscription with the active track', async () => {
    const { publisher, subscriber } = await connect();
    const writer = publisher.registerTrack({ track: Byte });
    const values: string[] = [];
    subscriber.subscribeSwitchable(
      { namespace, track: Byte },
      { onValue: (value, _object, track) => values.push(`${track}:${value}`) },
    );
    await writer.writeValue(3);
    await vi.waitFor(() => expect(values).toEqual(['byte:3']));
  });

  it('refuses value callbacks on a track name, and takes a typed track in subscribeEvents', async () => {
    const { publisher, subscriber } = await connect();
    expect(() => subscriber.subscribe({ namespace, track: 'chat' }, { onValue: () => {} } as never)).toThrow(
      'typed track',
    );
    expect(() => subscriber.subscribe({ namespace, track: Chat }, { onValue: async () => {} } as never)).toThrow(
      'synchronous',
    );
    // Beside a value callback, an async sibling callback is still refused at the call.
    expect(() =>
      subscriber.subscribe({ namespace, track: Chat }, { onValue() {}, onSubscribed: async () => {} } as never),
    ).toThrow('onSubscribed must be synchronous');
    expect(() =>
      subscriber.subscribeSwitchable({ namespace, track: Chat }, { onValue() {}, onError: async () => {} } as never),
    ).toThrow('onError must be synchronous');
    const writer = publisher.registerTrack({ track: Chat });
    const events = subscriber.subscribeEvents({ namespace, track: Chat });
    await writer.writeValue({ from: 'ada', text: 'hi' });
    for await (const event of events) {
      if (event.type !== 'object') continue;
      expect(Chat.read(event.value)).toEqual({ from: 'ada', text: 'hi' });
      break;
    }
  });

  it('registers a typed track under its name, so a track name subscribes to it too', async () => {
    const { publisher, subscriber } = await connect();
    const writer = publisher.registerTrack({ track: Chat });
    expect(() => publisher.registerTrack({ track: 'chat' })).toThrow(RangeError);
    const payloads: string[] = [];
    subscriber.subscribe(
      { namespace, track: 'chat' },
      { onObject: (received) => payloads.push(new TextDecoder().decode(received.payload)) },
    );
    await writer.writeValue({ from: 'ada', text: 'hi' });
    await vi.waitFor(() => expect(payloads).toEqual(['{"from":"ada","text":"hi"}']));
  });
});

describe('value handlers', () => {
  it('never decodes a status-only object, which onObject still sees', () => {
    const statuses: string[] = [];
    const values: Chat[] = [];
    const refused: unknown[] = [];
    const handlers = valueHandlers(Chat, {
      onObject: (received: MoqtObject) => statuses.push(received.status),
      onValue: (message: Chat) => values.push(message),
      onDecodeError: (error: unknown) => refused.push(error),
    })!;
    handlers.onObject(object(json({ from: 'ada', text: 'one' })));
    handlers.onObject(object(new Uint8Array(), 0, 'end-of-group'));
    handlers.onObject(object(new Uint8Array(), 1, 'end-of-track'));
    expect(statuses).toEqual(['normal', 'end-of-group', 'end-of-track']);
    expect(values).toEqual([{ from: 'ada', text: 'one' }]);
    expect(refused).toEqual([]);
  });

  it('still delivers the value when onObject throws', () => {
    const values: Chat[] = [];
    const handlers = valueHandlers(Chat, {
      onObject: () => {
        throw new Error('boom');
      },
      onValue: (message: Chat) => values.push(message),
    })!;
    expect(() => (handlers.onObject as (received: MoqtObject) => void)(object(json({ from: 'a', text: 'b' })))).toThrow(
      'boom',
    );
    expect(values).toEqual([{ from: 'a', text: 'b' }]);
  });

  it("keeps onObject's error when onValue throws too", () => {
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    const handlers = valueHandlers(Chat, {
      onObject: () => {
        throw new Error('first');
      },
      onValue: () => {
        throw new Error('second');
      },
    })!;
    expect(() => (handlers.onObject as (received: MoqtObject) => void)(object(json({ from: 'a', text: 'b' })))).toThrow(
      'first',
    );
    errors.mockRestore();
  });

  it("calls every callback on the handlers' own receiver, private fields included", () => {
    class Handlers {
      #seen: string[] = [];
      onSubscribed(): void {
        this.#seen.push('subscribed');
      }
      onValue(message: Chat): void {
        this.#seen.push(message.text);
      }
      onPublisherDone(): void {
        this.#seen.push('done');
      }
      get seen() {
        return this.#seen;
      }
    }
    const given = new Handlers();
    const handlers = valueHandlers(Chat, given as Handlers & { onObject?: (object: MoqtObject) => void })!;
    (handlers.onSubscribed as () => void)();
    handlers.onObject!(object(json({ from: 'a', text: 'hi' })));
    (handlers.onPublisherDone as () => void)();
    expect(given.seen).toEqual(['subscribed', 'hi', 'done']);
  });

  it('takes frozen handlers, and still refuses an async callback beside the value ones', () => {
    const values: Chat[] = [];
    const frozen = Object.freeze({ onValue: (message: Chat) => values.push(message), onError() {} });
    const handlers = valueHandlers(Chat, frozen as typeof frozen & { onObject?: (object: MoqtObject) => void })!;
    handlers.onObject!(object(json({ from: 'a', text: 'b' })));
    expect(values).toHaveLength(1);
    const composed = valueHandlers(Chat, { onValue() {}, async onSubscribed() {} })!;
    expect(Object.prototype.toString.call(composed.onSubscribed)).toBe('[object AsyncFunction]');
  });
});

describe('typed writers', () => {
  it("carry a supervised group's rotation marker, so the frame writer still sees a rotation", async () => {
    let movedOff = false;
    const group = {
      groupId: 1,
      objectCount: 0,
      closed: false,
      get [MOVED_OFF]() {
        return movedOff;
      },
    } as unknown as RelayGroupWriter;
    const writer = typedTrackWriter({ openGroup: async () => group } as unknown as RelayTrackWriter, Chat);
    const typed = (await writer.openGroup()) as MaybeMovedOff;
    expect(typed[MOVED_OFF]).toBe(false);
    movedOff = true;
    expect(typed[MOVED_OFF]).toBe(true);
  });
});

describe('typed wants', () => {
  async function supervised() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: { initialDelayMs: 0, maxDelayMs: 0 } },
    );
    return { subscriber, connections };
  }

  it('subscribes by the typed track name and delivers decoded values, refusals to onDecodeError', async () => {
    const { subscriber, connections } = await supervised();
    try {
      const values: number[] = [];
      const refused: number[] = [];
      subscriber.want(
        'byte',
        { namespace: ['room'], track: Byte },
        {
          onValue: (value) => values.push(value),
          onDecodeError: (_error, received) => refused.push(received.groupId),
          onError() {},
        },
      );
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const subscription = connections[0]!.subscriptions[0]!;
      expect(subscription.options.track).toBe('byte');
      subscription.accept();
      subscription.object(5);
      subscription.object(13);
      subscription.object(14);
      expect(values).toEqual([5, 14]);
      expect(refused).toEqual([13]);
    } finally {
      subscriber.close();
    }
  });

  it('refuses value callbacks on a track name at the call', async () => {
    const { subscriber } = await supervised();
    try {
      expect(() =>
        subscriber.want('x', { namespace: ['room'], track: 'byte' }, { onValue: () => {} } as never),
      ).toThrow('typed track');
    } finally {
      subscriber.close();
    }
  });
});

describe('typed latest-value reader', () => {
  it('decodes each newer object, judges it late by value, and counts refusals as undecodable', () => {
    const values: string[] = [];
    const refused: number[] = [];
    const reader = createLatestValueReader({
      codec: Byte.codec,
      onValue: (value, received) => values.push(`${value}@${received.groupId}`),
      late: (value) => value === 9,
      onDecodeError: (_error, received) => refused.push(received.groupId),
    });
    reader.onObject(object(Uint8Array.of(1), 1));
    reader.onObject(object(Uint8Array.of(13), 2));
    // Superseded by group 2, though group 2 did not decode: it was judged.
    reader.onObject(object(Uint8Array.of(4), 1));
    reader.onObject(object(Uint8Array.of(9), 3));
    reader.onObject(object(Uint8Array.of(2), 4));
    reader.onObject(object(new Uint8Array(), 5, 'end-of-group'));
    expect(values).toEqual(['1@1', '2@4']);
    expect(refused).toEqual([2]);
    expect(reader.stats).toEqual({ delivered: 2, superseded: 1, late: 1, catchUps: 1, undecodable: 1 });
  });

  it('logs a refusal without onDecodeError and carries on', () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    const values: number[] = [];
    const reader = createLatestValueReader({ codec: Byte.codec, onValue: (value) => values.push(value) });
    reader.onObject(object(Uint8Array.of(13), 1));
    reader.onObject(object(Uint8Array.of(3), 2));
    expect(values).toEqual([3]);
    expect(logged).toHaveBeenCalledOnce();
  });

  it('refuses an async onDecodeError, as a typed subscription does', () => {
    expect(() => createLatestValueReader({ codec: Byte.codec, onValue() {}, onDecodeError: async () => {} })).toThrow(
      'synchronous',
    );
  });

  it('never widens a presence publisher, nor narrows a presence callback', () => {
    const check = (me: PresencePublisher<Chat>) => {
      // @ts-expect-error the publisher's encoder needs every field
      const widened: PresencePublisher<{ text: string }> = me;
      const narrow = { onChanged: (change: PresenceChange<Chat & { extra: string }>) => change };
      // @ts-expect-error a callback cannot require a field the track never supplies
      const handlers: PresenceViewHandlers<Chat> = narrow;
      return [widened, handlers];
    };
    expect(check).toBeTypeOf('function');
  });

  it('never widens a typed track to accept values its codec cannot encode', () => {
    // @ts-expect-error Chat's encoder needs every field
    const wide: TypedTrack<{ text: string }> = Chat;
    const check = (writer: TypedTrackWriter<Chat>) => {
      // @ts-expect-error nor does its writer widen
      const widened: TypedTrackWriter<{ text: string }> = writer;
      return widened;
    };
    expect([wide, check]).toHaveLength(2);
  });

  it('types the callbacks by the codec', () => {
    createLatestValueReader({
      codec: Chat.codec,
      onValue: (message) => expectTypeOf(message).toEqualTypeOf<Chat>(),
      late: (message, received) => message.from === '' && received.groupId > 0,
    });
    // @ts-expect-error the codec's values are chat messages
    createLatestValueReader({ codec: Chat.codec, onValue: (value: number) => value });
    // @ts-expect-error a callback cannot require a field the codec never supplies
    createLatestValueReader({ codec: Chat.codec, onValue: (value: Chat & { extra: string }) => value.extra });
    const raw = { codec: Chat.codec, onValue: (received: MoqtObject) => received.payload.byteLength };
    // @ts-expect-error with a codec, onValue receives values, not objects
    createLatestValueReader(raw);
  });
});

describe('typed document service', () => {
  it('encodes values with the writer track codec and keeps the latest value', async () => {
    const publisher = fakePublisher(['room', 'doc']);
    const writer = typedTrackWriter(publisher.registerTrack({ track: 'chat' }), Chat);
    const track = publisher.tracks.get('chat')!;
    const service = createDocumentService(writer, { from: 'ada', text: 'one' });
    expectTypeOf(service.value).toEqualTypeOf<Chat | undefined>();
    const serving = service.serve();
    track.setDemand(true);
    await settle();
    service.update({ from: 'ada', text: 'two' });
    await settle();
    expect(track.writes.map((bytes) => new TextDecoder().decode(bytes))).toEqual([
      '{"from":"ada","text":"one"}',
      '{"from":"ada","text":"two"}',
    ]);
    expect(service.value).toEqual({ from: 'ada', text: 'two' });
    expect(new TextDecoder().decode(service.document)).toBe('{"from":"ada","text":"two"}');
    expect(() => service.update((() => {}) as never)).toThrow(TypeError);
    expect(service.value).toEqual({ from: 'ada', text: 'two' });
    writer.close();
    await serving;
  });

  it('refuses bytes for a typed writer at compile time', () => {
    const check = (writer: TypedTrackWriter<Chat>) => {
      // @ts-expect-error a typed writer's service takes values
      createDocumentService(writer, Uint8Array.of(1));
    };
    expect(check).toBeTypeOf('function');
  });

  it('stays a bytes service on a plain writer', () => {
    const publisher = fakePublisher(['room', 'doc']);
    const service = createDocumentService(publisher.registerTrack({ track: 'bytes' }), Uint8Array.of(1));
    expectTypeOf(service).toEqualTypeOf<DocumentService>();
    expect('value' in service).toBe(false);
  });
});

describe('typed track types', () => {
  it('carries the value type from the writer to the handlers', () => {
    const check = (
      publisher: SupervisedPublisher,
      subscriber: RelaySubscriber,
      supervisedSubscriber: SupervisedSubscriber,
      plain: RelayTrackWriter,
    ) => {
      const writer = publisher.registerTrack({ track: Chat });
      expectTypeOf(writer).toEqualTypeOf<TypedTrackWriter<Chat>>();
      expectTypeOf(publisher.registerTrack({ track: 'chat' })).toEqualTypeOf<RelayTrackWriter>();
      void writer.writeValue({ from: 'ada', text: 'hi' });
      // @ts-expect-error a chat message needs from
      void writer.writeValue({ text: 'hi' });
      void writer.openGroup().then((group) => expectTypeOf(group).toEqualTypeOf<TypedGroupWriter<Chat>>());
      // @ts-expect-error a plain writer takes no values
      void plain.writeValue({ from: 'ada', text: 'hi' });

      subscriber.subscribe(
        { namespace: ['room'], track: Chat },
        {
          onValue(message) {
            expectTypeOf(message).toEqualTypeOf<Chat>();
            // @ts-expect-error a chat message has no such field
            void message.nickname;
          },
        },
      );
      // @ts-expect-error onValue needs a typed track
      subscriber.subscribe({ namespace: ['room'], track: 'chat' }, { onValue() {} });
      // @ts-expect-error the track's values are chat messages
      subscriber.subscribe({ namespace: ['room'], track: Chat }, { onValue(_value: number) {} });
      subscriber.subscribeSwitchable(
        { namespace: ['room'], track: Chat },
        {
          onValue: (message, _object, track) => {
            expectTypeOf(message).toEqualTypeOf<Chat>();
            expectTypeOf(track).toEqualTypeOf<string>();
          },
        },
      );
      supervisedSubscriber.want(
        'chat',
        { namespace: ['room'], track: Chat },
        { onValue: (message) => expectTypeOf(message).toEqualTypeOf<Chat>() },
      );
      // @ts-expect-error onValue needs a typed track
      supervisedSubscriber.want('chat', { namespace: ['room'], track: 'chat' }, { onValue() {} });
      const named: TypedSubscriptionHandlers<Chat> = { onValue: (message) => message.text };
      // @ts-expect-error typed handlers held in a variable still need a typed track
      subscriber.subscribe({ namespace: ['room'], track: 'chat' }, named);
      const namedWant: TypedWantHandlers<Chat> = {};
      // @ts-expect-error typed want handlers in a variable need a typed track too
      supervisedSubscriber.want('chat', { namespace: ['room'], track: 'chat' }, namedWant);
      const narrow = { onValue: (value: Chat & { extra: string }) => value };
      // @ts-expect-error a callback cannot require a field the codec never supplies
      subscriber.subscribe({ namespace: ['room'], track: Chat }, narrow);
    };
    expect(check).toBeTypeOf('function');
  });
});
