import { describe, expect, it } from 'vitest';
import type {
  ConnectRelayOptions,
  ConnectRelayPublisherOptions,
  ConnectRelaySubscriberOptions,
  RegisterStoredTrackOptions,
  RelayPublisher,
  RelayServedNamespace,
  RelayStoredTrack,
  RelaySubscriber,
  RelaySubscriptionHandlers,
  RelayTrackWriter,
  ServeNamespaceOptions,
  StoredObject,
  StoredObjectRequest,
  StoredTrackRequest,
} from '../src/index.js';
import * as relay from '../src/index.js';
import type { DocumentService, FrameOutcomeKind, FrameWriter, FrameWriterOptions } from '../src/media.js';

/**
 * The public vocabulary in spec/vocabulary.md. Each literal below must name every key of its type
 * and nothing else, so a rename in the source fails to compile here until the record is updated.
 */
describe('public vocabulary', () => {
  it('exports one entry point per connection kind', () => {
    expect(Object.keys(relay).sort()).toEqual([
      'DEFAULT_ENDPOINT',
      'DEFAULT_PUBLISHER_PRIORITY',
      'OBJECT_DELIVERY_TIMEOUT',
      'RelayError',
      'SNAPSHOT_LIMIT_MS',
      'SNAPSHOT_QUIET_MS',
      'SUBGROUP_DELIVERY_TIMEOUT',
      'SubscriptionConnectionClosedError',
      'SubscriptionOverflowError',
      'SubscriptionRequestError',
      'bytesProperty',
      'connectRelay',
      'connectRelayPublisher',
      'connectRelaySubscriber',
      'connectSupervisedPublisher',
      'connectSupervisedRelay',
      'connectSupervisedSubscriber',
      'defineTrack',
      'intProperty',
      'jsonCodec',
      'prop',
      'publisherPriorityOf',
      'readJSON',
      'readText',
      'roomEndpoint',
      'webTransport',
    ]);
  });

  it('spells subscription events after what happened, not after the protocol message', () => {
    const handlers = {
      onSubscribed: true,
      onError: true,
      onObject: true,
      onFillObject: true,
      onSubgroupEnd: true,
      onSubgroupReset: true,
      onPublisherDone: true,
      onUpdateOk: true,
      onStateNotify: true,
      onGoaway: true,
    } satisfies Record<keyof RelaySubscriptionHandlers, true>;
    expect(handlers).not.toHaveProperty('onOk');
    expect(handlers).not.toHaveProperty('onDone');
  });

  it('names the subscriber, the publisher, and the track writer by role and by demand', () => {
    const subscriber = {
      subscribeEvents: true,
      subscribeSwitchable: true,
      namespaceEvents: true,
      subscribe: true,
      trackSource: true,
      closed: true,
      expiresAt: true,
      framing: true,
      maxAgeSupported: true,
      close: true,
      [Symbol.dispose]: true,
    } satisfies Record<keyof RelaySubscriber, true>;
    const publisher = {
      registerTrack: true,
      registerStoredTrack: true,
      serveNamespace: true,
      announced: true,
      closed: true,
      expiresAt: true,
      framing: true,
      close: true,
      [Symbol.asyncDispose]: true,
    } satisfies Record<keyof RelayPublisher, true>;
    const writer = {
      hasDemand: true,
      closed: true,
      demandChanges: true,
      openGroup: true,
      write: true,
      writeText: true,
      writeJSON: true,
      close: true,
      abort: true,
    } satisfies Record<keyof RelayTrackWriter, true>;
    expect(subscriber).not.toHaveProperty('tracks');
    expect(publisher).not.toHaveProperty('publish');
    expect(writer).not.toHaveProperty('bound');
    expect(writer).not.toHaveProperty('bindings');
  });

  it('names the stored track options, the track, and the objects its reader returns and is asked for', () => {
    const options = {
      track: true,
      trackProperties: true,
      largestObject: true,
      endOfTrack: true,
      readObjects: true,
    } satisfies Record<keyof RegisterStoredTrackOptions, true>;
    const storedTrack = { track: true, closed: true, close: true } satisfies Record<keyof RelayStoredTrack, true>;
    const object = { objectId: true, payload: true, properties: true } satisfies Record<keyof StoredObject, true>;
    const request = { group: true, startObject: true, endObject: true, signal: true } satisfies Record<
      keyof StoredObjectRequest,
      true
    >;
    expect(options).not.toHaveProperty('writeTimeoutMs');
    expect(storedTrack).not.toHaveProperty('write');
    expect(object).not.toHaveProperty('status');
    expect(request).not.toHaveProperty('trackName');
  });

  it('names a served namespace by its prefix and its resolver, and the track it is asked for by the request', () => {
    const options = { prefix: true, resolve: true, maxTracks: true, idleTimeoutMs: true } satisfies Record<
      keyof ServeNamespaceOptions,
      true
    >;
    const served = { prefix: true, closed: true, close: true } satisfies Record<keyof RelayServedNamespace, true>;
    const request = { path: true, track: true, kind: true, signal: true } satisfies Record<
      keyof StoredTrackRequest,
      true
    >;
    expect(options).not.toHaveProperty('namespace');
    expect(served).not.toHaveProperty('resolve');
    expect(request).not.toHaveProperty('trackName');
  });

  it("shares connection options between roles and adds each role's own on top", () => {
    const shared = {
      url: true,
      getToken: true,
      signal: true,
      connectTimeoutMs: true,
      createTransport: true,
      keepAlive: true,
    } satisfies Record<keyof ConnectRelayOptions, true>;
    const subscriber = { ...shared, requestTimeoutMs: true } satisfies Record<
      keyof ConnectRelaySubscriberOptions,
      true
    >;
    const publisher = { ...shared, namespace: true } satisfies Record<keyof ConnectRelayPublisherOptions, true>;
    expect(shared).not.toHaveProperty('requestTimeoutMs');
    expect(publisher).not.toHaveProperty('requestTimeoutMs');
    expect(subscriber).not.toHaveProperty('namespace');
  });
});

/** `@caprid/relay/diagnostics`: client diagnostics, which the root does not export (spec/vocabulary.md). */
describe('diagnostics vocabulary', () => {
  it('exports the recorder, its three track names, publishing, CMCD, following, and the audio and page watches, and nothing else', async () => {
    const diagnostics = await import('../src/diagnostics.js');
    expect(Object.keys(diagnostics).sort()).toEqual([
      'DIAGNOSTICS_TRACKS',
      'createDiagnostics',
      'followDiagnostics',
      'publishCmcd',
      'publishDiagnostics',
      'watchAudioInput',
      'watchPage',
    ]);
    expect(diagnostics.DIAGNOSTICS_TRACKS).toEqual({ events: 'diag.events', stats: 'diag.stats', cmcd: 'diag.cmcd' });
    expect(relay).not.toHaveProperty('createDiagnostics');
    expect(relay).not.toHaveProperty('publishCmcd');
  });
});

/** `@caprid/relay/media`: the media policy, which the root does not export (spec/vocabulary.md). */
describe('media vocabulary', () => {
  it('exports factories for the frame writer, the frame reader, the latest-value reader, the replaceable track and the two document-shaped services, the track properties and subscribe parameters helpers, and nothing else', async () => {
    const media = await import('../src/media.js');
    expect(Object.keys(media).sort()).toEqual([
      'DEFAULT_GROUP_DURATION_US',
      'PRESENCE_HEARTBEAT_MS',
      'PRESENCE_TRACK',
      'createCatalogService',
      'createDocumentService',
      'createFrameReader',
      'createFrameWriter',
      'createLatestValueReader',
      'createPresenceView',
      'createReplaceableTrack',
      'mediaSubscribeParameters',
      'mediaTrackProperties',
      'publishPresence',
    ]);
    expect(relay).not.toHaveProperty('createFrameWriter');
  });

  it('names the frame writer after frames, its backlog, and the keyframe it needs', () => {
    const writer = {
      write: true,
      close: true,
      closed: true,
      ended: true,
      groups: true,
      objects: true,
      backlog: true,
      keyframeNeeded: true,
    } satisfies Record<keyof FrameWriter, true>;
    const options = {
      grouping: true,
      groupDurationUs: true,
      stale: true,
      maxBacklog: true,
      onKeyframeNeeded: true,
      diagnostics: true,
    } satisfies Record<keyof FrameWriterOptions, true>;
    const kinds = {
      sent: true,
      skipped: true,
      stale: true,
      dropped: true,
      interrupted: true,
      ended: true,
    } satisfies Record<FrameOutcomeKind, true>;
    const document = {
      serve: true,
      sends: true,
      failures: true,
      update: true,
      document: true,
    } satisfies Record<keyof DocumentService, true>;
    expect(writer).not.toHaveProperty('push');
    expect(writer).not.toHaveProperty('attach');
    expect(options).not.toHaveProperty('maxQueue');
    expect(Object.keys(kinds)).toHaveLength(6);
    expect(document).toHaveProperty('update');
  });
});
