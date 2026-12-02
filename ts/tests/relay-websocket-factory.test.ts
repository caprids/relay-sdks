import type {
  FallbackConnection,
  FallbackTransport,
  FallbackTransportFactory,
  WebSocketConnection,
  WebSocketTransportFactory,
} from '@caprid/relay-websocket';
import { expectTypeOf, it } from 'vitest';

import type { ConnectRelayOptions, TransportFraming } from '../src/index.js';

it("@caprid/relay-websocket's factories are ones the SDK takes as createTransport", () => {
  expectTypeOf<WebSocketTransportFactory>().toExtend<NonNullable<ConnectRelayOptions['createTransport']>>();
  expectTypeOf<FallbackTransportFactory>().toExtend<NonNullable<ConnectRelayOptions['createTransport']>>();
});

it("@caprid/relay-websocket's framing is the SDK's TransportFraming, narrowed to what each factory dials", () => {
  // The package does not import @caprid/relay (the SDK builds it first), so it spells the values out; this pins them.
  type FallbackFraming = Extract<TransportFraming, 'webtransport' | 'websocket'>;
  expectTypeOf<FallbackConnection['framing']>().toEqualTypeOf<FallbackFraming>();
  expectTypeOf<FallbackTransport['framing']>().toEqualTypeOf<FallbackFraming | undefined>();
  expectTypeOf<WebSocketConnection['framing']>().toEqualTypeOf<Extract<TransportFraming, 'websocket'>>();
});
