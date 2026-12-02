import { createClient, type Client } from '@connectrpc/connect';
import { EventSourceService } from '../gen/orkstack/v1/eventsource_service_pb';
import { transport } from '../client';

// A namespace's event sources: what each is, how it stands, its receipts and
// its instances' logs. The host service an Orker calls has no UI client.
//
// This module imports EventSourceService and nothing else: a route that calls
// it loads that one service's schemas (src/lib/client.ts).
export type EventSourceClient = Client<typeof EventSourceService>;

export function eventSourceClient(fetchFn: typeof globalThis.fetch): EventSourceClient {
	return createClient(EventSourceService, transport(fetchFn));
}
