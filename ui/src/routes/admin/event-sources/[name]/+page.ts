import { Code, ConnectError } from '@connectrpc/connect';
import { errorMessage } from '#lib/client.ts';
import { eventSourceClient } from '#lib/clients/eventSources.ts';
import type { GetEventSourceResponse, ListReceiptsResponse } from '#lib/gen/orkstack/v1/eventsource_service_pb.ts';
import { filtersFromUrl } from '#lib/listFilter.ts';
import { namespaceFrom } from '#lib/namespace.ts';
import { pageNumber } from '#lib/browsing.ts';
import { RECEIPT_FILTER_PARAM } from '#lib/eventSources.ts';
import type { PageLoad } from './$types';

// One event source's page: the source and its status, derived on read for
// this one source, and its receipts, newest first. The two reads fail apart:
// a source whose receipts cannot be listed is still shown, and a failed read
// is its own error, never an empty table. A name that holds no source is an
// answer, not a failure.
export const load: PageLoad = async ({ fetch, url, params }) => {
	const namespace = namespaceFrom(url);
	const name = params.name;
	const client = eventSourceClient(fetch);
	const cursor = url.searchParams.get('cursor') ?? '';
	const { filters, error: filterError } = filtersFromUrl(url, RECEIPT_FILTER_PARAM);
	const receipts = {
		filters,
		cursor,
		page: cursor ? pageNumber(url.searchParams.get('page') ?? '') : 1,
		list: null as ListReceiptsResponse | null,
		error: filterError as string | null
	};
	const read = client.getEventSource({ namespace, name }).then(
		(got) => ({ got: got as GetEventSourceResponse | null, missing: false, error: null as string | null }),
		(err) =>
			err instanceof ConnectError && err.code === Code.NotFound
				? { got: null, missing: true, error: null }
				: { got: null, missing: false, error: errorMessage(err) as string | null }
	);
	const listed = filterError
		? Promise.resolve(receipts)
		: client.listReceipts({ namespace, name, filters, pageToken: cursor }).then(
				(list) => ({ ...receipts, list }),
				(err) => ({ ...receipts, error: errorMessage(err) })
			);
	const [source, got] = await Promise.all([read, listed]);
	return { namespace, name, ...source, receipts: got };
};
