import { errorMessage } from '#lib/client.ts';
import { eventSourceClient } from '#lib/clients/eventSources.ts';
import type { EventSource } from '#lib/gen/orkstack/v1/event_source_pb.ts';
import { filtersFromUrl } from '#lib/listFilter.ts';
import { namespaceFrom } from '#lib/namespace.ts';
import type { PageLoad } from './$types';

// Operate → Event sources: the namespace's sources, by name, narrowed by the
// list's own filters. It follows the namespace switcher: a source is its
// namespace's. A failed read is an error, never an empty list.
export const load: PageLoad = async ({ fetch, url }) => {
	const namespace = namespaceFrom(url);
	const { filters, error: filterError } = filtersFromUrl(url);
	const answer = { namespace, filters, sources: [] as EventSource[], error: null as string | null };
	if (filterError) return { ...answer, error: filterError };
	try {
		return { ...answer, sources: (await eventSourceClient(fetch).listEventSources({ namespace, filters })).eventSources };
	} catch (err) {
		return { ...answer, error: errorMessage(err) };
	}
};
