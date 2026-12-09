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
	const answer = { namespace, filters, sources: [] as EventSource[], unavailable: null as { reason: string; message: string } | null, error: null as string | null };
	if (filterError) return { ...answer, error: filterError };
	try {
		const resp = await eventSourceClient(fetch).listEventSources({ namespace, filters });
		// Why this deployment's sources cannot run, when they cannot: the
		// engine's own answer, shown with or without rows.
		const unavailable = resp.unavailableReason ? { reason: resp.unavailableReason, message: resp.unavailableMessage } : null;
		return { ...answer, sources: resp.eventSources, unavailable };
	} catch (err) {
		return { ...answer, error: errorMessage(err) };
	}
};
