import { error } from '@sveltejs/kit';
import { errorMessage } from '#lib/client.ts';
import { namespaceClient } from '#lib/clients/namespaces.ts';
import { systemClient } from '#lib/clients/system.ts';
import { webhookClient } from '#lib/clients/webhooks.ts';
import type { Namespace } from '#lib/gen/orkstack/v1/namespace_pb.ts';
import { namespaceFrom } from '#lib/namespace.ts';
import { namespaceShowName } from '#lib/namespaceList.ts';
import { loadImagePolicy, loadTelemetrySinks } from '#lib/namespaceFormData.ts';
import { withheldFrom } from '#lib/payloadKey.ts';
import type { PageLoad } from './$types';

// One namespace's own address (`?name=`, never a path segment). `name` is the namespace this page is ABOUT;
// `ns` in the URL stays the switcher's choice, as on every Operate page.
export const load: PageLoad = async ({ fetch, url }) => {
	const namespace = namespaceFrom(url);
	const name = namespaceShowName(url);
	// An empty name means `default` to the engine: showing or editing it
	// because an address lacked `?name=` would be a silent wrong answer.
	if (!name) error(400, 'no namespace named: this page needs ?name=<namespace>');
	const read = namespaceClient(fetch)
		.getNamespace({ name })
		.then(
			(res) => ({ record: res.namespace ?? null, error: res.namespace ? null : `namespace ${name} came back empty` }),
			(err) => ({ record: null as Namespace | null, error: errorMessage(err) as string | null })
		);
	// The payload key panel's two reads: whether this deployment's engines
	// encrypt at all (unknown when the read fails), and the subscriptions its
	// runs are withheld from, each failing on its own.
	const encryption = systemClient(fetch)
		.getSystemInfo({})
		.then(
			(res) => res.payloadEncryptionEnabled as boolean | undefined,
			() => undefined
		);
	const hooks = webhookClient(fetch)
		.listWebhooks({})
		.then(
			(res) => ({ withheld: withheldFrom(res.webhooks, name), withheldError: '' }),
			(err) => ({ withheld: [], withheldError: errorMessage(err) as string })
		);
	const [answer, sinks, keys, encryptionEnabled, webhooks] = await Promise.all([read, loadTelemetrySinks(fetch), loadImagePolicy(fetch), encryption, hooks]);
	return { namespace, name, ...answer, ...sinks, ...keys, encryptionEnabled, ...webhooks };
};
