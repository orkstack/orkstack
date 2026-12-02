import { errorMessage } from '#lib/client.ts';
import { identityClient } from '#lib/clients/identity.ts';
import type { GetIssuerResponse, PoolProviders } from '#lib/gen/orkstack/v1/identity_service_pb.ts';
import type { SigningKey } from '#lib/gen/orkstack/v1/identity_pb.ts';
import type { PageLoad } from './$types';

// Identity → Issuer reads the task identity issuer as the answering engine
// serves it (GetIssuer) and every signing key it holds or that is published
// (ListSigningKeys). Deployment-wide: the namespace switcher does not scope
// it. With task identity off GetIssuer answers `enabled: false` and
// ListSigningKeys is refused, which the page shows as "off", not as an error.
export const load: PageLoad = async ({ fetch }) => {
	const client = identityClient(fetch);
	const [issuer, keys, providers] = await Promise.allSettled([client.getIssuer({}), client.listSigningKeys({}), client.listProviders({})]);
	return {
		issuer: issuer.status === 'fulfilled' ? issuer.value : (null as GetIssuerResponse | null),
		issuerError: issuer.status === 'rejected' ? errorMessage(issuer.reason) : null,
		keys: keys.status === 'fulfilled' ? keys.value.keys : ([] as SigningKey[]),
		keysError: keys.status === 'rejected' ? errorMessage(keys.reason) : null,
		// Each pool's providers as its live Orkers declare them (ListProviders).
		providerPools: providers.status === 'fulfilled' ? providers.value.pools : ([] as PoolProviders[]),
		providersReadAt: providers.status === 'fulfilled' ? providers.value.readAt : undefined,
		providersError: providers.status === 'rejected' ? errorMessage(providers.reason) : null
	};
};
