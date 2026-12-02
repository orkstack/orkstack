import { errorMessage } from '#lib/client.ts';
import { identityClient } from '#lib/clients/identity.ts';
import type { GetIssuerResponse } from '#lib/gen/orkstack/v1/identity_service_pb.ts';
import type { SigningKey } from '#lib/gen/orkstack/v1/identity_pb.ts';
import type { PageLoad } from './$types';

// Identity → Issuer reads the task identity issuer as the answering engine
// serves it (GetIssuer) and every signing key it holds or that is published
// (ListSigningKeys). Deployment-wide: the namespace switcher does not scope
// it. With task identity off GetIssuer answers `enabled: false` and
// ListSigningKeys is refused, which the page shows as "off", not as an error.
export const load: PageLoad = async ({ fetch }) => {
	const client = identityClient(fetch);
	const [issuer, keys] = await Promise.allSettled([client.getIssuer({}), client.listSigningKeys({})]);
	return {
		issuer: issuer.status === 'fulfilled' ? issuer.value : (null as GetIssuerResponse | null),
		issuerError: issuer.status === 'rejected' ? errorMessage(issuer.reason) : null,
		keys: keys.status === 'fulfilled' ? keys.value.keys : ([] as SigningKey[]),
		keysError: keys.status === 'rejected' ? errorMessage(keys.reason) : null
	};
};
