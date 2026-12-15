import { expect, test } from 'bun:test';
import { shellQuote } from '../src/lib/runDetail';
import { releaseHoldCli } from '../src/lib/namespace';

// A namespace reaches these commands from the URL (?ns=, ?name=) or a form, so
// it is quoted for the shell like any other value a person copies.
test('a copyable command quotes the namespace it was given', () => {
	expect(releaseHoldCli('team_a.prod')).toBe('orkctl namespace update team_a.prod --release-hold');
	expect(releaseHoldCli('x; rm -rf ~')).toBe("orkctl namespace update 'x; rm -rf ~' --release-hold");
});

test('shellQuote: quotes what a shell would read as syntax, leaves a name bare', () => {
	expect(shellQuote('')).toBe("''");
	expect(shellQuote('=x')).toBe("'=x'");
	expect(shellQuote('~')).toBe("'~'");
	expect(shellQuote('$x')).toBe("'$x'");
	expect(shellQuote('a\nb')).toBe("'a\nb'");
	expect(shellQuote("o'k")).toBe(`'o'"'"'k'`);
	expect(shellQuote('team_a.prod')).toBe('team_a.prod');
});
