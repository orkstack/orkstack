import { expect, test } from 'bun:test';
import { FIELD_SELECTOR } from '../e2e/formFields';

// What the wide-screen floor check counts as a form of fields. The apply
// form holds a hidden input and an Import file input beside the YAML field,
// and the YAML field is a plain textarea until its editor's code arrives, so
// counting every input made the form a "form of fields" for exactly as long
// as the editor was loading (laptop-floor.spec.ts, wide: /orkflows/+new).

// HTMLRewriter handlers run while the response is read.
async function counted(html: string): Promise<number> {
	let n = 0;
	const rewriter = new HTMLRewriter().on(FIELD_SELECTOR, {
		element() {
			n++;
		}
	});
	await rewriter.transform(new Response(html)).text();
	return n;
}

test('the apply form while its editor loads is one field, not three', async () => {
	const loading = `<form><label>Import<input type="file" class="sr-only"></label>
		<input type="hidden" name="apply-yaml" value="x"><textarea></textarea></form>`;
	expect(await counted(loading)).toBe(1);
});

test('the apply form once its editor mounted is no field of the form proper', async () => {
	const ready = `<form><label>Import<input type="file" class="sr-only"></label>
		<input type="hidden" name="apply-yaml" value="x"><div contenteditable="true"></div></form>`;
	expect(await counted(ready)).toBe(0);
});

test('a form of visible inputs, textareas and selects still counts them all', async () => {
	const real = `<form><input type="text"><input type="email"><textarea></textarea><select></select><input type="checkbox"></form>`;
	expect(await counted(real)).toBe(5);
});
