// The controls a person fills in, as the floor checks count them: not a
// hidden input (it carries a value, nothing to fill) and not a file input
// (its label is the control). The apply form holds both beside its YAML field,
// and that field is a plain textarea until the editor's code arrives, so
// counting every input made the form a "form of fields" for exactly as long as
// the editor was loading, and a wide-screen check that does not wait for the
// editor passed or failed on timing.
export const FIELD_SELECTOR = 'input:not([type="hidden"]):not([type="file"]), textarea, select';
