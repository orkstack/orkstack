// nameParts cuts a snake_case name, or a namespace of names joined by dots,
// after each `_` and `.`: the places a line may break when the name is drawn
// between <wbr> elements. A name has no hyphen to wrap at, so without them a
// long one holds its column at its whole width. The parts join back to the
// name exactly, so its text, a copy of it and its link are unchanged.
export function nameParts(name: string): string[] {
	return name.split(/(?<=[_.])/);
}
