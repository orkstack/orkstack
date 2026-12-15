// Copyable orkctl commands of pages whose subject comes from the URL. Every
// value goes through the one quoting helper (cliLine, runDetail.ts), and a
// positional that begins with `-` follows a `--`, so no address can turn it
// into a flag.
import { cliLine } from './runDetail';
import { namespaceLabel } from './namespace';

export interface PageCommand {
	label: string;
	command: string;
}

/** The commands of an Orkflow's page for the tab it is on. */
export function orkflowCliCommands(namespace: string, name: string, tab: string): PageCommand[] {
	const head = ['orkctl', '-n', namespaceLabel(namespace)];
	const filter = ['-F', `orkflow_name=${name}`];
	if (tab === 'overview') return [{ label: 'This Orkflow', command: cliLine([...head, 'orkflow', 'get'], [name]) }];
	if (tab === 'schedules') return [{ label: 'Its schedules', command: cliLine([...head, 'schedule', 'list', ...filter], []) }];
	if (tab === 'triggers') return [{ label: 'Its triggers', command: cliLine([...head, 'trigger', 'list', ...filter], []) }];
	if (tab === 'versions') return [{ label: 'Its versions', command: cliLine([...head, 'orkflow', 'versions'], [name]) }];
	return [];
}

/** The editor's three commands: check a file, create a version, edit in your own editor. */
export function editorCommands(namespace: string, name: string): PageCommand[] {
	const head = ['orkctl', '-n', namespaceLabel(namespace), 'orkflow'];
	return [
		{ label: 'Check a file without storing it', command: cliLine([...head, 'validate'], [`${name}.ork.yaml`]) },
		{ label: 'Create it as a new version', command: cliLine([...head, 'create'], [`${name}.ork.yaml`]) },
		{ label: 'Edit it in your own editor', command: cliLine([...head, 'edit'], [name]) }
	];
}

/** `orkctl admin access explain PRINCIPAL PERMISSION [-n NS] [--orkflow O] [--pool P]`. */
export function explainCommand(o: { principal: string; permission: string; namespace: string; orkflow: string; pool: string }): string {
	const flags = [...(o.namespace ? ['-n', o.namespace] : []), ...(o.orkflow ? ['--orkflow', o.orkflow] : []), ...(o.pool ? ['--pool', o.pool] : [])];
	return cliLine(['orkctl', 'admin', 'access', 'explain'], [o.principal || 'PRINCIPAL', o.permission], flags);
}
