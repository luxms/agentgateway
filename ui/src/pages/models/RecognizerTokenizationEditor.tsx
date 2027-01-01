import { Button } from 'antd';
import { ShieldCheck } from 'lucide-react';

import { Dropdown, Field, StatusBanner } from '@/components/Primitives';
import { useConfigResourcesByKind, useRuntimeInfo } from '@/hooks';
import { PolicySection } from '@/policies/PolicyLayout';
import { tokenizationOptions, tokenizingRecognizers } from '@/recognizers';
import type { LlmGuardrail, LlmProvider } from '@/types';

export function RecognizerTokenizationEditor(props: {
	value: LlmGuardrail['tokenization'] | undefined;
	scope: 'model' | 'provider';
	providerName?: string;
	provider?: LlmProvider;
	disabled?: boolean;
	onChange: (id: string, value: boolean | undefined) => void;
}) {
	const runtime = useRuntimeInfo();
	const catalogue = runtime.data?.recognizers;
	const available = tokenizingRecognizers(catalogue ?? []);
	const entries = tokenizationOptions(catalogue ?? [], props.value ?? {});
	const providerValues = props.provider?.defaults?.guardrails?.tokenization;
	const missingProvider = Boolean(props.providerName && !props.provider);
	const global = useConfigResourcesByKind('llm.policy', {
		enabled:
			available.some(
				item => props.value?.[item.id] === undefined && providerValues?.[item.id] === undefined
			) && !missingProvider
	});
	const guardrails = global.data?.resources.find(resource => resource.id === 'guardrails')?.value as
		| LlmGuardrail
		| undefined;

	function summary(id: string) {
		const localValue = props.value?.[id];
		const providerValue = providerValues?.[id];
		const globalValue = guardrails?.tokenization?.[id];
		const effective =
			localValue ?? providerValue ?? (global.isSuccess ? (globalValue ?? false) : undefined);
		const source =
			localValue !== undefined
				? `${props.scope} override`
				: providerValue !== undefined
					? `provider ${props.providerName}`
					: globalValue !== undefined
						? 'global default'
						: 'default';
		if (localValue !== undefined || providerValue !== undefined)
			return `Effective setting: ${effective ? 'Enabled' : 'Disabled'} (${source}).`;
		if (missingProvider)
			return `Effective setting unavailable: provider ${props.providerName} is not available.`;
		if (global.forbidden)
			return 'Effective setting unavailable: global guardrails are not accessible.';
		if (global.error)
			return 'Effective setting unavailable: global guardrails could not be loaded.';
		if (!global.isSuccess) return 'Loading inherited setting…';
		return `Effective setting: ${effective ? 'Enabled' : 'Disabled'} (${source}).`;
	}

	return (
		<PolicySection icon={<ShieldCheck size={17} />} title="Data tokenization (Beta)">
			{!catalogue ? (
				<StatusBanner
					state={runtime.isLoading ? 'loading' : 'warn'}
					title={runtime.isLoading ? 'Loading recognizers' : 'Recognizer catalogue unavailable'}
				>
					{!runtime.isLoading && 'Reload before changing tokenization settings.'}
				</StatusBanner>
			) : entries.length === 0 ? (
				<p className="muted-copy">
					This gateway build has no recognizers with tokenization support.
				</p>
			) : null}
			{entries.map(item => {
				const value = props.value?.[item.value];
				return (
					<div key={item.value}>
						<Field label={`${item.label} tokenization`}>
							{item.available ? (
								<Dropdown
									ariaLabel={`${item.label} tokenization`}
									value={value === undefined ? 'inherit' : value ? 'enabled' : 'disabled'}
									disabled={props.disabled || !catalogue}
									options={[
										{ value: 'inherit', label: 'Inherit' },
										{ value: 'enabled', label: 'Enabled' },
										{ value: 'disabled', label: 'Disabled' }
									]}
									onChange={next =>
										props.onChange(item.value, next === 'inherit' ? undefined : next === 'enabled')
									}
								/>
							) : (
								<Button
									danger
									disabled={props.disabled || !catalogue}
									onClick={() => props.onChange(item.value, undefined)}
								>
									Remove {item.compiled && value === false ? 'disabled' : 'unavailable'} override
								</Button>
							)}
						</Field>
						<p className="muted-copy">
							{item.available
								? summary(item.value)
								: item.compiled && value === false
									? 'Tokenization is explicitly disabled. This recognizer does not support enabling tokenization in the current build.'
									: 'This recognizer is not available for tokenization in the current gateway build. Remove its override or install a build with this capability.'}
						</p>
					</div>
				);
			})}
			{entries.length > 0 && (
				<p className="muted-copy">
					{props.scope === 'provider'
						? 'Inherit uses the global default. Models can override this setting.'
						: 'Inherit uses the named provider setting, then the global default.'}{' '}
					Applies to Chat Completions, including streaming replies.
				</p>
			)}
		</PolicySection>
	);
}
