import { useBlocker } from '@tanstack/react-router';
import { Button, Checkbox, Input, InputNumber, Select, Tag } from 'antd';
import {
	Braces,
	ChevronDown,
	ChevronRight,
	ListChecks,
	Pencil,
	Plus,
	ShieldCheck,
	Trash2
} from 'lucide-react';
import { type ReactNode, useRef, useState } from 'react';

import azureIcon from '@/assets/providers/azure.svg';
import bedrockIcon from '@/assets/providers/bedrock.svg';
import googleCloudIcon from '@/assets/providers/googlecloud.svg';
import openAiIcon from '@/assets/providers/openai.svg';
import { CloudRegionCombobox } from '@/components/CloudRegionCombobox';
import { ConfigDiffSaveActions } from '@/components/ConfigDiffDrawer';
import { UnsupportedInForm, useRowKeys } from '@/components/EditorContracts';
import {
	ConfirmDialog,
	Drawer,
	Field,
	FieldGroup,
	PageHeader,
	Panel,
	SegmentedControl,
	StatusBanner
} from '@/components/Primitives';
import { ProviderOptionIcon } from '@/components/ProviderIcon';
import { setLlmGuardrails } from '@/config';
import { useStickyQueryParam } from '@/drawerRouteState';
import type {
	AnalyzeTextConfig,
	AzureContentSafety,
	BedrockGuardrails,
	DetectJailbreakConfig,
	GoogleModelArmor,
	Moderation,
	RegexRules,
	RequestRejection,
	RequestRejection1,
	Webhook
} from '@/gateway-config';
import {
	useConfigResourcesByKind,
	useDeleteConfigResource,
	useRawGatewayConfig,
	useRuntimeInfo,
	useUpsertPolicyResource
} from '@/hooks';
import { deepEqual, mergeEdits } from '@/mergeEdits';
import { TrafficPolicySection } from '@/pages/traffic/TrafficPolicySection';
import { InlineRows } from '@/policies/InlineRows';
import { FailureModeField } from '@/policies/PolicyFormControls';
import { PolicySteps } from '@/policies/PolicyLayout';
import { cleanEmpty } from '@/policies/policyUtils';
import type { RecognizerMetadata } from '@/recognizers';
import {
	recognizerOptions,
	tokenizationConfigError,
	tokenizationOptions,
	tokenizingRecognizers,
	unavailableRecognizerError
} from '@/recognizers';
import { type SchemaHelp, useSchemaHelp } from '@/schemaHelp';
import type { GatewayConfig, LlmGuardrail } from '@/types';

type BuiltinRule = string;
type GuardPhase = 'request' | 'response';
type GuardObject = NonNullable<LlmGuardrail['request']>[number];
type GuardKind =
	| 'builtin'
	| 'regex'
	| 'webhook'
	| 'openAIModeration'
	| 'bedrockGuardrails'
	| 'googleModelArmor'
	| 'azureContentSafety';
type GuardDraftBase = {
	kind: GuardKind;
	rejectionStatus: string;
	rejectionBody: string;
	policies?: unknown;
	// The saved guard this draft edits, so fields the form does not show are kept.
	source?: GuardObject;
};
type RemoteGuardDraftBase = GuardDraftBase & {
	failureMode: 'failClosed' | 'failOpen';
	action: 'reject' | 'audit';
};
type UnsupportedGuardDraft = {
	kind: 'unsupported';
	raw: GuardObject;
};
type BuiltinGuardDraft = GuardDraftBase & {
	kind: 'builtin';
	action: RegexAction;
	builtins: BuiltinRule[];
};
type RegexGuardDraft = GuardDraftBase & {
	kind: 'regex';
	action: RegexAction;
	patterns: string[];
};
type WebhookGuardDraft = RemoteGuardDraftBase & {
	kind: 'webhook';
	target: string;
};
type OpenAIModerationGuardDraft = RemoteGuardDraftBase & {
	kind: 'openAIModeration';
	model: string;
};
type BedrockGuardDraft = RemoteGuardDraftBase & {
	kind: 'bedrockGuardrails';
	guardrailIdentifier: string;
	guardrailVersion: string;
	region: string;
};
type GoogleModelArmorGuardDraft = RemoteGuardDraftBase & {
	kind: 'googleModelArmor';
	templateId: string;
	projectId: string;
	location: string;
};
type AzureContentSafetyGuardDraft = RemoteGuardDraftBase & {
	kind: 'azureContentSafety';
	endpoint: string;
	severityThreshold: string;
	analyzeApiVersion: string;
	blocklistNames: string[];
	haltOnBlocklistHit: boolean;
	detectJailbreak: boolean;
	jailbreakApiVersion: string;
};
type GuardDraft =
	| UnsupportedGuardDraft
	| BuiltinGuardDraft
	| RegexGuardDraft
	| WebhookGuardDraft
	| OpenAIModerationGuardDraft
	| BedrockGuardDraft
	| GoogleModelArmorGuardDraft
	| AzureContentSafetyGuardDraft;
type SupportedGuardDraft = Exclude<GuardDraft, UnsupportedGuardDraft>;

type RegexAction = 'mask' | 'reject' | 'audit';
type RegexRulesShape = {
	action?: RegexAction;
	rules?: Array<{ builtin?: BuiltinRule; pattern?: string }>;
};

const requestGuardKinds: Array<{ value: GuardKind; label: string; icon: ReactNode }> = [
	{
		value: 'builtin',
		label: 'Built-in detectors',
		icon: <ListChecks size={16} />
	},
	{
		value: 'regex',
		label: 'Custom regex',
		icon: <Braces size={16} />
	},
	{
		value: 'webhook',
		label: 'Webhook',
		icon: <ShieldCheck size={16} />
	},
	{
		value: 'openAIModeration',
		label: 'OpenAI Moderation',
		icon: <ProviderOptionIcon src={openAiIcon} />
	},
	{
		value: 'bedrockGuardrails',
		label: 'Bedrock Guardrails',
		icon: <ProviderOptionIcon src={bedrockIcon} />
	},
	{
		value: 'googleModelArmor',
		label: 'Google Model Armor',
		icon: <ProviderOptionIcon src={googleCloudIcon} />
	},
	{
		value: 'azureContentSafety',
		label: 'Azure Content Safety',
		icon: <ProviderOptionIcon src={azureIcon} />
	}
];

const responseGuardKinds = requestGuardKinds.filter(kind => kind.value !== 'openAIModeration');

export function GuardrailsPage() {
	const runtime = useRuntimeInfo();
	const catalogue = runtime.data?.recognizers;
	const tokenizers = tokenizingRecognizers(catalogue ?? []);
	const hybrid = runtime.data?.ui.configStoreMode === 'hybrid';
	const query = useConfigResourcesByKind('llm.policy');
	const current = query.data?.resources.find(item => item.id === 'guardrails');
	const [drawer, setDrawer] = useStickyQueryParam('guard');
	const [deleting, setDeleting] = useState<{ phase: GuardPhase; index: number } | null>(null);
	// Guard indices and the write revision belong to the same policy snapshot.
	const action = query.data && (drawer ?? deleting);
	const [snapshot, setSnapshot] = useState({ action, resource: current });
	if (snapshot.action !== action) setSnapshot({ action, resource: current });
	const resource = action && snapshot.action === action ? snapshot.resource : current;
	const stale = !deepEqual(resource, current);
	const policy = (resource?.value ?? {}) as LlmGuardrail;
	const tokenizationError = tokenizationConfigError(policy.tokenization ?? {}, catalogue);
	const fileOwned = hybrid && resource?.source === 'file';
	const loading = runtime.isLoading || query.isLoading;
	const error = runtime.error ?? query.error;
	const config = useRawGatewayConfig({ enabled: !loading && !hybrid });
	const upsert = useUpsertPolicyResource();

	const remove = useDeleteConfigResource();
	const saving = upsert.isPending || remove.isPending;
	const saveError = stale
		? 'Guardrails changed. Reopen to load the latest policy before making changes.'
		: (upsert.error?.message ?? remove.error?.message);
	const rowKeys = {
		request: useRowKeys(policy.request?.length ?? 0),
		response: useRowKeys(policy.response?.length ?? 0)
	};
	const phase = drawer?.startsWith('response:') ? 'response' : 'request';
	const guards = (policy[phase] ?? []) as GuardObject[];
	const index = guardDrawerIndex(drawer, phase, guards.length);
	const removal = deleting ? policy[deleting.phase]?.[deleting.index] : undefined;
	const editing = drawer === `${phase}:new` || index !== null;
	function close() {
		setDrawer(null, 'replace');
		setDeleting(null);
		upsert.reset();
		remove.reset();
	}
	function save(next: LlmGuardrail) {
		if (fileOwned || stale) return;
		upsert.mutate(
			{ kind: 'llm.policy', id: 'guardrails', value: next, row: resource },
			{ onSuccess: close }
		);
	}
	function confirmRemove() {
		if (!deleting || fileOwned || stale) return;

		const next = {
			...policy,
			[deleting.phase]: policy[deleting.phase]?.filter((_, i) => i !== deleting.index)
		};
		if (!next.request?.length) delete next.request;
		if (!next.response?.length) delete next.response;
		if (Object.keys(next).length) return save(next);
		remove.mutate({ kind: 'llm.policy', id: 'guardrails', row: resource }, { onSuccess: close });
	}
	return (
		<div className="page-stack">
			<PageHeader
				title="LLM Guardrails"
				description="Check prompts and responses across all LLM models."
			/>
			{loading ? (
				<StatusBanner state="loading" title="Loading guardrails" />
			) : error ? (
				<StatusBanner state="bad" title="Configuration API unavailable">
					{error.message}
				</StatusBanner>
			) : query.forbidden ? (
				<StatusBanner state="warn" title="Guardrails are hidden">
					Your access does not include viewing LLM policies.
				</StatusBanner>
			) : (
				<>
					{fileOwned && (
						<StatusBanner state="warn" title="Guardrails are managed in the configuration file">
							Edit the file to change these guards.
						</StatusBanner>
					)}
					{(['request', 'response'] as const).map(side => {
						const items = (policy[side] ?? []) as GuardObject[];
						return (
							<Panel key={side}>
								<section className="guard-section">
									<header>
										<div>
											<h3>{capitalize(side)} guards</h3>
											<p>
												{side === 'request'
													? 'Check prompts before they reach the model.'
													: 'Check model output before returning it to the caller.'}
											</p>
										</div>
										<Button
											icon={<Plus size={15} />}
											disabled={saving || fileOwned}
											onClick={() => setDrawer(`${side}:new`)}
										>
											Add {side} guard
										</Button>
									</header>
									{side === 'response' && (
										<StatusBanner
											state={policy.streaming === 'Enabled' ? 'warn' : 'info'}
											title={`Global streaming inspection: ${policy.streaming ?? 'Disabled'}`}
										>
											<p>
												{policy.streaming === 'Buffered'
													? 'Guarded Chat Completions, Responses, Messages and Gemini GenerateContent replies are fully buffered before headers or content are sent. Requires a route request timeout. Supports local rules and remote guards; webhook inspection covers content only.'
													: policy.streaming === 'Enabled'
														? 'Enabled inspects built-in Mask, Reject and Audit guards in configured order for Chat Completions, Responses, Messages and Gemini GenerateContent. Chat Mask covers content/refusal; Responses checks supported reasoning and repeated copies; Messages checks text and visible thinking; GenerateContent checks visible and thought text per candidate. Other policies use windows that can miss content across boundaries.'
														: 'Streaming responses are not inspected by this global setting. Model settings may additionally enable streaming inspection.'}
											</p>
											<Button disabled={saving || fileOwned} onClick={() => setDrawer('streaming')}>
												Edit streaming inspection
											</Button>
										</StatusBanner>
									)}
									{items.map((item, i) => {
										const guard = parseGuard(item);
										const label = guardKindLabel(guard.kind);
										return (
											<div className="guard-row" key={rowKeys[side].keys[i]}>
												<button
													type="button"
													className="guard-edit"
													disabled={saving || fileOwned}
													onClick={() => setDrawer(`${side}:${i}`)}
													aria-label={`Edit ${label} ${side} guard ${i + 1}`}
												>
													{guardKindIcon(guard.kind)}
													<span>
														<strong>{label}</strong>
														<small>{guardSummary(guard, catalogue ?? [])}</small>
													</span>
													{guard.kind !== 'unsupported' && (
														<span className="guard-action">{capitalize(guard.action)}</span>
													)}
													{!fileOwned && <Pencil size={15} />}
												</button>
												<Button
													type="text"
													danger
													disabled={saving || fileOwned}
													aria-label={`Remove ${label} ${side} guard ${i + 1}`}
													icon={<Trash2 size={15} />}
													onClick={() => setDeleting({ phase: side, index: i })}
												/>
											</div>
										);
									})}
								</section>
							</Panel>
						);
					})}
					<Panel>
						<section className="guard-section">
							<header>
								<div>
									<h3>
										Data tokenization <Tag color="warning">(Beta)</Tag>
									</h3>
									<p>
										Replace sensitive data with temporary tokens before sending it to the model.
										Restore original values in replies, including streaming replies.
									</p>
								</div>
								<Button
									icon={<Pencil size={15} />}
									disabled={saving || fileOwned}
									onClick={() => setDrawer('tokenization')}
								>
									Edit tokenization
								</Button>
							</header>
							<p>
								{!catalogue
									? 'Recognizer catalogue unavailable.'
									: tokenizers.length === 0
										? 'No recognizers in this build support tokenization.'
										: tokenizers
												.map(
													item =>
														`${item.name}: ${policy.tokenization?.[item.id] ? 'Enabled' : 'Disabled'}`
												)
												.join(' · ')}
							</p>
							<p className="muted-copy">Provider and model settings can override this default.</p>
							{tokenizationError && (
								<StatusBanner state="warn" title="Tokenization unavailable">
									{tokenizationError}
								</StatusBanner>
							)}
						</section>
					</Panel>
					{drawer === 'tokenization' && !fileOwned && (
						<TokenizationDrawer
							catalogue={catalogue}
							policy={policy}
							config={config.data}
							databaseBacked={hybrid}
							stale={stale}
							saving={saving}
							error={saveError}
							onSave={save}
							onClose={close}
						/>
					)}
					{drawer === 'streaming' && !fileOwned && (
						<StreamingGuardDrawer
							catalogue={catalogue}
							policy={policy}
							config={config.data}
							databaseBacked={hybrid}
							stale={stale}
							saving={saving}
							error={saveError}
							onSave={save}
							onClose={close}
						/>
					)}
					{editing && !fileOwned && (
						<GuardDrawer
							catalogue={catalogue}
							key={drawer}
							phase={phase}
							index={index}
							policy={policy}
							config={config.data}
							databaseBacked={hybrid}
							stale={stale}
							saving={saving}
							error={saveError}
							onSave={save}
							onClose={close}
						/>
					)}
					{deleting && (
						<ConfirmDialog
							destructive
							title="Remove guard?"
							confirmLabel="Remove guard"
							confirmDisabled={saving || stale || fileOwned}
							onCancel={close}
							onConfirm={confirmRemove}
						>
							<p>
								{`Remove the ${removal ? guardKindLabel(parseGuard(removal as GuardObject).kind) : ''} ${deleting.phase} guard from all models?`}
							</p>
							{saveError && (
								<StatusBanner state="bad" title="Remove failed">
									{saveError}
								</StatusBanner>
							)}
						</ConfirmDialog>
					)}
				</>
			)}
		</div>
	);
}

function TokenizationDrawer(props: {
	catalogue: RecognizerMetadata[] | undefined;
	policy: LlmGuardrail;
	config?: GatewayConfig | null;
	databaseBacked: boolean;
	stale: boolean;
	saving: boolean;
	error?: string;
	onSave: (next: LlmGuardrail) => void;
	onClose: () => void;
}) {
	const [values, setValues] = useState<Record<string, boolean>>({ ...props.policy.tokenization });
	const options = tokenizationOptions(props.catalogue ?? [], values);
	const validationError = tokenizationConfigError(values, props.catalogue);
	const dirty = !deepEqual(values, props.policy.tokenization ?? {});
	const next = cleanEmpty({
		...props.policy,
		tokenization: Object.keys(values).length ? values : undefined
	}) as LlmGuardrail;
	function setValue(id: string, enabled: boolean) {
		setValues(previous => {
			const next = { ...previous };
			if (enabled) next[id] = true;
			else delete next[id];
			return next;
		});
	}
	const blocker = useBlocker({
		shouldBlockFn: ({ current, next }) =>
			dirty && !props.saving && current.pathname !== next.pathname,
		enableBeforeUnload: false,
		withResolver: true
	});
	return (
		<>
			{blocker.status === 'blocked' && (
				<ConfirmDialog
					title="Discard unsaved changes?"
					destructive
					confirmLabel="Discard changes"
					onCancel={blocker.reset}
					onConfirm={blocker.proceed}
				>
					<p>Your guard changes will be lost.</p>
				</ConfirmDialog>
			)}
			<Drawer
				title="Data tokenization (Beta)"
				onClose={props.onClose}
				dirty={dirty}
				saving={props.saving}
				error={props.error ?? validationError ?? undefined}
				footer={requestClose => (
					<ConfigDiffSaveActions
						config={props.config}
						resourceDiff={
							props.databaseBacked ? { original: props.policy, modified: next } : undefined
						}
						diffTitle="Guardrails config diff"
						saveLabel="Save tokenization"
						saving={props.saving}
						saveDisabled={!dirty || props.stale || Boolean(validationError)}
						diffDisabled={!dirty}
						onCancel={requestClose}
						onSave={() => {
							if (!validationError) props.onSave(next);
						}}
						applyDiff={config => setLlmGuardrails(config, next)}
					/>
				)}
			>
				{options.map(item => (
					<div key={item.value}>
						{item.available ? (
							<Checkbox
								checked={values[item.value] ?? false}
								onChange={event => setValue(item.value, event.target.checked)}
							>
								{item.label}
							</Checkbox>
						) : (
							<Button danger onClick={() => setValue(item.value, false)}>
								Remove {item.compiled ? 'disabled' : 'unavailable'} tokenization {item.value}
							</Button>
						)}
						{item.description && <p className="muted-copy">{item.description}</p>}
					</div>
				))}
				{options.length === 0 && (
					<p className="muted-copy">
						This gateway build has no recognizers with tokenization support.
					</p>
				)}
				<p className="muted-copy">
					Repeated recognized values reuse the same token within a request and recognizer. Tokens
					are private to each request.
				</p>
				<p className="muted-copy">
					This early feature applies only to Chat Completions, including streaming replies. Other
					APIs continue normally without tokenization and can send sensitive values to the provider
					unchanged. Images, attachments, metadata and tool definitions are not inspected. Request
					guards run before tokenization. Response guards run before restoration.
				</p>
			</Drawer>
		</>
	);
}

function streamingPolicyError(
	policy: LlmGuardrail,
	config: GatewayConfig | null | undefined,
	catalogue: RecognizerMetadata[] | undefined
) {
	const configured = [...(policy.request ?? []), ...(policy.response ?? [])].flatMap(guard => {
		const rules = valueRecord(valueRecord(guard).regex).rules;
		return Array.isArray(rules)
			? rules.flatMap(rule =>
					typeof valueRecord(rule).builtin === 'string' ? [String(valueRecord(rule).builtin)] : []
				)
			: [];
	});
	if (configured.length > 0) {
		const unavailable = unavailableRecognizerError(configured, catalogue);
		if (unavailable) return unavailable;
	}
	if (policy.streaming === 'Buffered') {
		const index = (policy.response ?? []).findIndex(guard => {
			const scope = valueRecord(guard).scope;
			return (
				!['regex', 'webhook', 'bedrockGuardrails', 'googleModelArmor', 'azureContentSafety'].some(
					key => valueRecord(guard)[key]
				) ||
				(Array.isArray(scope) &&
					scope.some(
						item => item !== 'messages' && !(valueRecord(guard).regex && item === 'toolInput')
					))
			);
		});
		if (index >= 0)
			return `Response guard ${index + 1} is not supported by Buffered inspection. Buffered supports local rules and remote guards in the messages scope; local Chat and Responses rules also support toolInput.`;
		const azureIndex = (policy.response ?? []).findIndex(
			guard => 'azureContentSafety' in guard && !valueRecord(guard.azureContentSafety).analyzeText
		);
		return azureIndex < 0
			? null
			: `Response guard ${azureIndex + 1}: Azure Buffered response inspection requires analyzeText; detectJailbreak applies only to requests.`;
	}
	if (policy.streaming !== 'Enabled') return null;
	// The backend validates complete merged attachments and the selected API.
	if (!config) return null;
	const models = config.llm?.models ?? [];
	if (models.length > 0 && models.every(model => model.guardrails?.streaming === 'Buffered')) {
		return streamingPolicyError({ ...policy, streaming: 'Buffered' }, config, catalogue);
	}

	const responses = policy.response ?? [];
	const scopedBuiltins =
		responses.length > 0 &&
		responses.every(guard => {
			const scope = valueRecord(guard).scope;
			const rules = 'regex' in guard && guard.regex ? valueRecord(guard.regex).rules : undefined;
			return (
				Array.isArray(rules) &&
				rules.length > 0 &&
				rules.every(rule =>
					catalogue?.some(
						item => item.id === valueRecord(rule).builtin && item.streaming.profile !== 'none'
					)
				) &&
				(scope === undefined ||
					(Array.isArray(scope) &&
						scope.length > 0 &&
						scope.every(item => item === 'messages' || item === 'toolInput')))
			);
		});
	if (scopedBuiltins) return null;
	const scopedIndex = responses.findIndex(guard => {
		const scope = valueRecord(guard).scope;
		return Array.isArray(scope) && scope.some(item => item !== 'messages');
	});
	if (scopedIndex >= 0)
		return `Response guard ${scopedIndex + 1} uses a scope unsupported by Enabled inspection. Chat and Responses support messages/toolInput built-in sequences; custom tool regex requires Buffered.`;

	const index = (policy.response ?? []).findIndex(
		guard =>
			'regex' in guard && guard.regex && (valueRecord(guard.regex).action ?? 'mask') === 'mask'
	);
	return index < 0
		? null
		: `Response guard ${index + 1} uses Mask with an unsupported streaming policy. Enabled supports ordered compiled-in recognizer rules across messages guards, including mixed Mask, Reject and Audit. Policies containing Mask support Chat content/refusal, supported Responses fields, Messages text/thinking and GenerateContent visible/thought text. Use Buffered for other local masks, or change the action to Reject or Audit. Disabling streaming inspection leaves streamed replies unchecked by this global setting.`;
}

function StreamingGuardDrawer(props: {
	catalogue: RecognizerMetadata[] | undefined;
	policy: LlmGuardrail;
	config?: GatewayConfig | null;
	databaseBacked: boolean;
	stale: boolean;
	saving: boolean;
	error?: string;
	onSave: (next: LlmGuardrail) => void;
	onClose: () => void;
}) {
	const [mode, setMode] = useState(props.policy.streaming ?? 'Disabled');
	const next: LlmGuardrail = { ...props.policy, streaming: mode };
	const dirty = mode !== (props.policy.streaming ?? 'Disabled');
	const error = streamingPolicyError(next, props.config, props.catalogue);
	const blocker = useBlocker({
		shouldBlockFn: ({ current, next }) =>
			dirty && !props.saving && current.pathname !== next.pathname,
		enableBeforeUnload: false,
		withResolver: true
	});
	return (
		<>
			{blocker.status === 'blocked' && (
				<ConfirmDialog
					title="Discard unsaved changes?"
					destructive
					confirmLabel="Discard changes"
					onCancel={blocker.reset}
					onConfirm={blocker.proceed}
				>
					<p>Your streaming inspection changes will be lost.</p>
				</ConfirmDialog>
			)}
			<Drawer
				title="Streaming response inspection"
				onClose={props.onClose}
				dirty={dirty}
				saving={props.saving}
				error={props.error ?? error}
				footer={requestClose => (
					<ConfigDiffSaveActions
						config={props.config}
						resourceDiff={
							props.databaseBacked ? { original: props.policy, modified: next } : undefined
						}
						diffTitle="Guardrails config diff"
						saveLabel="Save streaming inspection"
						saving={props.saving}
						saveDisabled={!dirty || props.stale || Boolean(error)}
						diffDisabled={!dirty}
						onCancel={requestClose}
						onSave={() => {
							if (!error) props.onSave(next);
						}}
						applyDiff={config => setLlmGuardrails(config, next)}
					/>
				)}
			>
				<Field
					label="Global streaming response inspection"
					path="llm.policies.guardrails.streaming"
				>
					<Select
						aria-label="Global streaming response inspection"
						value={mode}
						onChange={setMode}
						disabled={props.saving}
						options={[
							{ value: 'Disabled', label: 'Disabled' },
							{ value: 'Enabled', label: 'Enabled' },
							{ value: 'Buffered', label: 'Buffered' }
						]}
					/>
				</Field>
				<p>
					This changes the global setting only. The strongest inherited mode wins: Buffered, then
					Enabled, then Disabled. A model cannot weaken the global mode.
				</p>
				{mode === 'Buffered' ? (
					<StatusBanner state="info" title="Buffered inspection requirements">
						<p>
							Guarded Chat Completions, Responses, Messages and Gemini GenerateContent replies wait
							for the entire response and guard verdict before sending headers or content. Configure
							an explicit finite route request timeout. Original replies, assembled content and
							sanitized output must fit the response buffer budgets. Exceeding a limit fails the
							request; it does not switch modes.
						</p>
						<p>
							Supports local rules and Bedrock guards over message text, refusal and supported
							reasoning. Webhooks inspect content only; they cannot inspect refusal or reasoning.
							Google Model Armor and Azure Content Safety can reject or audit. Message guards
							exclude tool arguments. Chat reasoning details, audio, content arrays and snapshots
							are unsupported. Chat and Responses token log probabilities are unsupported. Signed or
							encrypted reasoning cannot be masked. Remote replies and mutations must fit the
							response buffer. Malformed or unrepresentable remote results fail even with FailOpen.
						</p>
						<p>
							Local Chat Completions guards with toolInput scope inspect decoded JSON string values
							in function arguments and preserve valid JSON when masking. Object keys, numbers and
							other non-string values remain unchanged. ToolInput is configured through the guard's
							scope setting; remote tool guards and other client APIs are unsupported in this mode.
							Signed tool arguments can be inspected but cannot be changed. Ordinary nonstreaming
							Chat guards keep their existing encoded-argument behavior.
						</p>
						<p>
							Responses inspection covers text, refusal and reasoning parts, including supported
							completed-part, item and final-response copies. Valid incomplete responses retain
							their status and reason after inspection. Annotated text cannot be masked. Webhook
							replacement requires one existing output-text part per changed message. Changed fields
							are coalesced into an original text position and every later copy is updated
							consistently.
						</p>
						<p>
							For native Responses, local guards with YAML scope [toolInput] inspect decoded JSON
							string values in function-call arguments and the plain input of custom tool calls.
							Every delta and full snapshot copy is updated consistently. Keys and numeric tokens
							are preserved; signed calls cannot be masked. Combine [messages, toolInput] or
							separate guards in configured order. Hosted tools and remote toolInput inspection
							remain unsupported. Incomplete function arguments must still be valid JSON.
						</p>
						<p>
							Messages inspection covers text and visible thinking in independent content blocks.
							Signed thinking and annotated text cannot be masked. Tool input and redacted thinking
							are preserved but not inspected by message guards. Hosted-tool, fallback and resumed
							block streams are unsupported. Webhooks may replace only existing mutable text blocks.
						</p>
						<p>
							Gemini GenerateContent inspection covers visible text and thought text per candidate,
							including Vertex Gemini, for SSE and JSON-array replies. Signed or attributed text
							cannot be masked. Tool and media payloads are preserved without inspection; streamed
							audio transcripts and continuation protocols are unsupported. Webhook replacement
							requires one existing mutable visible text run per changed candidate.
						</p>
						<p>
							Protected Realtime operations are rejected before provider dispatch. This includes
							Realtime with request-only guards. Unrelated APIs, ordinary HTTP request guards and
							nonstreaming response guards retain their existing behavior. Ordinary HTTP replies
							without response guards do not need buffering.
						</p>
					</StatusBanner>
				) : (
					<StatusBanner state="warn" title="Streaming inspection limitations">
						<p>
							Enabled inspects Chat Completions, Responses, Messages and Gemini GenerateContent
							incrementally when the effective response policy contains only messages guards using
							compiled-in recognizer rules. Mask, Reject and Audit can be combined in configured
							order across guards. Mask applies built-in rules in their configured order; each later
							rule or guard inspects the preceding transformed text. Safe text is released while
							unresolved candidates remain held. Reject and Audit without Mask also cover simple
							reasoning fields. In Chat Completions, Mask supports content and refusal; nonempty
							reasoning is rejected. Tools and copied Chat output fields are not covered.
						</p>
						<p>
							Responses inspection covers output text, refusal and supported reasoning/summary
							fields, including repeated snapshots. Safe sanitized text can arrive before
							completion. Annotated or encrypted text cannot be changed; incompatible metadata
							discovered later stops the stream with an error, without retracting earlier safe
							output. Tool payloads are excluded. Responses retains bounded text history for
							snapshot checks, so long replies can exceed the response buffer limit even after
							earlier text was delivered.
						</p>
						<p>
							Messages inspection covers text and visible thinking in independent content blocks.
							Signed or cited text cannot be changed. A signature or citation arriving after changed
							text stops the stream with an error; earlier delivered content cannot be recalled.
							Tool inputs and redacted thinking are excluded. Pending text and retained metadata are
							bounded; ordinary released text does not accumulate as complete history.
						</p>
						<p>
							GenerateContent streaming inspection covers visible and thought text per candidate for
							Gemini and Vertex Gemini, with SSE or JSON-array replies. Safe text can arrive before
							completion. Signed or attributed text cannot be changed; incompatible metadata
							arriving later stops the stream with an error. Released text is not retained as full
							history. Tool and media payloads are preserved without inspection; streamed audio
							transcripts and continuation protocols remain unsupported.
						</p>
						<p>
							Chat built-in guards with toolInput scope inspect decoded string values in function
							arguments after their choice finishes. Each call must fit the buffer budget; an
							unfinished call holds later events in wire order. Safe earlier message events can pass
							unchanged. Object keys and numeric values are preserved. Signed calls cannot be
							masked. Set the guard's YAML scope to [toolInput] or [messages, toolInput]. Separate
							message and tool guards retain configuration order and one outcome per guard. Custom
							tool regex requires Buffered. Other native tool APIs require their own support.
						</p>
						<p>
							Responses built-in guards with YAML scope [toolInput] inspect decoded function
							argument strings and plain custom-tool input after the item closes. Calls without a
							Mask finding can progress then. Any Mask finding holds that call and later ordered
							events until the terminal response settles signature associations, even when the final
							bytes are unchanged. Signed input is rejected instead of modified. Every repeated copy
							is updated consistently. Combine [messages, toolInput] or separate guards in
							configured order. Original and transformed histories are bounded; hosted tools and
							remote toolInput guards remain unsupported.
						</p>
						<p>
							Guards keep configuration-order precedence. If a later Reject matches first, output
							stops while earlier guard outcomes remain unresolved, including earlier Mask and Audit
							results. The selected rejection can therefore wait for completion. This does not
							buffer the complete response or switch to Buffered.
						</p>
						<p>
							Email Mask replaces a matched address with {'<EMAIL_ADDRESS>'}; it does not restore
							the original value. Long unresolved candidates can exceed the configured response
							buffer limit and stop inspection.
						</p>
						<p>
							Phone Mask replaces detected numbers with {'<PHONE_NUMBER>'}. Phone checks wait for
							the complete candidate because later words or digits can change the result.
						</p>
						<p>
							Other Enabled policies use text windows and can miss sensitive content across
							boundaries or outside supported fields. Other streaming masks are unsupported: a
							remote mask verdict rejects the response instead. Disabled skips streaming response
							inspection at this level; ordinary HTTP request and nonstreaming response guards are
							unchanged.
						</p>
						<p>
							Realtime Enabled inspection supports built-in Reject, Audit and Mask guards on
							response text and transcripts, including repeated complete copies. Safe text can
							arrive before response completion. Active text history and session identities are
							bounded. Audio bytes are not inspected or masked; checking a transcript cannot protect
							audio already delivered. Realtime tool-input guards, signed text mutations and
							Buffered execution are unsupported.
						</p>
					</StatusBanner>
				)}
			</Drawer>
		</>
	);
}

function GuardDrawer(props: {
	catalogue: RecognizerMetadata[] | undefined;
	phase: GuardPhase;
	index: number | null;
	policy: LlmGuardrail;
	config?: GatewayConfig | null;
	databaseBacked: boolean;
	stale: boolean;
	saving: boolean;
	error?: string;
	onSave: (next: LlmGuardrail) => void;
	onClose: () => void;
}) {
	const { phase, index } = props;
	const help = useSchemaHelp();
	const schemaPath = ['$defs', phase === 'request' ? 'RequestGuard' : 'ResponseGuard'];
	const options = phase === 'request' ? requestGuardKinds : responseGuardKinds;
	const guards = (props.policy[phase] ?? []) as GuardObject[];
	const original = index === null ? undefined : guards[index];
	const [draft, setDraft] = useState<GuardDraft | null>(() =>
		original ? draftFromGuard(original) : null
	);
	const [step, setStep] = useState<number | null>(original ? 1 : 0);
	const drafts = useRef<Partial<Record<GuardKind, SupportedGuardDraft>>>({});
	const [error, setError] = useState<string | null>(null);
	const value = draft ? buildGuard(draft, original) : null;
	const [position, setPosition] = useState(index ?? guards.length);
	const others = guards.filter((_, i) => i !== index);
	const nextGuards = [...others];
	if (value) nextGuards.splice(position, 0, value);
	const next: LlmGuardrail = { ...props.policy, [phase]: nextGuards };
	const dirty = position !== (index ?? guards.length) || !deepEqual(value, original ?? null);
	const blocker = useBlocker({
		shouldBlockFn: ({ current, next }) =>
			dirty && !props.saving && current.pathname !== next.pathname,
		enableBeforeUnload: false,
		withResolver: true
	});
	function validate() {
		if (!draft) return false;
		const message =
			validateGuard(draft, props.catalogue) ??
			streamingPolicyError(next, props.config, props.catalogue);
		setError(message);
		if (message) setStep(1);
		return !message;
	}
	function choose(kind: GuardKind) {
		if (draft && draft.kind !== 'unsupported') drafts.current[draft.kind] = draft;
		setDraft(drafts.current[kind] ?? emptyGuardDraft(kind, props.catalogue ?? []));
		setStep(1);
		setError(null);
	}
	const picker = (
		<div className="guard-picker">
			{options.map(option => (
				<Button
					key={option.value}
					aria-pressed={draft?.kind === option.value}
					icon={option.icon}
					onClick={() => choose(option.value)}
				>
					{option.label}
				</Button>
			))}
		</div>
	);
	return (
		<>
			{blocker.status === 'blocked' && (
				<ConfirmDialog
					title="Discard unsaved changes?"
					destructive
					confirmLabel="Discard changes"
					onCancel={blocker.reset}
					onConfirm={blocker.proceed}
				>
					<p>Your guard changes will be lost.</p>
				</ConfirmDialog>
			)}
			<Drawer
				title={`${original ? 'Edit' : 'Add'} ${phase} guard`}
				onClose={props.onClose}
				headerActions={
					others.length > 0 && (
						<Select<number>
							aria-label="Guard position"
							value={position}
							onChange={setPosition}
							disabled={props.saving}
							popupMatchSelectWidth={300}
							labelRender={() => `Position ${position + 1} of ${others.length + 1}`}
							options={[
								{ value: 0, label: '1. First' },
								...others.map((item, i) => {
									const guard = parseGuard(item);
									return {
										value: i + 1,
										label: `${i + 2}. After ${guardKindLabel(guard.kind)} · ${guardSummary(guard, props.catalogue ?? [])}`
									};
								})
							]}
						/>
					)
				}
				dirty={dirty}
				saving={props.saving}
				error={props.error ?? error}
				raw={{
					schemaPath,
					value: () => value,
					onChange: raw => {
						setDraft(raw ? draftFromGuard(raw as GuardObject) : null);
						setStep(raw ? 1 : 0);
						setError(null);
					},
					empty: buildGuard(emptyGuardDraft('builtin', props.catalogue ?? []))
				}}
				footer={requestClose => (
					<ConfigDiffSaveActions
						config={props.config}
						resourceDiff={
							props.databaseBacked ? { original: props.policy, modified: next } : undefined
						}
						diffTitle="Guardrails config diff"
						saveLabel="Save guard"
						saving={props.saving}
						saveDisabled={!value || props.stale}
						diffDisabled={!dirty}
						onCancel={requestClose}
						onSave={() => {
							if (validate()) props.onSave(next);
						}}
						beforeDiff={validate}
						applyDiff={config => setLlmGuardrails(config, next)}
					/>
				)}
			>
				{draft?.kind === 'unsupported' ? (
					<UnsupportedInForm supports="the listed guard types and options" />
				) : (
					<PolicySteps
						active={step}
						onChange={setStep}
						steps={[
							{
								title: 'Guard type',
								selected: !!draft,
								summary: draft ? guardKindLabel(draft.kind) : '',
								content: picker
							},
							...(draft
								? [
										{
											title: 'Configuration',
											validate,
											content: (
												<GuardFields
													catalogue={props.catalogue ?? []}
													key={draft.kind}
													phase={phase}
													help={help}
													guard={draft}
													onChange={next => {
														setError(null);
														setDraft(next);
													}}
												/>
											)
										}
									]
								: [])
						]}
					/>
				)}
			</Drawer>
		</>
	);
}

function GuardFields(props: {
	catalogue: RecognizerMetadata[];
	phase: GuardPhase;
	help: SchemaHelp;
	guard: SupportedGuardDraft;
	onChange: (guard: SupportedGuardDraft) => void;
}) {
	const { guard, help, phase } = props;
	const patch = (next: Partial<SupportedGuardDraft>) =>
		props.onChange({ ...guard, ...next } as SupportedGuardDraft);
	const remote = 'failureMode' in guard;

	return (
		<>
			{guard.kind === 'builtin' && (
				<FieldGroup
					label="Detect"
					path="regex.rules"
					missing={!guard.builtins.length}
					tooltip={help.field<RegexRules>('RegexRules', 'rules')}
				>
					<div className="method-grid">
						{recognizerOptions(props.catalogue, guard.builtins).map(
							({ label, value, description, available }) => {
								const selected = guard.builtins.includes(value);
								return (
									<Button
										shape="round"
										type={selected ? 'primary' : 'default'}
										aria-pressed={selected}
										danger={!available}
										title={description || undefined}
										key={value}
										onClick={() =>
											patch({
												builtins: selected
													? guard.builtins.filter(item => item !== value)
													: [...guard.builtins, value]
											})
										}
									>
										{label}
									</Button>
								);
							}
						)}
					</div>
				</FieldGroup>
			)}
			{guard.kind === 'regex' && (
				<FieldGroup
					label="Patterns"
					path="regex.rules"
					missing={!guard.patterns.some(pattern => pattern.trim())}
					tooltip={help.field<RegexRules>('RegexRules', 'rules')}
				>
					<InlineRows
						value={guard.patterns}
						empty=""
						addLabel="Add pattern"
						deleteLabel="Remove pattern"
						rowClass={() => 'policy-field-row single'}
						onChange={patterns => patch({ patterns })}
					>
						{(pattern, update) => (
							<Input
								className="mono-input"
								aria-label="Pattern"
								value={pattern}
								onChange={event => update(event.target.value)}
								placeholder="(?i)secret-[a-z0-9]+"
							/>
						)}
					</InlineRows>
				</FieldGroup>
			)}
			{guard.kind === 'webhook' && (
				<WebhookGuardFields help={help} guard={guard} onChange={patch} />
			)}
			{guard.kind === 'openAIModeration' && (
				<OpenAIModerationFields help={help} guard={guard} onChange={patch} />
			)}
			{guard.kind === 'bedrockGuardrails' && (
				<BedrockGuardFields help={help} guard={guard} onChange={patch} />
			)}
			{guard.kind === 'googleModelArmor' && (
				<GoogleModelArmorFields help={help} guard={guard} onChange={patch} />
			)}
			{guard.kind === 'azureContentSafety' && (
				<AzureContentSafetyFields phase={phase} help={help} guard={guard} onChange={patch} />
			)}
			<div className={remote ? 'form-grid' : undefined}>
				<FieldGroup
					label="Action"
					path={remote ? `${guard.kind}.action` : 'regex.action'}
					tooltip={
						remote
							? help.field<Moderation>('Moderation', 'action')
							: help.field<RegexRules>('RegexRules', 'action')
					}
				>
					<SegmentedControl<RegexAction>
						ariaLabel="Action"
						value={guard.action}
						options={[
							{ value: 'reject', label: 'Reject' },
							...(remote ? [] : [{ value: 'mask' as const, label: 'Mask' }]),
							{ value: 'audit', label: 'Audit' }
						]}
						onChange={action => patch({ action })}
					/>
				</FieldGroup>
				{remote && (
					<FailureModeField
						path={`${guard.kind}.failureMode`}
						value={guard.failureMode}
						tooltip={help.field<Moderation>('Moderation', 'failureMode')}
						onChange={failureMode => patch({ failureMode })}
					/>
				)}
			</div>
			{remote && (
				<TrafficPolicySection
					title="Backend policies"
					schemaRoot="SimpleLocalBackendPolicies"
					policies={guard.policies as Record<string, unknown> | undefined}
					onChange={policies => patch({ policies: policies ?? undefined })}
				/>
			)}
			{guard.action === 'reject' && (
				<GuardOptions
					title="Rejection response"
					defaultOpen={Boolean(guard.rejectionStatus || guard.rejectionBody)}
				>
					<RejectionFields phase={phase} help={help} guard={guard} onChange={patch} />
				</GuardOptions>
			)}
		</>
	);
}

function GuardOptions(props: { title: string; defaultOpen: boolean; children: ReactNode }) {
	const [open, setOpen] = useState(props.defaultOpen);
	return (
		<>
			<Button
				type="text"
				size="small"
				className="guard-settings-toggle"
				aria-expanded={open}
				icon={open ? <ChevronDown size={14} /> : <ChevronRight size={14} />}
				onClick={() => setOpen(!open)}
			>
				{props.title}
			</Button>
			{open && props.children}
		</>
	);
}

function WebhookGuardFields(props: {
	help: SchemaHelp;
	guard: WebhookGuardDraft;
	onChange: (next: Partial<SupportedGuardDraft>) => void;
}) {
	return (
		<Field
			label="Webhook target"
			path="webhook.target.host"
			tooltip={props.help.field<Webhook>('Webhook', 'target')}
		>
			<Input
				value={props.guard.target}
				onChange={event => props.onChange({ target: event.target.value })}
				placeholder="guardrail.internal:8080"
			/>
		</Field>
	);
}

function OpenAIModerationFields(props: {
	help: SchemaHelp;
	guard: OpenAIModerationGuardDraft;
	onChange: (next: Partial<SupportedGuardDraft>) => void;
}) {
	return (
		<Field
			label="Moderation model"
			path="openAIModeration.model"
			tooltip={props.help.field<Moderation>('Moderation', 'model')}
		>
			<Input
				value={props.guard.model}
				onChange={event => props.onChange({ model: event.target.value })}
				placeholder="omni-moderation-latest"
			/>
		</Field>
	);
}

function BedrockGuardFields(props: {
	help: SchemaHelp;
	guard: BedrockGuardDraft;
	onChange: (next: Partial<SupportedGuardDraft>) => void;
}) {
	return (
		<div className="form-grid">
			<Field
				label="Guardrail identifier"
				path="bedrockGuardrails.guardrailIdentifier"
				tooltip={props.help.field<BedrockGuardrails>('BedrockGuardrails', 'guardrailIdentifier')}
			>
				<Input
					value={props.guard.guardrailIdentifier}
					onChange={event => props.onChange({ guardrailIdentifier: event.target.value })}
				/>
			</Field>
			<Field
				label="Guardrail version"
				path="bedrockGuardrails.guardrailVersion"
				tooltip={props.help.field<BedrockGuardrails>('BedrockGuardrails', 'guardrailVersion')}
			>
				<Input
					value={props.guard.guardrailVersion}
					onChange={event => props.onChange({ guardrailVersion: event.target.value })}
				/>
			</Field>
			<Field
				label="AWS region"
				path="bedrockGuardrails.region"
				tooltip={props.help.field<BedrockGuardrails>('BedrockGuardrails', 'region')}
			>
				<CloudRegionCombobox
					cloud="aws"
					ariaLabel="AWS region"
					value={props.guard.region}
					onChange={value => props.onChange({ region: value })}
					placeholder="us-west-2"
				/>
			</Field>
		</div>
	);
}

function GoogleModelArmorFields(props: {
	help: SchemaHelp;
	guard: GoogleModelArmorGuardDraft;
	onChange: (next: Partial<SupportedGuardDraft>) => void;
}) {
	return (
		<div className="form-grid">
			<Field
				label="Template ID"
				path="googleModelArmor.templateId"
				tooltip={props.help.field<GoogleModelArmor>('GoogleModelArmor', 'templateId')}
			>
				<Input
					value={props.guard.templateId}
					onChange={event => props.onChange({ templateId: event.target.value })}
				/>
			</Field>
			<Field
				label="Project ID"
				path="googleModelArmor.projectId"
				tooltip={props.help.field<GoogleModelArmor>('GoogleModelArmor', 'projectId')}
			>
				<Input
					value={props.guard.projectId}
					onChange={event => props.onChange({ projectId: event.target.value })}
				/>
			</Field>
			<Field
				label="Location"
				path="googleModelArmor.location"
				tooltip={props.help.field<GoogleModelArmor>('GoogleModelArmor', 'location')}
			>
				<CloudRegionCombobox
					cloud="google"
					ariaLabel="Location"
					value={props.guard.location}
					onChange={value => props.onChange({ location: value })}
					placeholder="us-central1"
				/>
			</Field>
		</div>
	);
}

function AzureContentSafetyFields(props: {
	phase: GuardPhase;
	help: SchemaHelp;
	guard: AzureContentSafetyGuardDraft;
	onChange: (next: Partial<SupportedGuardDraft>) => void;
}) {
	return (
		<>
			<Field
				label="Endpoint"
				path="azureContentSafety.endpoint"
				tooltip={props.help.field<AzureContentSafety>('AzureContentSafety', 'endpoint')}
			>
				<Input
					value={props.guard.endpoint}
					onChange={event => props.onChange({ endpoint: event.target.value })}
					placeholder="resource.cognitiveservices.azure.com"
				/>
			</Field>
			<div className="form-grid">
				<Field
					label="Severity threshold"
					path="azureContentSafety.analyzeText.severityThreshold"
					tooltip={props.help.field<AnalyzeTextConfig>('AnalyzeTextConfig', 'severityThreshold')}
				>
					<InputNumber
						min={0}
						max={6}
						precision={0}
						value={props.guard.severityThreshold ? Number(props.guard.severityThreshold) : null}
						onChange={value => props.onChange({ severityThreshold: String(value ?? '') })}
						placeholder="2"
					/>
				</Field>
				<Field
					label="Analyze API version"
					path="azureContentSafety.analyzeText.apiVersion"
					tooltip={props.help.field<AnalyzeTextConfig>('AnalyzeTextConfig', 'apiVersion')}
				>
					<Input
						value={props.guard.analyzeApiVersion}
						onChange={event => props.onChange({ analyzeApiVersion: event.target.value })}
						placeholder="2024-09-01"
					/>
				</Field>
			</div>
			<GuardOptions
				title="Blocklists"
				defaultOpen={Boolean(props.guard.blocklistNames.length || props.guard.haltOnBlocklistHit)}
			>
				<FieldGroup
					label="Blocklist names"
					path="azureContentSafety.analyzeText.blocklistNames"
					tooltip={props.help.field<AnalyzeTextConfig>('AnalyzeTextConfig', 'blocklistNames')}
				>
					<InlineRows
						value={props.guard.blocklistNames}
						empty=""
						addLabel="Add blocklist"
						deleteLabel="Remove blocklist"
						rowClass={() => 'policy-field-row single'}
						onChange={blocklistNames => props.onChange({ blocklistNames })}
					>
						{(value, update) => (
							<Input
								aria-label="Blocklist name"
								value={value}
								placeholder="Blocklist name"
								onChange={event => update(event.target.value)}
							/>
						)}
					</InlineRows>
				</FieldGroup>
				{(props.guard.haltOnBlocklistHit ||
					props.guard.blocklistNames.some(name => name.trim())) && (
					<Checkbox
						checked={props.guard.haltOnBlocklistHit}
						onChange={event => props.onChange({ haltOnBlocklistHit: event.target.checked })}
					>
						Halt on blocklist hit
					</Checkbox>
				)}
			</GuardOptions>
			{props.phase === 'request' ? (
				<>
					<Checkbox
						checked={props.guard.detectJailbreak}
						onChange={event => props.onChange({ detectJailbreak: event.target.checked })}
					>
						Detect jailbreak attempts
					</Checkbox>
					{props.guard.detectJailbreak ? (
						<Field
							label="Jailbreak API version"
							path="azureContentSafety.detectJailbreak.apiVersion"
							tooltip={props.help.field<DetectJailbreakConfig>(
								'DetectJailbreakConfig',
								'apiVersion'
							)}
						>
							<Input
								value={props.guard.jailbreakApiVersion}
								onChange={event => props.onChange({ jailbreakApiVersion: event.target.value })}
								placeholder="2024-02-15-preview"
							/>
						</Field>
					) : null}
				</>
			) : null}
		</>
	);
}

function RejectionFields(props: {
	phase: GuardPhase;
	help: SchemaHelp;
	guard: GuardDraftBase;
	onChange: (next: Partial<SupportedGuardDraft>) => void;
}) {
	return (
		<div className="form-grid guard-rejection">
			<Field
				label="Rejection status"
				path="rejection.status"
				tooltip={
					props.phase === 'request'
						? props.help.field<RequestRejection>('RequestRejection', 'status')
						: props.help.field<RequestRejection1>('RequestRejection1', 'status')
				}
			>
				<Input
					value={props.guard.rejectionStatus}
					onChange={event => props.onChange({ rejectionStatus: event.target.value })}
					placeholder="403"
				/>
			</Field>
			<Field
				label="Rejection body"
				path="rejection.body"
				tooltip={
					props.phase === 'request'
						? props.help.field<RequestRejection>(
								'RequestRejection',
								'body',
								'Response body returned when content is rejected.'
							)
						: props.help.field<RequestRejection1>(
								'RequestRejection1',
								'body',
								'Response body returned when content is rejected.'
							)
				}
			>
				<Input.TextArea
					autoSize={{ minRows: 2, maxRows: 6 }}
					value={props.guard.rejectionBody}
					onChange={event => props.onChange({ rejectionBody: event.target.value })}
					placeholder="The request was rejected due to inappropriate content"
				/>
			</Field>
		</div>
	);
}

function draftFromGuard(guard: GuardObject): GuardDraft {
	const draft = parseGuard(guard);
	return draft.kind === 'unsupported' ? draft : { ...draft, source: guard };
}

function parseGuard(guard: GuardObject): GuardDraft {
	const base = rejectionDraft(guard);
	if ('regex' in guard && guard.regex && typeof guard.regex === 'object') {
		const regex = guard.regex as RegexRulesShape;
		const rules = Array.isArray(regex.rules) ? regex.rules : [];
		const action = regex.action ?? 'mask';
		const builtins = rules.flatMap(rule =>
			'builtin' in rule ? [rule.builtin as BuiltinRule] : []
		);
		const patterns = rules.flatMap(rule => ('pattern' in rule ? [String(rule.pattern)] : []));
		// The form edits either built-in detectors or patterns; a guard with both
		// (or neither) is edited as raw YAML.
		if (Boolean(builtins.length) === Boolean(patterns.length))
			return { kind: 'unsupported', raw: guard };
		return builtins.length
			? ({ ...base, kind: 'builtin', action, builtins } satisfies BuiltinGuardDraft)
			: ({ ...base, kind: 'regex', action, patterns } satisfies RegexGuardDraft);
	}
	if ('webhook' in guard && guard.webhook && typeof guard.webhook === 'object') {
		const webhook = guard.webhook as Record<string, unknown>;
		if ('service' in valueRecord(webhook.target)) return { kind: 'unsupported', raw: guard };
		return {
			...base,
			kind: 'webhook',
			target: targetToHost(webhook.target),
			...remoteDraft(webhook),
			policies: valueRecord(webhook.target).policies
		};
	}
	if (
		'openAIModeration' in guard &&
		guard.openAIModeration &&
		typeof guard.openAIModeration === 'object'
	) {
		const moderation = guard.openAIModeration as Record<string, unknown>;
		return {
			...base,
			...remoteDraft(moderation),
			kind: 'openAIModeration',
			model: String(moderation.model ?? ''),
			policies: moderation.policies
		};
	}
	if (
		'bedrockGuardrails' in guard &&
		guard.bedrockGuardrails &&
		typeof guard.bedrockGuardrails === 'object'
	) {
		const bedrock = guard.bedrockGuardrails as Record<string, unknown>;
		return {
			...base,
			...remoteDraft(bedrock),
			kind: 'bedrockGuardrails',
			guardrailIdentifier: String(bedrock.guardrailIdentifier ?? ''),
			guardrailVersion: String(bedrock.guardrailVersion ?? ''),
			region: String(bedrock.region ?? ''),
			policies: bedrock.policies
		};
	}
	if (
		'googleModelArmor' in guard &&
		guard.googleModelArmor &&
		typeof guard.googleModelArmor === 'object'
	) {
		const google = guard.googleModelArmor as Record<string, unknown>;
		return {
			...base,
			...remoteDraft(google),
			kind: 'googleModelArmor',
			templateId: String(google.templateId ?? ''),
			projectId: String(google.projectId ?? ''),
			location: String(google.location ?? ''),
			policies: google.policies
		};
	}
	if (
		'azureContentSafety' in guard &&
		guard.azureContentSafety &&
		typeof guard.azureContentSafety === 'object'
	) {
		const azure = guard.azureContentSafety as Record<string, unknown>;
		const analyze = valueRecord(azure.analyzeText);
		const jailbreak = valueRecord(azure.detectJailbreak);
		return {
			...base,
			...remoteDraft(azure),
			kind: 'azureContentSafety',
			endpoint: String(azure.endpoint ?? ''),
			severityThreshold: analyze.severityThreshold == null ? '' : String(analyze.severityThreshold),
			analyzeApiVersion: String(analyze.apiVersion ?? ''),
			blocklistNames: Array.isArray(analyze.blocklistNames)
				? analyze.blocklistNames.map(String)
				: [],
			haltOnBlocklistHit: Boolean(analyze.haltOnBlocklistHit),
			detectJailbreak: Boolean(azure.detectJailbreak),
			jailbreakApiVersion: String(jailbreak.apiVersion ?? ''),
			policies: azure.policies
		};
	}
	return { kind: 'unsupported', raw: guard };
}

function remoteDraft(
	value: Record<string, unknown>
): Pick<RemoteGuardDraftBase, 'failureMode' | 'action'> {
	return {
		failureMode: value.failureMode === 'failOpen' ? 'failOpen' : 'failClosed',
		action: value.action === 'audit' ? 'audit' : 'reject'
	};
}

function rejectionDraft(
	guard: GuardObject
): Pick<GuardDraftBase, 'rejectionStatus' | 'rejectionBody'> {
	return {
		rejectionStatus: guard.rejection?.status ? String(guard.rejection.status) : '',
		rejectionBody: typeof guard.rejection?.body === 'string' ? guard.rejection.body : ''
	};
}

// Applies the form's fields onto the guard's source, keeping fields the form
// does not show (see mergeEdits).
function buildGuard(guard: GuardDraft, original?: GuardObject): GuardObject {
	const built = buildGuardFields(guard);
	if (guard.kind === 'unsupported') return built;
	if (!guard.source) return original?.scope ? { ...built, scope: original.scope } : built;
	const baseline = buildGuardFields(parseGuard(guard.source));
	return mergeEdits(guard.source, baseline, built).value as GuardObject;
}

function buildGuardFields(guard: GuardDraft): GuardObject {
	switch (guard.kind) {
		case 'unsupported':
			return guard.raw;
		case 'builtin':
			return buildBuiltinGuard(guard);
		case 'regex':
			return buildRegexGuard(guard);
		case 'webhook':
			return withRejection(guard, {
				webhook: cleanEmpty({
					target: cleanEmpty({ host: guard.target.trim(), policies: guard.policies }),
					...remoteValue(guard)
				})
			});
		case 'openAIModeration':
			return withRejection(guard, {
				openAIModeration: cleanEmpty({
					...remoteValue(guard),
					model: guard.model.trim() || undefined,
					policies: guard.policies
				})
			});
		case 'bedrockGuardrails':
			return withRejection(guard, {
				bedrockGuardrails: cleanEmpty({
					...remoteValue(guard),
					guardrailIdentifier: guard.guardrailIdentifier.trim(),
					guardrailVersion: guard.guardrailVersion.trim(),
					region: guard.region.trim(),
					policies: guard.policies
				})
			});
		case 'googleModelArmor':
			return withRejection(guard, {
				googleModelArmor: cleanEmpty({
					...remoteValue(guard),
					templateId: guard.templateId.trim(),
					projectId: guard.projectId.trim(),
					location: guard.location.trim() || undefined,
					policies: guard.policies
				})
			});
		case 'azureContentSafety':
			return withRejection(guard, {
				azureContentSafety: cleanEmpty({
					...remoteValue(guard),
					endpoint: guard.endpoint.trim(),
					policies: guard.policies,
					analyzeText: cleanEmpty({
						severityThreshold: guard.severityThreshold.trim()
							? Number(guard.severityThreshold)
							: undefined,
						apiVersion: guard.analyzeApiVersion.trim() || undefined,
						blocklistNames: guard.blocklistNames.map(name => name.trim()).filter(Boolean),
						haltOnBlocklistHit: guard.haltOnBlocklistHit || undefined
					}),
					detectJailbreak: guard.detectJailbreak
						? cleanEmpty({
								apiVersion: guard.jailbreakApiVersion.trim() || undefined
							})
						: undefined
				})
			});
	}
}

function remoteValue(guard: RemoteGuardDraftBase) {
	return {
		failureMode: guard.failureMode === 'failClosed' ? undefined : guard.failureMode,
		action: guard.action === 'reject' ? undefined : guard.action
	};
}

function buildBuiltinGuard(guard: BuiltinGuardDraft): GuardObject {
	const rules = [...guard.builtins.map(builtin => ({ builtin }))];
	return withRejection(guard, {
		regex: {
			action: guard.action,
			rules
		}
	});
}

function buildRegexGuard(guard: RegexGuardDraft): GuardObject {
	return withRejection(guard, {
		regex: {
			action: guard.action,
			rules: guard.patterns
				.filter(pattern => pattern.trim())
				.map(pattern => ({ pattern: pattern.trim() }))
		}
	});
}

function withRejection(guard: GuardDraftBase, value: Record<string, unknown>): GuardObject {
	return cleanEmpty({
		...value,
		rejection:
			guard.rejectionStatus.trim() || guard.rejectionBody.trim()
				? {
						status: guard.rejectionStatus.trim() ? Number(guard.rejectionStatus) : undefined,
						body: guard.rejectionBody.trim() || undefined
					}
				: undefined
	}) as GuardObject;
}

function emptyGuardDraft(kind: GuardKind, catalogue: RecognizerMetadata[]): SupportedGuardDraft {
	const base = { kind, rejectionStatus: '', rejectionBody: '' };
	const remote = { ...base, failureMode: 'failClosed', action: 'reject' } as const;
	switch (kind) {
		case 'builtin':
			return {
				...base,
				kind,
				action: 'reject',
				builtins: catalogue.length ? [catalogue[0].id] : []
			};
		case 'regex':
			return { ...base, kind, action: 'reject', patterns: [''] };
		case 'webhook':
			return { ...remote, kind, target: '' };
		case 'openAIModeration':
			return { ...remote, kind, model: '' };
		case 'bedrockGuardrails':
			return {
				...remote,
				kind,
				guardrailIdentifier: '',
				guardrailVersion: '',
				region: ''
			};
		case 'googleModelArmor':
			return { ...remote, kind, templateId: '', projectId: '', location: '' };
		case 'azureContentSafety':
			return {
				...remote,
				kind,
				endpoint: '',
				severityThreshold: '',
				analyzeApiVersion: '',
				blocklistNames: [],
				haltOnBlocklistHit: false,
				detectJailbreak: false,
				jailbreakApiVersion: ''
			};
	}
}

function validateGuard(guard: GuardDraft, catalogue: RecognizerMetadata[] | undefined) {
	if (guard.kind === 'unsupported') return null;
	if (guard.kind === 'builtin') {
		const unavailable = unavailableRecognizerError(guard.builtins, catalogue);
		if (unavailable) return unavailable;
	}
	if (guard.kind === 'builtin' && guard.builtins.length === 0) {
		return 'Each built-in detector guard needs at least one detector.';
	}
	if (guard.kind === 'regex' && guard.patterns.every(pattern => !pattern.trim())) {
		return 'Each custom regex guard needs at least one pattern.';
	}
	if (guard.kind === 'webhook' && !guard.target.trim()) return 'Webhook guards require a target.';
	if (
		guard.kind === 'bedrockGuardrails' &&
		(!guard.guardrailIdentifier.trim() || !guard.guardrailVersion.trim() || !guard.region.trim())
	)
		return 'Bedrock guardrails require identifier, version, and region.';
	if (guard.kind === 'googleModelArmor' && (!guard.templateId.trim() || !guard.projectId.trim()))
		return 'Google Model Armor requires template ID and project ID.';
	if (guard.kind === 'azureContentSafety' && !guard.endpoint.trim())
		return 'Azure Content Safety requires an endpoint.';
	if (
		guard.kind === 'azureContentSafety' &&
		guard.severityThreshold.trim() &&
		(!Number.isInteger(Number(guard.severityThreshold)) ||
			Number(guard.severityThreshold) < 0 ||
			Number(guard.severityThreshold) > 6)
	) {
		return 'Azure severity threshold must be an integer from 0 to 6.';
	}
	if (
		guard.rejectionStatus.trim() &&
		(!Number.isInteger(Number(guard.rejectionStatus)) ||
			Number(guard.rejectionStatus) < 100 ||
			Number(guard.rejectionStatus) > 599)
	) {
		return 'Rejection status must be a valid HTTP status code.';
	}
	return null;
}

function valueRecord(value: unknown): Record<string, unknown> {
	return value && typeof value === 'object' && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: {};
}

function targetToHost(value: unknown) {
	const target = valueRecord(value);
	if (typeof target.host === 'string') return target.host;
	if (typeof target.backend === 'string') return target.backend;
	return '';
}

function guardKindLabel(kind: GuardDraft['kind']) {
	if (kind === 'unsupported') return 'Unsupported guard';
	return requestGuardKinds.find(item => item.value === kind)?.label ?? kind;
}

function guardKindIcon(kind: GuardDraft['kind']) {
	if (kind === 'unsupported') return <Braces size={16} />;
	return requestGuardKinds.find(item => item.value === kind)?.icon ?? <ShieldCheck size={16} />;
}

function guardDrawerIndex(value: string | null, phase: GuardPhase, guardCount: number) {
	if (!value) return null;
	const [valuePhase, rawIndex] = value.split(':');
	if (valuePhase !== phase || rawIndex === 'new') return null;
	const index = Number(rawIndex);
	return Number.isInteger(index) && index >= 0 && index < guardCount ? index : null;
}

function guardSummary(guard: GuardDraft, catalogue: RecognizerMetadata[]) {
	switch (guard.kind) {
		case 'unsupported':
			return 'Edit in YAML';
		case 'builtin':
			return guard.builtins
				.map(value => catalogue.find(item => item.id === value)?.name ?? `${value} (unavailable)`)
				.join(', ');
		case 'regex':
			return guard.patterns.join(' · ');
		case 'webhook':
			return guard.target;
		case 'openAIModeration':
			return guard.model || 'omni-moderation-latest';
		case 'bedrockGuardrails':
			return [guard.guardrailIdentifier, guard.guardrailVersion, guard.region]
				.filter(Boolean)
				.join(' · ');
		case 'googleModelArmor':
			return [guard.templateId, guard.projectId, guard.location].filter(Boolean).join(' · ');
		case 'azureContentSafety':
			return guard.endpoint;
	}
}

function capitalize(value: string) {
	return value ? value[0].toUpperCase() + value.slice(1) : value;
}
