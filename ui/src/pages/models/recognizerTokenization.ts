import type { LlmGuardrail } from '@/types';

export function setRecognizerTokenization(
	guardrails: LlmGuardrail | null | undefined,
	id: string,
	value: boolean | undefined
): LlmGuardrail | undefined {
	const next = { ...guardrails };
	const tokenization = { ...next.tokenization };
	if (value === undefined) delete tokenization[id];
	else tokenization[id] = value;
	if (Object.keys(tokenization).length) next.tokenization = tokenization;
	else delete next.tokenization;
	return Object.keys(next).length ? next : undefined;
}
