export interface RecognizerMetadata {
	/** Stable configuration key used by regex.rules[].builtin and tokenization. */
	id: string;
	name: string;
	description: string;
	/** v1 recognizers have no per-recognizer settings. */
	settingsSchema: {
		type: 'object';
		properties: Record<string, never>;
		additionalProperties: false;
	};
	streaming: { profile: 'none' | 'closed-spans' | 'monotone-open-spans' };
	tokenization?: { tag: string };
}

/** A configured missing ID stays visible and removable; it is never silently discarded. */
export function recognizerOptions(
	catalogue: readonly RecognizerMetadata[],
	selected: readonly string[] = []
) {
	return [
		...catalogue.map(item => ({
			value: item.id,
			label: item.name,
			description: item.description,
			available: true
		})),
		...[...new Set(selected)]
			.filter(id => !catalogue.some(item => item.id === id))
			.map(id => ({ value: id, label: `${id} (unavailable)`, description: '', available: false }))
	];
}

export function unavailableRecognizerError(
	ids: readonly string[],
	catalogue: readonly RecognizerMetadata[] | undefined
) {
	if (!catalogue) return 'The gateway recognizer catalogue is unavailable. Reload before saving.';
	const missing = [...new Set(ids)].filter(id => !catalogue.some(item => item.id === id));
	return missing.length
		? `This gateway build does not provide ${missing.join(', ')}. Remove the unavailable selection or use a build that includes it.`
		: null;
}

export function tokenizationConfigError(
	values: Readonly<Record<string, boolean>>,
	catalogue: readonly RecognizerMetadata[] | undefined
) {
	const missing = unavailableRecognizerError(Object.keys(values), catalogue);
	if (missing) return missing;
	const unsupported = Object.entries(values)
		.filter(([id, value]) => value && !catalogue?.some(item => item.id === id && item.tokenization))
		.map(([id]) => id);
	return unsupported.length
		? `This gateway build does not provide tokenization for ${unsupported.join(', ')}. Disable or remove that selection.`
		: null;
}

export function tokenizationOptions(
	catalogue: readonly RecognizerMetadata[],
	values: Readonly<Record<string, boolean>>
) {
	return recognizerOptions(tokenizingRecognizers(catalogue), Object.keys(values)).map(option => {
		const descriptor = catalogue.find(item => item.id === option.value);
		return { ...option, label: descriptor?.name ?? option.label, compiled: Boolean(descriptor) };
	});
}

export function tokenizingRecognizers(catalogue: readonly RecognizerMetadata[]) {
	return catalogue.filter(item => item.tokenization);
}
