import assert from 'node:assert/strict';
import { test } from 'node:test';

import type { RecognizerMetadata } from '#recognizers.ts';
import {
	recognizerOptions,
	tokenizationConfigError,
	tokenizationOptions,
	tokenizingRecognizers,
	unavailableRecognizerError
} from '#recognizers.ts';

const catalogue: RecognizerMetadata[] = [
	{
		id: 'custom-id',
		name: 'Customer identifiers',
		description: 'A build-provided recognizer.',
		settingsSchema: { type: 'object', properties: {}, additionalProperties: false },
		streaming: { profile: 'closed-spans' },
		tokenization: { tag: 'CUSTOMER' }
	},
	{
		id: 'second-id',
		name: 'Another recognizer',
		description: '',
		settingsSchema: { type: 'object', properties: {}, additionalProperties: false },
		streaming: { profile: 'none' }
	}
];

test('recognizer choices derive only from runtime metadata and retain unavailable selections', () => {
	assert.deepEqual(
		recognizerOptions(catalogue, ['missing', 'missing']).map(item => [
			item.value,
			item.label,
			item.available
		]),
		[
			['custom-id', 'Customer identifiers', true],
			['second-id', 'Another recognizer', true],
			['missing', 'missing (unavailable)', false]
		]
	);
	assert.deepEqual(recognizerOptions([]), []);
	assert.deepEqual(
		tokenizingRecognizers(catalogue).map(item => item.id),
		['custom-id']
	);
});

test('missing inventory or unavailable capabilities cannot silently enable a saved guard', () => {
	assert.match(
		unavailableRecognizerError(['custom-id'], undefined) ?? '',
		/catalogue is unavailable/
	);
	assert.match(
		unavailableRecognizerError(['missing'], catalogue) ?? '',
		/does not provide missing/
	);
	assert.match(
		tokenizationConfigError({ 'second-id': true }, catalogue) ?? '',
		/tokenization for second-id/
	);
	assert.equal(tokenizationConfigError({ 'custom-id': true }, catalogue), null);
	assert.equal(tokenizationConfigError({ 'second-id': false }, catalogue), null);
	assert.match(
		tokenizationConfigError({ missing: false }, catalogue) ?? '',
		/does not provide missing/
	);
	const disabled = tokenizationOptions(catalogue, { 'second-id': false }).find(
		item => item.value === 'second-id'
	);
	assert.equal(disabled?.available, false);
	assert.equal(disabled?.compiled, true);
	assert.equal(disabled?.label, 'Another recognizer');
	assert.equal(unavailableRecognizerError([], []), null);
});
