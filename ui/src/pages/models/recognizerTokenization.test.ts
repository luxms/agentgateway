import assert from 'node:assert/strict';
import { test } from 'node:test';

import { setRecognizerTokenization } from '#pages/models/recognizerTokenization.ts';

test('clearing email override preserves other guards without mutating the original', () => {
	const request = [{ regex: { action: 'audit' as const, rules: [{ builtin: 'email' as const }] } }];
	const original = { request, streaming: 'Enabled' as const, tokenization: { email: false } };
	const before = structuredClone(original);
	assert.deepEqual(setRecognizerTokenization(original, 'email', undefined), {
		request,
		streaming: 'Enabled'
	});
	assert.deepEqual(original, before);
});

test('an explicit false survives while inheritance removes empty policy containers', () => {
	assert.deepEqual(setRecognizerTokenization(undefined, 'email', false), {
		tokenization: { email: false }
	});
	assert.deepEqual(setRecognizerTokenization({ tokenization: { email: true } }, 'email', false), {
		tokenization: { email: false }
	});
	assert.equal(
		setRecognizerTokenization({ tokenization: { email: false } }, 'email', undefined),
		undefined
	);
	assert.equal(setRecognizerTokenization(undefined, 'email', undefined), undefined);
});

test('changing one recognizer preserves independent and unavailable saved keys', () => {
	const original = { tokenization: { email: true, custom: false, unavailable: true } };
	assert.deepEqual(setRecognizerTokenization(original, 'custom', true), {
		tokenization: { email: true, custom: true, unavailable: true }
	});
	assert.deepEqual(setRecognizerTokenization(original, 'email', undefined), {
		tokenization: { custom: false, unavailable: true }
	});
	assert.deepEqual(original, { tokenization: { email: true, custom: false, unavailable: true } });
});
