import { expect, test } from '@playwright/test';

import { defaultRecognizers, emptyConfig, mockGateway } from '../fixtures';

function recognizer(id: string) {
	const entry = defaultRecognizers.find(item => item.id === id);
	if (!entry) throw new Error(`Missing recognizer fixture ${id}`);
	return entry;
}

const ssn = {
	...recognizer('ssn'),
	name: 'Government identifiers'
};

test('compiled catalogue supplies detector choices and labels without a UI inventory', async ({
	page
}) => {
	const config = emptyConfig();
	const gateway = await mockGateway(page, config, [ssn]);
	await page.goto('/llm/guardrails');
	await page.getByRole('button', { name: 'Add request guard', exact: true }).click();
	await page.getByRole('button', { name: 'Built-in detectors', exact: true }).click();
	await expect(
		page.getByRole('button', { name: 'Government identifiers', exact: true })
	).toBeVisible();
	await expect(page.getByRole('button', { name: 'Email', exact: true })).toHaveCount(0);
	await expect(page.getByRole('button', { name: 'Phone', exact: true })).toHaveCount(0);
	await page.getByRole('button', { name: 'Save guard', exact: true }).click();
	await expect(page.getByRole('dialog')).toHaveCount(0);
	expect(gateway.postedConfigs).toHaveLength(1);
	expect(gateway.postedConfigs[0]).toMatchObject({
		llm: {
			policies: {
				guardrails: { request: [{ regex: { action: 'reject', rules: [{ builtin: 'ssn' }] } }] }
			}
		}
	});
	await expect(page.getByText('Government identifiers', { exact: true })).toBeVisible();
	await page.getByRole('button', { name: 'Edit tokenization', exact: true }).click();
	await expect(page.getByRole('checkbox')).toHaveCount(0);
	await expect(
		page.getByText('This gateway build has no recognizers with tokenization support.', {
			exact: true
		})
	).toBeVisible();
});

test('a configured unavailable detector remains visible and cannot be silently saved away', async ({
	page
}) => {
	const config = emptyConfig();
	(config.llm as Record<string, unknown>).policies = {
		guardrails: {
			request: [{ regex: { action: 'audit', rules: [{ builtin: 'ssn' }, { builtin: 'email' }] } }]
		}
	};
	const gateway = await mockGateway(page, config, [ssn]);
	await page.goto('/llm/guardrails');
	await page
		.getByRole('button', { name: 'Edit Built-in detectors request guard 1', exact: true })
		.click();
	const missing = page.getByRole('button', { name: 'email (unavailable)', exact: true });
	await expect(missing).toHaveAttribute('aria-pressed', 'true');
	await page.getByRole('button', { name: 'Save guard', exact: true }).click();
	await expect(page.getByText(/This gateway build does not provide email\./)).toBeVisible();
	expect(gateway.postedConfigs).toHaveLength(0);
	await missing.click();
	await page.getByRole('button', { name: 'Save guard', exact: true }).click();
	await expect(page.getByRole('dialog')).toHaveCount(0);
	expect(gateway.postedConfigs[0]).toMatchObject({
		llm: {
			policies: {
				guardrails: { request: [{ regex: { action: 'audit', rules: [{ builtin: 'ssn' }] } }] }
			}
		}
	});
});

test('tokenization controls use recognizer capabilities and preserve independent defaults', async ({
	page
}) => {
	const email = recognizer('email');
	const phone = {
		...recognizer('phoneNumber'),
		tokenization: { tag: 'PHONE' }
	};
	const config = emptyConfig();
	(config.llm as Record<string, unknown>).policies = {
		guardrails: { tokenization: { email: true, phoneNumber: true } }
	};
	const gateway = await mockGateway(page, config, [email, phone]);
	await page.goto('/llm/guardrails');
	await page.getByRole('button', { name: 'Edit tokenization', exact: true }).click();
	await expect(page.getByRole('checkbox', { name: 'Email', exact: true })).toBeChecked();
	await expect(page.getByRole('checkbox', { name: 'Phone', exact: true })).toBeChecked();
	await page.getByRole('checkbox', { name: 'Phone', exact: true }).uncheck();
	await page.getByRole('button', { name: 'Save tokenization', exact: true }).click();
	await expect(page.getByRole('dialog')).toHaveCount(0);
	expect(gateway.postedConfigs[0]).toMatchObject({
		llm: { policies: { guardrails: { tokenization: { email: true } } } }
	});
	expect(
		(
			gateway.postedConfigs[0].llm as {
				policies: { guardrails: { tokenization: Record<string, boolean> } };
			}
		).policies.guardrails.tokenization.phoneNumber
	).toBeUndefined();
});

test('unavailable tokenization remains explicit until the administrator removes it', async ({
	page
}) => {
	const config = emptyConfig();
	(config.llm as Record<string, unknown>).policies = {
		guardrails: { tokenization: { email: true }, streaming: 'Enabled' }
	};
	const gateway = await mockGateway(page, config, [ssn]);
	await page.goto('/llm/guardrails');
	await expect(page.getByText(/This gateway build does not provide email\./)).toBeVisible();
	await page.getByRole('button', { name: 'Edit tokenization', exact: true }).click();
	await expect(page.getByRole('button', { name: 'Save tokenization', exact: true })).toBeDisabled();
	await page
		.getByRole('button', { name: 'Remove unavailable tokenization email', exact: true })
		.click();
	await page.getByRole('button', { name: 'Save tokenization', exact: true }).click();
	await expect(page.getByRole('dialog')).toHaveCount(0);
	expect(gateway.postedConfigs[0]).toMatchObject({
		llm: { policies: { guardrails: { streaming: 'Enabled' } } }
	});
});

test('a disabled compiled recognizer without tokenization capability is preserved', async ({
	page
}) => {
	const config = emptyConfig();
	(config.llm as Record<string, unknown>).policies = {
		guardrails: { tokenization: { email: true, phoneNumber: false } }
	};
	const gateway = await mockGateway(page, config);
	await page.goto('/llm/guardrails');
	await page.getByRole('button', { name: 'Edit tokenization', exact: true }).click();
	await expect(
		page.getByRole('button', { name: 'Remove disabled tokenization phoneNumber', exact: true })
	).toBeVisible();
	await page.getByRole('checkbox', { name: 'Email', exact: true }).uncheck();
	await page.getByRole('button', { name: 'Save tokenization', exact: true }).click();
	await expect(page.getByRole('dialog')).toHaveCount(0);
	expect(gateway.postedConfigs[0]).toMatchObject({
		llm: { policies: { guardrails: { tokenization: { phoneNumber: false } } } }
	});
});

test('model tokenization inheritance resolves each recognizer independently', async ({ page }) => {
	const email = recognizer('email');
	const phone = {
		...recognizer('phoneNumber'),
		tokenization: { tag: 'PHONE' }
	};
	const config = emptyConfig();
	config.llm = {
		...(config.llm as Record<string, unknown>),
		policies: { guardrails: { tokenization: { email: false, phoneNumber: false } } },
		providers: [
			{
				name: 'shared',
				provider: 'openAI',
				defaults: { guardrails: { tokenization: { email: false, phoneNumber: true } } }
			}
		],
		models: [
			{
				name: 'scoped-model',
				provider: { reference: 'shared' },
				params: { model: 'gpt-4o-mini' },
				guardrails: { tokenization: { email: true, phoneNumber: false } }
			}
		]
	};
	const gateway = await mockGateway(page, config, [email, phone]);
	await page.goto('/llm/models');
	await page
		.getByRole('row', { name: /scoped-model/ })
		.getByRole('button', { name: 'Edit model', exact: true })
		.click();
	await page.getByRole('button', { name: 'Advanced', exact: true }).click();
	await expect(
		page.getByText('Effective setting: Enabled (model override).', { exact: true })
	).toBeVisible();
	await expect(
		page.getByText('Effective setting: Disabled (model override).', { exact: true })
	).toBeVisible();
	await page.getByRole('combobox', { name: 'Phone tokenization', exact: true }).click();
	await page.getByRole('option', { name: 'Inherit', exact: true }).click();
	await expect(
		page.getByText('Effective setting: Enabled (provider shared).', { exact: true })
	).toBeVisible();
	await expect(
		page.getByText('Effective setting: Enabled (model override).', { exact: true })
	).toBeVisible();
	await page.getByRole('button', { name: 'Save model', exact: true }).click();
	await expect(page.getByRole('dialog')).toHaveCount(0);
	expect(gateway.postedConfigs[0]).toMatchObject({
		llm: { models: [{ guardrails: { tokenization: { email: true } } }] }
	});
	expect(
		(
			gateway.postedConfigs[0].llm as {
				models: Array<{ guardrails: { tokenization: Record<string, boolean> } }>;
			}
		).models[0].guardrails.tokenization.phoneNumber
	).toBeUndefined();
});
