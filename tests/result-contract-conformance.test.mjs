import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const khazadWorkerExtension = require('../extensions/khazad-worker/index.js');
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const corpus = JSON.parse(
	await fs.readFile(path.join(repoRoot, 'tests/fixtures/contracts/result-conformance-v1.json'), 'utf8'),
);

async function withEnv(vars, fn) {
	const previous = new Map();
	for (const [key, value] of Object.entries(vars)) {
		previous.set(key, Object.prototype.hasOwnProperty.call(process.env, key) ? process.env[key] : undefined);
		if (value === undefined) delete process.env[key];
		else process.env[key] = value;
	}
	try {
		return await fn();
	} finally {
		for (const [key, value] of previous.entries()) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
	}
}

function submitTool() {
	const tools = new Map();
	khazadWorkerExtension({
		registerTool(tool) {
			tools.set(tool.name, tool);
		},
		registerCommand() {},
		on() {},
	});
	return tools.get('submit_worker_result');
}

for (const contract of ['worker', 'repair']) {
	test(`shared result conformance corpus matches Node ${contract} validation`, async () => {
		const tmp = await fs.mkdtemp(path.join(os.tmpdir(), `khazad-${contract}-contract-`));
		const schemaPath = path.join(repoRoot, `contracts/result/${contract}-v1.schema.json`);
		await withEnv(
			{
				KHAZAD_RESULT_SCHEMA_PATH: schemaPath,
				KHAZAD_RESULT_SCHEMA_SHA256: undefined,
			},
			async () => {
				const tool = submitTool();
				for (const contractCase of corpus.cases.filter((item) => item.contract === contract)) {
					const resultPath = path.join(tmp, `${contractCase.id}.json`);
					await withEnv({ KHAZAD_WORKER_RESULT_PATH: resultPath }, async () => {
						const result = await tool.execute(contractCase.id, contractCase.value);
						assert.equal(
							result.details?.written === true,
							contractCase.valid,
							contractCase.id,
						);
					});
				}
			},
		);
	});
}
