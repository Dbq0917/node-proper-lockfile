'use strict';

const path = require('path');
const execa = require('execa');
const rimraf = require('rimraf');

const rootDir = path.resolve(__dirname, '..');
const benchmarkScript = path.join(rootDir, 'benchmarks', 'requirements.cjs');
const benchmarkTmpDir = path.join(__dirname, 'tmp', 'requirements-bench');

afterAll(() => {
    rimraf.sync(benchmarkTmpDir);
});

it('meets the target recovery, fair queue, latency and memory requirements', async () => {
    const { stdout } = await execa(process.execPath, [benchmarkScript], {
        cwd: rootDir,
        timeout: 30000,
    });

    expect(stdout).toContain('REQUIREMENTS_OK');
}, 45000);
