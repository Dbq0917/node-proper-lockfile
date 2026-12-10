#!/usr/bin/env node

'use strict';

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');
const { performance } = require('perf_hooks');
const lockfile = require('..');

const repoRoot = path.resolve(__dirname, '..');
const tmpRoot = path.join(repoRoot, 'test', 'tmp', 'requirements-bench');
const CONCURRENCY = 20;
const CYCLES = 300;
const MAX_CYCLE_MS = 5;
const MAX_TOTAL_MS = CYCLES * MAX_CYCLE_MS;
const MAX_RSS_MB = 60;

fs.mkdirSync(tmpRoot, { recursive: true });

function mkdtemp(prefix) {
    return fs.mkdtempSync(path.join(tmpRoot, `${prefix}-`));
}

function waitForFile(file, timeoutMs = 5000) {
    const started = Date.now();

    return new Promise((resolve, reject) => {
        const timer = setInterval(() => {
            if (fs.existsSync(file)) {
                clearInterval(timer);
                resolve();
            } else if (Date.now() - started > timeoutMs) {
                clearInterval(timer);
                reject(new Error(`Timed out waiting for ${file}`));
            }
        }, 5);
    });
}

function runNode(args, timeoutMs = 30000) {
    return new Promise((resolve, reject) => {
        const child = spawn(process.execPath, args, {
            cwd: repoRoot,
            stdio: ['ignore', 'pipe', 'pipe'],
        });
        let stdout = '';
        let stderr = '';
        const timer = setTimeout(() => {
            child.kill('SIGKILL');
            reject(new Error(`Node command timed out: ${args.join(' ')}`));
        }, timeoutMs);

        child.stdout.on('data', (chunk) => { stdout += chunk; });
        child.stderr.on('data', (chunk) => { stderr += chunk; });
        child.on('error', reject);
        child.on('exit', (code, signal) => {
            clearTimeout(timer);
            resolve({ code, signal, stdout, stderr });
        });
    });
}

function spawnNode(args) {
    const child = spawn(process.execPath, args, {
        cwd: repoRoot,
        stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stderr = '';

    child.stderr.on('data', (chunk) => { stderr += chunk; });

    return {
        child,
        stderr: () => stderr,
        exited: new Promise((resolve) => child.on('exit', (code, signal) => resolve({ code, signal }))),
    };
}

async function checkMissingTarget() {
    const dir = mkdtemp('missing-target');
    const target = path.join(dir, 'order.json');
    const orphanShell = `${target}.lock`;

    // Simulate an empty lock shell left behind after the protected order is gone.
    fs.mkdirSync(orphanShell);

    const started = performance.now();
    let error = null;

    try {
        await lockfile(target);
    } catch (err) {
        error = err;
    }

    const elapsedMs = performance.now() - started;

    assert(error, 'missing target must reject');
    assert.strictEqual(error.code, 'ENOENT', `expected ENOENT, got ${error.code}: ${error.message}`);
    assert(elapsedMs < 1000, `missing-target check took ${elapsedMs}ms`);

    return { elapsedMs: Number(elapsedMs.toFixed(2)), code: error.code };
}

async function checkStaleShell() {
    const dir = mkdtemp('stale-shell');
    const target = path.join(dir, 'order.json');
    const lockPath = `${target}.lock`;

    fs.writeFileSync(target, '{}');
    fs.mkdirSync(lockPath);
    fs.utimesSync(lockPath, new Date(Date.now() - 60000), new Date(Date.now() - 60000));

    let reclaimed = 0;
    const started = performance.now();
    const release = await lockfile(target, {
        stale: 2000,
        onReclaimed: () => { reclaimed += 1; },
    });
    const elapsedMs = performance.now() - started;

    assert.strictEqual(reclaimed, 1, 'stale empty shell must be reclaimed once');
    assert(fs.existsSync(`${lockPath}.owner.json`), 'new lock must contain owner metadata');

    await release();

    assert(!fs.existsSync(lockPath), 'release must remove the lock directory');

    return { elapsedMs: Number(elapsedMs.toFixed(2)), reclaimed };
}

async function checkCrashRecovery() {
    const dir = mkdtemp('crash');
    const target = path.join(dir, 'order.json');
    const readyFile = path.join(dir, 'ready');
    const lockPath = `${target}.lock`;

    fs.writeFileSync(target, '{}');

    const worker = spawnNode([__filename, 'crash-worker', target, readyFile]);

    await waitForFile(readyFile);

    const pid = Number(fs.readFileSync(readyFile, 'utf8').trim());

    assert(Number.isInteger(pid) && pid > 0, 'crash worker must report its pid');

    worker.child.kill('SIGKILL');
    const exit = await worker.exited;

    assert.strictEqual(exit.code, null);
    assert.strictEqual(exit.signal, 'SIGKILL');
    assert(fs.existsSync(`${lockPath}.owner.json`), 'SIGKILL must leave owner metadata');

    let reclaimed = 0;
    const started = performance.now();
    const release = await lockfile(target, {
        stale: 2000,
        onReclaimed: () => { reclaimed += 1; },
    });
    const reclaimMs = performance.now() - started;

    assert.strictEqual(reclaimed, 1, 'next owner must recognize and reclaim the killed lock');
    assert(reclaimMs < 2000, `crash recovery took ${reclaimMs}ms`);

    await release();

    return { pid, signal: exit.signal, reclaimMs: Number(reclaimMs.toFixed(2)) };
}

async function checkConcurrency() {
    const dir = mkdtemp('concurrency');
    const target = path.join(dir, 'shared-order');
    const eventsFile = path.join(dir, 'events.jsonl');

    fs.writeFileSync(target, '{}');
    fs.writeFileSync(eventsFile, '');

    const holdMs = Number(process.env.CONTENT_HOLD_MS || 10);
    const workers = [];
    const started = performance.now();

    for (let index = 0; index < CONCURRENCY; index += 1) {
        workers.push(spawnNode([__filename, 'contender', target, eventsFile, String(holdMs)]));
    }

    const exits = await Promise.all(workers.map((worker) => worker.exited));
    const wallMs = performance.now() - started;

    exits.forEach((exit, index) => {
        assert.strictEqual(exit.code, 0, `contender ${index} failed: ${workers[index].stderr()}`);
    });

    const events = fs.readFileSync(eventsFile, 'utf8')
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
    const errors = events.filter((event) => event.type === 'error');
    const acquires = events.filter((event) => event.type === 'acquire');
    const released = events.filter((event) => event.type === 'released');

    assert.strictEqual(errors.length, 0, `contender errors: ${JSON.stringify(errors)}`);
    assert.strictEqual(acquires.length, CONCURRENCY, `expected ${CONCURRENCY} acquisitions`);
    assert.strictEqual(released.length, CONCURRENCY, `expected ${CONCURRENCY} releases`);

    const pids = new Set(acquires.map((event) => event.pid));

    assert.strictEqual(pids.size, CONCURRENCY, 'each process must acquire the lock exactly once');

    const intervals = acquires.map((acquire) => {
        const releaseEvent = released.find((event) => event.pid === acquire.pid);

        assert(releaseEvent, `missing release for pid ${acquire.pid}`);

        return { pid: acquire.pid, start: acquire.t, end: releaseEvent.t };
    }).sort((left, right) => left.start - right.start);

    intervals.forEach((interval, index) => {
        assert(interval.end >= interval.start, `pid ${interval.pid} has an invalid interval`);
        if (index > 0) {
            const previous = intervals[index - 1];

            assert(
                interval.start >= previous.end,
                `critical sections overlap: pid ${previous.pid} [${previous.start},${previous.end}] and pid ${interval.pid} [${interval.start},${interval.end}]`
            );
        }
    });

    assert(!fs.existsSync(`${target}.lock`), 'all contenders must release the lock');

    return {
        processes: CONCURRENCY,
        holdMs,
        wallMs: Number(wallMs.toFixed(2)),
        serializedIntervalsMs: intervals.reduce((sum, interval) => sum + (interval.end - interval.start), 0),
    };
}

async function checkPerformance() {
    const result = await runNode([__filename, 'performance'], 30000);

    assert.strictEqual(result.code, 0, `performance probe failed: ${result.stderr}`);

    const report = JSON.parse(result.stdout.trim().split('\n')
    .pop());
    const totalMs = report.totalMs;
    const perCycleMs = report.perCycleMs;

    assert(totalMs <= MAX_TOTAL_MS, `300 cycles took ${totalMs.toFixed(2)}ms, limit ${MAX_TOTAL_MS}ms`);
    assert(perCycleMs <= MAX_CYCLE_MS, `one cycle took ${perCycleMs.toFixed(3)}ms, limit ${MAX_CYCLE_MS}ms`);

    return report;
}

async function checkMemory() {
    const result = await runNode([__filename, 'memory'], 30000);

    assert.strictEqual(result.code, 0, `memory probe failed: ${result.stderr}`);

    const line = result.stdout.trim().split('\n')
    .pop();
    const memory = JSON.parse(line);

    assert(memory.rssMB <= MAX_RSS_MB, `RSS ${memory.rssMB}MB exceeds ${MAX_RSS_MB}MB`);

    return memory;
}

async function contenderMode() {
    const [, , , target, eventsFile, holdMs] = process.argv;
    const appendEvent = (type) => {
        fs.appendFileSync(eventsFile, `${JSON.stringify({ type, pid: process.pid, t: Date.now() })}\n`);
    };

    try {
        const release = await lockfile(target);

        appendEvent('acquire');
        await new Promise((resolve) => setTimeout(resolve, Number(holdMs)));
        await release();
        appendEvent('released');
    } catch (err) {
        fs.appendFileSync(eventsFile, `${JSON.stringify({
            type: 'error',
            pid: process.pid,
            t: Date.now(),
            code: err.code || null,
            message: err.message,
        })}\n`);
        console.error(err);
        process.exitCode = 1;
    }
}

async function crashWorkerMode() {
    const [, , , target, readyFile] = process.argv;

    lockfile.lockSync(target, { stale: 2000, update: 1000 });
    fs.writeFileSync(readyFile, String(process.pid));

    // Keep the worker alive until the benchmark sends SIGKILL.
    setInterval(() => {}, 1000);
}

async function memoryMode() {
    const dir = mkdtemp('memory');

    for (let index = 0; index < CYCLES; index += 1) {
        fs.writeFileSync(path.join(dir, `target-${index}`), '');
    }

    for (let index = 0; index < CYCLES; index += 1) {
        const release = await lockfile(path.join(dir, `target-${index}`));

        await release();
    }

    console.log(JSON.stringify({
        cycles: CYCLES,
        rssMB: Number((process.memoryUsage().rss / 1048576).toFixed(2)),
        heapUsedMB: Number((process.memoryUsage().heapUsed / 1048576).toFixed(2)),
    }));
}

async function performanceMode() {
    const dir = mkdtemp('performance');

    for (let index = 0; index < CYCLES; index += 1) {
        fs.writeFileSync(path.join(dir, `target-${index}`), '');
    }

    const started = process.hrtime.bigint();

    for (let index = 0; index < CYCLES; index += 1) {
        const target = path.join(dir, `target-${index}`);
        const release = await lockfile(target);

        await release();
    }

    const totalMs = Number(process.hrtime.bigint() - started) / 1e6;

    console.log(JSON.stringify({
        cycles: CYCLES,
        totalMs: Number(totalMs.toFixed(2)),
        perCycleMs: Number((totalMs / CYCLES).toFixed(3)),
        rssMB: Number((process.memoryUsage().rss / 1048576).toFixed(2)),
    }));
}

async function main() {
    const mode = process.argv[2] || 'all';

    if (mode === 'contender') {
        await contenderMode();

        return;
    }

    if (mode === 'crash-worker') {
        await crashWorkerMode();

        return;
    }

    if (mode === 'memory') {
        await memoryMode();

        return;
    }

    if (mode === 'performance') {
        await performanceMode();

        return;
    }

    const report = {
        missingTarget: await checkMissingTarget(),
        staleShell: await checkStaleShell(),
        crashRecovery: await checkCrashRecovery(),
        concurrency: await checkConcurrency(),
        performance: await checkPerformance(),
        memory: await checkMemory(),
    };

    console.log(JSON.stringify(report, null, 2));
    console.log(`REQUIREMENTS_OK: ${CONCURRENCY} processes rotated, ${CYCLES} cycles within SLO, RSS <= ${MAX_RSS_MB}MB`);
}

main().catch((err) => {
    console.error('REQUIREMENTS_FAILED');
    console.error(err && err.stack ? err.stack : err);
    process.exit(1);
});
