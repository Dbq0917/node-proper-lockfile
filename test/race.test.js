'use strict';

const fs = require('graceful-fs');
const mkdirp = require('mkdirp');
const rimraf = require('rimraf');
const pDefer = require('p-defer');
const pDelay = require('delay');
const lockfile = require('../');

const tmpDir = `${__dirname}/tmp`;

beforeAll(() => mkdirp.sync(tmpDir));
afterAll(() => rimraf.sync(tmpDir));
afterEach(() => rimraf.sync(`${tmpDir}/*`));

function createStaleLock(file) {
    fs.writeFileSync(file, '');
    fs.mkdirSync(`${file}.lock`);

    const staleMtime = new Date(Date.now() - 60000);

    fs.utimesSync(`${file}.lock`, staleMtime, staleMtime);

    return staleMtime;
}

it('allows only one concurrent stale-lock reclaimer to acquire', async () => {
    const file = `${tmpDir}/race-${Date.now()}`;

    createStaleLock(file);

    const results = await Promise.allSettled([
        lockfile.lock(file, { stale: 2000, retries: 0 }),
        lockfile.lock(file, { stale: 2000, retries: 0 }),
    ]);

    const fulfilled = results.filter((result) => result.status === 'fulfilled');
    const rejected = results.filter((result) => result.status === 'rejected');

    expect(fulfilled).toHaveLength(1);
    expect(rejected).toHaveLength(1);
    expect(rejected[0].reason.code).toBe('ELOCKED');
    expect(fs.existsSync(`${file}.lock`)).toBe(true);

    await fulfilled[0].value();

    expect(fs.existsSync(`${file}.lock`)).toBe(false);
    expect(fs.existsSync(`${file}.lock.owner.json`)).toBe(false);
});

it('does not let a delayed reclaimer remove a lock re-created by another process', async () => {
    const file = `${tmpDir}/race-interleave-${Date.now()}`;

    createStaleLock(file);

    const renameRequested = pDefer();
    const allowRename = pDefer();
    const parkedFs = {
        ...fs,
        rename: (src, dst, callback) => {
            renameRequested.resolve();
            allowRename.promise.then(() => fs.rename(src, dst, callback));
        },
    };

    const slowReclaimer = lockfile
    .lock(file, { stale: 2000, retries: 0, fs: parkedFs })
    .then(() => null, (err) => err);

    await renameRequested.promise;

    const onCompromised = jest.fn();
    const releaseSecond = await lockfile.lock(file, { stale: 2000, onCompromised });

    allowRename.resolve();

    const slowError = await slowReclaimer;

    expect(slowError).not.toBeNull();
    expect(slowError.code).toBe('ELOCKED');
    expect(() => fs.statSync(`${file}.lock`)).not.toThrow();

    await pDelay(1200);
    expect(onCompromised).not.toHaveBeenCalled();

    await releaseSecond();
});
