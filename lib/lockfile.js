'use strict';

const path = require('path');
const os = require('os');
const nodeFs = require('fs');
const fs = nodeFs;
const mtimePrecision = require('./mtime-precision');
const { SYNC_FS_MARKER } = require('./adapter');

const locks = Object.create(null);
const HOSTNAME = os.hostname();
const OWNER_FILE = 'owner.json';
const DEFAULT_WAIT_OPTIONS = {
    forever: true,
    retries: 8,
    factor: 1.4,
    minTimeout: 1,
    maxTimeout: 20,
    randomize: true,
};

let ownerSequence = 0;

function defaultOnCompromised(err) {
    throw err;
}

function getLockFile(file, options) {
    return options.lockfilePath || `${file}.lock`;
}

function getOwnerFile(lockfilePath) {
    return `${lockfilePath}.${OWNER_FILE}`;
}

function createLockHeldError(file) {
    return Object.assign(new Error('Lock file is already being held'), {
        code: 'ELOCKED',
        file,
    });
}

function randomToken() {
    ownerSequence += 1;

    return `${ownerSequence.toString(36)}-${Math.random().toString(36)
    .slice(2, 10)}`;
}

function readProcessStartTick(pid) {
    try {
        const stat = nodeFs.readFileSync(`/proc/${pid}/stat`, 'utf8');
        const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
        const startTick = Number(fields[19]);

        return Number.isInteger(startTick) ? startTick : null;
    } catch (err) {
        return null;
    }
}

function createOwnerInfo() {
    return {
        format: 1,
        id: `${process.pid}:${Date.now()}:${randomToken()}`,
        pid: process.pid,
        host: HOSTNAME,
        createdAt: new Date().toISOString(),
        startTick: readProcessStartTick(process.pid),
    };
}

function writeOwner(lockfilePath, owner, fsImpl, callback) {
    if (typeof fsImpl.writeFile !== 'function') {
        return callback();
    }

    fsImpl.writeFile(getOwnerFile(lockfilePath), `${JSON.stringify(owner)}\n`, callback);
}

function readOwner(lockfilePath, fsImpl, callback) {
    if (typeof fsImpl.readFile !== 'function') {
        return callback(null);
    }

    fsImpl.readFile(getOwnerFile(lockfilePath), 'utf8', (err, data) => {
        if (err) {
            return callback(null);
        }

        try {
            callback(JSON.parse(data));
        } catch (parseErr) {
            callback(null);
        }
    });
}

function isOwnerDefinitivelyDead(owner) {
    if (!owner || owner.format !== 1 || owner.host !== HOSTNAME || owner.pid === process.pid) {
        return false;
    }

    try {
        process.kill(owner.pid, 0);
    } catch (err) {
        return err.code === 'ESRCH';
    }

    const startTick = readProcessStartTick(owner.pid);

    return Number.isInteger(owner.startTick) &&
        Number.isInteger(startTick) &&
        owner.startTick !== startTick;
}

function resolveCanonicalPath(file, options, callback) {
    if (!options.realpath) {
        return callback(null, path.resolve(file));
    }

    // Use realpath to resolve symlinks and to fail fast when the protected target is gone.
    // It also resolves relative paths.
    options.fs.realpath(file, callback);
}

function acquireLock(file, options, callback) {
    const lockfilePath = getLockFile(file, options);

    // Use mkdir to create the lockfile (atomic operation)
    options.fs.mkdir(lockfilePath, (err) => {
        if (!err) {
            const owner = createOwnerInfo();

            // Write ownership metadata before measuring the directory mtime so the
            // mtime probe observes the final directory entry state.
            return writeOwner(lockfilePath, owner, options.fs, (ownerErr) => {
                if (ownerErr) {
                    removeLock(file, options, () => {});

                    return callback(ownerErr);
                }

                // Probe the mtime precision
                return mtimePrecision.probe(lockfilePath, options.fs, (probeErr, mtime, mtimePrecision) => {
                    if (probeErr) {
                        // If it failed, try to remove the lock..
                        /* istanbul ignore if */
                        removeLock(file, options, () => {});

                        return callback(probeErr);
                    }

                    callback(null, mtime, mtimePrecision, owner);
                });
            });
        }

        // If error is not EEXIST then some other error occurred while locking
        if (err.code !== 'EEXIST') {
            return callback(err);
        }

        // Otherwise, check if lock is stale by analyzing the file mtime
        if (options.stale <= 0) {
            return callback(createLockHeldError(file));
        }

        options.fs.stat(lockfilePath, (statErr, stat) => {
            if (statErr) {
                // Retry if the lockfile has been removed (meanwhile)
                // Skip stale check to avoid recursiveness
                if (statErr.code === 'ENOENT') {
                    return acquireLock(file, { ...options, stale: 0 }, callback);
                }

                return callback(statErr);
            }

            readOwner(lockfilePath, options.fs, (owner) => {
                const staleByTime = isLockStale(stat, options);
                const deadOwner = isOwnerDefinitivelyDead(owner);

                if (!staleByTime && !deadOwner) {
                    const heldError = createLockHeldError(file);
                    const localOwner = locks[file] &&
                        locks[file].owner &&
                        owner &&
                        owner.pid === process.pid &&
                        locks[file].owner.id === owner.id;

                    if (localOwner) {
                        heldError.sameProcessOwner = true;
                    }

                    return callback(heldError);
                }

                // If it's stale or owned by a confirmed dead process, reclaim it safely.
                reclaimStaleLock(lockfilePath, stat, options, (reclaimErr, reclaimed) => {
                    if (reclaimErr) {
                        return callback(reclaimErr);
                    }

                    if (!reclaimed) {
                        return callback(createLockHeldError(file));
                    }

                    // Skip stale check to avoid recursiveness
                    acquireLock(file, { ...options, stale: 0 }, (acquireErr, mtime, mtimePrecision, newOwner) => {
                        if (!acquireErr && typeof options.onReclaimed === 'function') {
                            try {
                                options.onReclaimed();
                            } catch (callbackErr) {
                                return callback(callbackErr);
                            }
                        }

                        callback(acquireErr, mtime, mtimePrecision, newOwner);
                    });
                });
            });
        });
    });
}

function isLockStale(stat, options) {
    return stat.mtime.getTime() < Date.now() - options.stale;
}

function reclaimStaleLock(lockfilePath, staleStat, options, callback) {
    // Claim the stale lock by atomically renaming it to a unique path. Only one
    // competitor can win the rename; direct rmdir + mkdir can let a delayed
    // process remove a lock that another process has just re-created.
    const claimPath = `${lockfilePath}.reclaim-${process.pid}-${randomToken()}`;

    options.fs.rename(lockfilePath, claimPath, (err) => {
        if (err) {
            // ENOENT means another process claimed or released it meanwhile;
            // the caller can race for the now-free path.
            if (err.code === 'ENOENT') {
                return callback(null, true);
            }

            return callback(err);
        }

        options.fs.stat(claimPath, (statErr, claimedStat) => {
            if (statErr) {
                return removeLock(claimPath, { ...options, lockfilePath: claimPath }, () => callback(statErr));
            }

            const sameMtime = claimedStat.mtime.getTime() === staleStat.mtime.getTime();

            // The owner sidecar stays beside the original lock directory and is
            // not moved by this rename. The mtime identity check prevents moving
            // a lock that was re-created after the stale observation.
            if (!sameMtime) {
                return options.fs.rename(claimPath, lockfilePath, () => callback(null, false));
            }

            removeLock(claimPath, { ...options, lockfilePath: claimPath }, (removeErr) => {
                if (removeErr) {
                    return callback(removeErr);
                }

                callback(null, true);
            });
        });
    });
}

function removeLock(file, options, callback) {
    const lockfilePath = getLockFile(file, options);
    const ownerFile = getOwnerFile(lockfilePath);

    const removeOwnerFile = (next) => {
        if (typeof options.fs.unlink !== 'function') {
            return next();
        }

        options.fs.unlink(ownerFile, (err) => {
            if (err && err.code !== 'ENOENT') {
                return callback(err);
            }

            next();
        });
    };

    const removeLockDirectory = () => {
        // Remove lockfile, ignoring ENOENT errors
        options.fs.rmdir(lockfilePath, (err) => {
            if (err && err.code !== 'ENOENT') {
                return callback(err);
            }

            callback();
        });
    };

    removeOwnerFile(removeLockDirectory);
}

function updateLock(file, lock, options) {
    // Just for safety, should never happen
    /* istanbul ignore if */
    if (lock.updateTimeout) {
        return;
    }

    lock.updateDelay = lock.updateDelay || options.update;
    lock.updateTimeout = setTimeout(() => {
        lock.updateTimeout = null;

        // Stat the file to check if mtime is still ours
        // If it is, we can still recover from a system sleep or a busy event loop
        options.fs.stat(lock.lockfilePath, (err, stat) => {
            if (lock.released) {
                return;
            }

            const isOverThreshold = lock.lastUpdate + options.stale < Date.now();

            // If it failed to update the lockfile, keep trying unless
            // the lockfile was deleted or we are over the threshold
            if (err) {
                if (err.code === 'ENOENT' || isOverThreshold) {
                    return setLockAsCompromised(file, lock, Object.assign(err, { code: 'ECOMPROMISED' }));
                }

                lock.updateDelay = 1000;

                return updateLock(file, lock, options);
            }

            const isMtimeOurs = lock.mtime.getTime() === stat.mtime.getTime();

            if (!isMtimeOurs) {
                return setLockAsCompromised(
                    file,
                    lock,
                    Object.assign(
                        new Error('Unable to update lock within the stale threshold'),
                        { code: 'ECOMPROMISED' }
                    ));
            }

            const mtime = mtimePrecision.getMtime(lock.mtimePrecision);

            options.fs.utimes(lock.lockfilePath, mtime, mtime, (utimesErr) => {
                // Ignore if the lock was released
                if (lock.released) {
                    return;
                }

                const isOverThresholdAfterUpdate = lock.lastUpdate + options.stale < Date.now();

                // If it failed to update the lockfile, keep trying unless
                // the lockfile was deleted or we are over the threshold
                if (utimesErr) {
                    if (utimesErr.code === 'ENOENT' || isOverThresholdAfterUpdate) {
                        return setLockAsCompromised(
                            file,
                            lock,
                            Object.assign(utimesErr, { code: 'ECOMPROMISED' })
                        );
                    }

                    lock.updateDelay = 1000;

                    return updateLock(file, lock, options);
                }

                // All ok, keep updating..
                lock.mtime = mtime;
                lock.lastUpdate = Date.now();
                lock.updateDelay = null;
                updateLock(file, lock, options);
            });
        });
    }, lock.updateDelay);

    // Unref the timer so that the nodejs process can exit freely
    // This is safe because all acquired locks will be automatically released
    // on process exit

    // We first check that `lock.updateTimeout.unref` exists because some users
    // may be using this module outside of NodeJS (e.g., in an electron app),
    // and in those cases `setTimeout` return an integer.
    /* istanbul ignore else */
    if (lock.updateTimeout.unref) {
        lock.updateTimeout.unref();
    }
}

function setLockAsCompromised(file, lock, err) {
    // Signal the lock has been released
    lock.released = true;

    // Cancel lock mtime update
    // Just for safety, at this point updateTimeout should be null
    /* istanbul ignore if */
    if (lock.updateTimeout) {
        clearTimeout(lock.updateTimeout);
    }

    if (locks[file] === lock) {
        delete locks[file];
    }

    lock.options.onCompromised(err);
}

function normalizeRetries(retries) {
    if (retries === undefined || retries === DEFAULT_WAIT_OPTIONS) {
        return DEFAULT_WAIT_OPTIONS;
    }

    if (typeof retries === 'number') {
        return { retries };
    }

    if (retries && typeof retries === 'object') {
        return {
            retries: 10,
            factor: 2,
            minTimeout: 1000,
            maxTimeout: Infinity,
            randomize: false,
            ...retries,
        };
    }

    return { retries: 0 };
}

function canRetry(attempt, retriesOptions) {
    if (retriesOptions.forever === true) {
        return true;
    }

    const maxRetries = typeof retriesOptions.retries === 'number' ? retriesOptions.retries : 0;

    return attempt < maxRetries;
}

function getRetryDelay(attempt, retriesOptions) {
    const options = retriesOptions || {};
    const factor = typeof options.factor === 'number' ? options.factor : 2;
    const minTimeout = typeof options.minTimeout === 'number' ? options.minTimeout : 1000;
    const maxTimeout = typeof options.maxTimeout === 'number' ? options.maxTimeout : Infinity;
    const randomFactor = options.randomize ? Math.random() + 1 : 1;
    const delay = Math.round(randomFactor * minTimeout * (factor ** attempt));

    return Math.min(delay, maxTimeout);
}

function sleepSync(milliseconds) {
    if (milliseconds <= 0) {
        return;
    }

    const SharedArrayBufferImpl = global.SharedArrayBuffer;
    const AtomicsImpl = global.Atomics;

    if (!SharedArrayBufferImpl || !AtomicsImpl) {
        return;
    }

    const buffer = new SharedArrayBufferImpl(4);
    const values = new Int32Array(buffer);

    AtomicsImpl.wait(values, 0, 0, Math.min(milliseconds, 2147483647));
}

function acquireSyncWithRetry(file, options, callback) {
    const retriesOptions = options.retries || { retries: 0 };
    let attempt = 0;
    const isDefaultWait = retriesOptions === DEFAULT_WAIT_OPTIONS;

    const attemptAcquisition = () => {
        acquireLock(file, options, (err, mtime, mtimePrecision, owner) => {
            if (!err) {
                return callback(null, mtime, mtimePrecision, owner);
            }

            if (isDefaultWait && (err.code !== 'ELOCKED' || err.sameProcessOwner)) {
                return callback(err);
            }

            if (!canRetry(attempt, retriesOptions)) {
                return callback(err);
            }

            sleepSync(getRetryDelay(attempt, retriesOptions));
            attempt += 1;
            attemptAcquisition();
        });
    };

    attemptAcquisition();
}

function acquireAsyncWithRetry(file, options, callback) {
    const retriesOptions = options.retries || { retries: 0 };
    let attempt = 0;
    const isDefaultWait = retriesOptions === DEFAULT_WAIT_OPTIONS;

    const attemptAcquisition = () => {
        acquireLock(file, options, (err, mtime, mtimePrecision, owner) => {
            if (!err) {
                return callback(null, mtime, mtimePrecision, owner);
            }

            if (isDefaultWait && (err.code !== 'ELOCKED' || err.sameProcessOwner)) {
                return callback(err);
            }

            if (!canRetry(attempt, retriesOptions)) {
                return callback(err);
            }

            const delay = getRetryDelay(attempt, retriesOptions);

            attempt += 1;
            setTimeout(attemptAcquisition, delay);
        });
    };

    attemptAcquisition();
}

function createRelease(file, lock, options) {
    return (releasedCallback) => {
        if (lock.released) {
            return releasedCallback &&
                releasedCallback(Object.assign(new Error('Lock is already released'), { code: 'ERELEASED' }));
        }

        // Not necessary to use realpath twice when unlocking
        unlock(file, { ...options, realpath: false }, releasedCallback);
    };
}

// ----------------------------------------------------------

function lock(file, options, callback) {
    const userOptions = options || {};

    options = {
        stale: 10000,
        update: null,
        realpath: true,
        retries: DEFAULT_WAIT_OPTIONS,
        fs,
        onCompromised: (err) => { throw err; },
        ...userOptions,
    };

    // An explicit `onCompromised: undefined` must not drop the default handler
    if (typeof options.onCompromised !== 'function') {
        options.onCompromised = defaultOnCompromised;
    }

    options.retries = normalizeRetries(options.retries);
    options.stale = Math.max(options.stale || 0, 2000);
    options.update = options.update == null ? options.stale / 2 : options.update || 0;
    options.update = Math.max(Math.min(options.update, options.stale / 2), 1000);

    // Resolve to a canonical file path
    resolveCanonicalPath(file, options, (resolveErr, canonicalFile) => {
        if (resolveErr) {
            return callback(resolveErr);
        }

        ensureExitHandler();

        if (options.fs[SYNC_FS_MARKER]) {
            return acquireSyncWithRetry(canonicalFile, options, (err, mtime, mtimePrecision, owner) => {
                if (err) {
                    return callback(err);
                }

                const lock = locks[canonicalFile] = {
                    lockfilePath: getLockFile(canonicalFile, options),
                    owner,
                    mtime,
                    mtimePrecision,
                    options,
                    lastUpdate: Date.now(),
                };

                updateLock(canonicalFile, lock, options);
                callback(null, createRelease(canonicalFile, lock, options));
            });
        }

        // Attempt to acquire the lock. The default policy waits instead of
        // returning ELOCKED on the first cross-process contention.
        acquireAsyncWithRetry(canonicalFile, options, (err, mtime, mtimePrecision, owner) => {
            if (err) {
                return callback(err);
            }

            // We now own the lock
            const lock = locks[canonicalFile] = {
                lockfilePath: getLockFile(canonicalFile, options),
                owner,
                mtime,
                mtimePrecision,
                options,
                lastUpdate: Date.now(),
            };

            // We must keep the lock fresh to avoid staleness
            updateLock(canonicalFile, lock, options);

            callback(null, createRelease(canonicalFile, lock, options));
        });
    });
}

function unlock(file, options, callback) {
    options = {
        fs,
        realpath: true,
        ...options,
    };

    // Resolve to a canonical file path
    resolveCanonicalPath(file, options, (err, canonicalFile) => {
        if (err) {
            return callback(err);
        }

        // Skip if the lock is not acquired
        const lock = locks[canonicalFile];

        if (!lock) {
            return callback(Object.assign(new Error('Lock is not acquired/owned by you'), { code: 'ENOTACQUIRED' }));
        }

        if (lock.updateTimeout) {
            clearTimeout(lock.updateTimeout); // Cancel lock mtime update
        }

        lock.released = true; // Signal the lock has been released
        delete locks[canonicalFile]; // Delete from locks

        removeLock(canonicalFile, options, callback);
    });
}

function check(file, options, callback) {
    options = {
        stale: 10000,
        realpath: true,
        fs,
        ...options,
    };

    options.stale = Math.max(options.stale || 0, 2000);

    // Resolve to a canonical file path
    resolveCanonicalPath(file, options, (statErr, canonicalFile) => {
        if (statErr) {
            return callback(statErr);
        }

        // Check if lockfile exists
        options.fs.stat(getLockFile(canonicalFile, options), (err, stat) => {
            if (err) {
                // If does not exist, file is not locked. Otherwise, callback with error
                return err.code === 'ENOENT' ? callback(null, false) : callback(err);
            }

            // Otherwise, check if lock is stale by analyzing the file mtime
            return callback(null, !isLockStale(stat, options));
        });
    });
}

function getLocks() {
    return locks;
}

let exitHandlerInstalledFlag = false;

function ensureExitHandler() {
    if (exitHandlerInstalledFlag) {
        return;
    }

    exitHandlerInstalledFlag = true;

    const cleanupLocks = () => {
        // Remove acquired locks on exit. The owner metadata file lives inside the
        // lock directory, so remove that entry before rmdir.
        Object.keys(locks).forEach((file) => {
            const lock = locks[file];
            const lockOptions = lock && lock.options;
            const lockfilePath = lock && lock.lockfilePath;

            if (!lockOptions || !lockfilePath) {
                return;
            }

            try {
                if (typeof lockOptions.fs.unlinkSync === 'function') {
                    lockOptions.fs.unlinkSync(getOwnerFile(lockfilePath));
                }
            } catch (err) {
                /* Empty */
            }

            try {
                lockOptions.fs.rmdirSync(lockfilePath);
            } catch (err) {
                /* Empty */
            }
        });
    };

    process.on('exit', cleanupLocks);

    ['SIGINT', 'SIGTERM', 'SIGHUP'].forEach((signal) => {
        process.on(signal, () => {
            cleanupLocks();
            process.exit(signal === 'SIGINT' ? 130 : 143);
        });
    });
}

module.exports.lock = lock;
module.exports.unlock = unlock;
module.exports.check = check;
module.exports.getLocks = getLocks;
