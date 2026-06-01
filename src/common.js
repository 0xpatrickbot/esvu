'use strict';

const os = require('os');
const path = require('path');
const fs = require('fs');
const stream = require('stream');
const { promisify } = require('util');
const yauzl = require('yauzl');
const tar = require('tar');
const rimraf = require('rimraf');

const pipeline = promisify(stream.pipeline);

const ESVU_PATH = (() => {
  const NEW_ESVU_PATH = process.env.ESVU_PATH
    || path.join(process.env.XDG_DATA_HOME || os.homedir(), '.esvu');
  const OLD_ESVU_PATH = path.join(os.homedir(), '.esvu');

  try {
    fs.statSync(path.join(OLD_ESVU_PATH, 'status.json'));
    return OLD_ESVU_PATH;
  } catch {
    return NEW_ESVU_PATH;
  }
})();

const STATUS_PATH = path.join(ESVU_PATH, 'status.json');

async function fileExists(file) {
  try {
    await fs.promises.stat(file);
    return true;
  } catch {
    return false;
  }
}

async function ensureDirectory(dir) {
  if (!(await fileExists(dir))) {
    await fs.promises.mkdir(dir, { recursive: true });
  }
}

async function symlink(target, dest) {
  try {
    await fs.promises.unlink(dest);
  } catch {
    // x
  }
  await fs.promises.symlink(target, dest);
}

function rmdir(dir) {
  return new Promise((resolve, reject) => {
    rimraf(dir, (err) => {
      if (err) {
        reject(err);
      } else {
        resolve();
      }
    });
  });
}

function guessPlatform() {
  return `${os.platform()}-${os.arch()}`;
}

// Read all of a stream into a single Buffer. Used to materialize a symlink
// target, which is stored as the (small) content of a symlink entry.
function streamToBuffer(readStream) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    readStream.on('data', (chunk) => chunks.push(chunk));
    readStream.on('error', reject);
    readStream.on('end', () => resolve(Buffer.concat(chunks)));
  });
}

// Translate a zip entry's external file attributes into a filesystem mode,
// filling in defaults when the zip carries none. Mirrors extract-zip 2.0.1's
// getExtractedMode (dir 0o755 / file 0o644 fallbacks).
function getExtractedMode(entryMode, isDir) {
  if (entryMode === 0) {
    return isDir ? 0o755 : 0o644;
  }
  return entryMode;
}

// Extract a zip file to `dir`, faithfully reproducing extract-zip 2.0.1's
// behavior for esvu's usage (extractZip(from, { dir: to }), no onEntry hook):
// directory entries become directories, file entries are streamed to disk with
// their stored mode (preserving the executable bit on engine binaries), and
// symlink entries become symlinks. Re-implemented on yauzl ^3.3.1 because
// yauzl 2.10.0 (via extract-zip) stalls its read stream on Node 24.
async function extract(zipPath, dir) {
  if (!path.isAbsolute(dir)) {
    throw new Error('Target directory is expected to be absolute');
  }
  await fs.promises.mkdir(dir, { recursive: true });
  const canonicalDir = await fs.promises.realpath(dir);

  const zipfile = await new Promise((resolve, reject) => {
    yauzl.open(zipPath, { lazyEntries: true }, (err, zf) => {
      if (err) {
        reject(err);
      } else {
        resolve(zf);
      }
    });
  });

  await new Promise((resolve, reject) => {
    let canceled = false;
    const fail = (err) => {
      if (!canceled) {
        canceled = true;
        zipfile.close();
        reject(err);
      }
    };

    zipfile.on('error', fail);
    zipfile.on('close', () => {
      if (!canceled) {
        resolve();
      }
    });

    zipfile.on('entry', async (entry) => {
      if (canceled) {
        return;
      }

      if (entry.fileName.startsWith('__MACOSX/')) {
        zipfile.readEntry();
        return;
      }

      const dest = path.join(canonicalDir, entry.fileName);
      const destDir = path.dirname(dest);

      try {
        await fs.promises.mkdir(destDir, { recursive: true });

        // zip-slip guard: the entry's resolved parent directory must stay
        // within the target directory.
        const canonicalDestDir = await fs.promises.realpath(destDir);
        const relativeDestDir = path.relative(canonicalDir, canonicalDestDir);
        if (relativeDestDir.split(path.sep).includes('..')) {
          throw new Error(
            `Out of bound path "${canonicalDestDir}" found while processing file ${entry.fileName}`,
          );
        }

        // Convert external file attr int into a fs stat mode int.
        const mode = (entry.externalFileAttributes >> 16) & 0xFFFF;
        const IFMT = 0o170000;
        const IFDIR = 0o040000;
        const IFLNK = 0o120000;
        const isSymlink = (mode & IFMT) === IFLNK;
        let isDir = (mode & IFMT) === IFDIR;

        // Failsafe, borrowed from jsZip.
        if (!isDir && entry.fileName.endsWith('/')) {
          isDir = true;
        }
        // Windows' weird way of specifying a directory.
        const madeBy = entry.versionMadeBy >> 8;
        if (!isDir) {
          isDir = (madeBy === 0 && entry.externalFileAttributes === 16);
        }

        const procMode = getExtractedMode(mode, isDir) & 0o777;

        if (isDir) {
          await fs.promises.mkdir(dest, { recursive: true, mode: procMode });
          zipfile.readEntry();
          return;
        }

        const readStream = await new Promise((resolve2, reject2) => {
          zipfile.openReadStream(entry, (err, rs) => {
            if (err) {
              reject2(err);
            } else {
              resolve2(rs);
            }
          });
        });

        if (isSymlink) {
          const link = (await streamToBuffer(readStream)).toString();
          await fs.promises.symlink(link, dest);
        } else {
          await pipeline(readStream, fs.createWriteStream(dest, { mode: procMode }));
        }
        zipfile.readEntry();
      } catch (err) {
        fail(err);
      }
    });

    zipfile.readEntry();
  });
}

async function unzip(from, to) {
  await rmdir(to);
  await extract(from, to);
}

async function untar(from, to) {
  await rmdir(to);
  await ensureDirectory(to);
  await tar.extract({ file: from, cwd: to });
}

module.exports = {
  ESVU_PATH,
  STATUS_PATH,
  fileExists,
  ensureDirectory,
  symlink,
  rmdir,
  platform: guessPlatform(),
  unzip,
  untar,
};
