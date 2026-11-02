import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

/**
 * Loads the project's .env before anything reads process.env.
 *
 * `npm start` passes --env-file, but process managers (pm2, systemd, cron) and
 * a bare `node dist/src/index.js` do not - so the app loads the file itself.
 * Node's loadEnvFile never overwrites a variable that is already set, so real
 * environment values and the .env.dry overlay still take precedence.
 *
 * The file is searched for by walking up from this module, which works whether
 * we are running from src/ or from dist/src/, regardless of the current
 * working directory.
 */
function findEnvFile() {
    const seen = new Set();
    const starts = [path.dirname(fileURLToPath(import.meta.url)), process.cwd()];

    for (const start of starts) {
        let dir = start;
        while (dir && !seen.has(dir)) {
            seen.add(dir);
            const candidate = path.join(dir, ".env");
            if (fs.existsSync(candidate)) return candidate;
            const parent = path.dirname(dir);
            if (parent === dir) break; // filesystem root
            dir = parent;
        }
    }
    return null;
}

const envFile = findEnvFile();
if (envFile) {
    try {
        process.loadEnvFile(envFile);
    } catch (e) {
        console.error(`Could not read env file ${envFile}: ${e.message}`);
    }
}

/** Absolute path of the .env that was loaded, or null if none was found. */
export const loadedEnvFile = envFile;
