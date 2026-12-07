import fs from "node:fs";
import path from "node:path";
import type { PoolClient } from "pg";
import { env } from "../config/env";
import {
  BASELINE_001_TO_007_MIGRATIONS,
  MIGRATION_008_NAME,
  inspectUntrackedDatabaseBaseline,
} from "./baseline";
import { closePool, getPool } from "./pool";

export interface MigrateOptions {
  migrationsDir?: string;
  steps?: number;
}

export interface MigrationStatus {
  applied: string[];
  pending: string[];
}

export type CliCommand = "up" | "down" | "status" | "seed-only";

export interface ParsedCliArgs {
  command: CliCommand;
  steps?: number;
}

export interface MigrationSections {
  upSql: string;
  downSql: string;
}

export type MarkClientUnsafe = (phase: string, error: unknown) => void;

// Signed 32-bit PostgreSQL advisory lock key pair ("aime" / "migr").
const MIGRATION_LOCK_KEY_1 = 0x61696d65;
const MIGRATION_LOCK_KEY_2 = 0x6d696772;

const VALID_CLI_COMMANDS = new Set<CliCommand>(["up", "down", "status", "seed-only"]);

export function getDefaultMigrationsDir(): string {
  return path.join(env.repoRoot, "db", "migrations");
}

function readMigrationFiles(dir: string): string[] {
  return fs
    .readdirSync(dir)
    .filter((file) => file.endsWith(".sql"))
    .sort();
}

function stripSqlComments(sql: string): string {
  return sql
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .replace(/--[^\n]*/g, "");
}

function hasExecutableSql(sql: string): boolean {
  return stripSqlComments(sql).trim().length > 0;
}

export function parseUpSql(file: string, rawSql: string): string {
  const normalized = rawSql.replace(/\r\n/g, "\n");
  const parts = normalized.split(/^--\s*\+down[ \t]*$/gm);

  if (parts.length > 2) {
    throw new Error(
      `Migration "${file}" has a malformed rollback section (multiple "-- +down" markers).`,
    );
  }

  const upSql = (parts[0] ?? "").trim();
  if (!hasExecutableSql(upSql)) {
    throw new Error(`Migration "${file}" has an empty up SQL section.`);
  }

  return upSql;
}

export function parseDownSql(file: string, rawSql: string): string {
  const normalized = rawSql.replace(/\r\n/g, "\n");
  const parts = normalized.split(/^--\s*\+down[ \t]*$/gm);

  if (parts.length < 2) {
    throw new Error(`Migration "${file}" is missing a "-- +down" rollback section.`);
  }
  if (parts.length > 2) {
    throw new Error(
      `Migration "${file}" has a malformed rollback section (multiple "-- +down" markers).`,
    );
  }

  const downSql = (parts[1] ?? "").trim();
  if (!hasExecutableSql(downSql)) {
    throw new Error(
      `Migration "${file}" has an empty "-- +down" rollback section; refusing empty rollback.`,
    );
  }

  return downSql;
}

export function parseMigrationSections(file: string, rawSql: string): MigrationSections {
  return {
    upSql: parseUpSql(file, rawSql),
    downSql: parseDownSql(file, rawSql),
  };
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

export async function runWithAdvisoryLock<T>(
  client: PoolClient,
  fn: (markUnsafe: MarkClientUnsafe) => Promise<T>,
): Promise<T> {
  let discardClient = false;
  let released = false;
  let lockAcquired = false;
  let hasPrimaryError = false;
  let primaryError: unknown;
  let cleanupError: Error | null = null;
  let result!: T;

  const markUnsafe: MarkClientUnsafe = (phase, error) => {
    discardClient = true;
    const err = toError(error);
    console.error(`[migrate] cleanup error during ${phase}; discarding connection:`, err);
    if (!cleanupError) {
      cleanupError = err;
    }
  };

  try {
    await client.query(`SELECT pg_advisory_lock($1, $2)`, [
      MIGRATION_LOCK_KEY_1,
      MIGRATION_LOCK_KEY_2,
    ]);
    lockAcquired = true;
    result = await fn(markUnsafe);
  } catch (error) {
    hasPrimaryError = true;
    primaryError = error;
    if (!lockAcquired) {
      discardClient = true;
    }
  } finally {
    if (lockAcquired) {
      try {
        const unlockRes = await client.query<{ unlocked: boolean }>(
          `SELECT pg_advisory_unlock($1, $2) AS unlocked`,
          [MIGRATION_LOCK_KEY_1, MIGRATION_LOCK_KEY_2],
        );
        if (unlockRes.rows[0]?.unlocked !== true) {
          markUnsafe(
            "advisory unlock",
            new Error("pg_advisory_unlock returned false while releasing migration lock."),
          );
        }
      } catch (unlockError) {
        markUnsafe("advisory unlock", unlockError);
      }
    }

    if (!released) {
      released = true;
      try {
        client.release(discardClient);
      } catch (releaseError) {
        console.error("[migrate] client.release failed:", releaseError);
        if (!cleanupError) {
          cleanupError = toError(releaseError);
        }
      }
    }
  }

  if (hasPrimaryError) {
    throw primaryError;
  }
  if (cleanupError) {
    throw cleanupError;
  }

  return result;
}

export async function ensureSchemaMigrationsTable(client: PoolClient): Promise<void> {
  await client.query(`
    CREATE TABLE IF NOT EXISTS schema_migrations (
      migration_name text PRIMARY KEY,
      applied_at timestamptz NOT NULL DEFAULT now()
    )
  `);
}

async function hasSchemaMigrationsTable(client: PoolClient): Promise<boolean> {
  const res = await client.query<{ exists: boolean }>(
    `SELECT to_regclass('public.schema_migrations') IS NOT NULL AS exists`,
  );
  return res.rows[0]?.exists === true;
}

async function listRecordedMigrations(client: PoolClient): Promise<string[]> {
  const res = await client.query<{ migration_name: string }>(
    `SELECT migration_name
     FROM schema_migrations
     ORDER BY applied_at ASC, migration_name ASC`,
  );
  return res.rows.map((row) => row.migration_name);
}

export function validateRecordedMigrations(recorded: string[], files: string[]): void {
  const recordedSet = new Set(recorded);
  if (recordedSet.size !== recorded.length) {
    throw new Error("Inconsistent migration history: duplicate entries in schema_migrations.");
  }

  const fileSet = new Set(files);
  const unknown = recorded.filter((name) => !fileSet.has(name));
  if (unknown.length > 0) {
    throw new Error(
      `Invalid schema_migrations inventory: unknown or stale migration(s): ${unknown.join(", ")}`,
    );
  }

  const expectedPrefix = files.slice(0, recorded.length);
  const missingPreceding = expectedPrefix.filter((name) => !recordedSet.has(name));
  if (missingPreceding.length > 0) {
    throw new Error(
      `Inconsistent migration history: gap detected in schema_migrations (missing earlier migration(s): ${missingPreceding.join(", ")})`,
    );
  }

  for (let i = 0; i < recorded.length; i += 1) {
    if (recorded[i] !== files[i]) {
      throw new Error(
        `Invalid migration ordering in schema_migrations: expected "${files[i]}" at position ${i + 1}, found "${recorded[i]}"`,
      );
    }
  }
}

function getExpectedBaselineNames(
  state: "baseline_007" | "baseline_008",
  files: string[],
): string[] {
  const baselineNames =
    state === "baseline_008"
      ? [...BASELINE_001_TO_007_MIGRATIONS, MIGRATION_008_NAME]
      : [...BASELINE_001_TO_007_MIGRATIONS];

  const fileSet = new Set(files);
  for (const name of baselineNames) {
    if (!fileSet.has(name)) {
      throw new Error(`Expected baseline migration file "${name}" was not found in migrations dir.`);
    }
  }

  for (let i = 0; i < baselineNames.length; i += 1) {
    if (files[i] !== baselineNames[i]) {
      throw new Error(
        `Unexpected migration file order: expected "${baselineNames[i]}" at position ${i + 1}, found "${files[i]}"`,
      );
    }
  }

  return baselineNames;
}

async function syncUntrackedBaseline(
  client: PoolClient,
  files: string[],
  markUnsafe: MarkClientUnsafe,
): Promise<string[]> {
  const recorded = await listRecordedMigrations(client);
  if (recorded.length > 0) {
    validateRecordedMigrations(recorded, files);
    return recorded;
  }

  const state = await inspectUntrackedDatabaseBaseline(client);
  if (state === "empty") {
    return [];
  }

  const baselineNames = getExpectedBaselineNames(state, files);

  await client.query("BEGIN");
  try {
    for (const name of baselineNames) {
      await client.query(
        `INSERT INTO schema_migrations (migration_name)
         VALUES ($1)
         ON CONFLICT (migration_name) DO NOTHING`,
        [name],
      );
      console.log(`[migrate] baselined: ${name}`);
    }
    await client.query("COMMIT");
  } catch (error) {
    try {
      await client.query("ROLLBACK");
    } catch (rollbackError) {
      markUnsafe("baseline rollback", rollbackError);
    }
    throw error;
  }

  return listRecordedMigrations(client);
}

/**
 * Run tracked, reversible migrations from db/migrations under a PostgreSQL advisory lock.
 * Safely baselines existing 001-007 (or 001-008) databases after schema verification.
 */
export async function migrate(
  direction: "up" | "down" = "up",
  options: MigrateOptions = {},
): Promise<string[]> {
  if (direction !== "up" && direction !== "down") {
    throw new Error(`Invalid migration direction: "${String(direction)}". Expected "up" or "down".`);
  }
  if (options.steps !== undefined && (!Number.isInteger(options.steps) || options.steps < 1)) {
    throw new Error(`Invalid steps option: "${String(options.steps)}". Expected a positive integer.`);
  }

  const dir = options.migrationsDir ?? getDefaultMigrationsDir();
  const files = readMigrationFiles(dir);
  const client = await getPool().connect();

  return runWithAdvisoryLock(client, async (markUnsafe) => {
    await ensureSchemaMigrationsTable(client);
    const recorded = await syncUntrackedBaseline(client, files, markUnsafe);
    const recordedSet = new Set(recorded);
    const executed: string[] = [];

    if (direction === "up") {
      const pending = files.filter((file) => !recordedSet.has(file));
      const targets = options.steps !== undefined ? pending.slice(0, options.steps) : pending;

      const parsedTargets = targets.map((file) => {
        const rawSql = fs.readFileSync(path.join(dir, file), "utf8");
        return { file, upSql: parseUpSql(file, rawSql) };
      });

      for (const target of parsedTargets) {
        console.log(`[migrate] up: ${target.file}`);

        await client.query("BEGIN");
        try {
          await client.query(target.upSql);
          await client.query(
            `INSERT INTO schema_migrations (migration_name) VALUES ($1)`,
            [target.file],
          );
          await client.query("COMMIT");
          executed.push(target.file);
        } catch (error) {
          try {
            await client.query("ROLLBACK");
          } catch (rollbackError) {
            markUnsafe(`up rollback (${target.file})`, rollbackError);
          }
          throw error;
        }
      }
      return executed;
    }

    const appliedInReverse = [...recorded].reverse();
    const targets =
      options.steps !== undefined ? appliedInReverse.slice(0, options.steps) : appliedInReverse;

    // Validate all rollback sections strictly before starting any rollback transaction.
    const parsedTargets = targets.map((file) => {
      const rawSql = fs.readFileSync(path.join(dir, file), "utf8");
      return { file, downSql: parseDownSql(file, rawSql) };
    });

    for (const target of parsedTargets) {
      console.log(`[migrate] down: ${target.file}`);

      await client.query("BEGIN");
      try {
        await client.query(target.downSql);
        await client.query(`DELETE FROM schema_migrations WHERE migration_name = $1`, [
          target.file,
        ]);
        await client.query("COMMIT");
        executed.push(target.file);
      } catch (error) {
        try {
          await client.query("ROLLBACK");
        } catch (rollbackError) {
          markUnsafe(`down rollback (${target.file})`, rollbackError);
        }
        throw error;
      }
    }

    return executed;
  });
}

/**
 * Inspect applied and pending migrations without creating or mutating schema_migrations.
 * Verifies and reports untracked 001-007 or 001-008 databases accurately.
 */
export async function getMigrationStatus(
  migrationsDir: string = getDefaultMigrationsDir(),
): Promise<MigrationStatus> {
  const files = readMigrationFiles(migrationsDir);
  const client = await getPool().connect();

  return runWithAdvisoryLock(client, async () => {
    const hasTable = await hasSchemaMigrationsTable(client);
    if (hasTable) {
      const recorded = await listRecordedMigrations(client);
      if (recorded.length > 0) {
        validateRecordedMigrations(recorded, files);
        return {
          applied: recorded,
          pending: files.slice(recorded.length),
        };
      }
    }

    const state = await inspectUntrackedDatabaseBaseline(client);
    if (state === "empty") {
      return {
        applied: [],
        pending: [...files],
      };
    }

    const baselineNames = getExpectedBaselineNames(state, files);
    return {
      applied: baselineNames,
      pending: files.slice(baselineNames.length),
    };
  });
}

function parsePositiveIntSteps(raw: string | undefined): number {
  if (!raw || !/^[1-9]\d*$/.test(raw)) {
    throw new Error(`Invalid --steps value: "${raw ?? ""}". Expected a positive integer.`);
  }
  const parsed = Number(raw);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new Error(`Invalid --steps value: "${raw}". Expected a positive integer.`);
  }
  return parsed;
}

export function parseCliArgs(
  argv: string[],
  envVars: NodeJS.ProcessEnv = process.env,
): ParsedCliArgs {
  let command: CliCommand | undefined;
  let steps: number | undefined;

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];

    if (arg === "--steps" || arg.startsWith("--steps=")) {
      if (steps !== undefined) {
        throw new Error("Duplicate --steps option.");
      }

      let raw: string | undefined;
      if (arg.startsWith("--steps=")) {
        raw = arg.slice("--steps=".length);
      } else {
        i += 1;
        raw = argv[i];
      }

      steps = parsePositiveIntSteps(raw);
      continue;
    }

    if (arg.startsWith("-")) {
      throw new Error(`Unknown migration CLI option: "${arg}".`);
    }

    if (command !== undefined) {
      throw new Error(`Unexpected positional argument: "${arg}".`);
    }

    if (!VALID_CLI_COMMANDS.has(arg as CliCommand)) {
      throw new Error(
        `Invalid migration command "${arg}". Expected one of: up, down, status, seed-only.`,
      );
    }

    command = arg as CliCommand;
  }

  // Fallback for root workspace wrapper `npm run migrate -- <dir> --steps=N` where npm
  // strips `--` before invoking `@ai-mentor/api` and exports `--steps` via `npm_config_steps`.
  if (steps === undefined && typeof envVars.npm_config_steps === "string") {
    steps = parsePositiveIntSteps(envVars.npm_config_steps);
  }

  const resolvedCommand: CliCommand = command ?? "up";
  if (steps !== undefined && resolvedCommand !== "up" && resolvedCommand !== "down") {
    throw new Error(`--steps is only supported with "up" or "down", not "${resolvedCommand}".`);
  }

  return steps !== undefined ? { command: resolvedCommand, steps } : { command: resolvedCommand };
}

async function runCli(argv: string[]): Promise<void> {
  const parsed = parseCliArgs(argv);

  if (parsed.command === "seed-only") {
    return;
  }

  if (parsed.command === "status") {
    const status = await getMigrationStatus();
    console.log("[migrate] applied:", status.applied);
    console.log("[migrate] pending:", status.pending);
    await closePool();
    return;
  }

  await migrate(parsed.command, { steps: parsed.steps });
  await closePool();
  console.log("[migrate] done");
}

export function isCliEntrypoint(
  argv: string[] = process.argv,
  requireMain: unknown = typeof require !== "undefined" ? require.main : undefined,
  currentModule: unknown = typeof module !== "undefined" ? module : undefined,
  currentFilename: string | undefined = typeof __filename === "string" ? __filename : undefined,
): boolean {
  if (currentModule !== undefined && requireMain !== undefined && requireMain === currentModule) {
    return true;
  }

  if (typeof argv[1] !== "string" || argv[1].length === 0 || !currentFilename) {
    return false;
  }

  try {
    return fs.realpathSync(path.resolve(argv[1])) === fs.realpathSync(path.resolve(currentFilename));
  } catch {
    return path.resolve(argv[1]) === path.resolve(currentFilename);
  }
}

if (isCliEntrypoint()) {
  runCli(process.argv.slice(2)).catch(async (error) => {
    console.error("[migrate] failed:", error);
    try {
      await closePool();
    } catch (closeError) {
      console.error("[migrate] pool close failed:", closeError);
    }
    process.exitCode = 1;
  });
}
