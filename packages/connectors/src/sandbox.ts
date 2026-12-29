import { createWriteStream, mkdirSync, rmSync } from 'fs';
import { chmod, mkdir, mkdtemp, writeFile, rm } from 'fs/promises';
import { join, resolve, sep, dirname } from 'path';
import { tmpdir } from 'node:os';
import { randomBytes } from 'node:crypto';
import { spawn, SpawnOptionsWithoutStdio, execFile } from 'child_process';
import { promisify } from 'util';

export interface SandboxConfig {
  image?: string;
  command: string[];
  workdirFiles?: Record<string, string | Uint8Array>;
  timeoutMs?: number;
  memoryLimitMb?: number;
  cpuLimit?: number;
  noNewPrivileges?: boolean;
}

export interface SandboxResult {
  exitCode: number | null;
  timedOut: boolean;
  stdout: string;
  stderr: string;
}

const DEFAULT_IMAGE = 'node:22-alpine';
const DEFAULT_TIMEOUT_MS = 15000;
const DEFAULT_MEMORY_MB = 256;
const DEFAULT_CPU_LIMIT = 0.5;
const MAX_OUTPUT_SIZE = 1024 * 1024; // 1MB

const execFileAsync = promisify(execFile);

async function writeWorkdirFiles(workdirFiles: Record<string, string | Uint8Array> | undefined): Promise<string | null> {
  if (!workdirFiles || Object.keys(workdirFiles).length === 0) {
    return null;
  }

  const tempDir = await mkdtemp(join(tmpdir(), 'doddle-sandbox-'));

  try {
    await chmod(tempDir, 0o755);

    for (const [filename, content] of Object.entries(workdirFiles)) {
      const filePath = join(tempDir, filename);

      // Guard against path traversal: ensure resolved path stays within tempDir
      const resolvedPath = resolve(filePath);
      const resolvedDir = resolve(tempDir);
      if (!resolvedPath.startsWith(resolvedDir + sep) && resolvedPath !== resolvedDir) {
        throw new Error(`Path traversal detected: ${filename}`);
      }

      // Create parent folders with restrictive mode before writing the file
      await mkdir(dirname(filePath), { recursive: true, mode: 0o755 });
      await writeFile(filePath, content, { mode: 0o644 });
    }
  } catch (err) {
    // Any error (path traversal, write failure, etc.) must not leak tempDir
    await rm(tempDir, { recursive: true, force: true }).catch(() => { });
    throw err;
  }

  return tempDir;
}

function buildDockerArgs(config: Required<SandboxConfig>, workdirMount?: string, containerName?: string): string[] {
  if (config.command.length === 0) {
    throw new Error('Sandbox command cannot be empty');
  }
  const nameFlag = containerName ?? `doddle-sbx-${randomBytes(6).toString('hex')}`;
  const args = [
    'run',
    '--rm',
    '--name',
    nameFlag,
    '--entrypoint',
    config.command[0],
    '--network=none',
    '--read-only',
    '--tmpfs',
    '/tmp:rw,noexec,nosuid,size=64m',
    '--cap-drop=ALL',
    '--pids-limit=64',
    '--memory=' + config.memoryLimitMb + 'm',
    '--cpus=' + config.cpuLimit,
    '--user=65534:65534',
  ];

  const useNoNewPrivileges = config.noNewPrivileges ?? (process.env.SANDBOX_NO_NEW_PRIVILEGES !== 'false');
  if (useNoNewPrivileges) {
    args.push('--security-opt=no-new-privileges');
  } else {
    console.warn('[sandbox] no-new-privileges disabled via config/env');
  }

  if (workdirMount) {
    args.push('-v', `${workdirMount}:/workspace:ro`, '--workdir', '/workspace');
  }

  args.push(config.image);
  args.push(...config.command.slice(1));

  return args;
}

function truncateOutput(output: string, maxSize: number): string {
  if (output.length <= maxSize) {
    return output;
  }
  return output.slice(0, maxSize) + '\n... [truncated]';
}

export async function runInSandbox(config: SandboxConfig): Promise<SandboxResult> {
  const useNoNewPrivileges = config.noNewPrivileges ?? (process.env.SANDBOX_NO_NEW_PRIVILEGES !== 'false');
  const finalConfig: Required<SandboxConfig> = {
    image: config.image ?? DEFAULT_IMAGE,
    command: config.command,
    workdirFiles: config.workdirFiles ?? {},
    timeoutMs: config.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    memoryLimitMb: config.memoryLimitMb ?? DEFAULT_MEMORY_MB,
    cpuLimit: config.cpuLimit ?? DEFAULT_CPU_LIMIT,
    noNewPrivileges: useNoNewPrivileges,
  };

  const containerName = `doddle-sbx-${randomBytes(6).toString('hex')}`;
  let stdout = '';
  let stderr = '';
  let timedOut = false;
  let exitCode: number | null = null;
  let completed = false;

  const workdirPath = await writeWorkdirFiles(finalConfig.workdirFiles);

  try {
    const dockerArgs = buildDockerArgs(finalConfig, workdirPath ?? undefined, containerName);

    const spawnOptions: SpawnOptionsWithoutStdio = {
      stdio: ['pipe', 'pipe', 'pipe'],
    };

    const child = spawn('docker', dockerArgs, spawnOptions);

    // Timeout handler: on timeout, remove container and kill child process
    const timeoutId = setTimeout(() => {
      timedOut = true;
      // Best-effort container removal (do not await — we must not block)
      execFileAsync('docker', ['rm', '-f', containerName]).catch(() => {
        // Ignore errors if container already exited
      });
      // Kill the docker CLI child process so wait promise resolves
      try { child.kill('SIGKILL'); } catch { }
    }, finalConfig.timeoutMs);

    // Capture stdout with size limit
    const stdoutChunks: Buffer[] = [];
    let stdoutSize = 0;
    child.stdout?.on('data', (chunk: Buffer) => {
      stdoutSize += chunk.length;
      if (stdoutSize <= MAX_OUTPUT_SIZE) {
        stdoutChunks.push(chunk);
      }
    });

    // Capture stderr with size limit
    const stderrChunks: Buffer[] = [];
    let stderrSize = 0;
    child.stderr?.on('data', (chunk: Buffer) => {
      stderrSize += chunk.length;
      if (stderrSize <= MAX_OUTPUT_SIZE) {
        stderrChunks.push(chunk);
      }
    });

    // Wait for process to exit
    exitCode = await new Promise<number | null>((resolve) => {
      child.on('close', (code) => {
        clearTimeout(timeoutId);
        resolve(code);
      });
      child.on('error', (err) => {
        clearTimeout(timeoutId);
        resolve(null);
      });
    });

    stdout = Buffer.concat(stdoutChunks).toString('utf8');
    stderr = Buffer.concat(stderrChunks).toString('utf8');

    stdout = truncateOutput(stdout, MAX_OUTPUT_SIZE);
    stderr = truncateOutput(stderr, MAX_OUTPUT_SIZE);

    completed = true;
    return {
      exitCode: timedOut ? null : exitCode,
      timedOut,
      stdout,
      stderr,
    };
  } finally {
    // Always remove workdir
    if (workdirPath) {
      try {
        await rm(workdirPath, { recursive: true, force: true });
      } catch {
        // Ignore cleanup errors
      }
    }
    // Best-effort container cleanup so zero containers linger
    // Run docker rm -f when timed out or an error occurred
    if (timedOut || !completed) {
      try { await execFileAsync('docker', ['rm', '-f', containerName]); }
      catch { /* container already gone or docker not available */ }
    }
  }
}

export function createSandboxRunner() {
  return { runInSandbox };
}