const SENSITIVE_KEYS = /password|secret|token|authorization|apikey|api_key|cookie|credential|ticket/i;

function maskUrlCredentials(url: string): string {
  try {
    const u = new URL(url);
    if (u.username) {
      u.username = '***';
    }
    u.password = '';
    return u.toString();
  } catch {
    return String(url).replace(/([a-z]+:\/\/)[^:]+:[^@]+@/, '$1***:***@');
  }
}

export function redactUrl(rawUrl: string): string {
  if (typeof rawUrl !== 'string') return '[REDACTED]';
  return maskUrlCredentials(rawUrl);
}

export function redactString(value: string): string {
  let out = value;

  // Bearer token
  out = out.replace(/Bearer\s+[A-Za-z0-9_.\-+/=]+/gi, 'Bearer [REDACTED]');

  // ticket=<value> in query strings
  out = out.replace(/ticket=[^&]+/gi, 'ticket=[REDACTED]');

  // URL credentials ://user:pass@host
  out = out.replace(/([a-z]+:\/\/)[^:]+:[^@]+(@)/gi, '$1***:***$2');

  // key=value or key: value pairs for sensitive keys
  out = out.replace(
    /(password|secret|token|authorization|apikey|api_key|cookie|credential)[=:]\s*[^\s,}]+/gi,
    '$1=[REDACTED]'
  );

  return out;
}

export function redactFields(obj: Record<string, unknown>): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(obj)) {
    if (SENSITIVE_KEYS.test(key)) {
      result[key] = '[REDACTED]';
      continue;
    }
    if (value instanceof Error) {
      result[key] = { name: value.name, message: redactString(value.message), stack: value.stack };
      continue;
    }
    if (typeof value === 'string') {
      result[key] = redactString(value);
      continue;
    }
    if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
      result[key] = redactFields(value as Record<string, unknown>);
      continue;
    }
    result[key] = value;
  }
  return result;
}

export interface Logger {
  info: (msg: string, fields?: Record<string, unknown>) => void;
  warn: (msg: string, fields?: Record<string, unknown>) => void;
  error: (msg: string, fields?: Record<string, unknown>) => void;
  child: (extraFields: Record<string, unknown>) => Logger;
}

export function createLogger(service: string, baseFields: Record<string, unknown> = {}): Logger {
  const base = redactFields(baseFields);

  function entry(level: string, msg: string, fields: Record<string, unknown> = {}) {
    const line: Record<string, unknown> = {
      ts: new Date().toISOString(),
      level,
      service,
      msg,
      ...redactFields(fields),
      ...base,
    };
    const json = JSON.stringify(line);
    if (level === 'error') {
      console.error(json);
    } else {
      console.log(json);
    }
  }

  return {
    info: (msg, fields) => entry('info', msg, fields),
    warn: (msg, fields) => entry('warn', msg, fields),
    error: (msg, fields) => entry('error', msg, fields),
    child: (extraFields) => {
      const mergedBase = { ...base, ...redactFields(extraFields) };
      return {
        info: (msg, fields) => entry('info', msg, { ...mergedBase, ...fields }),
        warn: (msg, fields) => entry('warn', msg, { ...mergedBase, ...fields }),
        error: (msg, fields) => entry('error', msg, { ...mergedBase, ...fields }),
        child: (extra) => {
          const deeper = { ...mergedBase, ...redactFields(extra) };
          return {
            info: (msg, fields) => entry('info', msg, { ...deeper, ...fields }),
            warn: (msg, fields) => entry('warn', msg, { ...deeper, ...fields }),
            error: (msg, fields) => entry('error', msg, { ...deeper, ...fields }),
            child: () => createLogger(service, deeper),
          };
        },
      };
    },
  };
}
