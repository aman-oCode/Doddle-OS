import { Pool } from 'pg';
import { createCipheriv, createDecipheriv, randomBytes, scryptSync } from 'crypto';

export interface VaultSecret {
  accessToken: string;
  refreshToken?: string;
  expiresAt?: string;
  extraHeaders?: Record<string, string>;
}

export class WorkspaceVault {
  private db: Pool;
  private masterKey: Buffer;

  constructor(db: Pool, masterKeyHex?: string) {
    this.db = db;
    const keyHex = masterKeyHex ?? process.env.VAULT_MASTER_KEY_HEX;
    if (!keyHex || keyHex.length !== 64) {
      throw new Error('VAULT_MASTER_KEY_HEX must be a 64-character hex string (32 bytes)');
    }
    this.masterKey = Buffer.from(keyHex, 'hex');
  }

  async putSecret(workspaceId: string, provider: string, secret: VaultSecret): Promise<void> {
    const iv = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', this.masterKey, iv);
    
    const plaintext = JSON.stringify(secret);
    const ciphertext = Buffer.concat([cipher.update(plaintext, 'utf8'), cipher.final()]);
    const authTag = cipher.getAuthTag();

    const ciphertextB64 = ciphertext.toString('base64');
    const ivB64 = iv.toString('base64');
    const authTagB64 = authTag.toString('base64');

    await this.db.query(
      `INSERT INTO workspace_secrets (workspace_id, provider, ciphertext_b64, iv_b64, auth_tag_b64, key_version, updated_at)
       VALUES ($1, $2, $3, $4, $5, 1, now())
       ON CONFLICT (workspace_id, provider) DO UPDATE SET
         ciphertext_b64 = EXCLUDED.ciphertext_b64,
         iv_b64 = EXCLUDED.iv_b64,
         auth_tag_b64 = EXCLUDED.auth_tag_b64,
         key_version = workspace_secrets.key_version + 1,
         updated_at = now()`,
      [workspaceId, provider, ciphertextB64, ivB64, authTagB64]
    );
  }

  async getSecret(workspaceId: string, provider: string): Promise<VaultSecret | null> {
    const result = await this.db.query(
      `SELECT ciphertext_b64, iv_b64, auth_tag_b64 FROM workspace_secrets WHERE workspace_id = $1 AND provider = $2`,
      [workspaceId, provider]
    );

    if (result.rows.length === 0) {
      return null;
    }

    const { ciphertext_b64, iv_b64, auth_tag_b64 } = result.rows[0];

    const iv = Buffer.from(iv_b64, 'base64');
    const ciphertext = Buffer.from(ciphertext_b64, 'base64');
    const authTag = Buffer.from(auth_tag_b64, 'base64');

    const decipher = createDecipheriv('aes-256-gcm', this.masterKey, iv);
    decipher.setAuthTag(authTag);

    const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
    return JSON.parse(plaintext.toString('utf8')) as VaultSecret;
  }

  async listSecretProviders(workspaceId: string): Promise<Array<{ provider: string; key_version: number; updated_at: string }>> {
    const result = await this.db.query(
      `SELECT provider, key_version, updated_at FROM workspace_secrets WHERE workspace_id = $1 ORDER BY provider ASC`,
      [workspaceId]
    );
    return result.rows.map((row: { provider: string; key_version: number; updated_at: Date | string }) => ({
      provider: row.provider,
      key_version: row.key_version,
      updated_at: new Date(row.updated_at).toISOString()
    }));
  }

  async deleteSecret(workspaceId: string, provider: string): Promise<boolean> {
    const result = await this.db.query(
      `DELETE FROM workspace_secrets WHERE workspace_id = $1 AND provider = $2`,
      [workspaceId, provider]
    );
    return (result.rowCount ?? 0) > 0;
  }
}

export function createWorkspaceVault(db: Pool, masterKeyHex?: string): WorkspaceVault {
  return new WorkspaceVault(db, masterKeyHex);
}