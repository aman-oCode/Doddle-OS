import { S3Client, PutObjectCommand, GetObjectCommand, HeadObjectCommand, HeadBucketCommand, CreateBucketCommand } from '@aws-sdk/client-s3';
import { getSignedUrl } from '@aws-sdk/s3-request-presigner';
import { Pool } from 'pg';
import { createHash } from 'crypto';

export interface ArtifactMetadata {
  id: string;
  project_id: string;
  task_id: string | null;
  artifact_type: string;
  storage_key: string;
  mime_type: string | null;
  size_bytes: number;
  sha256_fingerprint: string;
  version: number;
  created_by: string | null;
  created_at: string;
}

export interface WriteArtifactParams {
  projectId: string;
  taskId: string | null;
  artifactType: string;
  payload: Buffer | Uint8Array | string;
  mimeType?: string;
  createdBy?: string | null;
  existingArtifactId?: string;
}

export interface ArtifactStoreConfig {
  s3Client: S3Client;
  bucket: string;
  db: Pool;
}

export class ArtifactStore {
  private s3: S3Client;
  private bucket: string;
  private db: Pool;
  private bucketEnsured = false;

  constructor(config: ArtifactStoreConfig) {
    this.s3 = config.s3Client;
    this.bucket = config.bucket;
    this.db = config.db;
  }

  /**
   * Ensure the configured bucket exists. Idempotent: once the bucket has been
   * verified or created, subsequent calls are cached (bucketEnsured flag).
   * - If the bucket exists, no action is taken.
   * - If it does not exist (404/NotFound/NoSuchBucket), it is created.
   * - If creation races (BucketAlreadyOwnedByYou/BucketAlreadyExists), it's fine.
   * - Any other error (network, auth) is re-thrown.
   */
  async ensureBucket(): Promise<void> {
    if (this.bucketEnsured) return;
    try {
      await this.s3.send(new HeadBucketCommand({ Bucket: this.bucket }));
      this.bucketEnsured = true;
      return;
    } catch (err: any) {
      const statusCode = err?.$metadata?.httpStatusCode;
      const isNotFound =
        statusCode === 404 ||
        err?.name === 'NotFound' ||
        err?.name === 'NoSuchBucket';
      if (!isNotFound) {
        throw err;
      }
    }
    try {
      await this.s3.send(new CreateBucketCommand({ Bucket: this.bucket }));
      this.bucketEnsured = true;
      return;
    } catch (err: any) {
      // BucketAlreadyOwnedByYou or BucketAlreadyExists are race-safe outcomes
      if (
        err?.name === 'BucketAlreadyOwnedByYou' ||
        err?.name === 'BucketAlreadyExists'
      ) {
        this.bucketEnsured = true;
        return;
      }
      throw err;
    }
  }

  static createFromEnv(db: Pool): ArtifactStore {
    const endpoint = process.env.S3_ENDPOINT || 'http://localhost:9000';
    const region = process.env.S3_REGION || 'us-east-1';
    const accessKey = process.env.S3_ACCESS_KEY || 'minioadmin';
    const secretKey = process.env.S3_SECRET_KEY || 'minioadmin';
    const bucket = process.env.S3_BUCKET || 'doddle-artifacts';

    const s3Client = new S3Client({
      endpoint,
      region,
      credentials: {
        accessKeyId: accessKey,
        secretAccessKey: secretKey,
      },
      forcePathStyle: true,
    });

    return new ArtifactStore({
      s3Client,
      bucket,
      db,
    });
  }

  async writeVersionedArtifact(params: WriteArtifactParams): Promise<ArtifactMetadata> {
    const {
      projectId,
      taskId,
      artifactType,
      payload,
      mimeType = 'application/octet-stream',
      createdBy = null,
      existingArtifactId,
    } = params;

    // Ensure payload is a Buffer
    const buffer = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
    
    // Compute SHA-256 fingerprint
    const sha256 = createHash('sha256').update(buffer).digest('hex');
    
    const client = await this.db.connect();
    try {
      await client.query('BEGIN');

      // Look up org_id and workspace_id for the project
      const projectResult = await client.query(
        `SELECT p.workspace_id, w.org_id 
         FROM projects p
         JOIN workspaces w ON w.id = p.workspace_id
         WHERE p.id = $1`,
        [projectId]
      );

      if (projectResult.rows.length === 0) {
        throw new Error(`Project ${projectId} not found`);
      }

      const { workspace_id, org_id } = projectResult.rows[0];

      let artifactId: string;
      let version: number;

      if (existingArtifactId) {
        // Get next version for existing artifact
        const versionResult = await client.query(
          `SELECT COALESCE(MAX(version), 0) + 1 as next_version 
           FROM artifacts WHERE id = $1`,
          [existingArtifactId]
        );
        version = versionResult.rows[0].next_version;
        artifactId = existingArtifactId;
      } else {
        // New artifact, version 1
        version = 1;
        // Generate new artifact ID
        const idResult = await client.query(
          `INSERT INTO artifacts (id, project_id, task_id, artifact_type, storage_key, mime_type, size_bytes, sha256_fingerprint, version, created_by)
           VALUES (gen_random_uuid(), $1, $2, $3, '', $4, $5, $6, 1, $7)
           RETURNING id`,
          [projectId, taskId, artifactType, mimeType, buffer.length, sha256, createdBy]
        );
        artifactId = idResult.rows[0].id;
      }

      // Build storage key: orgs/{org_id}/workspaces/{ws_id}/projects/{proj_id}/artifacts/{artifact_id}/v{version}
      const storageKey = `orgs/${org_id}/workspaces/${workspace_id}/projects/${projectId}/artifacts/${artifactId}/v${version}`;

      // Ensure the bucket exists before uploading
      await this.ensureBucket();

      // Upload to S3/MinIO
      await this.s3.send(new PutObjectCommand({
        Bucket: this.bucket,
        Key: storageKey,
        Body: buffer,
        ContentType: mimeType,
        Metadata: {
          'sha256': sha256,
          'original-version': version.toString(),
        },
      }));

      // Insert or update artifact metadata
      if (existingArtifactId) {
        await client.query(
          `INSERT INTO artifacts (id, project_id, task_id, artifact_type, storage_key, mime_type, size_bytes, sha256_fingerprint, version, created_by)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
           ON CONFLICT (project_id, artifact_type, id, version) DO UPDATE SET
             storage_key = EXCLUDED.storage_key,
             mime_type = EXCLUDED.mime_type,
             size_bytes = EXCLUDED.size_bytes,
             sha256_fingerprint = EXCLUDED.sha256_fingerprint,
             version = EXCLUDED.version,
             created_by = EXCLUDED.created_by`,
          [artifactId, projectId, taskId, artifactType, storageKey, mimeType, buffer.length, sha256, version, createdBy]
        );
      } else {
        // Already inserted above, just update storage_key
        await client.query(
          `UPDATE artifacts SET storage_key = $1 WHERE id = $2`,
          [storageKey, artifactId]
        );
      }

      // Append artifact_id to task's output_artifact_ids if taskId provided
      if (taskId) {
        await client.query(
          `UPDATE tasks SET output_artifact_ids = array_append(output_artifact_ids, $1) WHERE id = $2 AND NOT ($1 = ANY(output_artifact_ids))`,
          [artifactId, taskId]
        );
      }

      // Append project event
      await client.query(
        `SELECT append_project_event($1, 'artifact_created', $2)`,
        [projectId, JSON.stringify({ artifact_id: artifactId, artifact_type: artifactType, version, storage_key: storageKey })]
      );

      await client.query('COMMIT');

      return {
        id: artifactId,
        project_id: projectId,
        task_id: taskId,
        artifact_type: artifactType,
        storage_key: storageKey,
        mime_type: mimeType,
        size_bytes: buffer.length,
        sha256_fingerprint: sha256,
        version,
        created_by: createdBy ?? '',
        created_at: new Date().toISOString(),
      };
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async createSignedReadUrl(storageKey: string, expiresInSeconds = 300): Promise<string> {
    const command = new GetObjectCommand({
      Bucket: this.bucket,
      Key: storageKey,
    });
    return getSignedUrl(this.s3, command, { expiresIn: expiresInSeconds });
  }

  async getArtifactMetadata(artifactId: string): Promise<ArtifactMetadata | null> {
    const result = await this.db.query(
      `SELECT * FROM artifacts WHERE id = $1`,
      [artifactId]
    );
    return result.rows[0] as ArtifactMetadata | null;
  }

  async listArtifacts(projectId: string): Promise<ArtifactMetadata[]> {
    const result = await this.db.query(
      `SELECT * FROM artifacts WHERE project_id = $1 ORDER BY created_at DESC`,
      [projectId]
    );
    return result.rows as ArtifactMetadata[];
  }

  async getLatestArtifactVersion(projectId: string, artifactId: string): Promise<ArtifactMetadata | null> {
    const result = await this.db.query(
      `SELECT * FROM artifacts WHERE project_id = $1 AND id = $2 ORDER BY version DESC LIMIT 1`,
      [projectId, artifactId]
    );
    return result.rows[0] as ArtifactMetadata | null;
  }
}

export function createArtifactStore(config: ArtifactStoreConfig): ArtifactStore {
  return new ArtifactStore(config);
}