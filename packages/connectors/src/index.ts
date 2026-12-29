export { WorkspaceVault, createWorkspaceVault } from './vault.js';
export type { VaultSecret } from './vault.js';

export { ArtifactStore, createArtifactStore } from './artifact-store.js';
export type { ArtifactMetadata, WriteArtifactParams, ArtifactStoreConfig } from './artifact-store.js';

export { registerNativeLaneAConnectors, loadMcpToolsIntoRegistry, closeMcpClient, closeAllMcpClients } from './mcp-bridge.js';
export type { NativeConnectorConfig, MCPToolDefinition, MCPServerConfig, RegisterNativeLaneAConnectorsParams, LoadMcpToolsIntoRegistryParams } from './mcp-bridge.js';

export { runInSandbox, createSandboxRunner } from './sandbox.js';
export type { SandboxConfig, SandboxResult } from './sandbox.js';