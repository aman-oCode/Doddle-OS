// Task 2A — Unit tests (pure logic, no Docker/network).
// Runs against compiled dist/ artifacts with node:test + node:assert/strict.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { validateBlueprintManifest, isValidBlueprintKey } from '../packages/contracts/dist/index.js';
import { createToken, verifyToken, isDevAuthEnabled, hashPassword, verifyPassword, createRefreshToken, verifyRefreshToken } from '../apps/server/dist/auth.js';

// ---------------------------------------------------------------------------
// Blueprint manifest validation
// ---------------------------------------------------------------------------

function makeValidManifest() {
  return {
    vertical_slug: 'unit_test_vertical',
    name: 'Unit Test Blueprint',
    version: '1.0.0',
    description: 'A valid manifest used by unit tests',
    roles: [
      { key: 'reader', name: 'Reader', description: 'Reads data', tools: ['web.fetch'] },
      { key: 'writer', name: 'Writer', description: 'Writes data', tools: ['db.write'] },
    ],
    tasks: [
      {
        key: 'fetch_source',
        name: 'Fetch Source',
        description: 'Fetch the source data',
        role: 'reader',
        tier: 'M0',
        tool: 'web.fetch',
        params_schema: { type: 'object', properties: { url: { type: 'string' } }, required: ['url'] },
        depends_on: [],
        dep_gate: 'all_succeeded',
      },
      {
        key: 'store_data',
        name: 'Store Data',
        description: 'Store fetched data',
        role: 'writer',
        tier: 'M1',
        tool: 'db.write',
        params_schema: { type: 'object', properties: {} },
        depends_on: ['fetch_source'],
        dep_gate: 'all_succeeded',
      },
    ],
    task_dependencies: [
      { task_key: 'store_data', depends_on_task_key: 'fetch_source', gate: 'all_succeeded' },
    ],
    default_config: { budget_cap_usd: '10' },
  };
}

test('validateBlueprintManifest: valid manifest passes', () => {
  const result = validateBlueprintManifest(makeValidManifest());
  assert.equal(result.valid, true);
  assert.deepEqual(result.errors, []);
  assert.ok(result.manifest, 'normalized manifest should be returned');
});

test('validateBlueprintManifest: invalid task key / missing step dependency fails', () => {
  // Unknown dependency referenced from tasks[].depends_on
  const manifest = makeValidManifest();
  manifest.tasks[1].depends_on = ['does_not_exist'];
  const result = validateBlueprintManifest(manifest);
  assert.equal(result.valid, false);
  assert.ok(
    result.errors.some((e) => e.includes("depends on unknown task key 'does_not_exist'")),
    `expected unknown-dependency error, got: ${JSON.stringify(result.errors)}`
  );

  // Self-dependency also fails
  const selfDep = makeValidManifest();
  selfDep.tasks[0].depends_on = ['fetch_source'];
  const selfDepResult = validateBlueprintManifest(selfDep);
  assert.equal(selfDepResult.valid, false);
  assert.ok(
    selfDepResult.errors.some((e) => e.includes('must not depend on itself')),
    `expected self-dependency error, got: ${JSON.stringify(selfDepResult.errors)}`
  );

  // Duplicate task keys fail
  const dup = makeValidManifest();
  dup.tasks.push({ ...dup.tasks[0] });
  const dupResult = validateBlueprintManifest(dup);
  assert.equal(dupResult.valid, false);
  assert.ok(
    dupResult.errors.some((e) => e.includes('Duplicate task key')),
    `expected duplicate-key error, got: ${JSON.stringify(dupResult.errors)}`
  );
});

test('validateBlueprintManifest: cyclic DAG dependency fails', () => {
  const manifest = makeValidManifest();
  // fetch_source -> store_data -> fetch_source creates a cycle
  manifest.tasks[0].depends_on = ['store_data'];
  manifest.task_dependencies.push({
    task_key: 'fetch_source',
    depends_on_task_key: 'store_data',
    gate: 'all_succeeded',
  });
  const result = validateBlueprintManifest(manifest);
  assert.equal(result.valid, false);
  assert.ok(
    result.errors.some((e) => e.includes('Dependency cycle detected')),
    `expected cycle error, got: ${JSON.stringify(result.errors)}`
  );

  // 3-node cycle via task_dependencies only
  const threeNode = makeValidManifest();
  threeNode.tasks = [
    { ...threeNode.tasks[0], key: 'a', depends_on: [] },
    { ...threeNode.tasks[1], key: 'b', depends_on: [] },
    { ...threeNode.tasks[1], key: 'c', depends_on: [] },
  ];
  threeNode.roles = [threeNode.roles[0], threeNode.roles[1]];
  threeNode.tasks[0].role = 'reader';
  threeNode.tasks[1].role = 'writer';
  threeNode.tasks[2].role = 'writer';
  threeNode.task_dependencies = [
    { task_key: 'a', depends_on_task_key: 'b', gate: 'all_succeeded' },
    { task_key: 'b', depends_on_task_key: 'c', gate: 'all_succeeded' },
    { task_key: 'c', depends_on_task_key: 'a', gate: 'all_succeeded' },
  ];
  const threeResult = validateBlueprintManifest(threeNode);
  assert.equal(threeResult.valid, false);
  assert.ok(
    threeResult.errors.some((e) => e.includes('Dependency cycle detected')),
    `expected cycle error, got: ${JSON.stringify(threeResult.errors)}`
  );
});

test('validateBlueprintManifest: non-object and missing-field manifests fail', () => {
  assert.equal(validateBlueprintManifest(null).valid, false);
  assert.equal(validateBlueprintManifest('string').valid, false);
  assert.equal(validateBlueprintManifest([]).valid, false);

  const empty = validateBlueprintManifest({});
  assert.equal(empty.valid, false);
  assert.ok(empty.errors.length >= 6, 'empty object should collect multiple errors');
});

test('isValidBlueprintKey: rejects invalid keys', () => {
  assert.equal(isValidBlueprintKey('valid_key-1'), true);
  assert.equal(isValidBlueprintKey('UPPER'), false);
  assert.equal(isValidBlueprintKey(''), false);
  assert.equal(isValidBlueprintKey(null), false);
  assert.equal(isValidBlueprintKey(42), false);
});

// ---------------------------------------------------------------------------
// Auth tokens & dev-bypass gating
// ---------------------------------------------------------------------------

const JWT_SECRET = 'unit-test-jwt-secret-0123456789abcdefghijklmnop';

test('createToken / verifyToken: valid token signs and verifies cleanly', () => {
  process.env.JWT_SECRET = JWT_SECRET;
  delete process.env.NODE_ENV; // non-production

  const payload = {
    userId: '11111111-1111-1111-1111-111111111111',
    orgId: '22222222-2222-2222-2222-222222222222',
    role: 'owner',
    email: 'unit-test@example.com',
  };
  const token = createToken(payload, 3600);
  assert.equal(typeof token, 'string');
  assert.equal(token.split('.').length, 3, 'token must have 3 segments');

  const decoded = verifyToken(token);
  assert.ok(decoded, 'valid token must verify');
  assert.equal(decoded.userId, payload.userId);
  assert.equal(decoded.orgId, payload.orgId);
  assert.equal(decoded.role, payload.role);
  assert.equal(decoded.email, payload.email);
  assert.ok(decoded.exp > Math.floor(Date.now() / 1000), 'exp must be in the future');
});

test('verifyToken: tampered signature is rejected', () => {
  process.env.JWT_SECRET = JWT_SECRET;
  delete process.env.NODE_ENV;

  const token = createToken(
    { userId: 'u', orgId: 'o', role: 'member', email: 'e@example.com' },
    3600
  );
  const parts = token.split('.');
  // Tamper with the signature
  const badSig = parts[2] === 'AAAA' ? 'BBBB' : 'AAAA';
  const tampered = `${parts[0]}.${parts[1]}.${badSig}`;
  assert.equal(verifyToken(tampered), null, 'tampered signature must be rejected');

  // Tamper with the payload (signature no longer matches)
  const payloadJson = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf-8'));
  payloadJson.userId = 'attacker';
  const forged = `${parts[0]}.${Buffer.from(JSON.stringify(payloadJson)).toString('base64url')}.${parts[2]}`;
  assert.equal(verifyToken(forged), null, 'forged payload must be rejected');

  // Malformed tokens
  assert.equal(verifyToken('not-a-jwt'), null);
  assert.equal(verifyToken('a.b'), null);
  assert.equal(verifyToken('a.b.c.d'), null);
  assert.equal(verifyToken(''), null);
});

test('verifyToken: expired token is rejected', () => {
  process.env.JWT_SECRET = JWT_SECRET;
  delete process.env.NODE_ENV;

  const expired = createToken(
    { userId: 'u', orgId: 'o', role: 'member', email: 'e@example.com' },
    -10 // expired 10 seconds ago
  );
  assert.equal(verifyToken(expired), null, 'expired token must be rejected');

  // Boundary: exp exactly now is also rejected
  const now = createToken(
    { userId: 'u', orgId: 'o', role: 'member', email: 'e@example.com' },
    0
  );
  assert.equal(verifyToken(now), null, 'zero-lifetime token must be rejected');

  // A short-lived future token still verifies
  const fresh = createToken(
    { userId: 'u', orgId: 'o', role: 'member', email: 'e@example.com' },
    60
  );
  assert.ok(verifyToken(fresh), 'non-expired token must verify');
});

test('verifyToken: wrong secret is rejected', () => {
  process.env.JWT_SECRET = JWT_SECRET;
  delete process.env.NODE_ENV;
  const token = createToken(
    { userId: 'u', orgId: 'o', role: 'member', email: 'e@example.com' },
    3600
  );

  process.env.JWT_SECRET = 'a-completely-different-secret-value';
  assert.equal(verifyToken(token), null, 'token signed with another secret must be rejected');
  process.env.JWT_SECRET = JWT_SECRET;
  assert.ok(verifyToken(token), 'token must verify again with original secret');
});

test('isDevAuthEnabled: false unless DEV_AUTH=1 and NODE_ENV !== production', () => {
  const setEnv = (devAuth, nodeEnv) => {
    if (devAuth === undefined) delete process.env.DEV_AUTH;
    else process.env.DEV_AUTH = devAuth;
    if (nodeEnv === undefined) delete process.env.NODE_ENV;
    else process.env.NODE_ENV = nodeEnv;
  };

  // Off by default
  setEnv(undefined, undefined);
  assert.equal(isDevAuthEnabled(), false);

  // DEV_AUTH=0
  setEnv('0', undefined);
  assert.equal(isDevAuthEnabled(), false);

  // DEV_AUTH=1, non-production → enabled
  setEnv('1', undefined);
  assert.equal(isDevAuthEnabled(), true);

  setEnv('1', 'development');
  assert.equal(isDevAuthEnabled(), true);

  // DEV_AUTH=1 but production → disabled
  setEnv('1', 'production');
  assert.equal(isDevAuthEnabled(), false, 'dev auth must be disabled in production');

  // DEV_AUTH=0 in production → disabled
  setEnv('0', 'production');
  assert.equal(isDevAuthEnabled(), false);

  // Any other DEV_AUTH value → disabled
  setEnv('true', 'development');
  assert.equal(isDevAuthEnabled(), false);
  setEnv('yes', 'development');
  assert.equal(isDevAuthEnabled(), false);

  // restore
  setEnv(undefined, undefined);
});

// ---------------------------------------------------------------------------
// Task 3B — Password hashing & refresh tokens
// ---------------------------------------------------------------------------

test('hashPassword / verifyPassword: matching password verifies, wrong password and malformed hashes are rejected safely', () => {
  const password = 'correct-horse-battery-staple!';
  const hash = hashPassword(password);
  assert.equal(typeof hash, 'string');
  assert.ok(hash.includes(':'), 'hash must contain salt separator');

  // Correct password verifies
  assert.equal(verifyPassword(password, hash), true, 'matching password must verify');

  // Wrong password rejected
  assert.equal(verifyPassword('wrong-password', hash), false, 'wrong password must be rejected');
  assert.equal(verifyPassword('', hash), false, 'empty password must be rejected');

  // Malformed hashes must not throw
  const malformedHashes = ['', 'nocolon', 'salt:gg', 'salt:', ':key', 'salt:key:extra'];
  for (const bad of malformedHashes) {
    let threw = false;
    let result = null;
    try {
      result = verifyPassword(password, bad);
    } catch {
      threw = true;
    }
    assert.equal(threw, false, `verifyPassword must not throw on malformed hash: ${JSON.stringify(bad)}`);
    assert.equal(result, false, `malformed hash must be rejected: ${JSON.stringify(bad)}`);
  }

  // Null/undefined hash also safely rejected
  assert.equal(verifyPassword(password, null), false);
  assert.equal(verifyPassword(password, undefined), false);

  // Hash is deterministic per salt (two hashes of same password differ due to random salt)
  const hash2 = hashPassword(password);
  assert.notEqual(hash, hash2, 'two hashes of the same password should differ (random salt)');
  assert.equal(verifyPassword(password, hash2), true, 'both hashes must verify the same password');
});

test('createRefreshToken / verifyRefreshToken: valid token verifies cleanly; tampered/expired return null', () => {
  process.env.JWT_SECRET = JWT_SECRET;
  delete process.env.NODE_ENV;

  const payload = {
    userId: '11111111-1111-1111-1111-111111111111',
    orgId: '22222222-2222-2222-2222-222222222222',
    role: 'viewer',
    email: 'refresh@example.com',
  };

  // Valid refresh token verifies
  const refresh = createRefreshToken(payload, 3600);
  assert.equal(typeof refresh, 'string');
  const decoded = verifyRefreshToken(refresh);
  assert.ok(decoded, 'valid refresh token must verify');
  assert.equal(decoded.userId, payload.userId);
  assert.equal(decoded.orgId, payload.orgId);
  assert.equal(decoded.role, payload.role);
  assert.equal(decoded.email, payload.email);
  assert.ok(decoded.exp > Math.floor(Date.now() / 1000), 'exp must be in the future');

  // Tampered signature -> null
  const parts = refresh.split('.');
  const badSig = parts[2] === 'AAAA' ? 'BBBB' : 'AAAA';
  const tampered = `${parts[0]}.${parts[1]}.${badSig}`;
  assert.equal(verifyRefreshToken(tampered), null, 'tampered refresh token must be rejected');

  // Expired refresh token -> null
  const expired = createRefreshToken(payload, -10);
  assert.equal(verifyRefreshToken(expired), null, 'expired refresh token must be rejected');

  // Zero-lifetime refresh token -> null
  const zero = createRefreshToken(payload, 0);
  assert.equal(verifyRefreshToken(zero), null, 'zero-lifetime refresh token must be rejected');

  // Malformed strings -> null
  assert.equal(verifyRefreshToken('not-a-jwt'), null);
  assert.equal(verifyRefreshToken(''), null);
  assert.equal(verifyRefreshToken('a.b'), null);
  assert.equal(verifyRefreshToken('a.b.c.d'), null);
});

test('Token type separation: access tokens rejected by verifyRefreshToken and refresh tokens rejected by verifyToken', () => {
  process.env.JWT_SECRET = JWT_SECRET;
  delete process.env.NODE_ENV;

  const payload = {
    userId: '33333333-3333-3333-3333-333333333333',
    orgId: '44444444-4444-4444-4444-444444444444',
    role: 'approver',
    email: 'separation@example.com',
  };

  const access = createToken(payload, 3600);
  const refresh = createRefreshToken(payload, 3600);

  // Access token must verify as an access token
  assert.ok(verifyToken(access), 'access token must verify via verifyToken');

  // Access token must NOT verify as a refresh token
  assert.equal(verifyRefreshToken(access), null, 'access token must be rejected by verifyRefreshToken');

  // Refresh token must verify as a refresh token
  assert.ok(verifyRefreshToken(refresh), 'refresh token must verify via verifyRefreshToken');

  // Refresh token must NOT verify as an access token
  assert.equal(verifyToken(refresh), null, 'refresh token must be rejected by verifyToken');
});
