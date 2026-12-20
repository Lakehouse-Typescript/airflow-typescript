import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { serializeCliLoginMethods } from '../dist/auth-manager.js';

test('CLI login methods validate advertised values and endpoints', () => {
  const methods = { grantTypesSupported: ['authorization_code'], codeChallengeMethodsSupported: ['S256'],
    authorizationEndpoint: '/auth/authorize', deviceAuthorizationEndpoint: null, tokenEndpoint: 'https://example.test/token' };
  assert.equal(serializeCliLoginMethods(methods).authorization_endpoint, '/auth/authorize');
  for (const value of [[42], [' '], 'authorization_code']) {
    assert.throws(() => serializeCliLoginMethods({ ...methods, grantTypesSupported: value }), /non-empty strings/);
  }
  for (const endpoint of ['', '//example.test', 'file:///tmp/token', 'not a URL', 'https://user@example.test/token']) {
    assert.throws(() => serializeCliLoginMethods({ ...methods, tokenEndpoint: endpoint }), /HTTP URLs/);
  }
});

test('authentication routes issue tokens and preserve local login destinations', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const manager = {
    authenticate: (request) => request.headers.authorization === 'Bearer valid' ? { username: 'reader' } : null,
    authorizeRequest: (_, request) => request.method === 'GET',
  };
  const plain = new AirflowApiServer({ metadataStore: store, logger: false });
  const noToken = new AirflowApiServer({ metadataStore: store, authManager: manager, logger: false });
  const configured = new AirflowApiServer({
    metadataStore: store, logger: false,
    authManager: { ...manager, createAccessToken: (body) => body?.accepted
      ? { accessToken: 'valid', expiresInSeconds: 60 } : null },
    authRedirectProvider: {
      getLoginUrl: ({ baseUrl, requestUrl }) => {
        assert.equal(baseUrl, 'http://localhost/');
        assert.ok(requestUrl.startsWith('/api/v2/auth/'));
        return '/identity/login?provider=local';
      },
      getLogoutUrl: () => '/identity/logout',
    },
  });
  const fallback = new AirflowApiServer({ metadataStore: store, logger: false,
    authRedirectProvider: { getLoginUrl: () => 'https://identity.example/login' } });
  const inject = (api, method, url, payload, headers = {}) => api.app.inject({
    method, url, headers: { host: 'localhost:80', ...headers }, ...(payload === undefined ? {} : { payload }),
  });
  try {
    assert.equal((await inject(plain, 'POST', '/auth/token', {})).statusCode, 503);
    assert.equal((await inject(noToken, 'POST', '/auth/token', {})).statusCode, 501);
    assert.equal((await inject(configured, 'POST', '/auth/token', {})).statusCode, 401);
    const token = await inject(configured, 'POST', '/auth/token', { accepted: true });
    assert.deepEqual(token.json(), { access_token: 'valid', token_type: 'Bearer', expires_in: 60 });
    assert.equal((await inject(configured, 'GET', '/api/v2/dags')).statusCode, 401);
    assert.equal((await inject(configured, 'GET', '/api/v2/dags', undefined,
      { authorization: 'Bearer valid' })).statusCode, 200);
    assert.equal((await inject(configured, 'POST', '/api/v2/dags', {},
      { authorization: 'Bearer valid' })).statusCode, 403);
    assert.equal((await inject(plain, 'GET', '/api/v2/auth/login')).statusCode, 503);
    assert.equal((await inject(plain, 'GET', '/api/v2/auth/logout')).statusCode, 503);
    const login = await inject(configured, 'GET', '/api/v2/auth/login?next=%2Fdags%3Fpage%3D2');
    assert.equal(login.statusCode, 307);
    const location = new URL(login.headers.location, 'http://localhost');
    assert.equal(location.pathname, '/identity/login');
    assert.equal(location.searchParams.get('provider'), 'local');
    assert.equal(location.searchParams.get('next'), '/dags?page=2');
    assert.equal((await inject(configured, 'GET', '/api/v2/auth/login?next=https%3A%2F%2Fother.example')).statusCode, 400);
    assert.equal((await inject(configured, 'GET', '/api/v2/auth/logout')).headers.location, '/identity/logout');
    assert.equal((await inject(fallback, 'GET', '/api/v2/auth/logout')).headers.location,
      'https://identity.example/login');
  } finally {
    for (const api of [plain, noToken, configured, fallback]) await api.close();
    await store.close();
  }
});

test('team permissions scope resource lists and mutations', async () => {
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const store = createSqliteMetadataStore(':memory:');
  const admin = new AirflowApiServer({ metadataStore: store, apiToken: 'admin', logger: false });
  const checks = [];
  const restricted = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
    authenticate: () => ({ username: 'reader' }),
    authorizeRequest: () => true,
    authorizeTeam: (_, context) => {
      checks.push([context.resource, context.action, context.teamName]);
      return context.teamName === 'analytics';
    },
  } });
  const request = async (api, method, path, payload, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer admin' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    await store.syncTeams(['analytics', 'finance']);
    for (const team of ['analytics', 'finance']) {
      await request(admin, 'POST', 'variables', { key: 'var_' + team, value: team, team_name: team }, 201);
      await request(admin, 'POST', 'pools', { name: 'pool_' + team, slots: 2, team_name: team }, 201);
      await request(admin, 'POST', 'connections', {
        connection_id: 'conn_' + team, conn_type: 'example', team_name: team,
      }, 201);
      const dag = new DAG({ dagId: 'dag_' + team, tasks: [task('work', () => 1)] });
      const bundle = { bundleName: 'bundle_' + team, bundleVersion: 'a'.repeat(64) };
      await store.saveDagDefinition(dag.toDefinition(), new Date(),
        { root: '/virtual', file: '/virtual/' + team + '.ts', ...bundle },
        { ...bundle, archive: 'archive', teamName: team });
    }
    for (const [path, field, id] of [
      ['variables', 'variables', 'key'], ['pools', 'pools', 'name'], ['connections', 'connections', 'connection_id'],
    ]) {
      const list = await request(restricted, 'GET', path);
      assert.ok(list[field].some((item) => item[id]?.includes('analytics')));
      assert.ok(list[field].every((item) => !item[id]?.includes('finance')));
      await request(restricted, 'GET', path + '/' + ({ variables: 'var', pools: 'pool', connections: 'conn' })[path] +
        '_finance', undefined, 403);
    }
    await request(restricted, 'POST', 'variables', { key: 'new', value: 1, team_name: 'finance' }, 403);
    await request(restricted, 'PATCH', 'variables/var_analytics',
      { key: 'var_analytics', value: 2, team_name: 'finance' }, 403);
    await request(restricted, 'PATCH', 'variables', { actions: [
      { action: 'update', entities: [{ key: 'var_finance', value: 2 }] },
    ] }, 403);
    await request(restricted, 'GET', 'dags/dag_finance', undefined, 403);
    const dags = await request(restricted, 'GET', 'dags');
    assert.ok(dags.dags.some((dag) => dag.dag_id === 'dag_analytics'));
    assert.ok(dags.dags.every((dag) => dag.dag_id !== 'dag_finance'));
    assert.ok(checks.some(([resource, action, team]) => resource === 'variable' && action === 'update' && team === 'finance'));
    assert.ok(checks.some(([resource, action, team]) => resource === 'dag' && action === 'read' && team === 'analytics'));
    assert.equal((await store.getVariable('var_analytics')).value, 'analytics');
    assert.equal(await store.getVariable('new'), null);
  } finally {
    await restricted.close(); await admin.close(); await store.close();
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
  }
});
