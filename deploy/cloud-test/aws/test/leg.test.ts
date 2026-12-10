/**
 * Offline proof of one leg of the weekly matrix: a managed PostgreSQL *target*, fed by a MySQL
 * source, driven from inside the run's VPC.
 *
 * The other suites prove the pieces (a row is one private disposable instance, a parameter group
 * carries the binlog and logical-decoding settings, the task reaches nothing it is not told to).
 * This one proves the composition, which is where a managed PostgreSQL target either is real or is
 * an expensive nothing:
 *
 * * A PostgreSQL row cannot feed itself. lazyview reads a MySQL-family binlog and writes PostgreSQL,
 *   so a run that names only PostgreSQL rows has to deploy a MySQL database as well, or every
 *   PostgreSQL leg skips and the row bills for hours while measuring nothing.
 * * The task has to be able to tell the two apart: which row it writes, which it reads, and which
 *   credential belongs to which host. Everything except the credential is plain environment, readable
 *   in the run's own log; the credential arrives only as a Secrets Manager reference named after the
 *   row it unlocks.
 *
 * No account, no credentials, no network: the assertions read the template `cdk synth` produces.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { App } from 'aws-cdk-lib';
import { Template } from 'aws-cdk-lib/assertions';

import {
  AURORA_TARGETS,
  MATRIX_TARGETS,
  POSTGRES_LEG_SOURCE,
  createMatrixStack,
  isPostgresTarget,
  runRows,
  type MatrixTarget,
} from '../bin/app';
import { MatrixEngine } from '../lib/db-instance';
import { MatrixClusterEngine } from '../lib/params';
import {
  MatrixRunner,
  assertRunShape,
  credentialEnvironmentName,
  rowEnvironment,
  rowEnvironmentPrefix,
} from '../lib/runner';
import type { MatrixDatabaseCredential } from '../lib/runner';
import { MatrixAdminSecret } from '../lib/secret';
import { MatrixNetwork } from '../lib/network';
import { MatrixArtifactBucket } from '../lib/bucket';

const RUN_ID = 'test-run';
const IMAGE = '111122223333.dkr.ecr.us-east-1.amazonaws.com/cloud-db-matrix:2026-11-19';

function futureExpiry(): string {
  return new Date(Date.now() + 60 * 60 * 1000).toISOString();
}

function synth(targets?: readonly string[]): Template {
  return Template.fromStack(createMatrixStack(new App(), { targets, expiry: futureExpiry(), runId: RUN_ID, runnerImage: IMAGE }));
}

function propertiesOf(template: Template, type: string): Array<Record<string, unknown>> {
  return Object.values(template.findResources(type)).map((r) => (r as { Properties: Record<string, unknown> }).Properties);
}

function instanceOf(template: Template, engine: string): Record<string, unknown> {
  const matches = propertiesOf(template, 'AWS::RDS::DBInstance').filter((instance) => instance.Engine === engine);
  assert.equal(matches.length, 1, `exactly one ${engine} instance expected, got ${matches.length}`);
  return matches[0];
}

/** The task's single container, with its environment and secrets read as the entrypoint sees them. */
function containerOf(template: Template): { environment: Record<string, unknown>; secrets: Record<string, unknown> } {
  const tasks = propertiesOf(template, 'AWS::ECS::TaskDefinition');
  assert.equal(tasks.length, 1, 'one task for the run');
  const container = (tasks[0].ContainerDefinitions as Array<Record<string, unknown>>)[0];
  const environment: Record<string, unknown> = {};
  for (const entry of container.Environment as Array<{ Name: string; Value: unknown }>) {
    environment[entry.Name] = entry.Value;
  }
  const secrets: Record<string, unknown> = {};
  for (const entry of container.Secrets as Array<{ Name: string; ValueFrom: unknown }>) {
    secrets[entry.Name] = entry.ValueFrom;
  }
  return { environment, secrets };
}

/** The `{Fn::GetAtt: [logicalId, attribute]}` a token renders to, or the literal string it is. */
function getAtt(value: unknown): [string, string] | undefined {
  const ref = value as { 'Fn::GetAtt'?: [string, string] };
  return ref?.['Fn::GetAtt'];
}

test('a run of PostgreSQL rows deploys the MySQL row its leg reads from, once however many rows it names', () => {
  const one = synth(['rds-pg-17']);
  assert.equal(propertiesOf(one, 'AWS::RDS::DBInstance').length, 2, 'the target and its source');
  const target = instanceOf(one, 'postgres');
  const source = instanceOf(one, 'mysql');
  assert.equal(target.EngineVersion, '17.12', 'the build the row pins, not one the service fills in');
  assert.equal(source.EngineVersion, '8.4.13', 'the same build CI drives the PostgreSQL-target suites from');
  for (const instance of [target, source]) {
    assert.equal(instance.DBInstanceClass, 'db.t4g.medium', 'the smallest class the suite survives on');
    assert.equal(instance.MultiAZ, false, 'neither half of a leg pays for a standby it does not use');
    assert.equal(instance.PubliclyAccessible, false);
    assert.equal(instance.StorageEncrypted, true);
    assert.equal(instance.DeletionProtection, false, 'the run has to be able to delete itself');
  }

  // One source serves every PostgreSQL row of the run: sources are shared, not multiplied.
  const many = synth(['rds-pg-15', 'rds-pg-16', 'rds-pg-17', 'rds-pg-18']);
  assert.equal(propertiesOf(many, 'AWS::RDS::DBInstance').length, 5, 'four targets and the one source they share');
  assert.equal(propertiesOf(many, 'AWS::SecretsManager::Secret').length, 5, 'one credential per database, source included');

  // A row that already names a MySQL database pays nothing for the leg.
  assert.equal(propertiesOf(synth(['rds-mysql-84', 'rds-pg-17']), 'AWS::RDS::DBInstance').length, 2);
});

test('the source of a PostgreSQL leg is configured like the row of the same name, not a weaker copy', () => {
  const template = synth(['rds-pg-17']);
  const source = instanceOf(template, 'mysql');
  const groups = template.findResources('AWS::RDS::DBParameterGroup');
  const familyOfGroup = (name: unknown, what: string): string => {
    const rendered = name as { Ref?: string; 'Fn::GetAtt'?: [string, string] };
    const id = rendered?.Ref ?? rendered?.['Fn::GetAtt']?.[0];
    assert.ok(id !== undefined, `${what} names no parameter group: ${JSON.stringify(name)}`);
    const group = groups[id] as { Properties?: { Family?: string } } | undefined;
    assert.ok(group?.Properties?.Family !== undefined, `${what} points at ${id}, which is not a parameter group of this run`);
    return group.Properties.Family;
  };
  assert.equal(familyOfGroup(source.DBParameterGroupName, 'the leg source'), 'mysql8.4', 'the source runs the binlog settings a source has to run: an unconfigured source produces a green run that read nothing');
  assert.match(familyOfGroup(instanceOf(template, 'postgres').DBParameterGroupName, 'the PostgreSQL target'), /^postgres/, 'and the target runs the logical-decoding ones');

  // Both halves of the leg come from the same table the standalone rows use: same class, same build.
  const rows = runRows(MATRIX_TARGETS.filter((target) => target.id === 'rds-pg-17'));
  const sourceRow = rows.find((row) => row.role === 'source');
  assert.ok(sourceRow !== undefined, 'the run added a source row');
  assert.equal(sourceRow.target.id, POSTGRES_LEG_SOURCE);
  const alone = MATRIX_TARGETS.find((target) => target.id === POSTGRES_LEG_SOURCE) as MatrixTarget;
  assert.deepEqual(
    { engine: sourceRow.target.engine, engineVersion: sourceRow.target.engineVersion, instanceType: sourceRow.target.instanceType, flavor: sourceRow.target.flavor },
    { engine: alone.engine, engineVersion: alone.engineVersion, instanceType: alone.instanceType, flavor: alone.flavor },
    'the leg source is the row of that name, so a leg and a standalone row cannot drift apart',
  );
});

test('the task is told every row by label, address and role, and is handed no credential but a reference', () => {
  const { environment, secrets } = containerOf(synth(['rds-pg-17']));
  assert.equal(environment.MATRIX_ROWS, `${POSTGRES_LEG_SOURCE},rds-pg-17`, 'every database of the run, in row order');

  const target = rowEnvironmentPrefix('rds-pg-17');
  const source = rowEnvironmentPrefix(POSTGRES_LEG_SOURCE);
  assert.equal(environment[`${target}_FLAVOR`], 'pg17', 'the label LAZYVIEW_TEST_PG_DSNS knows the target by');
  assert.equal(environment[`${target}_ENGINE`], 'postgres');
  assert.equal(environment[`${target}_PORT`], '5432');
  assert.equal(environment[`${target}_ROLE`], 'target', 'the row the suites write and assert on');
  assert.equal(environment[`${target}_DATABASE`], 'lvtest');
  assert.equal(environment[`${source}_FLAVOR`], 'mysql84', 'the label LAZYVIEW_TEST_DSNS knows the source by');
  assert.equal(environment[`${source}_ENGINE`], 'mysql');
  assert.equal(environment[`${source}_PORT`], '3306');
  assert.equal(environment[`${source}_ROLE`], 'source', 'the row that exists to be read from');

  // A credential belongs to one host, and the template says which: the address a row is told is the
  // address of that row's own database, so an entrypoint cannot pair one row's password with another.
  const targetHost = getAtt(environment[`${target}_HOST`]);
  const sourceHost = getAtt(environment[`${source}_HOST`]);
  assert.ok(targetHost !== undefined && sourceHost !== undefined, 'both addresses come from the databases themselves');
  assert.match(targetHost[0], /^Dbrdspg17/, 'the target host is the PostgreSQL instance');
  assert.match(sourceHost[0], /^Dbrdsmysql84/, 'the source host is the MySQL instance');
  assert.notEqual(targetHost[0], sourceHost[0], 'and they are not the same database');

  assert.deepEqual(Object.keys(secrets).sort(), [credentialEnvironmentName('rds-pg-17'), credentialEnvironmentName(POSTGRES_LEG_SOURCE)].sort());
  for (const [name, value] of Object.entries(secrets)) {
    const rendered = JSON.stringify(value);
    assert.match(rendered, /Admin/, `${name} is a reference to a master credential, never a value`);
    const owners = rendered.match(/Admin[A-Za-z0-9]+Admin/g) ?? [];
    assert.equal(owners.length, 1, `${name} names exactly one credential, got ${JSON.stringify(owners)}`);
    const expected = name === credentialEnvironmentName('rds-pg-17') ? 'Adminrdspg17' : 'Adminrdsmysql84';
    assert.ok(owners[0].startsWith(expected), `${name} points at ${owners[0]}: the credential of its own row`);
  }

  // Nothing that looks like a credential is ever plain environment, in a name or in a value.
  for (const [name, value] of Object.entries(environment)) {
    assert.doesNotMatch(name, /PASS|SECRET|TOKEN|PASSWORD/, `${name} is not a plain environment variable`);
    const rendered = JSON.stringify(value);
    assert.doesNotMatch(rendered, /password|secret/i, `${name} carries no credential in its value`);
    assert.ok(rendered.length > 2, `${name} is not empty: the entrypoint has to be able to build a DSN from it`);
  }
});

test('an Aurora PostgreSQL row is a target too: the writer endpoint, the PostgreSQL port, its own label', () => {
  const template = synth(['aurora-pg-17']);
  assert.equal(propertiesOf(template, 'AWS::RDS::DBCluster').length, 1);
  assert.equal(propertiesOf(template, 'AWS::RDS::DBInstance').length, 3, 'the cluster\'s writer and reader, plus the MySQL row that feeds it');
  const { environment } = containerOf(template);
  const prefix = rowEnvironmentPrefix('aurora-pg-17');
  assert.equal(environment[`${prefix}_FLAVOR`], 'aurora-pg17');
  assert.equal(environment[`${prefix}_ENGINE`], 'postgres', 'a cluster is reached with its family\'s client, not its engine name');
  assert.equal(environment[`${prefix}_PORT`], '5432');
  assert.equal(environment[`${prefix}_ROLE`], 'target');
  const host = getAtt(environment[`${prefix}_HOST`]);
  assert.ok(host !== undefined, 'the cluster hands the task its endpoint');
  assert.match(host[0], /^Clusteraurorapg17/);
  assert.equal(host[1], 'Endpoint.Address', 'the writer: a run asserts on the node it writes, never on a reader it did not promise');
});

test('every row of the matrix has a distinct label, and only the MariaDB rows carry the marker the harness reads', () => {
  const flavors = MATRIX_TARGETS.map((target) => target.flavor);
  assert.equal(new Set(flavors).size, flavors.length, 'two rows with one label would share the harness\'s test schemas');
  for (const target of MATRIX_TARGETS) {
    const wantsMariaMarker = target.engine === MatrixEngine.MariaDB;
    assert.equal(target.flavor.includes('maria'), wantsMariaMarker, `${target.id}: is_mariadb() keys on the label, and ${target.flavor} is what it sees`);
    assert.ok(target.flavor.trim().length > 0 && !target.flavor.includes('='), `${target.id}: a label has to survive flavor=dsn parsing`);
    const isPostgres = target.engine === MatrixEngine.PostgreSQL || target.engine === MatrixClusterEngine.AuroraPostgreSQL;
    assert.equal(isPostgresTarget(target), isPostgres, `${target.id}: which half of a leg it is`);
  }
});

test('runRows adds one source for a PostgreSQL run, and none for a run that has a MySQL row already', () => {
  const row = (id: string): MatrixTarget => MATRIX_TARGETS.find((target) => target.id === id) as MatrixTarget;
  const pgOnly = runRows([row('rds-pg-17')]);
  assert.deepEqual(pgOnly.map((r) => [r.target.id, r.role]), [[POSTGRES_LEG_SOURCE, 'source'], ['rds-pg-17', 'target']]);

  const withSource = runRows([row('rds-mysql-84'), row('rds-pg-17')]);
  assert.equal(withSource.length, 2, 'the MySQL row the run named is the source; nothing is deployed twice');
  assert.deepEqual(withSource.map((r) => r.role), ['target', 'target']);

  const mysqlOnly = runRows([row('rds-mariadb-114')]);
  assert.deepEqual(mysqlOnly.map((r) => r.target.id), ['rds-mariadb-114'], 'a MySQL-family row needs no extra server');

  const whole = runRows(MATRIX_TARGETS);
  assert.equal(whole.length, MATRIX_TARGETS.length, 'the full matrix already contains the leg source');
  assert.equal(new Set(whole.map((r) => r.target.id)).size, whole.length, 'no row of a run is deployed twice');
  for (const aurora of AURORA_TARGETS.filter((target) => isPostgresTarget(target))) {
    assert.ok(runRows([aurora]).some((r) => r.role === 'source'), `${aurora.id}: an Aurora PostgreSQL target needs a source too`);
  }
});

test('a run whose shape would bill without measuring is refused before anything is deployed', () => {
  const app = new App();
  const stack = createMatrixStack(app, { targets: ['rds-mysql-84'], expiry: futureExpiry(), runId: RUN_ID });
  const network = new MatrixNetwork(stack, 'LegNetwork');
  const bucket = new MatrixArtifactBucket(stack, 'LegBucket');
  const secret = new MatrixAdminSecret(stack, 'LegSecret');
  const database = (over: Partial<MatrixDatabaseCredential> & { id: string }): MatrixDatabaseCredential => ({
    engine: MatrixEngine.PostgreSQL,
    flavor: `f-${over.id}`,
    role: 'target',
    host: `${over.id}.internal`,
    secret,
    ...over,
  });
  const props = (databases: readonly MatrixDatabaseCredential[]) => ({
    network,
    bucket,
    runId: RUN_ID,
    imageUri: IMAGE,
    databases,
  });

  // PostgreSQL targets with nothing to read from: every leg would skip.
  assert.throws(() => new MatrixRunner(stack, 'NoSource', props([database({ id: 'rds-pg-17' })])), /needs a MySQL-family database to read from/);
  // Two rows one label: the harness would give two servers the same schemas.
  assert.throws(
    () => new MatrixRunner(stack, 'SameLabel', props([database({ id: 'rds-pg-17', flavor: 'pg17' }), database({ id: 'rds-pg-18', flavor: 'pg17' }), database({ id: 'rds-mysql-84', engine: MatrixEngine.MySQL, role: 'source' })])),
    /carry the label pg17/,
  );
  assert.throws(() => new MatrixRunner(stack, 'NoLabel', props([database({ id: 'rds-pg-17', flavor: '  ' }), database({ id: 'rds-mysql-84', engine: MatrixEngine.MySQL, role: 'source' })])), /needs the label/);
  // The same set, labelled and sourced, is fine.
  assert.ok(
    new MatrixRunner(stack, 'Fine', props([database({ id: 'rds-pg-17' }), database({ id: 'rds-mysql-84', engine: MatrixEngine.MySQL, role: 'source' })])) instanceof MatrixRunner,
  );

  assert.equal(assertRunShape([database({ id: 'rds-mysql-84', engine: MatrixEngine.MySQL, role: 'source' })])[0].flavor, 'f-rds-mysql-84');
  assert.deepEqual(rowEnvironment(database({ id: 'rds-pg-17', port: 5433 }))['MATRIX_ROW_RDS_PG_17_PORT'], '5433', 'a row states its port as digits');
});
