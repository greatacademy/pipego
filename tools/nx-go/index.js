// Local Nx plugin that turns every Go module (go.mod) into an Nx project with
// standard targets, and derives the project graph from in-repo `require`
// directives in go.mod.
const { existsSync, readFileSync } = require('node:fs');
const { join } = require('node:path');
// Nx identifies files by workspace-relative paths with forward slashes on every
// platform, so project roots and source files are built with path.posix.
const { basename, dirname, join: joinPosix } = require('node:path').posix;

const ROOT_MODULE = 'github.com/greatacademy/pipego';
const MODULE_PREFIX = `${ROOT_MODULE}/`;

function kindOf(root) {
  if (root === '.') return 'lib';
  if (root.startsWith('cmd/')) return 'app';
  if (root.startsWith('transports/')) return 'transport';
  if (root.startsWith('providers/')) return 'provider';
  if (root === 'examples' || root.startsWith('examples/')) return 'example';
  if (root.startsWith('tools/')) return 'tool';
  return 'lib';
}

function projectNameOf(root) {
  if (root === '.') return 'pipego-core';
  if (root.startsWith('bus/')) return `bus-${basename(root)}`;
  if (root.startsWith('harness/')) return `harness-${basename(root)}`;
  return basename(root);
}

function run(command, root, extra = {}) {
  const { env, ...rest } = extra;
  return {
    executor: 'nx:run-commands',
    options: { command, cwd: root, ...(env ? { env } : {}) },
    ...rest,
  };
}

function goTargets(root, workspaceRoot) {
  const cached = { cache: true, inputs: ['go', '^go'] };
  const targets = {
    build: run('go build ./...', root, { ...cached, env: { CGO_ENABLED: '0' } }),
    test: run('go test -race ./...', root, { ...cached, inputs: ['go', 'goTestdata', '^go'] }),
    bench: run('go test -run=NONE -bench=. -benchmem ./...', root, { cache: false }),
    lint: run('golangci-lint run --allow-parallel-runners ./...', root, {
      ...cached,
      inputs: ['go', 'goLintConfig'],
    }),
    'tidy-check': run('go mod tidy -diff', root, {
      cache: true,
      inputs: ['go'],
      env: { GOWORK: 'off' },
    }),
  };
  const protoDir = root === '.' ? 'proto' : root;
  if (existsSync(join(workspaceRoot, protoDir, 'buf.yaml'))) {
    targets.generate = run('buf generate && buf build -o descriptor/pipego.binpb', protoDir, {
      cache: false,
      outputs: [
        `{workspaceRoot}/${protoDir}/gen`,
        `{workspaceRoot}/${protoDir}/descriptor/pipego.binpb`,
      ],
    });
    targets['buf-lint'] = run('buf lint && buf format --diff --exit-code', protoDir, {
      cache: true,
      inputs: [
        `{workspaceRoot}/${protoDir}/**/*.proto`,
        `{workspaceRoot}/${protoDir}/buf.yaml`,
      ],
    });
  }
  return targets;
}

const createNodesFn = async (configFiles, _options, context) =>
  configFiles
    .filter((file) => !file.includes('node_modules/'))
    .map((file) => {
      const root = dirname(file);
      const kind = kindOf(root);
      const name = projectNameOf(root);
      return [
        file,
        {
          projects: {
            [root]: {
              name,
              root,
              projectType: kind === 'app' || kind === 'example' ? 'application' : 'library',
              tags: [`type:${kind}`, 'lang:go'],
              targets: goTargets(root, context.workspaceRoot),
            },
          },
        },
      ];
    });

const createNodesV2 = ['**/go.mod', createNodesFn];

const REQUIRE_RE = new RegExp(
  `^\\s*(?:require\\s+)?(${ROOT_MODULE.replaceAll('.', '\\.')}(?:/\\S+)?)\\s+v`,
  'gm',
);

function createDependencies(_options, context) {
  const byModule = new Map();
  for (const [key, project] of Object.entries(context.projects)) {
    const root = project.root ?? key;
    if (existsSync(join(context.workspaceRoot, root, 'go.mod'))) {
      const modulePath = root === '.' ? ROOT_MODULE : MODULE_PREFIX + root;
      byModule.set(modulePath, { name: project.name ?? key, root });
    }
  }

  const deps = [];
  for (const [, { name: source, root }] of byModule) {
    const goMod = readFileSync(join(context.workspaceRoot, root, 'go.mod'), 'utf8');
    for (const [, required] of goMod.matchAll(REQUIRE_RE)) {
      const target = byModule.get(required)?.name;
      if (target && target !== source) {
        deps.push({ source, target, type: 'static', sourceFile: joinPosix(root, 'go.mod') });
      }
    }
  }
  return deps;
}

module.exports = { createNodes: createNodesV2, createNodesV2, createDependencies };
