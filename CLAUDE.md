# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Yahoo's distribution of Oozie (`com.yahoo.oozie:oozie-main`, version `3.1.0-SNAPSHOT`) — a workflow scheduler / coordination engine for Hadoop. Java 1.6 source/target, Maven 3.0+, Unix only (the root POM's `maven-enforcer-plugin` will fail the build on Windows or older Maven/JDK).

## Build, test, package

The canonical build entry point is `bin/mkdistro.sh`. It computes `build.time`, `vc.revision` (from `git branch -v`), and `vc.url`, then runs:

```
mvn clean package assembly:single -DgenerateDocs <extra args>
```

Common day-to-day commands:

- Compile + run all tests against the embedded HSQLDB and Hadoop minicluster: `mvn clean test`
- Skip tests: `mvn clean package -DskipTests`
- Run a single test class (works from the repo root because `failIfNoTests=false` is set in the parent POM): `mvn test -Dtest=TestSubmitXCommand`
- Exclude a class or pattern: `-Dtest.exclude=TestSubmitCommand` or `-Dtest.exclude.pattern=**/Test*Command.java`
- Switch test DB to Derby (activates the `derby-test` profile, which forces `forkMode=always` because Derby's driver wedges after ~50 re-initializations in one JVM): `mvn test -Doozie.test.db=derby`
- Run against a real Hadoop cluster instead of the minicluster: `mvn test -Doozie.test.hadoop.minicluster=false -Doozie.test.job.tracker=host:9001 -Doozie.test.name.node=hdfs://host:9000`
- Build a full distro (tarball + war + embedded Tomcat) — output lands in `distro/target/`: `bin/mkdistro.sh`

Test-time `-D` properties (see `docs/src/site/twiki/ENG_Building.twiki` for the full list) can also be put in a `test.properties` file at the repo root; `XTestCase` loads it at class-init time. POM-only flags (`mysql`, `oracle`, `hadoop20`, `oozieci`, `skipTests`, `generateDocs`, `derby-test`) must stay on the command line — they don't work from `test.properties`.

JDBC-driver profiles include the driver in the distro: `-Dmysql`, `-Doracle` (Oracle's `ojdbc6` is not on any public Maven repo — install it into the local cache manually).

There is no separate lint step; the build is `mvn` + JUnit 3.8.

## Module layout

The reactor build is driven from the root `pom.xml`. Modules build in this order and depend on each other accordingly:

- `client/` — `oozie-client` jar. The CLI (`org.apache.oozie.cli.OozieCLI`) and the Java client (`OozieClient`, `XOozieClient`) live here, plus shared DTOs in `org.apache.oozie.client.*`. This module has no Hadoop dependency and is what end-users put on their classpath to talk to the server.
- `core/` — `oozie-core` jar. The server engine. See "Architecture" below.
- `webapp/` — `oozie-webapp` war. The servlet container around `oozie-core`. Excludes `servlet-api` (provided by Tomcat).
- `docs/` — `oozie-docs` war. TWiki sources under `docs/src/site/twiki/`, rendered via a patched Doxia site plugin from the Yahoo GitHub Maven repo. Doc generation is gated on `-DgenerateDocs`.
- `sharelib/` — `oozie-sharelib`. The collection of action JARs (Pig, Hive, etc.) that the server uploads to HDFS for tasks to find at launch time. See `sharelib/src/main/resources/sharelib.properties`.
- `examples/` — `oozie-examples`. Sample workflows / coordinators / bundles.
- `distro/` — assembles the final tarball: `oozie-core` + war + embedded Tomcat (downloaded once into `distro/downloads/`) + the scripts in `distro/src/main/bin/` (`oozie-setup.sh`, `oozie-start.sh`, `addtowar.sh`, …).

`utils/dbutils/updatescripts/` holds the SQL upgrade scripts between Oozie versions; consult `utils/dbutils/updatescripts/readme.txt` before touching schema. There is no top-level "src/" Java code — `src/main/assemblies/empty.xml` is just the shared empty assembly descriptor referenced by every module's `maven-assembly-plugin` config.

## Architecture (core module)

Three job abstractions, each with its own `*Engine`, `*Bean` (JPA entity), and `*JobInfo`/`*ActionInfo` DTO, all rooted at `core/src/main/java/org/apache/oozie/`:

- **Workflow** (`DagEngine`, `WorkflowJobBean`, `WorkflowActionBean`) — DAG of actions, the original Oozie primitive.
- **Coordinator** (`CoordinatorEngine`, `CoordinatorJobBean`, `CoordinatorActionBean`) — recurring workflow instances driven by time and dataset availability.
- **Bundle** (`BundleEngine`, `BundleJobBean`, `BundleActionBean`) — group of coordinators with shared kick-off.

`BaseEngine` is their common ancestor. `LocalOozie` / `LocalOozieClient` let tests and apps embed the engine in-process.

### Service container

`org.apache.oozie.service.Services` is a singleton lifecycle manager. The list of services is configured via `oozie.services` (and `oozie.services.ext`) in `core/src/main/resources/oozie-default.xml`. Services start in declared order, are destroyed in reverse, and any that implement `Instrumentable` are auto-registered with `InstrumentationService`. Anything substantial in the engine — store access (`StoreService`), JPA (`JPAService`), scheduling (`SchedulerService`), the executor pool (`CallableQueueService`), action plug-ins (`ActionService`), schema loading (`SchemaService`), recovery (`RecoveryService`), purging (`PurgeService`), Hadoop access (`HadoopAccessorService` / `KerberosHadoopAccessorService`) — is a `Service`. To add cross-cutting infrastructure, add a new `Service` and append it to `oozie.services`; do not wire singletons by hand.

Note: `HadoopAccessorService` vs `KerberosHadoopAccessorService` — the `hadoop20` profile excludes `**/Kerberos*.java` from compilation. Don't introduce hard refs to Kerberos classes outside files already under that pattern.

### Command pattern (active refactor, mid-migration)

Every state transition runs as a `Command` (legacy) or `XCommand` (current) under `org.apache.oozie.command.{wf,coord,bundle}`. The codebase is in the middle of a migration tracked by OOZIE-98 / GH-0098: for many operations both `XxxCommand.java` and `XxxXCommand.java` exist side by side. **Default to the `XCommand` variant for new work** and only touch the non-X version if you are explicitly fixing the legacy path.

`XCommand<T>` enforces this lifecycle (see `core/src/main/java/org/apache/oozie/command/XCommand.java`):

1. eager data load → eager precondition (cheap check before locking)
2. data load → precondition (after locking)
3. acquire `MemoryLocks` lock on the command's key
4. execute
5. single-execution invariant — a command instance cannot be re-run

Commands are queued through `CallableQueueService`; precedence is by priority and `createdTime`.

### Action executors

Action types plug into `ActionService` by extending `org.apache.oozie.action.ActionExecutor`. Built-ins live under `org.apache.oozie.action.{hadoop,ssh,email,decision,oozie}` and the FS executor at the package root. The Hadoop family (`JavaActionExecutor`, `MapReduceActionExecutor`, `PigActionExecutor`, `DistcpActionExecutor`) launches a per-action `LauncherMapper` MR job to keep user code off the Oozie server JVM. To add a new action, subclass `ActionExecutor`, register it via `oozie.service.ActionService.executor.classes`, and (if it ships its own JARs) add them to the sharelib.

### Persistence — OpenJPA enhancement step

JPA entities (`WorkflowJobBean`, `WorkflowActionBean`, `CoordinatorJobBean`, `CoordinatorActionBean`, `SLAEventBean`, `BundleJobBean`, `BundleActionBean`, and the `Json*` superclasses) are bytecode-enhanced by an OpenJPA `PCEnhancerTask` invocation in `core/pom.xml`'s `process-classes` phase. If you add a new persistent entity:

1. Place it under `core/src/main/java/org/apache/oozie/`.
2. Register it in `core/src/main/resources/META-INF/persistence.xml` and the appropriate `oozie-{derby,hsqldb,mysql,oracle}-orm.xml`.
3. Add a `<include name="**/MyBean.class"/>` line to the antrun `enhance.path.ref` fileset in `core/pom.xml`, otherwise it will fail at runtime with "instance is not enhanced".

ORM mapping XML is per-DB; new columns/tables must go in all four files plus a forward-only SQL script under `utils/dbutils/updatescripts/`.

### Stores

The `org.apache.oozie.store` package wraps JPA EntityManager access with the `Store` base class. There are separate `WorkflowStore`, `CoordinatorStore`, `SLAStore`. Newer code in `org.apache.oozie.executor.jpa` uses one-shot `JPAExecutor` callables instead — prefer this style when adding queries.

## Conventions worth remembering

- Java 1.6 baseline. No diamond operator, no try-with-resources, no `java.nio.file`, no lambdas — the build will fail at the enforcer step or at `javac`.
- JUnit 3.8 (`junit:junit:3.8.1`). Tests extend `XTestCase`, `XFsTestCase`, or `XDataTestCase` (under `core/src/test/java/org/apache/oozie/test/`), not `Test` annotations. Method names must start with `test`.
- Test resource fixtures (sample workflow XML, schemas, etc.) live in `core/src/test/resources/`.
- Server config: `core/src/main/resources/oozie-default.xml` documents every property — read it as the spec, but *do not* let users hand-edit it (the file's own header says it isn't loaded; the server loads its own private copy from `conf/`).
- The release log is `release-log.txt` at the repo root; prepend new entries to the top section under the in-progress release header.
- Source-file headers: every new file should carry the Yahoo Apache 2.0 header from `source-headers.txt`.
- Branch convention for AI-driven changes in this repo: develop on `claude/add-claude-documentation-XQpQL` (already checked out). Commit and push to that branch, do not push to `master`.

## Documentation

Source format is TWiki under `docs/src/site/twiki/`. The Maven site uses a patched Doxia plugin hosted at `http://yahoo.github.com/maven/repository`. Don't bump `maven-site-plugin` past `2.0-beta-6` — the patched plugin is pinned to that version (see comment in root POM). Generation only runs under `-DgenerateDocs`.
