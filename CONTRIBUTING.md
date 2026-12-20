# Contributing to Nessie
## How to contribute
Everyone is encouraged to contribute to the Nessie project. We welcome of course code changes, 
but we are also grateful for bug reports, feature suggestions, helping with testing and 
documentation, or simply spreading the word about Nessie.

There are several ways to get in touch with other contributors:
 * Slack: get an invite to the channel by emailing slack-subscribe@projectnessie.org
 * Google Groups: You can join the discussion at https://groups.google.com/g/projectnessie

More information are available at https://projectnessie.org/develop/

## Code of conduct
You must agree to abide by the Project Nessie [Code of Conduct](CODE_OF_CONDUCT.md).

## Reporting issues
Issues can be filed on GitHub. Please use the template and add as much detail as possible. Including the 
version of the client and server, how the server is being run (eg docker image) etc. The more the community 
knows the more it can help :-)

### Feature Requests

If you have a feature request or questions about the direction of the project please join the slack channel
and ask there. It helps build a richer discussion and more people can be involved than when posting as an issue.

### Large changes or improvements

We are excited to accept new contributors and larger changes. Please join the mailing list and post a proposal 
before submitting a large change. This helps avoid double work and allows the community to arrive at a consensus
on the new feature or improvement.

## Code changes

### IntelliJ IDEA tips

Nothing special for IntelliJ IDEA, just trust the project and let IntelliJ import it as a Gradle
project.

### Gradle tips

Common Gradle tasks:

* Good "smoke check" after making changes:
  `./gradlew sAp compileAll jar codeChecks`
* Check whether everything compiles (no style checks):
  `./gradlew jar testClasses`
* Run code and license checks (Spotless, Checkstyle and License checks):
  `./gradlew codeChecks`
* Automatically fix code style issues:
  `./gradlew spotlessApply` (abbreviated: `sAp`)
* Publish to local Maven repo:
  `./gradlew publishToLocalMaven` (abbreviated: `pTML`)
* Run unit tests:
  `./gradlew test`, also `./gradlew build`
* Run integration tests:
  `./gradlew intTest`
* Run all checks (including tests):
  `./gradlew check`

It is fine to just run all `test` tasks, Gradle will only execute a task, when anything that the
task depends on has been changed.

#### Abbreviations

You can abbreviate project and task names,
see [docs](https://docs.gradle.org/current/userguide/command_line_interface.html#sec:name_abbreviation):
* For `./gradlew spotlessApply` you can write `./gradlew sAp`
* For `./gradlew :nessie-versioned-persist-serialize-proto:tasks` you can write `./gradle :n-v-p-s-p:tasks`

#### Local Maven repository

Using the local Maven repository is [discouraged](https://docs.gradle.org/current/userguide/declaring_repositories.html#sec:case-for-maven-local).

If you really have to use the local Maven repository, you can use it by explicitly instructing
the build to do so by passing `-DwithMavenLocal=true`. Be aware that Gradle does *not* cache
anything from the local Maven repository and builds will be significantly slower.

Note: `-DwithMavenLocal=true` allows using the local Maven repository for *dependencies*. This is
different from the Gradle task `publishToMavenLocal`, which *publishes* the Nessie artifacts to
the local Maven repository.

#### Improving the build time for native images

The native image builds require quite some amount of Java heap for the native image compilation.
The value can be bumped by putting for example the following value to your local
`~/.gradle/gradle.properties` file:

```properties
quarkus.native.native-image-xmx=8g
```

#### Heap size and JVM arguments for tests

Tests run with the default Java heap size, which is sufficient for all tests. If you really need to
bump the heap size for tests, for example during development, you can do so via the _project_ property
`testHeapSize`. For example: `./gradlew -PtestHeapSize=4g :nessie-client:test --tests TestMyStuff`

The project property `testJvmArgs` allows specifying JVM arguments for tests. Example:
`./gradlew -PtestJvmArgs="-Xmx8g -XX:+UnlockExperimentalVMOptions -XX:+UseZGC" :nessie-client:test --tests TestMyStuff`.
Multiple JVM arguments can be specified via the `testJvmArgs` property, separated by spaces.

Note: if you need these JVM settings regularly, you can also specify those in the
`~/.gradle/gradle.properties` file or set those via the environment, for example via
`export ORG_GRADLE_PROJECT_testHeapSize=4g`.

#### `javadoc` task fail

If the `javadoc` task fails, check that there's a `javadoc` executable. If not, install a "full" JDK.

#### Migrating an existing Nessie clone using Maven

In June 2022 the Nessie code tree changed to the Gradle build tool. Existing clones using Maven
can be migrated as follows:

1. Close your IDE
1. Run `git clean -xdf`
1. Run `git pull`
1. Run `./gradlew testClasses` to ensure the build works fine. The very first build will be slower,
   because it has to assemble the build plugins and download dependencies.
1. Make sure that your IDE has no more "references to Maven" (nothing to do when using IntelliJ) 
1. Open Nessie in your IDE

Note: The Gradle build does *not* use the local Maven repository and dependencies there will not be
used by default. See [Local Maven reposotiry](#local-maven-repository).

### Development process

The development process doesn't contain many surprises. As most projects on github anyone can contribute by
forking the repo and posting a pull request. See 
[GitHub's documentation](https://docs.github.com/en/github/collaborating-with-issues-and-pull-requests/creating-a-pull-request-from-a-fork) 
for more information. Small changes don't require an issue. However, it is good practice to open up an issue for
larger changes. If you are unsure of where to start ask on the slack channel or look at [existing issues](https://github.com/projectnessie/nessie/issues).
The [good first issue](https://github.com/projectnessie/nessie/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22) label marks issues that are particularly good for people new to the codebase.

For the Spark tests to run with Java 16 or newer, you need to have Java 11 installed. Gradle will
most likely find the Java 11 runtime required to run the Spark tests. Run `./gradlew javaToolchains`
to see the Java toolchains that Gradle discovered. If Gradle could not locate your Java 11 runtime,
consult the [docs](https://docs.gradle.org/current/userguide/toolchains.html).

Apache Spark does **only** work with Java 11 (or 8), so all tests using Spark use the Gradle toolchain mechanism
to force Java 11 for the execution of those tests.

### Worked example: adding a new Nessie CLI command

This walks through a real contribution end to end: adding `SHOW DIFF`, a `git diff`-style command
to the [Nessie CLI](site/in-dev/cli.md) that compares the content of two references. It's a good
template for any change that adds a new REPL command, because it touches every layer of the
`cli/` module:

* `cli/grammar` &mdash; the [congocc](https://parsers.org/) grammar (`cli/grammar/src/main/congocc`)
  that lexes and parses CLI input, plus the generated-at-build-time parser classes it produces.
* `cli/grammar/.../cmdspec` &mdash; small `@Value.Immutable` interfaces that describe the
  parameters of a parsed statement, independent of the grammar.
* `cli/cli/.../commands` &mdash; the `NessieCommand` implementations that actually talk to the
  Nessie API and print output.

1. **Add any new keyword token** to the lexer
   (`cli/grammar/src/main/congocc/nessie/nessie-cli-lexer.ccc`). Tokens are grouped and ordered by
   length:

   ```text
   TOKEN #Keyword
     : ...
     | <DIFF: "DIFF">
     | <FROM: "FROM">
     | <INTO: "INTO">
     ...
   ```

2. **Add the grammar production** in `cli/grammar/src/main/congocc/nessie/nessie-cli.ccc` and wire
   it into its parent statement. Named captures (`/from/=ExistingReference`) become accessors on
   the generated statement class; `setOptionalNextTokenTypes(...)` only drives auto-completion
   hints, it does not affect parsing:

   ```text
   ShowStatement
       : <SHOW>
       ( ShowLogStatement
       | ShowContentStatement
       | ShowReferenceStatement
       | ShowDiffStatement      // new alternative, one new leading token (DIFF)
       )
       ;

   ShowDiffStatement
       : <DIFF>
         [ <FROM> [ /fromType/=ReferenceType ] /from/=ExistingReference
           [ <AT> [ <TIMESTAMP> | <COMMIT> ] /fromAt/=TimestampOrCommit ] ]
         <TO> [ /toType/=ReferenceType ] /to/=ExistingReference
         [ <AT> [ <TIMESTAMP> | <COMMIT> ] /toAt/=TimestampOrCommit ]
       ;
   ```

3. **Declare a `CommandSpec`** (`cli/grammar/.../cmdspec/ShowDiffCommandSpec.java`) describing the
   statement's parameters, and register it in `CommandType`:

   ```java
   @Value.Immutable
   public interface ShowDiffCommandSpec extends CommandSpec, CatalogAware {
     @Override
     default CommandType commandType() {
       return CommandType.SHOW_DIFF;
     }

     @Nullable String getFromRef();
     @Nullable String getFromTimestampOrHash();
     String getToRef(); // mandatory, unlike getFromRef()
     @Nullable String getToTimestampOrHash();
   }
   ```

4. **Bridge the generated parser node to the spec** with an `INJECT` block in
   `nessie-cli-java.ccc`, using `stringValueOf("<capture name>")` to read named captures:

   ```text
   INJECT ShowDiffStatement : implements ShowDiffCommandSpec;
   INJECT ShowDiffStatement :
   import org.projectnessie.nessie.cli.cmdspec.*;
   {
     public static final List<TokenType> LEADING_TOKENS = List.of(TokenType.SHOW);

     @Override
     public String getFromRef() {
       return stringValueOf("from");
     }

     @Override
     public String getToRef() {
       return stringValueOf("to");
     }
     // ... remaining accessors follow the same pattern
   }
   ```

5. **Implement the command** (`cli/cli/.../commands/ShowDiffCommand.java`), typically extending
   `NessieListingCommand` for paged, `less`-style output, and register it in
   `CommandsFactory.COMMAND_FACTORIES`:

   ```java
   public class ShowDiffCommand extends NessieListingCommand<ShowDiffCommandSpec> {
     @Override
     protected Stream<String> executeListing(BaseNessieCli cli, ShowDiffCommandSpec spec)
         throws Exception {
       NessieApiV2 api = cli.mandatoryNessieApi();
       String fromRefName =
           spec.getFromRef() != null ? spec.getFromRef() : cli.getCurrentReference().getName();

       Stream<DiffEntry> diffs =
           api.getDiff().fromRefName(fromRefName).toRefName(spec.getToRef()).stream();
       return diffs.map(this::formatEntry); // "A key", "D key" or "M key", git-status style
     }
   }
   ```

   ```java
   // CommandsFactory.java
   COMMAND_FACTORIES.put(CommandType.SHOW_DIFF, ShowDiffCommand::new);
   ```

6. **Cover it with tests.** `cli/grammar/.../syntax/TestSyntax.java` pins the exact pretty-printed
   syntax for each production (useful as a regression check on the grammar itself), and
   `cli/cli/.../commands/TestShowDiff.java` exercises the command end to end against a real,
   in-memory Nessie server via `BaseTestCommand`/`NessieCliTester`.

7. **Document it**: add a `<Statement>.help.txt` resource under
   `cli/grammar/src/main/resources/org/projectnessie/nessie/cli/syntax/` (picked up by the CLI's
   own `HELP` command), add a `{% include %}` section to `site/in-dev/cli.md`, and add a bullet
   under `### New Features` in `CHANGELOG.md`.

None of this requires touching the `HELP` command, autocompletion, or the REPL dispatcher: those
are generic over `CommandType`/`CommandsFactory` and pick up any new command automatically once
it's registered.

### Development environments

Nessie's primary development environment is Linux. The code base can be built on macOS and Windows.
All tests, unit and integration tests, must run and successfully complete on Linux. Some tests
do not work on macOS and/or Windows. Primary reason is that Docker is not natively available on
those platforms and some integration tests run into issues. Another reason are obvious and
non-obvious platform differences.

TL;DR It is fine to build code on macOS and Windows, but the reference platform is Linux.

#### Running tests on macOS

In our CI we use Podman for macOS, initialized using the following sequence of commands,
which can be used locally as well.

```bash
# Install podman using Homebrew
brew install podman
# Initialize the default instance
podman machine init
# Start the podman machine
podman machine start
# Symlink `docker` to `podman` (rather a convenience)
ln -s /usr/local/bin/podman /usr/local/bin/docker
# Export the DOCKER_HOST with the location of the Unix socket
export DOCKER_HOST="unix://${HOME}/.local/share/containers/podman/machine/podman-machine-default/podman.sock"
```

The "Docker machine" is actually a virtual machine running Linux and therefore
CPU and memory are constrained. If you encounter issues when running integration tests
that use Docker, consider limiting the number of concurrent integration tests by setting /
using the system property `nessie.intTestParallelism` to a low value (1 or 2), the actual
value depends on your machine.

Testcontainers via Podman regularly fails to fetch information about the requested Docker
image. Unfortunately, there is no workaround, because the issue happens even if the images
are present locally. The error during integration tests looks like this:
```
caused by ... ContainerFetchException: Can't get Docker image: RemoteDockerImage...
caused by ... NoHttpResponseException: localhost:2375 failed to respond
```

#### Running tests on Windows & WSL2

Developing Nessie on Windows (not in WSL) is possible, but not supported. Since
testcontainers does not support Windows (not WSL), running a lot of important integration
tests that use Docker is not possible. Running those tests inside WSL2 _should_ work, but
has not been verified.

##### Windows line ending issue in `nessie-ui` repository

Nessie UI is in the [`projectnessie/nessie-ui`](https://github.com/projectnessie/nessie-ui/)
repository.

Windows uses a different line ending (CR LF) than Linux and macOS (LF). The _prettier_ tool
that we use in the `ui/` module for linting however expects LF even on Windows. This is an
inconvenience at the moment, meaning that you cannot run tests and checks on the Nessie UI
module.

It would be possible to work around the limitation by setting the following Git configuration
options and re-checkout Nessie. But this is neither tested nor supported. We use the approach
in CI though.

```bash
git chckout ca95c806f43f470b9f17e4cc9305c1cc0910e55d
git config core.autocrlf false
git config core.eol lf
git checkout main
```

#### Testing custom/newer Quarkus versions

Nessie releases use the Quarkus version defined in the `libs` version catalog using Gradle's `enforcedPlatform`
dependency constraint mechanism. This means that the Quarkus version used by default is fixed and the dependencies
defined by the Quarkus platform are enforced.

For testing purposes, it is possible to use a different Quarkus version by setting the `quarkus.custom.version`
system property.
It is also possible to not enforce the Quarkus platform versions, i.e. using Gradle's `platform` dependency
constraint mechanism, by setting the `quarkus.custom.noEnforcePlatform` system property to `true`.

Example, to test against a pre-release Quarkus 3.28.0.CR1 version:
```bash
./gradlew -Dquarkus.custom.version=3.28.0.CR1 -Dquarkus.custom.noEnforcedPlatform=true test
./gradlew -Dquarkus.custom.version=3.28.0.CR1 -Dquarkus.custom.noEnforcedPlatform=true intTest
```

### Style guide

Changes must adhere to the style guide and this will be verified by the continuous integration build.

* Java code style is [Google style](https://google.github.io/styleguide/javaguide.html).
* Kotlin code style is [ktfmt w/ Google style](https://github.com/facebookincubator/ktfmt#ktfmt-vs-ktlint-vs-intellij).
* Scala code style is [scalafmt](https://scalameta.org/scalafmt/).
* Python adheres to the pep8 standard.

Java and Scala code style is checked by [Spotless](https://github.com/diffplug/spotless)
with [google-java-format](https://github.com/google/google-java-format) and
[scalafmt](https://scalameta.org/scalafmt/) during build.

Python code style is checked by flake8/black.

#### Automatically fixing code style issues

Java, Scala and Kotlin code style issues can be fixed from the command line using
`./gradlew spotlessApply`.

Python code style issues can be fixed from the command line using
```bash
cd python/

[ ! -d venv/ ] && virtualenv venv
. venv/bin/activate
pip install -U -r requirements_lint.txt
 
black pynessie tests
```

#### Configuring the Code Formatter for Intellij IDEA and Eclipse

Follow the instructions for [Eclipse](https://github.com/google/google-java-format#eclipse) or
[IntelliJ](https://github.com/google/google-java-format#intellij-android-studio-and-other-jetbrains-ides),
note the required manual actions for IntelliJ.

#### Code coverage

Code coverage is measured using jacoco plus codecov.

### AI-assisted contributions

Using AI tools to write code, tests or documentation is fine. But a human must be the author of the
pull request, understand the change, and stand behind it.

We do not accept pull requests that are created, submitted or maintained by an AI agent without a
human in the loop. In particular:

* Do not use agents to pick open issues, generate fixes and open pull requests in bulk. Contribute
  because you use Nessie or care about a specific problem, not to work through the issue backlog.
* Review and understand every change yourself before opening a pull request. Pull requests that
  state they have not been reviewed by a human will be closed.
* Explain in the pull request description, in your own words, which problem the change solves and
  who runs into it. A short paragraph is enough.
* Answer review comments yourself. Unattended, agent-generated replies to reviewers are not a
  substitute for the author's own answers.
* If you do not have write access to the repository, mention in the pull request description if AI
  tools were used substantially, and which ones.
* Before working on an existing issue, leave a comment on that issue. The issue may be stale,
  already being worked on, or need a different approach.
* Do not update open pull requests just to keep them current with `main`, whether by rebasing,
  merging or force-pushing. Pull requests do not need to be up to date to be merged. Push only to
  address review feedback, fix CI failures or merge conflicts, or when a maintainer asks. Every
  push re-runs CI and notifies reviewers.

Maintainers may close pull requests that do not follow these rules without a detailed review.
Maintainers may also close technically correct pull requests when the problem is not worth the
added code and maintenance.

### Open pull request limit

Review bandwidth is limited. Contributors without write access to the repository cannot have more
than three open pull requests at a time, including draft pull requests. GitHub blocks opening new
pull requests beyond that limit. Please close or finish existing pull requests before opening new
ones.

### Submitting a pull request

Upon submission of a pull request you will be asked to sign our contributor license agreement.
Anyone can take part in the review process and once the community is happy and the build actions are passing a Pull Request will be merged. Support 
must be unanimous for a change to be merged.

### Reporting security issues

Please see our [Security Policy](SECURITY.md)
