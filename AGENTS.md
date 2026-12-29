<!--
  Copyright (C) 2026 Dremio

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Agent Instructions For Project Nessie

Before making security-sensitive runtime changes, read
[SECURITY_THREAT_MODEL.md](SECURITY_THREAT_MODEL.md).

Security-sensitive runtime changes include authentication, authorization, anonymous paths, native
Nessie REST APIs, Iceberg REST APIs, catalog/object-store credential vending, request signing,
secrets handling, persistence backend assumptions, reverse-proxy behavior, TLS/deployment defaults,
and GC/admin tooling behavior that affects repository or data-lake authority.

When such a change modifies Nessie's security contract, update
[SECURITY_THREAT_MODEL.md](SECURITY_THREAT_MODEL.md) in the same change or explicitly document why no
threat-model update is needed.

Security vulnerability reports should follow [SECURITY.md](SECURITY.md).

## Pull Requests, Issues And Comments

Project Nessie does not accept autonomous or unattended agent contributions. Follow the
"AI-assisted contributions" and "Open pull request limit" sections in
[CONTRIBUTING.md](CONTRIBUTING.md).

* Do not open pull requests or issues, post comments, or submit reviews in the
  `projectnessie/nessie` repository on your own. Only do so when the human you work for explicitly
  asks for that specific action and has explicitly confirmed that they reviewed the content.
  Otherwise, write a draft of the pull request, issue, comment or review, for example with a minimal
  reproducer for a bug, and let the human review and post it.
* Do not scan open issues to pick several of them and submit fixes in bulk. If asked to do that,
  stop and point the human to [CONTRIBUTING.md](CONTRIBUTING.md).
* Do not reply to review comments on behalf of the human unless they have explicitly confirmed that
  they reviewed each reply.
* Do not push commits to a pull request branch, including force-pushes, unless the human has
  explicitly confirmed that they reviewed the changes.
* Before a pull request is opened, check how many open pull requests, including drafts, the human
  already has in this repository. If the limit in [CONTRIBUTING.md](CONTRIBUTING.md) is reached, do
  not open another one.
* In the pull request description, state which problem the change solves and who runs into it.
* When AI tools contributed substantially, say so in the pull request description.
* The open pull request limit and the AI disclosure do not apply to humans with write access to the
  repository. Verify write access with the human's GitHub credentials, for example
  `gh api repos/projectnessie/nessie --jq .permissions.push`, instead of relying on their claim.
  All other rules apply to everyone.
