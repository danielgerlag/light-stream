# Vendored TLA+ tools

`tla2tools-ee917f6.jar` is the unmodified official TLA+ tools JAR used to check
these models. Git preserves these bytes with the models; bootstrapping no longer
depends on the replaceable upstream `v1.8.0` rolling-release asset.

- Upstream: https://github.com/tlaplus/tlaplus
- Build revision: `ee917f66ce5cd75fe18845f5fdd9aa0dbdf41e9c`
- Build timestamp from the JAR manifest: `2026-12-06T05:30:05.2Z`
- Original release asset ID: `839645666` (provenance only, not a download source)
- Size: 4,515,616 bytes
- SHA-256: `28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b`

The runner copies this artifact to an external cache and verifies its SHA-256
before execution, including on cache hits. An upstream asset replacement cannot
change the tool used by an existing checkout. Updating TLC requires an explicit
replacement of the vendored artifact, checksum, revision, and recorded results.

The upstream MIT license from this build revision is included in `LICENSE`.
The unmodified JAR also retains its bundled third-party licenses and notices,
including `License.txt`, `META-INF/LICENSE.md`, `CommonsMath-LICENSE.txt`,
`CommonsMath-NOTICE.txt`, and `jline-LICENSE.txt`.
