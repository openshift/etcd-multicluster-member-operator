# Release `etcd --version` captures (#15)

Each `<release>.<arch>.version` file is the verbatim standard output of
`etcd --version`, run from the etcd operand image of one OpenShift release
payload on `linux/<arch>`. The #15 integrated review captured the files
(seven releases × amd64/arm64) and copied them here byte for byte. Nothing
was edited, reformatted or trimmed. Each ends with the binary's own
trailing newline.

| File stem | etcd | Git SHA   | Go          |
|-----------|------|-----------|-------------|
| 4.20.46   | 3.5.26 | c0b266d1e | go1.24.13 |
| 4.20.49   | 3.5.26 | ededd4b7d | go1.24.13 |
| 4.22.22   | 3.6.13 | e822bc183 | go1.25.14 |
| 4.22.25   | 3.6.16 | 17e2f911f | go1.26.10 |
| 4.22.27   | 3.6.16 | 31cc5faa7 | go1.26.10 |
| 5.0.4     | 3.6.16 | bf7b78cc7 | go1.26.10 |
| 5.0.6     | 3.6.16 | ac7f86271 | go1.26.10 |

These captures are frozen sample text. Tests read only their shape: the
version line and the `Go OS/Arch: ` platform line. No test resolves an
image reference, contacts a registry or reads anything outside this
module. The control operator keeps its own copy of the same files
(`internal/controller/testdata/etcd-version/`), because each module must
build and test when checked out alone.
