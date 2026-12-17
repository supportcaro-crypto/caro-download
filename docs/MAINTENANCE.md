# Caro Download — maintenance guide

## Layout
- `server.js`, `package.json`: server and package files.
- `Dockerfile`, `Dockerfile.txt`, `packages.txt`: deployment-related files.
- `STApp (1).apk`: tracked APK artifact.

## Cleanup policy
The two Dockerfile paths have different Git blob hashes. Keep both until deployment references are checked. Preserve existing download URLs; consider release assets for future APK distribution.
