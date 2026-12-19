# SemperVigil Documentation

> **Current runtime notes:** see [CURRENT_CONTEXT.md](CURRENT_CONTEXT.md) before troubleshooting or starting a new chat.

This public source checkout ships generic configuration and examples. Provide deployment-specific values and credentials outside the repository. Deployment builds are managed in Forgejo.

Optional observability assets are versioned in `ops/grafana/`.
They are included for environments that already run Grafana-compatible tooling, but Grafana is not a SemperVigil runtime dependency.

- [Overview](README.md)
- [Build Pipeline (Stable)](BUILD_PIPELINE.md)
- [Change Control Log](CHANGE_CONTROL.md)
- [Admin UI](ADMIN_UI.md)
- [Platform data flow](../admin-web/src/PlatformWorkflow.tsx), rendered in the Admin workspace under **Documentation**
- [Pipelines](PIPELINES.md)
- [Architecture](ARCHITECTURE.md)
- [Data Model](DATA_MODEL.md)
- [Settings UI Model](SETTINGS_UI_MODEL.md)
