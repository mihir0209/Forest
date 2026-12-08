# Legacy gateway Kubernetes manifests

These manifests are retained from 9Router gateway deployment. They include multiple replicas, autoscaling and gateway health probes; **they do not implement the documented Forest single-master deployment**. Do not apply them unchanged as a Forest cluster recipe.

Use the [Forest master deployment guide](../master-deployment.md) and [Docker guide](../../DOCKER.md). The master needs one ownership-holding Rust process, PostgreSQL, persistent key/data material, `/ready`, correct public origins, HTTPS and worker WebSocket upgrades. A rolling replacement must not overlap live masters against the same authority.

The files remain available for a future deliberate orchestration migration. Review their replica counts, update strategy, probes, image provenance, secrets, persistence and ingress before proposing that migration. This documentation change does not modify or validate those manifests, resource sizing or availability claims.
