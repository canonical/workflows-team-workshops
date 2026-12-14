# Juju and Ops reference notes

This file is a short workshop reference, not a replacement for the official documentation.

## Juju models and applications

A Juju model is an isolated deployment space managed by a controller. Applications are deployed into a model, and Juju tracks their units, workload status, configuration, relations, and resources. Use a separate model for a workshop so it can be cleaned up without affecting unrelated applications.

Useful commands:

- `juju status` displays applications, units, and their workload/agent status.
- `juju deploy <charm>` deploys an application from a charm.
- `juju config <application>` reads or changes charm configuration.
- `juju add-secret` creates a Juju-managed secret.
- `juju grant-secret <secret> <application>` grants an application access to a secret.
- `juju destroy-model <model>` removes a model and its applications.

## Ops framework

The Ops framework is the Python framework for writing Juju charms. A charm derives from `ops.CharmBase` and observes Juju events such as `install`, `start`, `config_changed`, relation events, and Pebble events.

A charm should react to Juju events and converge the workload toward the desired state. Avoid using a hook as a long-running application process. Prefer idempotent reconciliation methods that can safely run more than once.

## Statuses

- `ActiveStatus`: the workload is operational.
- `WaitingStatus`: progress depends on an external condition or another component.
- `BlockedStatus`: an operator action is required, such as fixing invalid configuration.
- `MaintenanceStatus`: the charm is performing an operation.

Choose statuses that explain what the operator needs to know. Do not report a transient network timeout as a permanent configuration failure.
