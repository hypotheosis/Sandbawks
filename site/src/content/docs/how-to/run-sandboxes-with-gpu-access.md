---
title: Run sandboxes with GPU access
description: Give sandboxes a node's NVIDIA GPU with the NVIDIA container runtime, let them use the node's spare CPU and memory, and keep their files across pauses.
slug: how-to/run-sandboxes-with-gpu-access
head:
  - tag: title
    content: Run sandboxes with GPU access · Sandbawks docs
tableOfContents: true
---

This guide shows you how to give sandboxes a node's NVIDIA GPU, and how to let
them use the CPU and memory the node has spare instead of a fixed share. You run
these sandboxes with the NVIDIA container runtime instead of gVisor, so they
pause and resume in the `Filesystem` persistence mode.

:::caution
These sandboxes run as ordinary containers on the node's kernel, not in gVisor's
user-space kernel. They are still unprivileged containers behind the egress
NetworkPolicy, but a kernel exploit inside one can reach the node. Run them only
for workloads you trust to that level.
:::

## Before you begin

- An NVIDIA GPU node with the NVIDIA driver and the
  [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html)
  installed, and a RuntimeClass whose handler runs the NVIDIA container runtime.
  k3s registers a `nvidia` handler and RuntimeClass when it finds the toolkit;
  other clusters usually get one from the NVIDIA GPU Operator.
- A StorageClass that provisions volumes dynamically, for the sandboxes' PVCs.

Find the RuntimeClass and its handler, and check that the GPU nodes report the
handler:

```sh
kubectl get runtimeclass -o custom-columns=NAME:.metadata.name,HANDLER:.handler
kubectl get node <gpu-node> -o jsonpath='{.status.runtimeHandlers[*].name}'
```

## Make the node accept these sandboxes

The node DaemonSet labels a node `sandbawks.dev/envd-staged` only when the node
reports the runtime handler it waits for, and sandbox Pods schedule only on
labeled nodes. By default it waits for gVisor's `runsc` handler. If your GPU nodes
also have gVisor installed, there's nothing to change. If they don't, set
`node.runtimeHandler` to the NVIDIA handler in your Helm values:

```yaml
node:
  runtimeHandler: nvidia
```

Check that the GPU nodes have the label:

```sh
kubectl get nodes -L sandbawks.dev/envd-staged
```

## Keep memory for the node

When sandboxes can grow past what they reserve (see the template below), keep
memory aside for the node's own processes and let the kubelet evict a sandbox
before the kernel's out-of-memory killer picks a process.

:::caution
Memory above a sandbox's request is best-effort. A Pod whose limit is above its
request has the Burstable QoS class, and the further its usage is above its
request, the earlier the kubelet evicts it and the kernel's out-of-memory killer
picks it when the node runs short. That can happen at any usage below
`memoryLimit`. An evicted or OOM-killed sandbox restarts from its volumes with no
running processes, and it can be evicted again; Sandbawks doesn't cap these
restarts yet ([#110](https://github.com/hypotheosis/Sandbawks/issues/110)).
Set `memory` to the working set the sandbox needs to keep, and treat
`memoryLimit` as headroom.
::: Set the kubelet's
`system-reserved` and `eviction-hard` options. On k3s, put them in
`/etc/rancher/k3s/config.yaml` and restart k3s:

```yaml
kubelet-arg:
  - "system-reserved=memory=4Gi"
  - "eviction-hard=memory.available<2Gi,nodefs.available<10%,imagefs.available<15%"
```

Choose the values for your node: reserve what its other workloads use.

## Create a GPU template

Build a sandbox image that asks the NVIDIA runtime for the GPU:

```dockerfile
FROM python:3.12-slim-bookworm
RUN useradd -m -u 1000 -s /bin/bash user
ENV NVIDIA_VISIBLE_DEVICES=all \
    NVIDIA_DRIVER_CAPABILITIES=compute,utility
```

Then create a `SandboxTemplate` that uses the NVIDIA RuntimeClass and the
`Filesystem` persistence mode:

```yaml
apiVersion: sandbawks.dev/v1alpha1
kind: SandboxTemplate
metadata:
  name: gpu
  namespace: team-acme
spec:
  image: registry.example.com/sandboxes/gpu:1
  defaultRuntimeClass: nvidia
  defaultUser: user
  defaultTimeoutSeconds: 3600
  persistenceMode: Filesystem
  defaultResources:
    cpu: "1"
    cpuLimit: none
    memory: 8Gi
    memoryLimit: 24Gi
  securityContext:
    fsGroup: 1000
  volumeClaimTemplates:
    - metadata:
        name: home
        annotations:
          sandbawks.dev/mount-path: /home/user
          sandbawks.dev/populate-from: /etc/skel
      spec:
        storage: 20Gi
```

```sh
kubectl apply -f gpu.yaml
```

- `defaultRuntimeClass`: the NVIDIA RuntimeClass you found earlier.
- `persistenceMode: Filesystem`: required to pause. The `Snapshot` mode checkpoints
  the sandbox's memory with `runsc checkpoint`, which only works under gVisor. The
  API gateway rejects `Snapshot` only on Kata runtime classes, so set the mode
  explicitly.
- `cpu` and `memory`: what the scheduler reserves for each sandbox. `memory` is
  the only memory the sandbox can count on, so set it to the steady-state working
  set (a loaded model, a build's peak), not a token amount.
- `cpuLimit: none`: the sandbox can use every core on the node that's free. CPU
  above the request is only throttled when the node is busy, never reclaimed.
- `memoryLimit`: how far the sandbox's memory can grow, as best-effort headroom.
  `none` removes the limit; a quantity keeps one runaway sandbox from taking the
  whole node. A `memoryLimit` that differs from `memory` is accepted only on a
  non-gVisor runtime class in `Filesystem` persistence, and no limit can be lower
  than its request: the API gateway rejects other combinations with
  `invalid_resource_limits`, and the controller fails a `Sandbox` you apply
  directly.
- `volumeClaimTemplates`: `/home/user` on a PVC, seeded from the image's
  `/etc/skel`, is what survives a pause. Leave it out if the sandboxes don't need
  to keep files.

The GPU isn't reserved per sandbox: every sandbox from this template, and any
other process on the node, shares it and its memory.

## Check the GPU in a sandbox

Create a sandbox from the template with your E2B SDK and run `nvidia-smi`:

```python
from e2b import Sandbox

sbx = Sandbox.create(template="gpu")
print(sbx.commands.run("nvidia-smi -L").stdout)
```

The output lists the node's GPUs. Inside the sandbox, `nproc` and `free` report
the whole node, not the sandbox's limits: a container without gVisor sees the
node's `/proc`.

## See also

- [Keep sandbox files on persistent volumes](/how-to/keep-sandbox-files-on-persistent-volumes/)
  — volume claim templates, seeding and retention.
- [Run sandboxes on a dedicated node pool](/how-to/run-sandboxes-on-a-dedicated-node-pool/)
  — keep GPU sandboxes on GPU nodes.
- [SandboxTemplate reference](/reference/custom-resources/sandboxtemplate/) —
  `cpuLimit` and `memoryLimit`.
