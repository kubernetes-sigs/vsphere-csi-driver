# Troubleshooting

For automatic heap, goroutine, and allocation profiles at high Go memory usage,
see [Memory threshold profiles and log bundle extraction](profile-logger.md).

vSphere CSI Driver supports 2 levels of logging

- PRODUCTION where all INFO/ERROR logs are logged
- DEVELOPMENT where all INFO/ERROR/DEBUG logs are logged

The default log level for all the CSI flavors is PRODUCTION. To be able to examine problems related to your environment, modify the log level for the vSphere CSI driver from PRODUCTION to DEVELOPMENT.

**NOTE**: PRODUCTION/DEVELOPMENT log level is available in 2.0 release. For prior releases, use the argument "--v" to change the log level.

## Procedure to change log level

- To examine the vSphere CSI controller related issues, update the log level for the vsphere-csi-controller and vsphere-syncer containers.
  - Open the YAML file used for the deployment of vSphere CSI controller and find the LOGGER_LEVEL option in the container's arguments.
  - Update the logger for this option from PRODUCTION to DEVELOPMENT which will give debug logs too.
  - Run the kubectl apply command to reload the pods with new configuration.

    ``` sh
    kubectl apply -f vsphere-csi-controller-deployment.yaml
    ```

- Also update the log level for vsphere-csi-node daemon set
  - Open the YAML file used for the vSphere CSI daemonset and find the LOGGER_LEVEL option in the container's arguments.
  - Update the logger for this option from PRODUCTION to DEVELOPMENT which will give debug logs too.
  - Run the kubectl apply command to reload the daemonset with new configuration.

    ``` sh
    kubectl apply -f vsphere-csi-node-ds.yaml
    ```

## Procedure to view the logs

``` sh
kubectl logs -f <pod-name> -c <container-name> -n <namespace>

<pod-name> is the name of CSI controller pod
<container-name> is the name of the container - one of: [csi-provisioner csi-attacher csi-resizer vsphere-csi-controller liveness-probe vsphere-syncer]
<namespace> is where the CSI driver is deployed
```

## Guest cluster NFS volumes: "mount.nfs: access denied by server"

For guest cluster NFS volumes (the `guest-nfs-volume` feature state), the `vsphere-csi-controller` container mounts the
NFS export itself to create and delete each volume's directory. If a PVC stays `Pending` with an event like

``` text
failed to mount nfs server: ... mount.nfs: access denied by server while mounting <server>:/<share>
```

the message can come from the container instead of the NFS server. A container that is not allowed to mount makes
`mount.nfs` report the same text, and the server then logs no mount request from the cluster.

1. Check the controller container's security settings. It must run as root with the `SYS_ADMIN` capability and an
   unconfined AppArmor profile (it is not privileged):

   ``` sh
   kubectl get deployment vsphere-csi-controller -n vmware-system-csi \
     -o jsonpath='{.spec.template.spec.containers[?(@.name=="vsphere-csi-controller")].securityContext}'
   ```

   `"appArmorProfile":{"type":"Unconfined"}` must be present. Root with `SYS_ADMIN` under the runtime's default AppArmor
   profile has been observed to fail every mount, with no `apparmor="DENIED"` line in the node's `dmesg` or audit log.
2. If it is missing, use a driver manifest that sets it (the guest `pvcsi.yaml` for Kubernetes 1.34 and later does).
   A guest cluster whose CSI package is managed by the Supervisor reverts a manual edit of the Deployment unless the
   package's reconciler is paused.
3. If the profile is unconfined, look at the export rules and the network path from the controller pod to the
   NFS server.
