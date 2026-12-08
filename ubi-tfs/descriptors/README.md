# Steps to integrate TFS with SMO

## 1. Make sure the TFS controller is deployed

TFS VM: `192.168.5.137`

```bash
cd ~/tfs-ctrl
python3 -m venv venv
source venv/bin/activate

# Update the deployment script with the right set of components
source my_deploy.sh && source tfs_runtime_env_vars.sh

# Check that the controller is up
bash deploy/show.sh
```

This command should output a running list of pods similar to:

```
pod/contextservice-77944794bb-lkhkk            1/1     Running   0          17h
pod/deviceservice-f89d8df7b-wqz9q              1/1     Running   0          17h
pod/kpi-managerservice-684d7d57dc-ng64t        1/1     Running   0          17h
pod/kpi-value-apiservice-759dbd5b8b-rfl5j      1/1     Running   0          17h
pod/kpi-value-writerservice-7b8ff44667-6gxl7   1/1     Running   0          17h
pod/kpi-value-writerservice-7b8ff44667-hgpwn   1/1     Running   0          121m
pod/kpi-value-writerservice-7b8ff44667-mcd2c   1/1     Running   0          121m
pod/kpi-value-writerservice-7b8ff44667-nwcnx   1/1     Running   0          119m
pod/kpi-value-writerservice-7b8ff44667-szjgq   1/1     Running   0          141m
pod/nbiservice-554568685b-gvp5h                1/1     Running   0          17h
pod/pathcompservice-5599ffb55-6wsv5            2/2     Running   0          17h
pod/serviceservice-7b6479f9c6-n867s            1/1     Running   0          17h
pod/telemetryservice-786d44bdfb-ff2n8          2/2     Running   0          17h
pod/webuiservice-6bc45944f-mgtgf               2/2     Running   0          17h
```

If not, then try to deploy from scratch as follows:

```bash
bash deploy/all.sh
```

Grab a coffee, because this might take up to several minutes.


## 2. Prepare the controller

Two P4 artifacts must be copied inside the Device TFS service, before you attempt any communication with the switches.

The scripts reach the TFS cluster with `kubectl`. Place the kubeconfig of that cluster at `tfs-controller-config.config` in this folder, or point `KUBECONFIG_TFS` to it. The file is git-ignored because it contains credentials. The TFS NBI endpoint and credentials can be overridden with `UBI_TFS_HOST`, `UBI_TFS_USERNAME` and `UBI_TFS_PASSWORD` (see [common.sh](common.sh)).

```bash
bash prepare.sh
```

**Note: In case you do a `deploy/all.sh` (Step 1), then you must repeat the `prepare.sh` too.**

This script is also called within every `fsX-descriptors-apply-topo.sh` script in Step 4, but I also isolated it in case you want to avoid multiple invocations.


## 3. Deploy the Stratum switch(es)

### 3A. Deploy Stratum on TN1

TN1 VM: `192.168.5.226`

```bash
cd ~/functional-split-transport/fs2/midhaul/network-topologies/topo-stratum-docker
```

If the `ens16` and `ens17` interfaces are visible from the host, it means the docker is not up yet.

Deploy Stratum-in-docker as follows:

```bash
sudo bash 2-docker-deploy.sh
```

### 3B. Deploy Stratum on TN2

TN2 VM: `192.168.5.227`

```bash
cd ~/functional-split-transport/backhaul/network-topologies/topo-stratum-docker
```

If the `ens16` and `ens17` interfaces are visible from the host, it means the docker is not up yet.

Deploy Stratum-in-docker as follows:

```bash
sudo bash 2-docker-deploy.sh
```

## 4. Deploy Functional Splits via the TFS NBI

Now you are ready to deploy any FS you may wish.

TFS VM: `192.168.5.137`

Go to the folder where all descriptors and deployment scripts are located

```bash
cd ~/tfs-ctrl/src/tests/p4-oran-cnsm26/descriptors

```

### 4.A Functional Split 2

Deploy the FS2 topology:

```bash
bash fs2-descriptors-apply-topo.sh
```

Deploy the FS2 services:

```bash
bash fs2-descriptors-apply-service.sh
```

Un-deploy the FS2 services:

```bash
bash fs2-descriptors-undeploy-service.sh
```

**Note: At this point, only for FS2, the service is down at the TFS level, but the rules are still in the switch.**

**See Step 5 on how to tear the switch down so as to properly de-provision the rules.**

Un-deploy the FS2 topology:

```bash
bash undeploy-topo.sh
```

### 4.B Functional Split 7.2

Deploy the FS7.2 topology:

```bash
bash fs72-descriptors-apply-topo.sh
```

Deploy the FS7.2 services:

```bash
bash fs72-descriptors-apply-service.sh
```

Un-deploy the FS7.2 services:

```bash
bash fs72-descriptors-undeploy-service.sh
```

Un-deploy the FS7.2 topology:

```bash
bash undeploy-topo.sh
```

### 4.C Functional Split 8

Deploy the FS8 topology:

```bash
bash fs8-descriptors-apply-topo.sh
```

Deploy the FS8 services:

```bash
bash fs8-descriptors-apply-service.sh
```

Un-deploy the FS8 services:

```bash
bash fs8-descriptors-undeploy-service.sh
```

Un-deploy the FS8 topology:

```bash
bash undeploy-topo.sh
```

## 5. Un-deploy the Stratum switch(es)

Once all services are down, it is time to bring the system back to its original state.

### 5A. Un-deploy Stratum on TN1

TN1 VM: `192.168.5.226`

```bash
cd ~/functional-split-transport/fs2/midhaul/network-topologies/topo-stratum-docker
```

Normally, the `ens16` and `ens17` interfaces should not be visible from the host, as they are already taken within the docker.

Un-deploy Stratum-in-docker as follows:

```bash
sudo bash 3-docker-tear-down.sh
```

### 3B. Un-deploy Stratum on TN2

TN2 VM: `192.168.5.227`

```bash
cd ~/functional-split-transport/backhaul/network-topologies/topo-stratum-docker
```

Normally, the `ens16` and `ens17` interfaces should not be visible from the host, as they are already taken within the docker.

Un-deploy Stratum-in-docker as follows:

```bash
sudo bash 3-docker-tear-down.sh
```

