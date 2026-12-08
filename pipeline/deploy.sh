#!/bin/bash

# Copyright 2023 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set +x

# These scripts write credentials (testbed passwords, kubeconfig) to files that the CI system passes
# between stages. secure_file makes a file owner-only before anything is written to it. The umask
# applies only to creating it, and chmod covers a file an earlier job left behind with a looser
# mode, which writing to it would not change. Existing content is kept.
secure_file() {
	( umask 077 && touch "$1" ) && chmod 600 "$1"
}

if [[ -z "${VSPHERE_CSI_CONTROLLER_IMAGE}" ]]
then
	echo "Env variable unset: VSPHERE_CSI_CONTROLLER_IMAGE."
	exit 1
fi

if [[ -z "${VSPHERE_SYNCER_IMAGE}" ]]
then
	echo "Env variable unset: VSPHERE_SYNCER_IMAGE."
	exit 1
fi

# Borrow a testbed from CSI Testbed Pool Svc.
if  ! testbed=$(curl -X 'PUT'  "$TESTBED_POOL_SERVICE_ENDPOINT/v1/pool/$TESTBED_POOL_ID/borrowTestbed"  -H 'accept: application/json' -u "$CNS_MANAGER_USERNAME:$CNS_MANAGER_PASSWORD"); then
    echo "Unable to borrow a testbed"
	exit 1
else
    # borrowTestbed API succeed
    echo "Got a testbed from testbed pool service"
fi

# Get TESTBED_ID
testbedId=$(echo "$testbed" | jq '.id' | tr -d '"')
if [ -z "${testbedId}" ] 
then
	echo "testbedId is empty"
	exit 1
fi

# Store the testbed ID.
echo "TESTBED_ID=$testbedId" >> build.env

# Extract VC IP from borrow testbed API Response.
if ! vcIp=$(echo "$testbed" | jq '.vcIp'|tr -d '"');
then
	echo "Error getting the vcIp."
	exit 1
fi

# Extract External Gateway VM IP from borrow testbed API Response.
if ! externalVMGatewayIp=$(echo "$testbed" | jq '.externalVMGatewayIp'|tr -d '"');
then
	echo "Error getting the externalVMGatewayIp."
	exit 1
fi


# Extract VC root password from borrow testbed API Response.
if ! vcRootPassword=$(echo "$testbed" | jq '.vcRootPassword'|tr -d '"');
then
	echo "Error getting the vcRootPassword."
	exit 1
fi

# Extract VC username from borrow testbed API Response.
if ! vimUsername=$(echo "$testbed" | jq '.vimUsername'|tr -d '"');
then
	echo "Error getting the vimUsername."
	exit 1
fi

# Extract VC Admin password from borrow testbed API Response.
if ! vimPassword=$(echo "$testbed" | jq '.vimPassword'|tr -d '"');
then
	echo "Error getting the vimPassword."
	exit 1
fi

# Print all the values into Console.
echo "VSPHERE_CSI_CONTROLLER_IMAGE = $VSPHERE_CSI_CONTROLLER_IMAGE"
echo "VSPHERE_SYNCER_IMAGE = $VSPHERE_SYNCER_IMAGE"

# Store all the values into Artifacts.
secure_file ./env.json
{ echo "TESTBED_ID=$testbedId"; echo "vcIp=$vcIp"; echo "vcRootPassword=$vcRootPassword"; echo "vimPassword=$vimPassword"; echo "vimUsername=$vimUsername"; echo "externalVMGatewayIp=$externalVMGatewayIp";} >> ./env.json

SV_KUBECONFIG=/tmp/$$

secure_file "$SV_KUBECONFIG"
echo "$testbed" | jq '.kubeConfig'|tr -d '"'|base64 -d > $SV_KUBECONFIG

export KUBECONFIG=$SV_KUBECONFIG

secure_file ./sv_kubeconfig_content.yaml
echo "sv_kubeconfig_content=$(cat $SV_KUBECONFIG)" > ./sv_kubeconfig_content.yaml

# Pod status on testbed before patching the CSI Images
kubectl get pods -n vmware-system-csi

kubectl set env deployment/vsphere-csi-controller -n vmware-system-csi --containers=vsphere-syncer FULL_SYNC_INTERVAL_MINUTES=2 VOLUME_HEALTH_INTERVAL_MINUTES=2
kubectl set image deployment/vsphere-csi-controller -n vmware-system-csi vsphere-syncer="$VSPHERE_SYNCER_IMAGE" vsphere-csi-controller="$VSPHERE_CSI_CONTROLLER_IMAGE"
kubectl set image deployment/vsphere-csi-webhook -n vmware-system-csi vsphere-webhook="$VSPHERE_SYNCER_IMAGE"

# Sleep for 60 seconds so that k8s can act on the applied changes.
echo "Sleeping for 60 seconds..."
sleep 60

# Wait for 2 mins for the CSI deployment to be ready.
if ! kubectl rollout status deployment/vsphere-csi-controller -n vmware-system-csi --timeout=120s;
then
    echo "CSI deployment is not ready within 120s."
    exit 1
fi

# Pod status on testbed after patching the CSI Images
kubectl get pods -n vmware-system-csi

echo "Successfully patched the CSI images."
