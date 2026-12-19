## Docker and Artifactory

Use this route when publication is authorized and the testbed can pull from the selected repository. It avoids changing controller placement. A developer's Docker login and the nodes' registry access are separate checks.

1. Verify Docker is running with `docker version`. Use the organization's service portal to locate **Artifactory VCF**. In **Set Me Up → Docker**, select the authorized development repository. The original notes used `cns-docker-dev-local`. Confirm the current registry, repository path and your own project prefix.
2. Use the existing Docker credential helper or complete the portal's token setup locally. If login is required, use Docker's interactive login outside the transcript or an approved credential provider with `--password-stdin`. Keep tokens, Docker configuration and login output out of the skill and reports. The VC root password is for the appliance only.
3. List local tags with `docker image ls`. Verify `SOURCE` is the intended build. Set `DESTINATION` to the confirmed registry and repository prefix, `COMPONENT` to the selected image and `TAG` to a fresh revision-specific tag. Check that publication is in scope. Never overwrite an existing shared tag.

```sh
IMAGE="${DESTINATION:?}/${COMPONENT:?}:${TAG:?}"
docker image inspect "$SOURCE" --format '{{.Os}}/{{.Architecture}} {{.Id}}'
docker tag "$SOURCE" "$IMAGE"
docker push "$IMAGE"
```

Record the published digest. Confirm node-side DNS, trust and pull permissions through the supported lab configuration. Use the exact image reference in the deployment procedure. Check pod events and the running image identity. If a push times out, verify whether the tag already exists and matches before retrying. On pull failure, capture the reason and restore the workload before changing methods. Report any published artifact retained under the repository's lifecycle policy.
