REGISTRY ?= gcr.io/cloud-provider-vsphere

# Exported so the login recipe reads the credentials from the shell environment
# instead of having make expand (and echo) them into the command line.
export DOCKER_USERNAME DOCKER_PASSWORD

# The registry host to log in to, taken from the first path element of REGISTRY. Images are pushed to
# $(REGISTRY), so logging in without a host would authenticate against Docker Hub instead and a push
# to a private registry would fail. The first element is a host only if it holds a '.' or ':' or is
# localhost (the same rule Docker applies); otherwise REGISTRY is a Docker Hub namespace and the
# default login is the right one.
REGISTRY_HOST := $(firstword $(subst /, ,$(REGISTRY)))
LOGIN_SERVER := $(if $(or $(findstring .,$(REGISTRY_HOST)),$(findstring :,$(REGISTRY_HOST)),$(filter localhost,$(REGISTRY_HOST))),$(REGISTRY_HOST))

.PHONY: login-to-image-registry
login-to-image-registry:
# Push images to a gcr.io registry.
ifneq (,$(findstring gcr.io,$(REGISTRY))) # begin gcr.io
# Log into the registry with a gcr.io JSON key file.
ifneq (,$(strip $(GCR_KEY_FILE))) # begin gcr.io-key
	@echo "logging into gcr.io registry with key file"
	docker login -u _json_key --password-stdin https://gcr.io <"$(GCR_KEY_FILE)"
# Log into the registry with a Docker gcloud auth helper.
else # end gcr.io-key / begin gcr.io-gcloud
	@command -v gcloud >/dev/null 2>&1 || \
	  { echo 'gcloud auth helper unavailable' 1>&2; exit 1; }
	@grep -F 'gcr.io": "gcloud"' "$(HOME)/.docker/config.json" >/dev/null 2>&1 || \
	  { gcloud auth configure-docker --quiet || \
	    { echo 'gcloud helper registration failed' 1>&2; exit 1; }; }
	@echo "logging into gcr.io registry with gcloud auth helper"
endif # end gcr.io-gcloud / end gcr.io
# Push images to a Docker registry.
else # begin docker
# Log into the registry with a Docker username and password.
ifneq (,$(strip $(DOCKER_USERNAME))) # begin docker-username
ifneq (,$(strip $(DOCKER_PASSWORD))) # begin docker-password
	@echo "logging into docker registry with username and password"
	@printf '%s' "$$DOCKER_PASSWORD" | docker login -u "$$DOCKER_USERNAME" --password-stdin $(LOGIN_SERVER)
endif # end docker-password
endif # end docker-username
endif # end docker