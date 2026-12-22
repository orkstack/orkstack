# images/Makefile — the first-party activity and source images.
#
# The first-party images, built exactly like any third-party image would be.
# There is no privileged internal path: `docker build` is the whole toolchain,
# and the result is an ordinary OCI image an Orker pulls by digest.
#
# §4.6 of docs/OCI_ACTIVITY_CONTRACT.md is the delivery model. Its key point is
# that there is no *unpushed* local image, because a locally built, never-pushed
# image has no registry manifest digest — `--iidfile` gives a local config ID,
# which is not a manifest digest and does not transfer to a second Orker. So:
#
#   make images    build and tag locally. Enough to run the contract fixture.
#   make push      push to REGISTRY, which is what produces a real index digest.
#   make layout    export the OCI image layouts the embedded fallback reads.
#   make release   every step, in that order — the full §4.6 delivery.
#   make oci       build every image ONCE as an OCI image layout under OUT, with
#                  no registry and no daemon tag: what a CI proof's build part
#                  ships, and `proofrun push-layout` copies byte for byte.
#   make contract  run the contract fixtures on REGISTRY/…:TAG as they are, with
#                  no build (ACTIVITY= runs one); `make test` builds, then runs it.
#
# `images`, `push` and `oci` build the six images IMAGE_JOBS (default 6) at a
# time, and `push` pushes each as soon as it is built; IMAGE_JOBS=1 is the old
# one-after-another order. The digests are the registry's either way.
#
# The local registry is `registry:3` from deploy/docker-compose.yml on port
# 5001; `push`, `layout` and `release` need it running.

SHELL := /bin/bash

REGISTRY ?= localhost:5001
NAMESPACE ?= orkstack
TAG ?= dev

# LAYOUT_DIR mirrors ORK_ORKER_IMAGE_LAYOUT's default (§4.6).
LAYOUT_DIR ?= $(CURDIR)/.layout

ACTIVITIES := shell http file json git template

# SOURCES are the first-party source images (docs/EVENT_SOURCE_IMAGES.md):
# source-<name>, each built from its own Dockerfile with the one Go module
# under sources/ as its context, so the two share the profile's code
# (sources/internal/lane) and nothing of OrkStack's. They are built, pushed
# and exported with the activities; `layout` and `contract` are the
# activities' alone (an Orker's embedded fallback reads activity layouts, and
# a source's contract test needs a broker: TestIntegration_SourceImage*).
SOURCES := nats sqs

# PLATFORMS (e.g. linux/amd64,linux/arm64) and LABELS (space-separated
# key=value) reach only `make oci`; both default to empty, which builds for this
# machine with no extra label, as every proof does. `make release-images` sets
# them for a release.
PLATFORMS ?=
LABELS ?=

# DOCKER_BUILD_FLAGS is passed to every image build, e.g. an air-gapped
# builder's --build-context pointing activity-template's digest-pinned
# gomplate image at a mirrored copy of the same digest (see that Dockerfile).
DOCKER_BUILD_FLAGS ?=

# ref/1 is the one place a first-party image reference is spelled.
ref = $(REGISTRY)/$(NAMESPACE)/activity-$(1):$(TAG)
sref = $(REGISTRY)/$(NAMESPACE)/source-$(1):$(TAG)

# ALL_IMAGES are the make targets' suffixes of every image this file builds.
ALL_IMAGES := $(ACTIVITIES) $(addprefix source-,$(SOURCES))

# IMAGE_JOBS is how many images `images`, `push` and `oci` build (and push) at
# once. Each image is a target of its own with its own build context and its
# own repository, so they share nothing but the daemon and BuildKit's cache;
# `-O` keeps each one's output whole. IMAGE_JOBS=1 builds one after another.
IMAGE_JOBS ?= 6

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n",$$1,$$2}'

.PHONY: images
images: ## Build and tag every first-party activity and source image, IMAGE_JOBS at a time
	@$(MAKE) -j$(IMAGE_JOBS) -Otarget $(addprefix image-,$(ALL_IMAGES))

.PHONY: $(addprefix image-,$(ACTIVITIES))
$(addprefix image-,$(ACTIVITIES)): image-%: ## Build one activity image
	docker build $(DOCKER_BUILD_FLAGS) --tag '$(call ref,$*)' activity-$*
	@echo "built $(call ref,$*)"

.PHONY: $(addprefix image-source-,$(SOURCES))
$(addprefix image-source-,$(SOURCES)): image-source-%: ## Build one source image
	docker build $(DOCKER_BUILD_FLAGS) --tag '$(call sref,$*)' -f source-$*/Dockerfile sources
	@echo "built $(call sref,$*)"

.PHONY: push
push: ## Build and push every image to REGISTRY, IMAGE_JOBS at a time (this is what mints the index digest)
	@$(MAKE) -j$(IMAGE_JOBS) -Otarget $(addprefix push-,$(ALL_IMAGES))
	@echo
	@echo "pinned references — paste into ORK_ACTIVITY_CATALOG:"
	@for a in $(ACTIVITIES); do \
	  d=$$(docker buildx imagetools inspect "$(REGISTRY)/$(NAMESPACE)/activity-$$a:$(TAG)" \
	        --format '{{.Manifest.Digest}}' 2>/dev/null) || exit 1; \
	  printf '  %-8s %s/%s/activity-%s@%s\n' "$$a" "$(REGISTRY)" "$(NAMESPACE)" "$$a" "$$d"; \
	done

.PHONY: $(addprefix push-,$(ACTIVITIES))
$(addprefix push-,$(ACTIVITIES)): push-%: image-% ## Build and push one activity image
	docker push '$(call ref,$*)'

.PHONY: $(addprefix push-source-,$(SOURCES))
$(addprefix push-source-,$(SOURCES)): push-source-%: image-source-% ## Build and push one source image
	docker push '$(call sref,$*)'

.PHONY: layout
layout: push ## Export each pushed image as an OCI image layout for the embedded fallback
	@mkdir -p '$(LAYOUT_DIR)'
	@for a in $(ACTIVITIES); do \
	  echo "exporting activity-$$a -> $(LAYOUT_DIR)/activity-$$a"; \
	  rm -rf "$(LAYOUT_DIR)/activity-$$a"; \
	  docker buildx build $(DOCKER_BUILD_FLAGS) --output \
	    "type=oci,dest=$(LAYOUT_DIR)/activity-$$a.tar,tar=true" \
	    --tag "$(REGISTRY)/$(NAMESPACE)/activity-$$a:$(TAG)" \
	    "activity-$$a" || exit 1; \
	  mkdir -p "$(LAYOUT_DIR)/activity-$$a"; \
	  tar -xf "$(LAYOUT_DIR)/activity-$$a.tar" -C "$(LAYOUT_DIR)/activity-$$a" || exit 1; \
	  rm -f "$(LAYOUT_DIR)/activity-$$a.tar"; \
	done

.PHONY: release
release: layout ## The full §4.6 delivery: build, push, and export layouts

.PHONY: print-activities
print-activities: ## Print the first-party activity names, for scripts
	@echo $(ACTIVITIES)

.PHONY: print-sources
print-sources: ## Print the first-party source names, for scripts (each is the image source-<name>)
	@echo $(SOURCES)

.PHONY: print-images
print-images: ## Print every first-party image's repository (activity-<name>, source-<name>), for scripts
	@echo $(addprefix activity-,$(ACTIVITIES)) $(addprefix source-,$(SOURCES))

.PHONY: oci
oci: ## Build every image once as an OCI image layout into OUT/activity-<name>/ and OUT/source-<name>/, IMAGE_JOBS at a time: no push, no daemon tag
	$(if $(strip $(OUT)),,$(error make oci needs OUT=<directory> for the layouts (absolute, or relative to images/)))
	@mkdir -p '$(abspath $(OUT))'
	@$(MAKE) -j$(IMAGE_JOBS) -Otarget $(addprefix oci-,$(ALL_IMAGES)) OUT='$(abspath $(OUT))'

.PHONY: $(addprefix oci-,$(ACTIVITIES))
$(addprefix oci-,$(ACTIVITIES)): oci-%: ## Build one image as an OCI image layout into OUT/activity-<name>/
	$(if $(strip $(OUT)),,$(error make oci-$* needs OUT=<directory> for the layout))
	@echo "building activity-$* -> $(abspath $(OUT))/activity-$*"
	@rm -rf '$(abspath $(OUT))/activity-$*'
	docker buildx build $(DOCKER_BUILD_FLAGS) --provenance=false --sbom=false \
	  $(if $(strip $(PLATFORMS)),--platform $(PLATFORMS)) $(foreach l,$(LABELS),--label '$(l)') \
	  --output 'type=oci,dest=$(abspath $(OUT))/activity-$*,tar=false' \
	  activity-$*

.PHONY: $(addprefix oci-source-,$(SOURCES))
$(addprefix oci-source-,$(SOURCES)): oci-source-%: ## Build one source image as an OCI image layout into OUT/source-<name>/
	$(if $(strip $(OUT)),,$(error make oci-source-$* needs OUT=<directory> for the layout))
	@echo "building source-$* -> $(abspath $(OUT))/source-$*"
	@rm -rf '$(abspath $(OUT))/source-$*'
	docker buildx build $(DOCKER_BUILD_FLAGS) --provenance=false --sbom=false \
	  $(if $(strip $(PLATFORMS)),--platform $(PLATFORMS)) $(foreach l,$(LABELS),--label '$(l)') \
	  --output 'type=oci,dest=$(abspath $(OUT))/source-$*,tar=false' \
	  -f source-$*/Dockerfile sources

# The activities the contract fixtures cover: shell is the bash fixture's
# reference image; json, git, template and http have a first-party fixture
# each, and file has one for its scratch. A local proof runs all six
# (`make test`); a CI proof's activity-fixture parts run shell, json, git,
# template and http (fixtureActivities in test/tools/proofrun) for now, and
# there file's scratch is proven by TestIntegration_TransformImages_FileScratchIsRemoved.
# http's fixture builds a test-only strace/shim helper image FROM its image and
# runs offline under the contract's §9.2 flags.
CONTRACT_ACTIVITIES := shell json git template file http

# Each activity's fixture is a target of its own, so `make -j` runs the six
# beside each other (every fixture roots its workspaces in its own mktemp
# directory and names no container, so they share nothing but the daemon).
# CONTRACT_JOBS is how many run at once; `-O` keeps each one's output whole.
CONTRACT_JOBS ?= 6

.PHONY: contract
contract: ## Run the contract fixtures on REGISTRY/NAMESPACE/activity-*:TAG with no build, CONTRACT_JOBS at a time; ACTIVITY= runs one
	$(if $(filter-out $(CONTRACT_ACTIVITIES),$(ACTIVITY)),$(error ACTIVITY must be one of $(CONTRACT_ACTIVITIES), not $(ACTIVITY)))
	@$(MAKE) -j$(CONTRACT_JOBS) -Otarget $(addprefix contract-,$(or $(ACTIVITY),$(CONTRACT_ACTIVITIES)))

.PHONY: $(addprefix contract-,$(CONTRACT_ACTIVITIES))
$(addprefix contract-,$(CONTRACT_ACTIVITIES)): contract-%: ## Run one activity's contract fixture on its image
	@ref="$(REGISTRY)/$(NAMESPACE)/activity-$*:$(TAG)"; \
	docker image inspect "$$ref" >/dev/null 2>&1 || \
	  { echo "$$ref is not in the docker daemon: build it (make test) or docker pull it; make contract never builds"; exit 1; }; \
	if [ "$*" = shell ]; then \
	  bash ../test/fixtures/bash_activity_contract.sh "$$ref"; \
	else \
	  bash ../test/fixtures/first_party_contract.sh "$*" "$$ref"; \
	fi

.PHONY: test
test: image-shell image-json image-git image-template image-file image-http ## Build the fixtures' images, then run the contract fixtures on them
	$(MAKE) contract

.PHONY: clean
clean: ## Remove locally built image tags and exported layouts
	-@for a in $(ACTIVITIES); do \
	  docker image rm -f "$(REGISTRY)/$(NAMESPACE)/activity-$$a:$(TAG)" 2>/dev/null; \
	done
	-@for a in $(SOURCES); do \
	  docker image rm -f "$(REGISTRY)/$(NAMESPACE)/source-$$a:$(TAG)" 2>/dev/null; \
	done
	rm -rf '$(LAYOUT_DIR)'
