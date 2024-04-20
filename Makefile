BUILD_DATE?=$(shell date -u +'%Y-%m-%dT%H:%M:%SZ')
GIT_VERSION?=$(shell git describe --tags --dirty --abbrev=0 2>/dev/null || git symbolic-ref --short HEAD)
GIT_COMMIT?=$(shell git rev-parse HEAD 2>/dev/null)
GIT_BRANCH?=$(shell git symbolic-ref --short HEAD 2>/dev/null)

BIN_DIR?=bin

##@ All
all: build ## build all

##@ General

help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

generate: generate-proto generate-apis generate-openapi generate-conversion## Generate all

generate-apis:
	$(CONTROLLER_GEN) paths="./pkg/apis/..." object

generate-openapi:
	openapi-gen \
	--input-dirs "k8s.io/apimachinery/pkg/apis/meta/v1" \
	--input-dirs "k8s.io/apimachinery/pkg/runtime" \
	--input-dirs "k8s.io/apimachinery/pkg/version" \
	--input-dirs "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1" \
	--output-package ./pkg/generated/openapi \
	--go-header-file hack/boilerplate.txt

generate-conversion:
	conversion-gen \
	--input-dirs "./pkg/apis/edge.xiaoshiai.cn/v1" \
	--output-package ./ \
	--output-file-base "zz_generated.conversion" \
	--go-header-file hack/boilerplate.txt

generate-proto:
	protoc \
	--go_out=. --go_opt=paths=source_relative \
	--go-grpc_out=. --go-grpc_opt=paths=source_relative \
	pkg/tunnel/transport/grpc/packet.proto

CONTROLLER_GEN = ${BIN_DIR}/controller-gen
controller-gen: ## Download controller-gen locally if necessary.
	GOBIN=$(abspath ${BIN_DIR}) go install sigs.k8s.io/controller-tools/cmd/controller-gen@latest