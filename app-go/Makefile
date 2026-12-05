all: sources

sources:
	cd openapi && go generate
	cd external && go generate

install:
	go install github.com/ogen-go/ogen/cmd/ogen@v1.19.0
	go install github.com/go-swagger/go-swagger/cmd/swagger@v0.36.8

tests:
	go test -race -cpu=1,8 ./... -timeout=60s -v

clean:
	rm -rf ./openapi/sources

.PHONY: all clean