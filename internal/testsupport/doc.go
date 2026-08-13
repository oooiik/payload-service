// Package testsupport starts the real backing services integration tests run
// against. Its contents are built only under the `integration` build tag, so
// production builds never link testcontainers or a Docker client.
package testsupport
