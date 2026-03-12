.PHONY: deps test package build clean

# Build the patched debezium-connector-mongodb plugin ZIP.
# Output: debezium-connector-mongodb/target/debezium-connector-mongodb-*-plugin.zip

# Install all upstream module dependencies into local Maven repo.
# -am (also-make) automatically resolves and builds all required sibling modules.
# -DskipITs skips Docker-dependent integration tests.
deps:
	./mvnw install -pl debezium-connector-mongodb -am -DskipTests -DskipITs -q
	./mvnw install -pl debezium-assembly-descriptors -DskipTests -q

# Run unit tests only (integration tests require a running Docker/MongoDB).
test: deps
	./mvnw test -pl debezium-connector-mongodb -DskipITs

# Build the plugin ZIP.
package: deps
	./mvnw package -pl debezium-connector-mongodb -Passembly -DskipTests -DskipITs -q
	@echo ""
	@ls -lh debezium-connector-mongodb/target/*-plugin.zip

# Run deps, tests, and package in order.
build: deps test package

clean:
	./mvnw clean -pl debezium-connector-mongodb -q
